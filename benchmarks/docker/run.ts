/**
 * Scale benchmark (runs in Docker, see docker-compose.yml): the same handler in three setups on
 * the same millions of messages, then the library under a crash and a rebalance.
 *
 *   1. KafkaJS eachMessage: one message per partition at a time (time-boxed: it is slow)
 *   2. eachBatch + Promise.all: everything in a batch at once, no per-key order
 *   3. parallel-kafka-consumer: key-ordered parallel
 *   4. parallel-kafka-consumer, chaos: two consumer processes; one is killed hard mid-run and a
 *      fresh one joins (crash + rebalance), see chaos-worker.ts
 *
 * Every second it samples throughput, memory and CPU; correctness is checked per order as messages
 * finish (order violations, duplicates) and at the end (missing). Results:
 * results/bench-<time>.json, turned into charts by charts.ts.
 */
import { fork } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { cpus, totalmem } from 'node:os';
import { writeFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { Kafka, logLevel, type Consumer } from 'kafkajs';
import { ParallelConsumer } from '../../src/index.js';
import { kafkaConfig } from '../../test/integration/kafka-env.js';

const env = (name: string, fallback: number): number => Number(process.env[name] ?? fallback);
const MESSAGES = env('MESSAGES', 2_000_000);
const KEYS = env('KEYS', 20_000);
const EVENTS_PER_KEY = Math.floor(MESSAGES / KEYS);
const TOTAL = KEYS * EVENTS_PER_KEY;
const PARTITIONS = env('PARTITIONS', 12);
const MIN_MS = env('HANDLER_MIN_MS', 2);
const MAX_MS = env('HANDLER_MAX_MS', 8);
const CONCURRENCY = env('LIBRARY_CONCURRENCY', 500);
const TIME_BOX_MS = env('TIME_BOX_SECONDS', 120) * 1000;
const LIMIT_MS = env('SETUP_LIMIT_SECONDS', 900) * 1000;
const RESULTS = new URL('./results/', import.meta.url);

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
const handlerDelay = (): Promise<void> => sleep(MIN_MS + Math.random() * (MAX_MS - MIN_MS));

/** Per-order correctness, as messages finish. Compact: one byte per event. */
class Recorder {
  readonly #seen = new Map<number, Uint8Array>();
  readonly #last = new Map<number, number>();
  processed = 0;
  unique = 0;
  orderViolations = 0;
  duplicates = 0;

  done(order: number, seq: number): void {
    let seen = this.#seen.get(order);
    if (seen === undefined) {
      seen = new Uint8Array(EVENTS_PER_KEY + 1);
      this.#seen.set(order, seen);
    }
    const last = this.#last.get(order) ?? 0;
    if (seen[seq] === 1) {
      this.duplicates++; // ran again (a replay after a crash or rebalance)
    } else {
      seen[seq] = 1;
      this.unique++;
      if (seq !== last + 1) {
        this.orderViolations++; // ran before an earlier event of the same order, or after a later one
      }
    }
    this.#last.set(order, Math.max(last, seq));
    this.processed++;
  }
}

const parse = (value: Buffer | null): { order: number; seq: number } => {
  const [order, seq] = String(value).split(':');
  return { order: Number(order), seq: Number(seq) };
};

interface Sample {
  readonly ms: number;
  readonly processed: number;
  readonly rssMb: number;
  readonly cpuPercent: number;
}

interface SetupResult {
  readonly name: string;
  readonly totalMs: number;
  readonly finished: boolean;
  readonly messagesPerSecond: number;
  readonly orderViolations: number;
  readonly duplicates: number;
  readonly missing: number;
  readonly peakRssMb: number;
  readonly samples: Sample[];
  readonly note?: string;
}

async function measure(
  name: string,
  recorder: Recorder,
  start: () => Promise<void>,
  stop: () => Promise<void>,
  timeBoxMs = LIMIT_MS,
  note?: string,
): Promise<SetupResult> {
  const samples: Sample[] = [];
  const t0 = Date.now();
  let cpu = process.cpuUsage();
  let cpuAt = Date.now();
  const timer = setInterval(() => {
    const now = Date.now();
    const used = process.cpuUsage(cpu);
    samples.push({
      ms: now - t0,
      processed: recorder.processed,
      rssMb: Math.round(process.memoryUsage().rss / 1048576),
      cpuPercent: Math.round(((used.user + used.system) / 1000 / (now - cpuAt)) * 100),
    });
    cpu = process.cpuUsage();
    cpuAt = now;
  }, 1000);

  await start();
  while (recorder.unique < TOTAL && Date.now() - t0 < timeBoxMs) {
    await sleep(100);
  }
  const totalMs = Date.now() - t0;
  clearInterval(timer);
  await stop();

  const finished = recorder.unique >= TOTAL;
  const result: SetupResult = {
    name,
    totalMs,
    finished,
    messagesPerSecond: Math.round((recorder.unique / totalMs) * 1000),
    orderViolations: recorder.orderViolations,
    duplicates: recorder.duplicates,
    missing: finished ? 0 : TOTAL - recorder.unique,
    peakRssMb: Math.max(0, ...samples.map((s) => s.rssMb)),
    samples,
    ...(note === undefined ? {} : { note }),
  };
  console.log(
    `${name}: ${String(result.messagesPerSecond)} msg/s over ${String(Math.round(totalMs / 1000))} s` +
      `${finished ? '' : ' (time-boxed)'}, order violations ${String(result.orderViolations)}, ` +
      `duplicates ${String(result.duplicates)}, peak RSS ${String(result.peakRssMb)} MB`,
  );
  return result;
}

async function seed(kafka: Kafka, topic: string): Promise<number> {
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  await producer.connect();
  const t0 = Date.now();
  const BATCH = 20_000;
  let pending: { key: string; value: string }[] = [];
  const flush = async (): Promise<void> => {
    if (pending.length > 0) {
      await producer.send({ topic, acks: -1, messages: pending });
      pending = [];
    }
  };
  // Event-major order (all orders' event 1, then event 2 …), like real interleaved traffic.
  for (let seq = 1; seq <= EVENTS_PER_KEY; seq++) {
    for (let order = 0; order < KEYS; order++) {
      pending.push({ key: `order-${String(order)}`, value: `${String(order)}:${String(seq)}` });
      if (pending.length >= BATCH) {
        await flush();
      }
    }
  }
  await flush();
  await producer.disconnect();
  return Date.now() - t0;
}

/** Crash + rebalance: two worker processes; one is killed hard mid-run, a fresh one joins. */
async function chaos(topic: string): Promise<SetupResult> {
  const recorder = new Recorder();
  const groupId = `bench-chaos-${randomUUID()}`;
  const worker = fileURLToPath(new URL('./chaos-worker.ts', import.meta.url));
  const children: ReturnType<typeof fork>[] = [];
  const start = (name: string): void => {
    const child = fork(worker, [], {
      execArgv: ['--import', 'tsx'],
      env: { ...process.env, TOPIC: topic, GROUP_ID: groupId, WORKER: name },
      stdio: ['ignore', 'pipe', 'inherit', 'ipc'],
    });
    if (child.stdout) {
      createInterface({ input: child.stdout }).on('line', (line) => {
        for (const event of line.split(' ')) {
          const [order, seq] = event.split(':');
          if (order !== undefined && seq !== undefined && order !== '') {
            recorder.done(Number(order), Number(seq));
          }
        }
      });
    }
    children.push(child);
  };
  const events: { atMs: number; what: string }[] = [];
  const t0 = Date.now();
  const result = await measure(
    'parallel-kafka-consumer (crash + rebalance)',
    recorder,
    () => {
      start('A');
      start('B');
      void (async () => {
        while (recorder.unique < TOTAL * 0.3) {
          await sleep(100);
        }
        children[0]?.kill('SIGKILL'); // a crash: no stop(), no final commit
        events.push({ atMs: Date.now() - t0, what: 'worker A killed' });
        await sleep(5000);
        start('C'); // a new instance joins: another rebalance
        events.push({ atMs: Date.now() - t0, what: 'worker C joined' });
      })();
      return Promise.resolve();
    },
    () => {
      for (const child of children) {
        child.kill('SIGKILL');
      }
      return Promise.resolve();
    },
  );
  // Re-runs after the crash are expected (at-least-once); they are counted, not hidden.
  return {
    ...result,
    note: `events: ${JSON.stringify(events)}; re-runs ${String(result.duplicates)}`,
  };
}

async function main(): Promise<void> {
  const kafka = new Kafka({ ...kafkaConfig('pkc-bench'), logLevel: logLevel.ERROR });
  const topic = `bench-${randomUUID()}`;
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic, numPartitions: PARTITIONS, replicationFactor: 3 }],
    waitForLeaders: true,
  });
  console.log(
    `seeding ${TOTAL.toLocaleString('en-US')} messages (${String(KEYS)} orders × ${String(EVENTS_PER_KEY)}) into ${String(PARTITIONS)} partitions…`,
  );
  const seedMs = await seed(kafka, topic);
  console.log(`seeded in ${String(Math.round(seedMs / 1000))} s`);

  const newConsumer = async (): Promise<Consumer> => {
    const consumer = kafka.consumer({ groupId: `bench-${randomUUID()}`, maxBytes: 10_485_760 });
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });
    return consumer;
  };

  const results: SetupResult[] = [];
  {
    const recorder = new Recorder();
    const consumer = await newConsumer();
    results.push(
      await measure(
        'KafkaJS eachMessage',
        recorder,
        () =>
          consumer.run({
            partitionsConsumedConcurrently: PARTITIONS,
            eachMessage: async ({ message }) => {
              const { order, seq } = parse(message.value);
              await handlerDelay();
              recorder.done(order, seq);
            },
          }),
        () => consumer.disconnect(),
        TIME_BOX_MS,
        `time-boxed at ${String(TIME_BOX_MS / 1000)} s; the rate is steady, so the full run would take about TOTAL / rate`,
      ),
    );
  }
  {
    const recorder = new Recorder();
    const consumer = await newConsumer();
    results.push(
      await measure(
        'eachBatch + Promise.all',
        recorder,
        () =>
          consumer.run({
            partitionsConsumedConcurrently: PARTITIONS,
            eachBatch: async ({ batch }) => {
              await Promise.all(
                batch.messages.map(async (message) => {
                  const { order, seq } = parse(message.value);
                  await handlerDelay();
                  recorder.done(order, seq);
                }),
              );
            },
          }),
        () => consumer.disconnect(),
      ),
    );
  }
  {
    const recorder = new Recorder();
    const consumer = await newConsumer();
    const parallel = new ParallelConsumer(consumer, {
      concurrency: CONCURRENCY,
      commitIntervalMs: 1000,
      maxBufferedMessages: 50_000,
    });
    parallel.on('error', (error) => {
      console.error(error.message);
    });
    results.push(
      await measure(
        'parallel-kafka-consumer',
        recorder,
        () =>
          parallel.run(async ({ message }) => {
            const { order, seq } = parse(message.value);
            await handlerDelay();
            recorder.done(order, seq);
          }),
        async () => {
          await parallel.stop();
          await consumer.disconnect();
        },
      ),
    );
  }
  results.push(await chaos(topic));

  if (process.env.KAFKA_DELETE_TEST_TOPICS === 'true') {
    await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
  }
  await admin.disconnect();

  const file = new URL(`bench-${new Date().toISOString().replace(/[:.]/g, '-')}.json`, RESULTS);
  writeFileSync(
    file,
    JSON.stringify(
      {
        setup: {
          totalMessages: TOTAL,
          keys: KEYS,
          eventsPerKey: EVENTS_PER_KEY,
          partitions: PARTITIONS,
          handlerMs: `${String(MIN_MS)}-${String(MAX_MS)}`,
          libraryConcurrency: CONCURRENCY,
          seedSeconds: Math.round(seedMs / 1000),
          node: process.version,
          cpus: cpus().length,
          cpuModel: cpus()[0]?.model ?? 'unknown',
          memoryGb: Math.round(totalmem() / 1073741824),
          cluster: '3 Kafka brokers (apache/kafka 4.1.0, KRaft) in Docker, replication factor 3',
        },
        results,
      },
      null,
      2,
    ),
  );
  console.log(`results written to ${fileURLToPath(file)}`);
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
