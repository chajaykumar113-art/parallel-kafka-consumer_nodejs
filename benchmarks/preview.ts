/**
 * Preview benchmark: the same handler in three setups against a real Kafka cluster.
 *
 *   1. plain KafkaJS eachMessage (one message per partition at a time)
 *   2. eachBatch + Promise.all (the common "quick fix")
 *   3. parallel-kafka-consumer (key-ordered parallel)
 *
 * It records throughput over time and correctness (per-key order violations, duplicates,
 * missing messages) and writes everything to a JSON file.
 *
 *   npm run bench:preview -- <output.json>
 *
 * Kafka settings come from the environment (see test/integration/kafka-env.ts).
 * This is a local preview, not the final dockerized million-message benchmark.
 */
import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { Kafka, logLevel, type Consumer } from 'kafkajs';
import { KafkaJsAdapter, type KafkaJsMessage } from '../src/adapters/kafkajs/kafkajs-adapter.js';
import { Engine } from '../src/core/engine.js';
import { deleteTestTopics, kafkaConfig } from '../test/integration/kafka-env.js';

const PARTITIONS = 6;
const KEYS = 300;
const EVENTS_PER_KEY = 40;
const TOTAL = KEYS * EVENTS_PER_KEY;
// Simulated I/O, e.g. a payment API call: 10–30 ms, average 20 ms. Real latency varies;
// a fixed delay would hide reordering because equal timers fire in start order.
const HANDLER_MIN_MS = 10;
const HANDLER_MAX_MS = 30;
const LIBRARY_CONCURRENCY = 100;
const SAMPLE_MS = 250;
const TIMEOUT_MS = 180_000;

interface Sample {
  readonly ms: number;
  readonly processed: number;
}

interface SetupResult {
  readonly name: string;
  readonly totalMs: number;
  readonly messagesPerSecond: number;
  readonly orderViolations: number;
  readonly duplicates: number;
  readonly missing: number;
  readonly samples: Sample[];
}

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/** Counts what a handler saw and checks per-key order as it happens. */
class Recorder {
  readonly #lastSeq = new Map<string, number>();
  readonly #seen = new Set<string>();
  processed = 0;
  orderViolations = 0;
  duplicates = 0;

  async handle(value: Buffer | null): Promise<void> {
    const { orderId, seq } = JSON.parse(String(value)) as { orderId: string; seq: number };
    await sleep(HANDLER_MIN_MS + Math.random() * (HANDLER_MAX_MS - HANDLER_MIN_MS));

    const id = `${orderId}#${String(seq)}`;
    if (this.#seen.has(id)) {
      this.duplicates++;
    }
    this.#seen.add(id);

    const last = this.#lastSeq.get(orderId) ?? 0;
    if (seq !== last + 1) {
      this.orderViolations++; // ran before an earlier event of the same order
    }
    this.#lastSeq.set(orderId, Math.max(last, seq));
    this.processed++;
  }

  get unique(): number {
    return this.#seen.size;
  }
}

async function measure(
  name: string,
  recorder: Recorder,
  start: () => Promise<void>,
  stop: () => Promise<void>,
): Promise<SetupResult> {
  const samples: Sample[] = [];
  const t0 = Date.now();
  const timer = setInterval(() => {
    samples.push({ ms: Date.now() - t0, processed: recorder.processed });
  }, SAMPLE_MS);

  await start();
  while (recorder.unique < TOTAL && Date.now() - t0 < TIMEOUT_MS) {
    await sleep(50);
  }
  const totalMs = Date.now() - t0;
  clearInterval(timer);
  samples.push({ ms: totalMs, processed: recorder.processed });
  await stop();

  const result: SetupResult = {
    name,
    totalMs,
    messagesPerSecond: Math.round((recorder.unique / totalMs) * 1000),
    orderViolations: recorder.orderViolations,
    duplicates: recorder.duplicates,
    missing: TOTAL - recorder.unique,
    samples,
  };
  console.log(
    `${name}: ${String(result.messagesPerSecond)} msg/s, ${String(totalMs)} ms, ` +
      `order violations ${String(result.orderViolations)}, duplicates ${String(result.duplicates)}, ` +
      `missing ${String(result.missing)}`,
  );
  return result;
}

async function main(): Promise<void> {
  const output = process.argv[2] ?? 'preview-results.json';
  const kafka = new Kafka({ ...kafkaConfig('pkc-bench'), logLevel: logLevel.ERROR });
  const topic = `pkc-bench-${randomUUID()}`;
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic, numPartitions: PARTITIONS, replicationFactor: 3 }],
    waitForLeaders: true,
  });

  // Same data for every setup: 300 orders, events seq 1..40 each, interleaved.
  const producer = kafka.producer();
  await producer.connect();
  for (let seq = 1; seq <= EVENTS_PER_KEY; seq++) {
    await producer.send({
      topic,
      messages: Array.from({ length: KEYS }, (_, i) => ({
        key: `order-${String(i)}`,
        value: JSON.stringify({ orderId: `order-${String(i)}`, seq }),
      })),
    });
  }
  await producer.disconnect();
  console.log(`produced ${String(TOTAL)} messages to ${String(PARTITIONS)} partitions`);

  const newConsumer = async (): Promise<Consumer> => {
    const consumer = kafka.consumer({ groupId: `pkc-bench-${randomUUID()}` });
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });
    return consumer;
  };

  const results: SetupResult[] = [];

  // 1. plain eachMessage: one message per partition at a time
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
            eachMessage: ({ message }) => recorder.handle(message.value),
          }),
        () => consumer.disconnect(),
      ),
    );
  }

  // 2. eachBatch + Promise.all: everything in a batch at once, no per-key order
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
              await Promise.all(batch.messages.map((message) => recorder.handle(message.value)));
            },
          }),
        () => consumer.disconnect(),
      ),
    );
  }

  // 3. parallel-kafka-consumer
  {
    const recorder = new Recorder();
    const consumer = await newConsumer();
    const engine = new Engine({
      adapter: new KafkaJsAdapter(consumer),
      concurrency: LIBRARY_CONCURRENCY,
      commitIntervalMs: 1000,
      handler: (consumed) => recorder.handle((consumed.original as KafkaJsMessage).message.value),
      onHandlerError: (error) => {
        console.error('handler error', error);
      },
      onCommitError: (error) => {
        console.error('commit error', error);
      },
    });
    results.push(
      await measure(
        'parallel-kafka-consumer',
        recorder,
        () => engine.start(),
        async () => {
          await engine.stop();
          await consumer.disconnect();
        },
      ),
    );
  }

  if (deleteTestTopics) {
    await admin.deleteTopics({ topics: [topic] });
  }
  await admin.disconnect();

  writeFileSync(
    output,
    JSON.stringify(
      {
        setup: {
          partitions: PARTITIONS,
          keys: KEYS,
          eventsPerKey: EVENTS_PER_KEY,
          totalMessages: TOTAL,
          handlerMs: `${String(HANDLER_MIN_MS)}-${String(HANDLER_MAX_MS)}`,
          libraryConcurrency: LIBRARY_CONCURRENCY,
          node: process.version,
          platform: `${process.platform} ${process.arch}`,
        },
        results,
      },
      null,
      2,
    ),
  );
  console.log(`results written to ${output}`);
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
