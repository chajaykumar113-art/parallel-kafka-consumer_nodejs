import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { performance } from 'node:perf_hooks';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { confluentConsumer, ParallelConsumer, type ConfluentConsumer } from '../../src/index.js';
import { confluentConfig, deleteTestTopics, kafkaConfig } from './kafka-env.js';

const KEYS = 30;
const EVENTS_PER_KEY = 40;
const TOTAL = KEYS * EVENTS_PER_KEY;

interface ConfluentClient extends ConfluentConsumer {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
}
interface ConfluentModule {
  KafkaJS: {
    Kafka: new (config: object) => { consumer(config: never): ConfluentClient };
    logLevel: { NOTHING: number };
  };
}
const { KafkaJS } = createRequire(import.meta.url)(
  '@confluentinc/kafka-javascript',
) as ConfluentModule;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

interface Run {
  readonly consumer: string;
  readonly key: string;
  readonly seq: number;
  readonly start: number;
  end?: number;
}

// The library on @confluentinc/kafka-javascript, with cooperative-sticky rebalancing: consumer B
// joins mid-stream, then A leaves. Nothing may be lost and no key may run ahead.
describe('Confluent client against a real cluster', () => {
  const config = kafkaConfig('pkc-confluent-setup');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-confluent-${randomUUID()}`;
  const groupId = `pkc-confluent-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const clients: ConfluentClient[] = [];

  beforeAll(async () => {
    await admin.connect();
    await admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: 6,
          replicationFactor: Math.min(3, (config.brokers as string[]).length),
        },
      ],
      waitForLeaders: true,
    });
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
  });

  afterAll(async () => {
    for (const client of clients) {
      await client.disconnect().catch(() => undefined);
    }
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it(
    'keeps every key in order and loses nothing across cooperative rebalances',
    { timeout: 300_000 },
    async () => {
      const runs: Run[] = [];
      const errors: unknown[] = [];

      const start = async (name: string) => {
        const client = new KafkaJS.Kafka({ kafkaJS: { logLevel: KafkaJS.logLevel.NOTHING } });
        const consumer = confluentConsumer(client, {
          ...confluentConfig(`pkc-confluent-${name}`),
          'partition.assignment.strategy': 'cooperative-sticky',
          kafkaJS: { groupId, fromBeginning: true },
        });
        clients.push(consumer);
        await consumer.connect();
        await consumer.subscribe({ topics: [topic] });
        const parallel = new ParallelConsumer(consumer, { concurrency: 5, commitIntervalMs: 500 });
        parallel.on('error', (error) => errors.push(error));
        await parallel.run(async ({ message }) => {
          const { orderId, seq } = JSON.parse(String(message.value)) as {
            orderId: string;
            seq: number;
          };
          const run: Run = { consumer: name, key: orderId, seq, start: performance.now() };
          runs.push(run);
          await sleep(25 + Math.random() * 25);
          run.end = performance.now();
        });
        return { consumer, parallel };
      };
      const finishedBy = (name?: string): number =>
        runs.filter((r) => r.end !== undefined && (name === undefined || r.consumer === name))
          .length;
      const waitFor = async (condition: () => boolean | Promise<boolean>): Promise<void> => {
        const deadline = Date.now() + 120_000;
        let nextReport = Date.now() + 5000;
        while (!(await condition())) {
          if (Date.now() > nextReport) {
            console.info(
              `  progress: A ${String(finishedBy('A'))}, B ${String(finishedBy('B'))}, started ${String(runs.length)}, errors ${String(errors.length)}`,
            );
            nextReport += 5000;
          }
          if (Date.now() > deadline) {
            throw new Error(`timed out: ${String(finishedBy())} of ${String(TOTAL)} finished`);
          }
          await sleep(200);
        }
      };
      const allCommitted = async (): Promise<boolean> => {
        const ends = await admin.fetchTopicOffsets(topic);
        const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
        return ends.every(
          ({ partition, high }) =>
            committed?.partitions.find((p) => p.partition === partition)?.offset === high,
        );
      };

      console.info('  starting A');
      const a = await start('A');
      console.info('  A running');
      await waitFor(() => finishedBy() >= 100);
      console.info('  starting B');
      const b = await start('B'); // cooperative rebalance: some partitions move from A to B
      console.info('  B running');
      await waitFor(() => finishedBy('B') >= 20);
      console.info('  stopping A');
      await a.parallel.stop();
      await a.consumer.disconnect(); // A leaves: B takes the rest
      console.info('  A left');
      await waitFor(allCommitted);
      await b.parallel.stop();

      expect(errors).toEqual([]);
      expect(finishedBy('A')).toBeGreaterThan(0);
      expect(finishedBy('B')).toBeGreaterThan(0);

      const done = new Set(
        runs.filter((r) => r.end !== undefined).map((r) => `${r.key}:${String(r.seq)}`),
      );
      expect(done.size).toBe(TOTAL);

      const firstEnd = new Map<string, number>();
      for (const run of runs) {
        if (run.end !== undefined) {
          const id = `${run.key}:${String(run.seq)}`;
          firstEnd.set(id, Math.min(firstEnd.get(id) ?? Infinity, run.end));
        }
      }
      const ahead = runs.filter((run) => {
        if (run.seq === 1) {
          return false;
        }
        const previousEnd = firstEnd.get(`${run.key}:${String(run.seq - 1)}`);
        return previousEnd === undefined || previousEnd > run.start;
      });
      expect(ahead).toEqual([]);
      console.info(
        `confluent: ${String(runs.length)} runs for ${String(TOTAL)} events, ` +
          `A ${String(finishedBy('A'))}, B ${String(finishedBy('B'))}`,
      );
    },
  );
});
