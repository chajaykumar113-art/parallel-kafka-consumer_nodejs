import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { Kafka, logLevel, type Consumer } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { HandlerError, ParallelConsumer } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const PARTITIONS = 6;
const KEYS = 60;
const EVENTS_PER_KEY = 20;
const TOTAL = KEYS * EVENTS_PER_KEY;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/** One handler run: which consumer ran which event, and when it started and finished. */
interface Run {
  readonly consumer: string;
  readonly key: string;
  readonly seq: number;
  readonly start: number;
  end?: number;
}

// Two consumers in one group: B joins mid-stream (rebalance 1), then A stops (rebalance 2).
describe('rebalance with two consumers in one group', () => {
  const config = kafkaConfig('pkc-rebalance');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-rebalance-${randomUUID()}`;
  const groupId = `pkc-rebalance-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const consumers: Consumer[] = [];

  beforeAll(async () => {
    await admin.connect();
    await admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: PARTITIONS,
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
    for (const consumer of consumers) {
      await consumer.disconnect().catch(() => undefined);
    }
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('loses nothing and never runs a key ahead of its previous event', async () => {
    const runs: Run[] = [];
    const handlerErrors: unknown[] = [];
    const otherErrors: unknown[] = [];

    const startConsumer = async (name: string): Promise<ParallelConsumer> => {
      // maxWaitTimeInMs 1000: stop() waits for the current fetch (README, "Stopping").
      const consumer = kafka.consumer({ groupId, maxWaitTimeInMs: 1000 });
      consumers.push(consumer);
      await consumer.connect();
      await consumer.subscribe({ topics: [topic], fromBeginning: true });

      const parallel = new ParallelConsumer(consumer, { concurrency: 5, commitIntervalMs: 500 });
      parallel.on('error', (error) => {
        (error instanceof HandlerError ? handlerErrors : otherErrors).push(error);
      });
      await parallel.run(async ({ message }) => {
        const { orderId, seq } = JSON.parse(String(message.value)) as {
          orderId: string;
          seq: number;
        };
        const run: Run = { consumer: name, key: orderId, seq, start: performance.now() };
        runs.push(run);
        await sleep(20 + Math.random() * 20);
        run.end = performance.now();
      });
      return parallel;
    };

    const finished = (): number => runs.filter((run) => run.end !== undefined).length;
    const waitFor = async (condition: () => boolean | Promise<boolean>): Promise<void> => {
      const deadline = Date.now() + 75_000;
      while (!(await condition())) {
        if (Date.now() > deadline) {
          throw new Error('timed out');
        }
        await sleep(100);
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

    const a = await startConsumer('A');
    await waitFor(() => finished() >= 100);
    const b = await startConsumer('B'); // rebalance 1: the partitions are split between A and B
    await waitFor(
      () => runs.filter((run) => run.consumer === 'B' && run.end !== undefined).length >= 100,
    );
    await a.stop(); // rebalance 2: B takes every partition
    await waitFor(allCommitted);
    await b.stop();

    // Both consumers did real work, so the partitions really moved.
    expect(runs.some((run) => run.consumer === 'A')).toBe(true);
    expect(runs.some((run) => run.consumer === 'B')).toBe(true);
    expect(handlerErrors).toEqual([]);

    // No loss: every event of every key finished at least once.
    const done = new Set(
      runs.filter((run) => run.end !== undefined).map((r) => `${r.key}:${String(r.seq)}`),
    );
    expect(done.size).toBe(TOTAL);

    // Order across both consumers: event n of a key never starts before some run of event n - 1
    // of that key has finished. Replays of earlier events are allowed (at-least-once); running
    // ahead is not.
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

    const duplicates = runs.length - TOTAL;
    console.info(
      `rebalance: ${String(runs.length)} runs for ${String(TOTAL)} events ` +
        `(${String(duplicates)} re-runs after rebalances), A ${String(runs.filter((r) => r.consumer === 'A').length)}, ` +
        `B ${String(runs.filter((r) => r.consumer === 'B').length)}, other errors ${String(otherErrors.length)}`,
    );
    for (const error of otherErrors) {
      console.info(`  ${String(error)}`);
    }
  });
});
