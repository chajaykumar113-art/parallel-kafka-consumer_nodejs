import { execSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { HandlerError, ParallelConsumer } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

/**
 * Opt-in: stopping a broker needs a command for your setup, so nothing about hosts or paths lives
 * in the code. Set both, for example in Docker:
 *
 *   KAFKA_STOP_BROKER_CMD="docker kill kafka2"
 *   KAFKA_START_BROKER_CMD="docker start kafka2"
 *
 * The start command must return once the broker process is launched; the test waits for it.
 */
const stopBroker = process.env.KAFKA_STOP_BROKER_CMD;
const startBroker = process.env.KAFKA_START_BROKER_CMD;

const KEYS = 40;
const EVENTS_PER_KEY = 25;
const TOTAL = KEYS * EVENTS_PER_KEY;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

interface Run {
  readonly key: string;
  readonly seq: number;
  readonly start: number;
  end?: number;
}

// One of three brokers dies mid-run and comes back. Partition leaders (and maybe the group
// coordinator) move; the consumer must lose nothing and keep every key in order.
describe.skipIf(!stopBroker || !startBroker)('broker failure against a real cluster', () => {
  const config = kafkaConfig('pkc-broker-failure');
  const kafka = new Kafka({ ...config, logLevel: logLevel.NOTHING });
  const topic = `pkc-broker-failure-${randomUUID()}`;
  const groupId = `pkc-broker-failure-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const consumer = kafka.consumer({ groupId, maxWaitTimeInMs: 1000 });
  let brokerDown = false;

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
    if (brokerDown && startBroker) {
      execSync(startBroker, { stdio: 'inherit' }); // never leave the cluster short of a broker
    }
    await consumer.disconnect().catch(() => undefined);
    await producer.disconnect().catch(() => undefined);
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    }
    await admin.disconnect().catch(() => undefined);
  });

  it(
    'loses nothing and keeps every key in order while a broker is down',
    { timeout: 240_000 },
    async () => {
      const runs: Run[] = [];
      const handlerErrors: unknown[] = [];
      const otherErrors: unknown[] = [];
      const finished = (): number => runs.filter((run) => run.end !== undefined).length;

      await consumer.connect();
      await consumer.subscribe({ topics: [topic], fromBeginning: true });
      const parallel = new ParallelConsumer(consumer, { concurrency: 10, commitIntervalMs: 500 });
      parallel.on('error', (error) => {
        (error instanceof HandlerError ? handlerErrors : otherErrors).push(error);
      });
      await parallel.run(async ({ message }) => {
        const { orderId, seq } = JSON.parse(String(message.value)) as {
          orderId: string;
          seq: number;
        };
        const run: Run = { key: orderId, seq, start: performance.now() };
        runs.push(run);
        await sleep(20 + Math.random() * 20);
        run.end = performance.now();
      });

      const waitFor = async (
        what: string,
        condition: () => boolean | Promise<boolean>,
      ): Promise<void> => {
        const deadline = Date.now() + 150_000;
        let nextReport = Date.now() + 5000;
        while (!(await condition())) {
          if (Date.now() > deadline) {
            const last = otherErrors.at(-1);
            throw new Error(
              `timed out waiting for ${what}: ${String(finished())} of ${String(TOTAL)} finished; ` +
                `last error: ${last instanceof Error ? `${last.message} ${String(last.cause)}` : 'none'}`,
            );
          }
          if (Date.now() > nextReport) {
            console.info(`  waiting for ${what}: ${String(finished())} finished`);
            nextReport += 5000;
          }
          await sleep(200);
        }
      };

      await waitFor('200 events', () => finished() >= 200);
      execSync(stopBroker ?? '', { stdio: 'inherit' });
      brokerDown = true;
      const doneWhenStopped = finished();
      await sleep(8000); // run with one broker missing
      const doneWhileDown = finished() - doneWhenStopped;
      execSync(startBroker ?? '', { stdio: 'inherit' });
      brokerDown = false;

      const allCommitted = async (): Promise<boolean> => {
        try {
          const ends = await admin.fetchTopicOffsets(topic);
          const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
          return ends.every(
            ({ partition, high }) =>
              committed?.partitions.find((p) => p.partition === partition)?.offset === high,
          );
        } catch {
          return false; // the admin client may still be catching up with the new leaders
        }
      };
      await waitFor('the final commit', allCommitted);
      await parallel.stop();

      expect(handlerErrors).toEqual([]);

      // No loss.
      const done = new Set(
        runs.filter((run) => run.end !== undefined).map((run) => `${run.key}:${String(run.seq)}`),
      );
      expect(done.size).toBe(TOTAL);

      // Never ahead: event n of a key starts only after some run of event n - 1 finished.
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
        `broker failure: ${String(doneWhileDown)} events finished while the broker was down; ` +
          `${String(runs.length - TOTAL)} re-runs; ${String(otherErrors.length)} commit or other errors ` +
          '(expected while leaders move)',
      );
    },
  );
});
