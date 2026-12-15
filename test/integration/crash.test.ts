import { spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const KEYS = 40;
const EVENTS_PER_KEY = 20;
const TOTAL = KEYS * EVENTS_PER_KEY;
const WORKER = fileURLToPath(new URL('./crash-worker.ts', import.meta.url));

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/** A worker process and the events it finished, per key, in finish order. */
interface Worker {
  readonly child: ChildProcess;
  readonly done: Map<string, number[]>;
  count: number;
}

// A consumer process is killed hard mid-flight (no stop(), no final commit). A second process
// takes over the group and must finish the work without losing or skipping anything.
describe('crash mid-flight against a real cluster', () => {
  const config = kafkaConfig('pkc-crash');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-crash-${randomUUID()}`;
  const groupId = `pkc-crash-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const workers: Worker[] = [];

  const startWorker = (): Worker => {
    const child = spawn(process.execPath, ['--import', 'tsx', WORKER], {
      env: { ...process.env, TOPIC: topic, GROUP_ID: groupId },
      stdio: ['ignore', 'pipe', 'inherit'],
    });
    const worker: Worker = { child, done: new Map(), count: 0 };
    createInterface({ input: child.stdout }).on('line', (line) => {
      const [word, key, seq] = line.split(' ');
      if (word === 'done' && key !== undefined && seq !== undefined) {
        worker.done.set(key, [...(worker.done.get(key) ?? []), Number(seq)]);
        worker.count++;
      }
    });
    workers.push(worker);
    return worker;
  };

  const waitFor = async (condition: () => boolean | Promise<boolean>): Promise<void> => {
    const deadline = Date.now() + 80_000;
    while (!(await condition())) {
      if (Date.now() > deadline) {
        throw new Error('timed out');
      }
      await sleep(100);
    }
  };

  beforeAll(async () => {
    await admin.connect();
    await admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: 4,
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
    for (const { child } of workers) {
      child.kill('SIGKILL');
    }
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('loses nothing and never skips ahead after a hard kill', async () => {
    const first = startWorker();
    await waitFor(() => first.count >= 250);
    first.child.kill('SIGKILL'); // a crash: no stop(), no final commit
    const killedAt = first.count;

    const second = startWorker();
    const allCommitted = async (): Promise<boolean> => {
      const ends = await admin.fetchTopicOffsets(topic);
      const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
      return ends.every(
        ({ partition, high }) =>
          committed?.partitions.find((p) => p.partition === partition)?.offset === high,
      );
    };
    await waitFor(allCommitted);
    second.child.kill('SIGKILL');

    expect(killedAt).toBeLessThan(TOTAL); // it really died mid-flight

    for (let i = 0; i < KEYS; i++) {
      const key = `order-${String(i)}`;
      const before = first.done.get(key) ?? [];
      const after = second.done.get(key) ?? [];

      // Each process ran the key in order: 1, 2, 3 … with no gaps.
      expect(before, key).toEqual(before.map((_, n) => n + 1));
      const start = after[0] ?? EVENTS_PER_KEY + 1;
      expect(after, key).toEqual(after.map((_, n) => start + n));

      // The second process started at or before the first event the crash left unfinished
      // (replays are allowed, skips are not), and finished the key.
      expect(start, key).toBeLessThanOrEqual(before.length + 1);
      expect(Math.max(before.length, after.at(-1) ?? 0), key).toBe(EVENTS_PER_KEY);
    }

    const replayed = [...second.done.entries()].reduce(
      (sum, [key, seqs]) =>
        sum + seqs.filter((s) => s <= (first.done.get(key)?.length ?? 0)).length,
      0,
    );
    console.info(
      `crash: killed after ${String(killedAt)} events; the second process ran ${String(second.count)}, ` +
        `${String(replayed)} of them again (at-least-once)`,
    );
  });
});
