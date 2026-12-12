import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ParallelConsumer, type HandlerError } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const KEYS = 20;
const EVENTS_PER_KEY = 10;
const TOTAL = KEYS * EVENTS_PER_KEY;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

describe('retries against a real cluster', () => {
  const config = kafkaConfig('pkc-retries');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-retry-${randomUUID()}`;
  const groupId = `pkc-retry-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const consumer = kafka.consumer({ groupId });

  beforeAll(async () => {
    await admin.connect();
    await admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: 3,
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
    await consumer.disconnect();
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('retries flaky messages until they succeed, keeping order and losing nothing', async () => {
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });

    const succeeded = new Map<string, number[]>();
    const failuresLeft = new Map<string, number>();
    const errors: HandlerError[] = [];
    let successes = 0;

    const parallel = new ParallelConsumer(consumer, {
      concurrency: 10,
      commitIntervalMs: 500,
      retry: { initialDelayMs: 10, maxDelayMs: 50 },
    });
    parallel.on('error', (error) => errors.push(error as HandlerError));
    await parallel.run(async ({ message }) => {
      const { orderId, seq } = JSON.parse(String(message.value)) as {
        orderId: string;
        seq: number;
      };
      const id = `${orderId}#${String(seq)}`;
      if (!failuresLeft.has(id)) {
        // about a third of the messages fail once or twice first, like a flaky database
        failuresLeft.set(id, Math.random() < 0.33 ? 1 + Math.floor(Math.random() * 2) : 0);
      }
      const left = failuresLeft.get(id) ?? 0;
      if (left > 0) {
        failuresLeft.set(id, left - 1);
        throw new Error('database timeout');
      }
      await sleep(Math.random() * 10);
      succeeded.set(orderId, [...(succeeded.get(orderId) ?? []), seq]);
      successes++;
    });

    const deadline = Date.now() + 75_000;
    while (successes < TOTAL && Date.now() < deadline) {
      await sleep(100);
    }
    await parallel.stop();

    expect(successes).toBe(TOTAL); // every message succeeded exactly once
    for (const seqs of succeeded.values()) {
      expect(seqs).toEqual(Array.from({ length: EVENTS_PER_KEY }, (_, i) => i + 1));
    }
    expect(errors.length).toBeGreaterThan(0);
    expect(errors.every((e) => e.willRetry)).toBe(true);

    const ends = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    for (const { partition, high } of ends) {
      expect(committed?.partitions.find((p) => p.partition === partition)?.offset).toBe(high);
    }
    console.log(`retried failures: ${String(errors.length)}`);
  });
});
