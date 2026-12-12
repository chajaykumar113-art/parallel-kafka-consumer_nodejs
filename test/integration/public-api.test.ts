import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ParallelConsumer, type HandlerError } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const KEYS = 20;
const EVENTS_PER_KEY = 5;
const TOTAL = KEYS * EVENTS_PER_KEY;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

// Uses the package exactly as the README quick start shows it.
describe('public API against a real cluster', () => {
  const config = kafkaConfig('pkc-public-api');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-api-${randomUUID()}`;
  const groupId = `pkc-api-group-${randomUUID()}`;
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

  it('runs the quick start: parallel, in order per key, then stops cleanly', async () => {
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });

    const seen = new Map<string, number[]>();
    const errors: HandlerError[] = [];
    let processed = 0;

    const parallel = new ParallelConsumer(consumer, { concurrency: 20, commitIntervalMs: 500 });
    parallel.on('error', (error) => errors.push(error as HandlerError));
    await parallel.run(async ({ message }) => {
      const { orderId, seq } = JSON.parse(String(message.value)) as {
        orderId: string;
        seq: number;
      };
      await sleep(Math.random() * 20);
      seen.set(orderId, [...(seen.get(orderId) ?? []), seq]);
      processed++;
    });

    const deadline = Date.now() + 60_000;
    while (processed < TOTAL && Date.now() < deadline) {
      await sleep(100);
    }
    await parallel.stop();

    expect(processed).toBe(TOTAL);
    expect(errors).toEqual([]);
    for (const seqs of seen.values()) {
      expect(seqs).toEqual([1, 2, 3, 4, 5]);
    }

    const ends = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    for (const { partition, high } of ends) {
      expect(committed?.partitions.find((p) => p.partition === partition)?.offset).toBe(high);
    }
  });
});
