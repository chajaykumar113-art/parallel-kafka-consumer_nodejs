import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ParallelConsumer } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const KEYS = 30;
const EVENTS_PER_KEY = 20;
const TOTAL = KEYS * EVENTS_PER_KEY;
const BUFFER = 20; // far smaller than the backlog: forces many pause/resume cycles

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

describe('backpressure against a real cluster', () => {
  const config = kafkaConfig('pkc-backpressure');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-bp-${randomUUID()}`;
  const groupId = `pkc-bp-group-${randomUUID()}`;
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

  it('pauses and resumes many times without losing, duplicating or reordering', async () => {
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });

    let pauses = 0;
    let resumes = 0;
    const realPause = consumer.pause.bind(consumer);
    const realResume = consumer.resume.bind(consumer);
    consumer.pause = (topics) => {
      pauses++;
      realPause(topics);
    };
    consumer.resume = (topics) => {
      resumes++;
      realResume(topics);
    };

    const seen = new Map<string, number[]>();
    let processed = 0;
    let maxInMemory = 0;
    let inMemory = 0;

    const parallel = new ParallelConsumer(consumer, {
      concurrency: 5,
      maxBufferedMessages: BUFFER,
      commitIntervalMs: 500,
    });
    await parallel.run(async ({ message }) => {
      inMemory++;
      maxInMemory = Math.max(maxInMemory, inMemory);
      const { orderId, seq } = JSON.parse(String(message.value)) as {
        orderId: string;
        seq: number;
      };
      await sleep(5);
      seen.set(orderId, [...(seen.get(orderId) ?? []), seq]);
      processed++;
      inMemory--;
    });

    const deadline = Date.now() + 75_000;
    while (processed < TOTAL && Date.now() < deadline) {
      await sleep(100);
    }
    await parallel.stop();

    expect(processed).toBe(TOTAL);
    for (const seqs of seen.values()) {
      expect(seqs).toEqual(Array.from({ length: EVENTS_PER_KEY }, (_, i) => i + 1));
    }
    expect(pauses).toBeGreaterThan(1);
    expect(resumes).toBeGreaterThan(1);
    expect(maxInMemory).toBeLessThanOrEqual(5); // never more running than concurrency
    console.log(`pause/resume cycles: ${String(pauses)} pauses, ${String(resumes)} resumes`);
  });
});
