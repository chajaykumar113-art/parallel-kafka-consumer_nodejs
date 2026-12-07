import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { KafkaJsAdapter, type KafkaJsMessage } from '../../src/adapters/kafkajs/kafkajs-adapter.js';
import { Engine } from '../../src/core/engine.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const KEYS = 30;
const EVENTS_PER_KEY = 10;
const TOTAL = KEYS * EVENTS_PER_KEY;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

async function waitFor(check: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) {
      throw new Error(`Timed out after ${String(timeoutMs)} ms`);
    }
    await sleep(100);
  }
}

describe('KafkaJS + Engine against a real cluster', () => {
  const config = kafkaConfig('pkc-integration');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-it-${randomUUID()}`;
  const groupId = `pkc-it-group-${randomUUID()}`;
  // Creating clients does not connect, so cleanup is safe even if setup fails.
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

    // 30 orders, each with events seq 1..10, interleaved like real traffic.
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
      // The topic does not exist if setup failed before creating it; the real error is reported above.
      await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('processes every message once, in order per key, and commits the end of each partition', async () => {
    const seen = new Map<string, number[]>();
    const handlerErrors: unknown[] = [];
    const commitErrors: unknown[] = [];
    let processed = 0;

    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });

    const engine = new Engine({
      adapter: new KafkaJsAdapter(consumer),
      concurrency: 20,
      commitIntervalMs: 500,
      handler: async (consumed) => {
        const { message } = consumed.original as KafkaJsMessage;
        const { orderId, seq } = JSON.parse(String(message.value)) as {
          orderId: string;
          seq: number;
        };
        await sleep(Math.random() * 20); // simulated I/O, finishes out of order
        const list = seen.get(orderId) ?? [];
        list.push(seq);
        seen.set(orderId, list);
        processed++;
      },
      onHandlerError: (error) => handlerErrors.push(error),
      onCommitError: (error) => commitErrors.push(error),
    });

    await engine.start();
    await waitFor(() => processed >= TOTAL, 60_000);
    await engine.stop();

    // Every message exactly once, and each order's events in sequence.
    expect(processed).toBe(TOTAL);
    expect(seen.size).toBe(KEYS);
    for (const [, seqs] of seen) {
      expect(seqs).toEqual(Array.from({ length: EVENTS_PER_KEY }, (_, i) => i + 1));
    }
    expect(handlerErrors).toEqual([]);

    // The committed offset of each partition is its end: nothing would be read again.
    const ends = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    for (const { partition, high } of ends) {
      const offset = committed?.partitions.find((p) => p.partition === partition)?.offset;
      expect(offset).toBe(high);
    }
  });
});
