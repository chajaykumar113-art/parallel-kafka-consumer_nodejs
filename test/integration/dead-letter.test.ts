import { randomUUID } from 'node:crypto';
import { Kafka, logLevel, type KafkaMessage } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ParallelConsumer, type DeadLetterEvent } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const KEYS = 20;
const EVENTS_PER_KEY = 5;
const TOTAL = KEYS * EVENTS_PER_KEY;
const POISON = { orderId: 'order-3', seq: 2 };

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

describe('dead-letter queue against a real cluster', () => {
  const config = kafkaConfig('pkc-dlq');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-dlq-${randomUUID()}`;
  const dlqTopic = `${topic}.dlq`;
  const groupId = `pkc-dlq-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const dlqProducer = kafka.producer();
  const replication = Math.min(3, (config.brokers as string[]).length);

  beforeAll(async () => {
    await admin.connect();
    await admin.createTopics({
      topics: [
        { topic, numPartitions: 3, replicationFactor: replication },
        { topic: dlqTopic, numPartitions: 1, replicationFactor: replication },
      ],
      waitForLeaders: true,
    });
    await producer.connect();
    await dlqProducer.connect();
    for (let seq = 1; seq <= EVENTS_PER_KEY; seq++) {
      await producer.send({
        topic,
        messages: Array.from({ length: KEYS }, (_, i) => ({
          key: `order-${String(i)}`,
          value: JSON.stringify({ orderId: `order-${String(i)}`, seq }),
          headers: { 'correlation-id': `req-${String(i)}-${String(seq)}` },
        })),
      });
    }
  });

  afterAll(async () => {
    await producer.disconnect();
    await dlqProducer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic, dlqTopic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('moves a poison message and the rest of its key to the DLQ, in order, and finishes the rest', async () => {
    const consumer = kafka.consumer({ groupId, maxWaitTimeInMs: 1000 });
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });

    const processed = new Map<string, number[]>();
    const events: DeadLetterEvent[] = [];
    let succeeded = 0;

    const parallel = new ParallelConsumer(consumer, {
      concurrency: 10,
      commitIntervalMs: 500,
      retry: { initialDelayMs: 10, maxDelayMs: 20, maxAttempts: 3 },
      dlq: { topic: dlqTopic, producer: dlqProducer },
    });
    parallel.on('error', () => undefined);
    parallel.on('dlq', (event) => events.push(event));
    await parallel.run(({ message }) => {
      const { orderId, seq } = JSON.parse(String(message.value)) as {
        orderId: string;
        seq: number;
      };
      if (orderId === POISON.orderId && seq === POISON.seq) {
        throw new Error('cannot parse order');
      }
      processed.set(orderId, [...(processed.get(orderId) ?? []), seq]);
      succeeded++;
    });

    const expectedSucceeded = TOTAL - (EVENTS_PER_KEY - POISON.seq + 1); // seq 2..5 of order-3
    const deadline = Date.now() + 75_000;
    while ((succeeded < expectedSucceeded || events.length < 4) && Date.now() < deadline) {
      await sleep(100);
    }
    await parallel.stop();
    await consumer.disconnect();

    // Every other order ran completely and in order; order-3 stopped before the poison message.
    for (const [orderId, seqs] of processed) {
      expect(seqs).toEqual(orderId === POISON.orderId ? [1] : [1, 2, 3, 4, 5]);
    }
    expect(events.map((e) => `${e.reason}:${String(e.attempts)}`)).toEqual([
      'failed:3',
      'parked:0',
      'parked:0',
      'parked:0',
    ]);

    // Everything is committed: the DLQ holds what was not processed.
    const ends = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    for (const { partition, high } of ends) {
      expect(committed?.partitions.find((p) => p.partition === partition)?.offset).toBe(high);
    }

    // Read the DLQ topic back: original value and headers kept, dlq-* headers added, in order.
    const reader = kafka.consumer({ groupId: `${groupId}-reader`, maxWaitTimeInMs: 1000 });
    await reader.connect();
    await reader.subscribe({ topics: [dlqTopic], fromBeginning: true });
    const dead: KafkaMessage[] = [];
    await reader.run({
      eachMessage: ({ message }) => {
        dead.push(message);
        return Promise.resolve();
      },
    });
    const readDeadline = Date.now() + 30_000;
    while (dead.length < 4 && Date.now() < readDeadline) {
      await sleep(100);
    }
    await reader.disconnect();

    const header = (m: KafkaMessage | undefined, name: string) => m?.headers?.[name]?.toString();
    expect(dead.map((m) => (JSON.parse(String(m.value)) as { seq: number }).seq)).toEqual([
      2, 3, 4, 5,
    ]);
    expect(dead.map((m) => header(m, 'dlq-reason'))).toEqual([
      'failed',
      'parked',
      'parked',
      'parked',
    ]);
    expect(header(dead[0], 'dlq-error')).toBe('Error: cannot parse order');
    expect(header(dead[0], 'dlq-original-topic')).toBe(topic);
    expect(header(dead[0], 'correlation-id')).toBe('req-3-2'); // original headers kept
    expect(dead[0]?.key?.toString()).toBe(POISON.orderId);
    console.log(
      `DLQ: ${dead.map((m) => `seq ${String((JSON.parse(String(m.value)) as { seq: number }).seq)} ${String(header(m, 'dlq-reason'))}`).join(', ')}`,
    );
  });
});
