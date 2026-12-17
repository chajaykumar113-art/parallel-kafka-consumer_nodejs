import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ParallelConsumer } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

const DELAY_MS = 3000;
const EVENTS = 30;

// Failed events wait in a delay topic (not memory), run again when due, and give up into the DLQ.
describe('delay topic retries against a real cluster', () => {
  const config = kafkaConfig('pkc-delay');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-delay-${randomUUID()}`;
  const retryTopic = `${topic}.retry`;
  const dlqTopic = `${topic}.dlq`;
  const groupId = `pkc-delay-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const consumer = kafka.consumer({ groupId, maxWaitTimeInMs: 500 });
  const dlqReader = kafka.consumer({ groupId: `${groupId}-dlq`, maxWaitTimeInMs: 500 });

  beforeAll(async () => {
    await admin.connect();
    const replicationFactor = Math.min(3, (config.brokers as string[]).length);
    await admin.createTopics({
      topics: [
        { topic, numPartitions: 3, replicationFactor },
        { topic: retryTopic, numPartitions: 2, replicationFactor },
        { topic: dlqTopic, numPartitions: 1, replicationFactor },
      ],
      waitForLeaders: true,
    });
    await producer.connect();
    await producer.send({
      topic,
      messages: Array.from({ length: EVENTS }, (_, i) => ({
        key: `job-${String(i)}`,
        value: JSON.stringify({ id: i }),
      })),
    });
  });

  afterAll(async () => {
    await consumer.disconnect();
    await dlqReader.disconnect();
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic, retryTopic, dlqTopic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('retries later through the delay topic and dead-letters what keeps failing', async () => {
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true }); // the retry topic is added for us

    const firstSeen = new Map<number, number>();
    const succeeded = new Map<number, { at: number; topic: string }>();
    const parallel = new ParallelConsumer(consumer, {
      ordering: 'none',
      concurrency: 10,
      commitIntervalMs: 500,
      retry: {
        maxAttempts: 1,
        delayTopic: { topic: retryTopic, delayMs: DELAY_MS, attempts: 2 },
      },
      dlq: { topic: dlqTopic, producer },
    });
    parallel.on('error', () => undefined); // failures are expected here
    await parallel.run(({ topic: from, message }) => {
      const { id } = JSON.parse(String(message.value)) as { id: number };
      if (!firstSeen.has(id)) {
        firstSeen.set(id, Date.now());
      }
      if (id === 7) {
        throw new Error('always fails'); // 1 attempt + 2 delayed rounds, then the DLQ
      }
      if (id % 3 === 0 && from === topic) {
        throw new Error('partner down'); // fails once, succeeds from the delay topic
      }
      succeeded.set(id, { at: Date.now(), topic: from });
    });

    const deadline = Date.now() + 60_000;
    while (
      (succeeded.size < EVENTS - 1 || parallel.metrics().deadLettered.failed < 1) &&
      Date.now() < deadline
    ) {
      await sleep(200);
    }
    await sleep(1500); // let the commits happen
    const metrics = parallel.metrics();
    await parallel.stop();

    // Every event but #7 succeeded; the ones that failed did so from the delay topic, after the delay.
    expect(succeeded.size).toBe(EVENTS - 1);
    for (const [id, { at, topic: from }] of succeeded) {
      if (id % 3 === 0) {
        expect(from, `event ${String(id)}`).toBe(retryTopic);
        expect(at - (firstSeen.get(id) ?? 0), `event ${String(id)}`).toBeGreaterThanOrEqual(
          DELAY_MS - 100,
        );
      } else {
        expect(from).toBe(topic);
      }
    }
    // 10 events failed once (ids divisible by 3) + #7 twice more = 12 trips to the delay topic.
    expect(metrics).toMatchObject({ sentToDelayTopic: 12, deadLettered: { failed: 1 } });
    expect(metrics.delayed).toBe(0);

    // #7 is in the DLQ, pointing at the original topic (not the delay topic), for a replay.
    await dlqReader.connect();
    await dlqReader.subscribe({ topics: [dlqTopic], fromBeginning: true });
    const dead: Record<string, string>[] = [];
    await dlqReader.run({
      eachMessage: ({ message }) => {
        dead.push(
          Object.fromEntries(Object.entries(message.headers ?? {}).map(([k, v]) => [k, String(v)])),
        );
        return Promise.resolve();
      },
    });
    const dlqDeadline = Date.now() + 20_000;
    while (dead.length < 1 && Date.now() < dlqDeadline) {
      await sleep(100);
    }
    expect(dead).toHaveLength(1);
    expect(dead[0]).toMatchObject({ 'dlq-original-topic': topic, 'dlq-reason': 'failed' });
    expect(Object.keys(dead[0] ?? {}).some((name) => name.startsWith('pkc-retry-'))).toBe(false);

    // The main topic is fully committed.
    const ends = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    for (const { partition, high } of ends) {
      expect(committed?.partitions.find((p) => p.partition === partition)?.offset).toBe(high);
    }
  });
});
