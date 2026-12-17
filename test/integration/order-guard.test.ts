import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ParallelConsumer, type GapEvent } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

/** What the producer sends per key: the `version` header of each event, in send order. */
const SENT: Record<string, number[]> = {
  'order-in-order': [1, 2, 3, 4, 5],
  'order-late': [1, 3, 4, 2, 5], // event 2 reaches Kafka after 3 and 4
  'order-duplicate': [1, 2, 2, 3, 3, 4], // retried sends
  'order-missing': [1, 3, 4], // event 2 is never sent
};

// The order guard against a real cluster: per-key sequence order, never skipping a number.
describe('order guard against a real cluster', () => {
  const config = kafkaConfig('pkc-order-guard');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-guard-${randomUUID()}`;
  const dlqTopic = `${topic}.dlq`;
  const groupId = `pkc-guard-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const consumer = kafka.consumer({ groupId, maxWaitTimeInMs: 1000 });
  const dlqReader = kafka.consumer({ groupId: `${groupId}-dlq`, maxWaitTimeInMs: 500 });

  beforeAll(async () => {
    await admin.connect();
    const replicationFactor = Math.min(3, (config.brokers as string[]).length);
    await admin.createTopics({
      topics: [
        { topic, numPartitions: 3, replicationFactor },
        { topic: dlqTopic, numPartitions: 1, replicationFactor },
      ],
      waitForLeaders: true,
    });
    await producer.connect();
    // Send round by round, so events of different keys interleave like real traffic.
    const longest = Math.max(...Object.values(SENT).map((versions) => versions.length));
    for (let i = 0; i < longest; i++) {
      const messages = Object.entries(SENT).flatMap(([key, versions]) => {
        const version = versions[i];
        return version === undefined
          ? []
          : [
              {
                key,
                value: JSON.stringify({ key, version }),
                headers: { version: String(version) },
              },
            ];
      });
      await producer.send({ topic, messages });
    }
  });

  afterAll(async () => {
    await consumer.disconnect();
    await dlqReader.disconnect();
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic, dlqTopic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('reorders late events, skips duplicates and dead-letters a gap that never closes', async () => {
    await consumer.connect();
    await consumer.subscribe({ topics: [topic], fromBeginning: true });

    const seen = new Map<string, number[]>();
    const gaps: GapEvent[] = [];
    const parallel = new ParallelConsumer(consumer, {
      concurrency: 10,
      commitIntervalMs: 500,
      orderGuard: {
        sequence: ({ message }) => Number(String(message.headers?.version)),
        gapTimeoutMs: 3000,
      },
      dlq: { topic: dlqTopic, producer },
    });
    parallel.on('error', (error) => {
      throw error;
    });
    parallel.on('gap', (event) => gaps.push(event));
    await parallel.run(async ({ message }) => {
      const { key, version } = JSON.parse(String(message.value)) as {
        key: string;
        version: number;
      };
      await sleep(Math.random() * 20);
      seen.set(key, [...(seen.get(key) ?? []), version]);
    });

    const deadline = Date.now() + 60_000;
    while (gaps.length === 0 || parallel.metrics().held > 0) {
      if (Date.now() > deadline) {
        throw new Error('timed out waiting for the gap');
      }
      await sleep(100);
    }
    await sleep(1500); // let the final commit happen
    await parallel.stop();

    // Every key ran in sequence order and never skipped a number.
    expect(seen.get('order-in-order')).toEqual([1, 2, 3, 4, 5]);
    expect(seen.get('order-late')).toEqual([1, 2, 3, 4, 5]);
    expect(seen.get('order-duplicate')).toEqual([1, 2, 3, 4]);
    expect(seen.get('order-missing')).toEqual([1]); // 3 and 4 wait for 2, which never comes

    expect(gaps).toEqual([
      {
        topic,
        partition: gaps[0]?.partition,
        key: 'order-missing',
        expected: '2',
        got: '3',
        held: 2,
      },
    ]);
    expect(parallel.metrics()).toMatchObject({ duplicatesSkipped: 2, gapsTimedOut: 1 });

    // The held events are in the DLQ, in order, with reason "gap".
    await dlqReader.connect();
    await dlqReader.subscribe({ topics: [dlqTopic], fromBeginning: true });
    const dead: { version: string; reason: string }[] = [];
    await dlqReader.run({
      eachMessage: ({ message }) => {
        dead.push({
          version: String(message.headers?.version),
          reason: String(message.headers?.['dlq-reason']),
        });
        return Promise.resolve();
      },
    });
    const dlqDeadline = Date.now() + 30_000;
    while (dead.length < 2 && Date.now() < dlqDeadline) {
      await sleep(100);
    }
    expect(dead).toEqual([
      { version: '3', reason: 'gap' },
      { version: '4', reason: 'gap' },
    ]);

    // Everything is committed: held and dead-lettered events count as handled.
    const ends = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    for (const { partition, high } of ends) {
      expect(committed?.partitions.find((p) => p.partition === partition)?.offset).toBe(high);
    }
  });
});
