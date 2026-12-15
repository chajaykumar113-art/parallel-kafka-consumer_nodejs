import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { replayDeadLetters } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

// Dead letters go back to their original topic, in order per key, once.
describe('DLQ replay against a real cluster', () => {
  const config = kafkaConfig('pkc-replay');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-replay-${randomUUID()}`;
  const dlqTopic = `${topic}.dlq`;
  const admin = kafka.admin();
  const producer = kafka.producer();
  const reader = kafka.consumer({
    groupId: `pkc-replay-reader-${randomUUID()}`,
    maxWaitTimeInMs: 500,
  });

  beforeAll(async () => {
    await admin.connect();
    const replicationFactor = Math.min(3, (config.brokers as string[]).length);
    await admin.createTopics({
      topics: [
        { topic, numPartitions: 3, replicationFactor },
        { topic: dlqTopic, numPartitions: 2, replicationFactor },
      ],
      waitForLeaders: true,
    });
    await producer.connect();
    // Dead letters as the library writes them: original key, value, headers plus dlq-* headers.
    for (const [key, seq] of [
      ['order-1', 1],
      ['order-2', 1],
      ['order-1', 2],
      ['order-1', 3],
      ['order-2', 2],
    ] as const) {
      await producer.send({
        topic: dlqTopic,
        messages: [
          {
            key,
            value: JSON.stringify({ key, seq }),
            headers: {
              trace: `t-${String(seq)}`,
              'dlq-original-topic': topic,
              'dlq-original-partition': '0',
              'dlq-original-offset': String(seq),
              'dlq-reason': seq === 1 ? 'failed' : 'parked',
              'dlq-attempts': '5',
            },
          },
        ],
      });
    }
  });

  afterAll(async () => {
    await reader.disconnect();
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic, dlqTopic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('replays in order per key, without dlq-* headers, and only once', async () => {
    const dry = await replayDeadLetters({ kafka, dlqTopic, dryRun: true });
    expect(dry).toEqual({ replayed: 5, filtered: 0, invalid: 0 });

    const first = await replayDeadLetters({ kafka, dlqTopic });
    expect(first).toEqual({ replayed: 5, filtered: 0, invalid: 0 });
    const second = await replayDeadLetters({ kafka, dlqTopic }); // the group remembers its progress
    expect(second).toEqual({ replayed: 0, filtered: 0, invalid: 0 });

    const got = new Map<string, number[]>();
    const headerNames = new Set<string>();
    let count = 0;
    await reader.connect();
    await reader.subscribe({ topics: [topic], fromBeginning: true });
    await reader.run({
      eachMessage: ({ message }) => {
        const { key, seq } = JSON.parse(String(message.value)) as { key: string; seq: number };
        got.set(key, [...(got.get(key) ?? []), seq]);
        for (const name of Object.keys(message.headers ?? {})) {
          headerNames.add(name);
        }
        count++;
        return Promise.resolve();
      },
    });
    const deadline = Date.now() + 30_000;
    while (count < 5 && Date.now() < deadline) {
      await sleep(100);
    }
    await sleep(1000); // nothing more should arrive

    expect(count).toBe(5);
    expect(got.get('order-1')).toEqual([1, 2, 3]);
    expect(got.get('order-2')).toEqual([1, 2]);
    expect([...headerNames]).toEqual(['trace']);
  });
});
