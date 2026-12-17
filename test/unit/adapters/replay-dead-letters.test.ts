import type { ConsumerRunConfig, Kafka, KafkaMessage } from 'kafkajs';
import { describe, expect, it } from 'vitest';
import {
  describeDeadLetter,
  replayDeadLetters,
} from '../../../src/adapters/kafkajs/replay-dead-letters.js';
import { ParallelConsumerError } from '../../../src/errors.js';

const DLQ = 'order-events.dlq';

const deadLetter = (
  offset: string,
  key: string,
  extra: Record<string, string> = {},
): KafkaMessage => ({
  offset,
  key: Buffer.from(key),
  value: Buffer.from(`{"orderId":"${key}"}`),
  timestamp: '0',
  attributes: 0,
  headers: {
    trace: Buffer.from('t-1'),
    'dlq-original-topic': Buffer.from('order-events'),
    'dlq-original-partition': Buffer.from('2'),
    'dlq-original-offset': Buffer.from('41'),
    'dlq-reason': Buffer.from('failed'),
    'dlq-attempts': Buffer.from('5'),
    'dlq-error': Buffer.from('Error: payment API down'),
    ...Object.fromEntries(Object.entries(extra).map(([k, v]) => [k, Buffer.from(v)])),
  },
});

/** A fake KafkaJS: the DLQ holds `partitions` (messages per partition); the group's progress too. */
function fakeKafka(partitions: KafkaMessage[][], committed: Record<number, string> = {}) {
  const sent: { topic: string; key: string; headers: string[] }[] = [];
  const calls = { autoCommit: undefined as boolean | undefined, producerConfig: {} as unknown };
  let disconnected = 0;

  const kafka = {
    admin: () => ({
      connect: () => Promise.resolve(),
      disconnect: () => Promise.resolve(),
      fetchTopicOffsets: () =>
        Promise.resolve(
          partitions.map((messages, partition) => ({
            partition,
            low: '0',
            high: String(messages.length),
            offset: String(messages.length),
          })),
        ),
      fetchOffsets: () =>
        Promise.resolve([
          {
            topic: DLQ,
            partitions: partitions.map((_, partition) => ({
              partition,
              offset: committed[partition] ?? '-1',
            })),
          },
        ]),
    }),
    producer: (config: unknown) => {
      calls.producerConfig = config;
      return {
        connect: () => Promise.resolve(),
        disconnect: () => Promise.resolve(),
        send: ({ topic, messages }: { topic: string; messages: KafkaMessage[] }) => {
          for (const m of messages) {
            sent.push({ topic, key: String(m.key), headers: Object.keys(m.headers ?? {}) });
          }
          return Promise.resolve([]);
        },
      };
    },
    consumer: () => ({
      connect: () => Promise.resolve(),
      subscribe: () => Promise.resolve(),
      disconnect: () => {
        disconnected++;
        return Promise.resolve();
      },
      run: async (config: ConsumerRunConfig) => {
        calls.autoCommit = config.autoCommit;
        for (const [partition, messages] of partitions.entries()) {
          const start = Number(committed[partition] ?? 0);
          for (const message of messages.slice(start)) {
            await config.eachMessage?.({
              topic: DLQ,
              partition,
              message,
              heartbeat: () => Promise.resolve(),
              pause: () => () => undefined,
            });
          }
        }
      },
    }),
  } as unknown as Pick<Kafka, 'consumer' | 'producer' | 'admin'>;

  return { kafka, sent, calls, disconnects: () => disconnected };
}

describe('replayDeadLetters', () => {
  it('sends each dead letter back to its original topic, in order, without dlq-* headers', async () => {
    const { kafka, sent, calls, disconnects } = fakeKafka([
      [deadLetter('0', 'order-1'), deadLetter('1', 'order-1')],
      [deadLetter('0', 'order-2')],
    ]);

    const result = await replayDeadLetters({ kafka, dlqTopic: DLQ });

    expect(result).toEqual({ replayed: 3, filtered: 0, invalid: 0 });
    expect(sent.map((s) => [s.topic, s.key])).toEqual([
      ['order-events', 'order-1'],
      ['order-events', 'order-1'],
      ['order-events', 'order-2'],
    ]);
    expect(sent[0]?.headers).toEqual(['trace']); // the message's own headers only
    expect(calls.producerConfig).toEqual({ idempotent: true, maxInFlightRequests: 1 });
    expect(calls.autoCommit).toBe(true);
    expect(disconnects()).toBe(1);
  });

  it('skips what the filter rejects and messages without an origin', async () => {
    const noOrigin = {
      ...deadLetter('2', 'order-3'),
      headers: { trace: Buffer.from('x') },
    } as KafkaMessage;
    const { kafka, sent } = fakeKafka([
      [
        deadLetter('0', 'order-1'),
        deadLetter('1', 'order-2', { 'dlq-reason': 'parked' }),
        noOrigin,
      ],
    ]);

    const result = await replayDeadLetters({
      kafka,
      dlqTopic: DLQ,
      filter: (d) => d.reason === 'failed',
    });

    expect(result).toEqual({ replayed: 1, filtered: 1, invalid: 1 });
    expect(sent.map((s) => s.key)).toEqual(['order-1']);
  });

  it('sends to toTopic when given, and sends nothing in a dry run', async () => {
    const redirect = fakeKafka([[deadLetter('0', 'order-1')]]);
    await replayDeadLetters({
      kafka: redirect.kafka,
      dlqTopic: DLQ,
      toTopic: 'order-events.retry',
    });
    expect(redirect.sent[0]?.topic).toBe('order-events.retry');

    const dry = fakeKafka([[deadLetter('0', 'order-1')]]);
    const result = await replayDeadLetters({ kafka: dry.kafka, dlqTopic: DLQ, dryRun: true });
    expect(result.replayed).toBe(1);
    expect(dry.sent).toEqual([]);
    expect(dry.calls.autoCommit).toBe(false); // a dry run does not move the group's progress
  });

  it('continues after the last replay and returns at once when nothing is new', async () => {
    const partly = fakeKafka([[deadLetter('0', 'a'), deadLetter('1', 'b')]], { 0: '1' });
    expect(await replayDeadLetters({ kafka: partly.kafka, dlqTopic: DLQ })).toMatchObject({
      replayed: 1,
    });
    expect(partly.sent.map((s) => s.key)).toEqual(['b']);

    const done = fakeKafka([[deadLetter('0', 'a')]], { 0: '1' });
    expect(await replayDeadLetters({ kafka: done.kafka, dlqTopic: DLQ })).toEqual({
      replayed: 0,
      filtered: 0,
      invalid: 0,
    });
  });

  it('needs a DLQ topic', async () => {
    const { kafka } = fakeKafka([]);
    await expect(replayDeadLetters({ kafka, dlqTopic: '' })).rejects.toThrow(ParallelConsumerError);
  });
});

describe('describeDeadLetter', () => {
  it('reads the dlq-* headers', () => {
    expect(describeDeadLetter(deadLetter('0', 'order-1'))).toMatchObject({
      originalTopic: 'order-events',
      originalPartition: 2,
      originalOffset: '41',
      reason: 'failed',
      attempts: 5,
      error: 'Error: payment API down',
    });
  });
});
