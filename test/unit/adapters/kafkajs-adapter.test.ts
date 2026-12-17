import type { ConsumerRunConfig, EachBatchPayload, KafkaMessage } from 'kafkajs';
import { describe, expect, it } from 'vitest';
import {
  KafkaJsAdapter,
  type KafkaJsConsumer,
  type KafkaJsMessage,
} from '../../../src/adapters/kafkajs/kafkajs-adapter.js';
import type { ConsumedMessage, TopicPartition } from '../../../src/core/client-adapter.js';

const EVENTS = {
  GROUP_JOIN: 'consumer.group_join',
  REBALANCING: 'consumer.rebalancing',
} as const;

type Listener = (event: { payload: { memberAssignment: Record<string, number[]> } }) => void;

/** A stand-in for a KafkaJS consumer that records what the adapter does with it. */
function fakeConsumer() {
  const listeners = new Map<string, Listener>();
  const calls = {
    runConfig: undefined as ConsumerRunConfig | undefined,
    commits: [] as unknown[],
    paused: [] as unknown[],
    resumed: [] as unknown[],
    stopped: false,
  };

  const consumer = {
    events: EVENTS,
    on: (event: string, listener: Listener) => {
      listeners.set(event, listener);
      return () => listeners.delete(event);
    },
    run: (config: ConsumerRunConfig) => {
      calls.runConfig = config;
      return Promise.resolve();
    },
    commitOffsets: (offsets: unknown) => {
      calls.commits.push(offsets);
      return Promise.resolve();
    },
    pause: (topics: unknown) => {
      calls.paused.push(topics);
    },
    resume: (topics: unknown) => {
      calls.resumed.push(topics);
    },
    stop: () => {
      calls.stopped = true;
      return Promise.resolve();
    },
  } as unknown as KafkaJsConsumer;

  const emit = (event: string, memberAssignment: Record<string, number[]> = {}): void => {
    listeners.get(event)?.({ payload: { memberAssignment } });
  };

  const message = (offset: string, key: string | null): KafkaMessage => ({
    offset,
    key: key === null ? null : Buffer.from(key),
    value: Buffer.from('{}'),
    timestamp: '0',
    attributes: 0,
    headers: {},
  });

  /** Call the eachBatch handler the adapter gave to consumer.run, like KafkaJS does. */
  const deliver = async (
    partition: number,
    messages: KafkaMessage[],
    state: { running?: boolean; stale?: boolean } = {},
  ): Promise<void> => {
    const payload = {
      batch: { topic: 'order-events', partition, messages },
      isRunning: () => state.running ?? true,
      isStale: () => state.stale ?? false,
    } as unknown as EachBatchPayload;
    await calls.runConfig?.eachBatch?.(payload);
  };

  return { consumer, calls, emit, message, deliver, listeners };
}

async function started() {
  const fake = fakeConsumer();
  const received: ConsumedMessage[][] = [];
  const assignments: TopicPartition[][] = [];
  const adapter = new KafkaJsAdapter(fake.consumer);
  await adapter.start({
    onMessages: (messages) => {
      received.push([...messages]);
    },
    onAssignment: (partitions) => {
      assignments.push([...partitions]);
    },
  });
  return { ...fake, adapter, received, assignments };
}

describe('KafkaJsAdapter', () => {
  it('runs KafkaJS with auto-commit off and auto-resolve on (ADR 0006)', async () => {
    const { calls } = await started();

    expect(calls.runConfig).toMatchObject({ autoCommit: false, eachBatchAutoResolve: true });
    expect(calls.runConfig?.eachBatch).toBeTypeOf('function');
    expect(calls.runConfig?.eachMessage).toBeUndefined();
  });

  it('hands a batch over as core messages with bigint offsets', async () => {
    const { deliver, message, received } = await started();
    const first = message('41', '123');
    await deliver(2, [first, message('9007199254740993', null)]);

    expect(received).toHaveLength(1);
    expect(received[0]?.[0]).toMatchObject({ topic: 'order-events', partition: 2, offset: 41n });
    expect(received[0]?.[0]?.key).toEqual(Buffer.from('123'));
    expect(received[0]?.[1]?.offset).toBe(9_007_199_254_740_993n); // beyond Number range
    expect(received[0]?.[1]?.key).toBeNull();
  });

  it('measures each message: key, value and headers', async () => {
    const { deliver, message, received } = await started();
    const withHeaders = {
      ...message('1', 'abc'), // key 3 bytes, value '{}' 2 bytes
      headers: { trace: Buffer.from('12345'), tags: [Buffer.from('ab'), 'cd'], empty: undefined },
    } as KafkaMessage;
    await deliver(0, [withHeaders, { ...message('2', null), value: null }]);

    // 3 + 2 + ('trace' 5 + 5) + ('tags' 4 + 2 + 2) + ('empty' 5) = 28
    expect(received[0]?.[0]?.size).toBe(28);
    expect(received[0]?.[1]?.size).toBe(0);
  });

  it('gives the handler the same shape as KafkaJS eachMessage', async () => {
    const { deliver, message, received } = await started();
    const kafkaMessage = message('5', '123');
    await deliver(2, [kafkaMessage]);

    const original = received[0]?.[0]?.original as KafkaJsMessage;
    expect(original).toEqual({ topic: 'order-events', partition: 2, message: kafkaMessage });
  });

  it('returns from eachBatch at once, without waiting for any processing', async () => {
    const { deliver, message } = await started();

    await expect(deliver(0, [message('1', 'a')])).resolves.toBeUndefined();
  });

  it('skips a batch when the consumer is stopping or the batch is stale', async () => {
    const { deliver, message, received } = await started();
    await deliver(0, [message('1', 'a')], { running: false });
    await deliver(0, [message('1', 'a')], { stale: true });

    expect(received).toEqual([]);
  });

  it('reports the assignment after a group join', async () => {
    const { emit, assignments } = await started();
    emit(EVENTS.GROUP_JOIN, { 'order-events': [0, 2], payments: [1] });

    expect(assignments).toEqual([
      [
        { topic: 'order-events', partition: 0 },
        { topic: 'order-events', partition: 2 },
        { topic: 'payments', partition: 1 },
      ],
    ]);
  });

  it('reports owning nothing when a rebalance starts (eager protocol)', async () => {
    const { emit, assignments } = await started();
    emit(EVENTS.REBALANCING);

    expect(assignments).toEqual([[]]);
  });

  it('commits exactly the offsets it is given, as strings', async () => {
    const { adapter, calls } = await started();
    await adapter.commit([
      { topic: 'order-events', partition: 2, offset: 1003n },
      { topic: 'payments', partition: 0, offset: 7n },
    ]);
    await adapter.commit([]);

    expect(calls.commits).toEqual([
      [
        { topic: 'order-events', partition: 2, offset: '1003' },
        { topic: 'payments', partition: 0, offset: '7' },
      ],
    ]);
  });

  it('pauses and resumes partitions grouped by topic', async () => {
    const { adapter, calls } = await started();
    const partitions = [
      { topic: 'order-events', partition: 0 },
      { topic: 'order-events', partition: 2 },
      { topic: 'payments', partition: 1 },
    ];
    adapter.pause(partitions);
    adapter.resume(partitions);
    adapter.pause([]);

    const grouped = [
      { topic: 'order-events', partitions: [0, 2] },
      { topic: 'payments', partitions: [1] },
    ];
    expect(calls.paused).toEqual([grouped]);
    expect(calls.resumed).toEqual([grouped]);
  });

  it('stops the consumer and removes its listeners', async () => {
    const { adapter, calls, listeners } = await started();
    await adapter.stop();

    expect(calls.stopped).toBe(true);
    expect(listeners.size).toBe(0);
  });
});
