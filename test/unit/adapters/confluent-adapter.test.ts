import type { KafkaMessage } from 'kafkajs';
import { describe, expect, it } from 'vitest';
import {
  ConfluentAdapter,
  confluentConsumer,
  isConfluentConsumer,
  type ConfluentConsumer,
} from '../../../src/adapters/confluent/confluent-adapter.js';
import type { ConsumedMessage, TopicPartition } from '../../../src/core/client-adapter.js';
import { ParallelConsumerError } from '../../../src/errors.js';
import { ParallelConsumer } from '../../../src/index.js';

const ASSIGN = -175;
const REVOKE = -174;
type Config = Record<string, unknown> & {
  kafkaJS?: Record<string, unknown>;
  rebalance_cb: (e: { code: number }, a: TopicPartition[], ...rest: unknown[]) => void;
};

/** A fake @confluentinc/kafka-javascript client: records the config and drives the callbacks. */
function fakeConfluent() {
  let config: Config | undefined;
  let eachBatch: Parameters<ConfluentConsumer['run']>[0]['eachBatch'] | undefined;
  const calls = { commits: [] as unknown[], paused: [] as unknown[], resumed: [] as unknown[] };
  const consumer: ConfluentConsumer = {
    run: (runConfig) => {
      eachBatch = runConfig.eachBatch;
      return Promise.resolve();
    },
    commitOffsets: (offsets) => {
      calls.commits.push(offsets);
      return Promise.resolve();
    },
    pause: (topics) => calls.paused.push(topics),
    resume: (topics) => calls.resumed.push(topics),
    subscribe: () => Promise.resolve(),
  };
  const kafka = {
    consumer: (c: never) => {
      config = c;
      return consumer;
    },
  };
  const rebalance = (code: number, ...partitions: [string, number][]) => {
    config?.rebalance_cb(
      { code },
      partitions.map(([topic, partition]) => ({ topic, partition })),
    );
  };
  const message = (offset: string, key: string): KafkaMessage => ({
    offset,
    key: Buffer.from(key),
    value: Buffer.from('{}'),
    timestamp: '0',
    attributes: 0,
    headers: {},
  });
  const deliver = async (topic: string, partition: number, messages: KafkaMessage[]) => {
    await eachBatch?.({
      batch: { topic, partition, highWatermark: '100', messages },
      isRunning: () => true,
      isStale: () => false,
    });
  };
  return { kafka, consumer, calls, rebalance, deliver, message, config: () => config };
}

describe('confluentConsumer', () => {
  it('turns auto-commit off, adds the rebalance callback and keeps yours', () => {
    const fake = fakeConfluent();
    const yours: unknown[] = [];
    const consumer = confluentConsumer(fake.kafka, {
      kafkaJS: { groupId: 'order-service', autoCommit: true },
      'client.id': 'svc',
      rebalance_cb: (error) => yours.push(error.code),
    });

    expect(consumer).toBe(fake.consumer);
    expect(isConfluentConsumer(consumer)).toBe(true);
    expect(fake.config()).toMatchObject({
      kafkaJS: { groupId: 'order-service', autoCommit: false },
      'client.id': 'svc',
    });
    fake.rebalance(ASSIGN, ['orders', 0]);
    expect(yours).toEqual([ASSIGN]);
  });
});

describe('ConfluentAdapter', () => {
  async function started() {
    const fake = fakeConfluent();
    confluentConsumer(fake.kafka, { kafkaJS: { groupId: 'g' } });
    const adapter = new ConfluentAdapter(fake.consumer);
    const assignments: TopicPartition[][] = [];
    const received: ConsumedMessage[][] = [];
    await adapter.start({
      onAssignment: (partitions) => assignments.push([...partitions]),
      onMessages: (messages) => received.push([...messages]),
    });
    return { ...fake, adapter, assignments, received };
  }

  it('refuses a consumer that confluentConsumer() did not create', () => {
    expect(() => new ConfluentAdapter(fakeConfluent().consumer)).toThrow(ParallelConsumerError);
  });

  it('reports the full assignment through eager and cooperative rebalances', async () => {
    const { rebalance, assignments } = await started();
    rebalance(ASSIGN, ['orders', 0], ['orders', 1]); // eager: everything
    rebalance(REVOKE, ['orders', 1]); // cooperative: only what moves
    rebalance(ASSIGN, ['orders', 2]);
    rebalance(REVOKE, ['orders', 0], ['orders', 2]);

    expect(assignments.map((a) => a.map((p) => p.partition))).toEqual([[0, 1], [0], [0, 2], []]);
  });

  it('hands batches over like the KafkaJS adapter, with the high watermark', async () => {
    const { deliver, message, received } = await started();
    await deliver('orders', 1, [message('41', 'a')]);

    expect(received[0]?.[0]).toMatchObject({
      topic: 'orders',
      partition: 1,
      offset: 41n,
      highWatermark: 100n,
    });
  });

  it('commits explicit offsets as strings and pauses by topic', async () => {
    const { adapter, calls } = await started();
    await adapter.commit([{ topic: 'orders', partition: 1, offset: 42n }]);
    adapter.pause([{ topic: 'orders', partition: 1 }]);

    expect(calls.commits).toEqual([[{ topic: 'orders', partition: 1, offset: '42' }]]);
    expect(calls.paused).toEqual([[{ topic: 'orders', partitions: [1] }]]);
  });

  it('stops by pausing everything and ignoring further batches (the client has no stop)', async () => {
    const { adapter, rebalance, deliver, message, received, calls, assignments } = await started();
    rebalance(ASSIGN, ['orders', 0]);
    await adapter.stop();
    await deliver('orders', 0, [message('1', 'a')]);
    rebalance(REVOKE, ['orders', 0]);
    adapter.resume([{ topic: 'orders', partition: 0 }]);

    expect(calls.paused).toEqual([[{ topic: 'orders', partitions: [0] }]]);
    expect(received).toEqual([]);
    expect(assignments).toHaveLength(1); // no longer listening
    expect(calls.resumed).toEqual([]);
  });
});

describe('ParallelConsumer with a Confluent consumer', () => {
  it('explains a Confluent consumer that was not made with confluentConsumer()', () => {
    const raw = {
      ...fakeConfluent().consumer,
      get events(): never {
        throw new Error('Not implemented');
      },
    };
    expect(() => new ParallelConsumer(raw)).toThrow(/created with confluentConsumer\(\)/);
  });
});
