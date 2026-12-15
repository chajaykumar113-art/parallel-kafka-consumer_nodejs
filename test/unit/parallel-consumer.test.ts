import type { ConsumerRunConfig, EachBatchPayload, KafkaMessage } from 'kafkajs';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { KafkaJsConsumer } from '../../src/adapters/kafkajs/kafkajs-adapter.js';
import type { KafkaJsProducer } from '../../src/adapters/kafkajs/kafkajs-dead-letter.js';
import {
  CommitError,
  DeadLetterError,
  HandlerError,
  HandlerTimeoutError,
  OrderGuardError,
  type GapEvent,
  type DeadLetterEvent,
  ParallelConsumer,
  ParallelConsumerError,
  ShutdownTimeoutError,
  type MessagePayload,
} from '../../src/index.js';

const TOPIC = 'order-events';
const EVENTS = { GROUP_JOIN: 'consumer.group_join', REBALANCING: 'consumer.rebalancing' } as const;

type Listener = (event: { payload: { memberAssignment: Record<string, number[]> } }) => void;

/** A KafkaJS consumer stand-in: the test delivers batches and sees commits. */
function fakeConsumer() {
  const listeners = new Map<string, Listener>();
  let runConfig: ConsumerRunConfig | undefined;
  const commits: unknown[] = [];
  let failCommit = false;
  let stopped = false;

  const consumer = {
    events: EVENTS,
    on: (event: string, listener: Listener) => {
      listeners.set(event, listener);
      return () => listeners.delete(event);
    },
    run: (config: ConsumerRunConfig) => {
      runConfig = config;
      return Promise.resolve();
    },
    commitOffsets: (offsets: unknown) => {
      if (failCommit) {
        return Promise.reject(new Error('coordinator not available'));
      }
      commits.push(offsets);
      return Promise.resolve();
    },
    pause: () => undefined,
    resume: () => undefined,
    stop: () => {
      stopped = true;
      return Promise.resolve();
    },
  } as unknown as KafkaJsConsumer;

  const assign = (...partitions: number[]): void => {
    listeners.get(EVENTS.GROUP_JOIN)?.({ payload: { memberAssignment: { [TOPIC]: partitions } } });
  };

  const message = (offset: string, key: string): KafkaMessage => ({
    offset,
    key: Buffer.from(key),
    value: Buffer.from(`{"orderId":"${key}"}`),
    timestamp: '0',
    attributes: 0,
    headers: {},
  });

  const deliver = async (partition: number, messages: KafkaMessage[]): Promise<void> => {
    const payload = {
      batch: { topic: TOPIC, partition, messages },
      isRunning: () => true,
      isStale: () => false,
    } as unknown as EachBatchPayload;
    await runConfig?.eachBatch?.(payload);
  };

  return {
    consumer,
    assign,
    message,
    deliver,
    commits,
    setFailCommit: (value: boolean) => {
      failCommit = value;
    },
    isStopped: () => stopped,
  };
}

const flush = (): Promise<void> =>
  new Promise((resolve) => {
    setImmediate(resolve);
  });

describe('ParallelConsumer', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('gives the handler the same payload as KafkaJS eachMessage', async () => {
    const fake = fakeConsumer();
    const seen: MessagePayload[] = [];
    const parallel = new ParallelConsumer(fake.consumer);
    await parallel.run((payload) => {
      seen.push(payload);
    });

    fake.assign(0);
    const message = fake.message('5', '123');
    await fake.deliver(0, [message]);
    await flush();

    expect(seen).toEqual([{ topic: TOPIC, partition: 0, message }]);
    await parallel.stop();
  });

  it('commits finished work and stops the consumer on stop()', async () => {
    const fake = fakeConsumer();
    const parallel = new ParallelConsumer(fake.consumer);
    await parallel.run(() => undefined);
    fake.assign(0);
    await fake.deliver(0, [fake.message('0', 'a'), fake.message('1', 'b')]);
    await flush();

    await parallel.stop();

    expect(fake.commits).toEqual([[{ topic: TOPIC, partition: 0, offset: '2' }]]);
    expect(fake.isStopped()).toBe(true);
  });

  it('uses safe defaults when no options are given', () => {
    expect(() => new ParallelConsumer(fakeConsumer().consumer)).not.toThrow();
  });

  it.each([0, -3, 2.5, Number.NaN])('explains what is wrong with concurrency %s', (concurrency) => {
    expect(() => new ParallelConsumer(fakeConsumer().consumer, { concurrency })).toThrow(
      /options\.concurrency must be a whole number of at least 1/,
    );
  });

  it('explains what is wrong with commitIntervalMs', () => {
    expect(() => new ParallelConsumer(fakeConsumer().consumer, { commitIntervalMs: -1 })).toThrow(
      /options\.commitIntervalMs must be a positive number/,
    );
  });

  it('explains a buffer smaller than the concurrency', () => {
    expect(
      () =>
        new ParallelConsumer(fakeConsumer().consumer, { concurrency: 50, maxBufferedMessages: 20 }),
    ).toThrow(/options\.maxBufferedMessages must be a whole number of at least concurrency \(50\)/);
  });

  it('accepts a buffer equal to the concurrency', () => {
    expect(
      () =>
        new ParallelConsumer(fakeConsumer().consumer, { concurrency: 5, maxBufferedMessages: 5 }),
    ).not.toThrow();
  });

  it('explains an invalid shutdown time limit', () => {
    expect(() => new ParallelConsumer(fakeConsumer().consumer, { shutdownTimeoutMs: -5 })).toThrow(
      /options\.shutdownTimeoutMs must be zero or a positive number/,
    );
  });

  it('reports a ShutdownTimeoutError when a handler hangs during stop()', async () => {
    const fake = fakeConsumer();
    const errors: unknown[] = [];
    const parallel = new ParallelConsumer(fake.consumer, { shutdownTimeoutMs: 20 });
    parallel.on('error', (error) => errors.push(error));
    await parallel.run(() => new Promise<void>(() => undefined)); // never finishes

    fake.assign(0);
    await fake.deliver(0, [fake.message('0', 'a')]);
    await flush();
    await parallel.stop();

    expect(errors).toEqual([expect.any(ShutdownTimeoutError)]);
    expect((errors[0] as ShutdownTimeoutError).unfinished).toBe(1);
    expect(fake.isStopped()).toBe(true);
  });

  describe('dead-letter queue', () => {
    const producer = (failFirst = 0) => {
      const sent: unknown[] = [];
      let failures = failFirst;
      return {
        sent,
        producer: {
          send: (record: unknown) => {
            if (failures > 0) {
              failures--;
              return Promise.reject(new Error('topic does not exist'));
            }
            sent.push(record);
            return Promise.resolve([]);
          },
        } as unknown as KafkaJsProducer,
      };
    };

    it('explains maxAttempts without a DLQ', () => {
      expect(
        () => new ParallelConsumer(fakeConsumer().consumer, { retry: { maxAttempts: 3 } }),
      ).toThrow(/options\.retry\.maxAttempts needs options\.dlq/);
    });

    it('explains a wrong DLQ topic, producer or attempts', () => {
      const { producer: ok } = producer();
      const make = (options: object) => () =>
        new ParallelConsumer(fakeConsumer().consumer, options);

      expect(make({ dlq: { topic: '', producer: ok } })).toThrow(/options\.dlq\.topic/);
      expect(make({ dlq: { topic: 'x.dlq', producer: {} } })).toThrow(/options\.dlq\.producer/);
      expect(make({ dlq: { topic: 'x.dlq', producer: ok }, retry: { maxAttempts: 0 } })).toThrow(
        /options\.retry\.maxAttempts must be a whole number/,
      );
    });

    it('explains an unknown onKeyFailure', () => {
      expect(
        () =>
          new ParallelConsumer(fakeConsumer().consumer, {
            onKeyFailure: 'skip' as unknown as 'continue',
          }),
      ).toThrow(/options\.onKeyFailure must be 'park-key' or 'continue', but got "skip"/);
    });

    it('sends a message to the DLQ after maxAttempts and emits a dlq event', async () => {
      const fake = fakeConsumer();
      const { producer: dlqProducer, sent } = producer();
      const events: DeadLetterEvent[] = [];
      const parallel = new ParallelConsumer(fake.consumer, {
        retry: { initialDelayMs: 1, maxDelayMs: 2, maxAttempts: 2 },
        dlq: { topic: 'order-events.dlq', producer: dlqProducer },
      });
      parallel.on('error', () => undefined);
      parallel.on('dlq', (event) => events.push(event));
      await parallel.run(() => {
        throw new Error('poison');
      });

      fake.assign(0);
      await fake.deliver(0, [fake.message('4', 'a')]);
      await new Promise((resolve) => setTimeout(resolve, 50));
      await parallel.stop();

      expect(events).toEqual([
        { topic: TOPIC, partition: 0, offset: '4', reason: 'failed', attempts: 2 },
      ]);
      expect(sent).toHaveLength(1);
      expect(fake.commits).toEqual([[{ topic: TOPIC, partition: 0, offset: '5' }]]);
    });

    it('explains retryable without a DLQ or of the wrong type', () => {
      const { producer: ok } = producer();
      expect(
        () => new ParallelConsumer(fakeConsumer().consumer, { retry: { retryable: () => false } }),
      ).toThrow(/options\.retry\.retryable needs options\.dlq/);
      expect(
        () =>
          new ParallelConsumer(fakeConsumer().consumer, {
            retry: { retryable: true as unknown as () => boolean },
            dlq: { topic: 'x.dlq', producer: ok },
          }),
      ).toThrow(/options\.retry\.retryable must be a function/);
    });

    it('sends a message whose error is not retryable to the DLQ at once', async () => {
      class ValidationError extends Error {}
      const fake = fakeConsumer();
      const { producer: dlqProducer, sent } = producer();
      const events: DeadLetterEvent[] = [];
      const errors: HandlerError[] = [];
      let calls = 0;
      const parallel = new ParallelConsumer(fake.consumer, {
        retry: {
          initialDelayMs: 1,
          maxDelayMs: 2,
          retryable: (error) => !(error instanceof ValidationError),
        },
        dlq: { topic: 'order-events.dlq', producer: dlqProducer },
      });
      parallel.on('error', (error) => errors.push(error as HandlerError));
      parallel.on('dlq', (event) => events.push(event));
      await parallel.run(() => {
        calls++;
        throw new ValidationError('amount must be positive');
      });

      fake.assign(0);
      await fake.deliver(0, [fake.message('0', 'a')]);
      await new Promise((resolve) => setTimeout(resolve, 50));
      await parallel.stop();

      expect(calls).toBe(1); // no retries
      expect(errors.map((e) => [e.attempt, e.willRetry])).toEqual([[1, false]]);
      expect(events).toEqual([
        { topic: TOPIC, partition: 0, offset: '0', reason: 'failed', attempts: 1 },
      ]);
      expect(sent).toHaveLength(1);
    });

    it('reports a failed DLQ write as a DeadLetterError and retries it', async () => {
      const fake = fakeConsumer();
      const { producer: dlqProducer, sent } = producer(1);
      const errors: unknown[] = [];
      const parallel = new ParallelConsumer(fake.consumer, {
        retry: { initialDelayMs: 1, maxDelayMs: 2, maxAttempts: 1 },
        dlq: { topic: 'order-events.dlq', producer: dlqProducer },
      });
      parallel.on('error', (error) => errors.push(error));
      await parallel.run(() => {
        throw new Error('poison');
      });

      fake.assign(0);
      await fake.deliver(0, [fake.message('0', 'a')]);
      await new Promise((resolve) => setTimeout(resolve, 50));
      await parallel.stop();

      expect(errors.some((e) => e instanceof DeadLetterError)).toBe(true);
      expect(sent).toHaveLength(1); // stored on the second try
    });
  });

  it('explains a missing or wrong consumer', () => {
    expect(() => new ParallelConsumer(undefined as unknown as KafkaJsConsumer)).toThrow(
      /must be a KafkaJS consumer/,
    );
  });

  it('rejects a missing handler and a second run()', async () => {
    const parallel = new ParallelConsumer(fakeConsumer().consumer);

    await expect(parallel.run(undefined as unknown as () => void)).rejects.toThrow(
      /needs a handler function/,
    );
    await parallel.run(() => undefined);
    await expect(parallel.run(() => undefined)).rejects.toThrow(/already called/);
    await parallel.stop();
  });

  it('reports a failed handler as a HandlerError with position but no message contents', async () => {
    const fake = fakeConsumer();
    const errors: unknown[] = [];
    const parallel = new ParallelConsumer(fake.consumer);
    parallel.on('error', (error) => errors.push(error));
    const boom = new Error('payment API down');
    await parallel.run(() => {
      throw boom;
    });

    fake.assign(0);
    await fake.deliver(0, [fake.message('7', 'secret-customer-123')]);
    await flush();

    const error = errors[0] as HandlerError;
    expect(error).toBeInstanceOf(HandlerError);
    expect(error).toBeInstanceOf(ParallelConsumerError);
    expect(error).toMatchObject({
      topic: TOPIC,
      partition: 0,
      offset: '7',
      cause: boom,
      attempt: 1,
      willRetry: true,
    });
    expect(error.message).not.toContain('secret-customer-123');
    await parallel.stop(); // cancels the pending retry
  });

  it('reports a failed commit as a CommitError', async () => {
    const fake = fakeConsumer();
    const errors: unknown[] = [];
    const parallel = new ParallelConsumer(fake.consumer);
    parallel.on('error', (error) => errors.push(error));
    await parallel.run(() => undefined);
    fake.assign(0);
    await fake.deliver(0, [fake.message('0', 'a')]);
    await flush();

    fake.setFailCommit(true);
    await parallel.stop();

    expect(errors[0]).toBeInstanceOf(CommitError);
  });

  it('warns instead of crashing when nobody listens for errors', async () => {
    const warn = vi.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    const fake = fakeConsumer();
    const parallel = new ParallelConsumer(fake.consumer);
    await parallel.run(() => {
      throw new Error('boom');
    });

    fake.assign(0);
    await fake.deliver(0, [fake.message('1', 'a')]);
    await flush();

    expect(warn).toHaveBeenCalledWith(expect.any(HandlerError));
    await parallel.stop();
  });

  it('retries a failing message until it succeeds', async () => {
    const fake = fakeConsumer();
    const errors: HandlerError[] = [];
    let calls = 0;
    const parallel = new ParallelConsumer(fake.consumer, {
      retry: { initialDelayMs: 1, maxDelayMs: 2 },
    });
    parallel.on('error', (error) => errors.push(error as HandlerError));
    await parallel.run(() => {
      calls++;
      if (calls < 3) {
        throw new Error('flaky');
      }
    });

    fake.assign(0);
    await fake.deliver(0, [fake.message('0', 'a')]);
    await new Promise((resolve) => setTimeout(resolve, 50));
    await parallel.stop();

    expect(calls).toBe(3);
    expect(errors.map((e) => e.attempt)).toEqual([1, 2]);
    expect(fake.commits).toEqual([[{ topic: TOPIC, partition: 0, offset: '1' }]]);
  });

  describe('handlerTimeoutMs', () => {
    it('explains an invalid time limit', () => {
      for (const handlerTimeoutMs of [0, -1, 'soon' as unknown as number]) {
        expect(() => new ParallelConsumer(fakeConsumer().consumer, { handlerTimeoutMs })).toThrow(
          /options\.handlerTimeoutMs must be a positive number of milliseconds/,
        );
      }
    });

    it('aborts a slow attempt, reports a HandlerTimeoutError, then retries', async () => {
      const fake = fakeConsumer();
      const errors: HandlerError[] = [];
      const parallel = new ParallelConsumer(fake.consumer, {
        handlerTimeoutMs: 20,
        retry: { initialDelayMs: 1, maxDelayMs: 2 },
      });
      parallel.on('error', (error) => errors.push(error as HandlerError));
      await parallel.run(async (_payload, { signal, attempt }) => {
        if (attempt === 1) {
          // A well-behaved slow call: it gives up when the signal aborts.
          await new Promise((_resolve, reject) => {
            signal.addEventListener('abort', () => {
              reject(signal.reason as Error);
            });
          });
        }
      });

      fake.assign(0);
      await fake.deliver(0, [fake.message('0', 'a')]);
      await new Promise((resolve) => setTimeout(resolve, 100));
      await parallel.stop();

      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ attempt: 1, willRetry: true, offset: '0' });
      expect(errors[0]?.cause).toBeInstanceOf(HandlerTimeoutError);
      expect(errors[0]?.cause).toMatchObject({ timeoutMs: 20 });
      expect(fake.commits).toEqual([[{ topic: TOPIC, partition: 0, offset: '1' }]]);
    });
  });

  it('gives the handler a stable message id', async () => {
    const fake = fakeConsumer();
    const ids: string[] = [];
    const parallel = new ParallelConsumer(fake.consumer);
    await parallel.run((_payload, { messageId }) => {
      ids.push(messageId);
    });

    fake.assign(0);
    await fake.deliver(0, [fake.message('41', 'a')]);
    await flush();
    await parallel.stop();

    expect(ids).toEqual([`${TOPIC}-0-41`]);
  });

  it('explains an invalid byte limit', () => {
    expect(() => new ParallelConsumer(fakeConsumer().consumer, { maxBufferedBytes: 0 })).toThrow(
      /options\.maxBufferedBytes must be a whole number of bytes/,
    );
  });

  it('explains an unknown ordering mode', () => {
    expect(
      () =>
        new ParallelConsumer(fakeConsumer().consumer, {
          ordering: 'strict' as unknown as 'key',
        }),
    ).toThrow(/options\.ordering must be 'key', 'partition' or 'none', but got "strict"/);
  });

  describe('order guard and metrics', () => {
    const dlqProducer = () => {
      const sent: unknown[] = [];
      return {
        sent,
        producer: {
          send: (record: unknown) => {
            sent.push(record);
            return Promise.resolve([]);
          },
        } as unknown as KafkaJsProducer,
      };
    };
    /** A message whose value carries the sequence number. */
    const versioned = (
      fake: ReturnType<typeof fakeConsumer>,
      offset: string,
      key: string,
      version: number,
    ) => ({
      ...fake.message(offset, key),
      value: Buffer.from(JSON.stringify({ version })),
    });
    const sequence = ({ message }: MessagePayload) =>
      (JSON.parse(String(message.value)) as { version: number }).version;

    it('explains a wrong guard setup', () => {
      const { producer } = dlqProducer();
      const make = (options: object) => () =>
        new ParallelConsumer(fakeConsumer().consumer, options);
      expect(make({ orderGuard: { sequence } })).toThrow(/options\.orderGuard needs options\.dlq/);
      expect(make({ orderGuard: {}, dlq: { topic: 'x.dlq', producer } })).toThrow(
        /options\.orderGuard\.sequence must be a function/,
      );
      expect(
        make({ orderGuard: { sequence }, ordering: 'none', dlq: { topic: 'x.dlq', producer } }),
      ).toThrow(/needs ordering 'key'/);
      expect(
        make({ orderGuard: { sequence, gapTimeoutMs: -1 }, dlq: { topic: 'x.dlq', producer } }),
      ).toThrow(/options\.orderGuard\.gapTimeoutMs must be a positive number/);
    });

    it('runs a late event first, then the held ones, in sequence order', async () => {
      const fake = fakeConsumer();
      const { producer } = dlqProducer();
      const seen: number[] = [];
      const parallel = new ParallelConsumer(fake.consumer, {
        orderGuard: { sequence },
        dlq: { topic: 'x.dlq', producer },
      });
      await parallel.run((payload) => {
        seen.push(sequence(payload));
      });

      fake.assign(0);
      await fake.deliver(0, [
        versioned(fake, '0', 'order-1', 1),
        versioned(fake, '1', 'order-1', 3),
        versioned(fake, '2', 'order-1', 2),
        versioned(fake, '3', 'order-1', 2), // a duplicate
      ]);
      await new Promise((resolve) => setTimeout(resolve, 30));
      await parallel.stop();

      expect(seen).toEqual([1, 2, 3]);
      expect(parallel.metrics()).toMatchObject({ processed: 3, duplicatesSkipped: 1, held: 0 });
      expect(fake.commits.at(-1)).toEqual([{ topic: TOPIC, partition: 0, offset: '4' }]);
    });

    it('emits a gap event and dead-letters the held events when the gap never closes', async () => {
      const fake = fakeConsumer();
      const { producer, sent } = dlqProducer();
      const gaps: GapEvent[] = [];
      const parallel = new ParallelConsumer(fake.consumer, {
        orderGuard: { sequence, gapTimeoutMs: 20 },
        dlq: { topic: 'x.dlq', producer },
      });
      parallel.on('gap', (event) => gaps.push(event));
      await parallel.run(() => undefined);

      fake.assign(0);
      await fake.deliver(0, [
        versioned(fake, '0', 'order-1', 1),
        versioned(fake, '1', 'order-1', 3),
      ]);
      await new Promise((resolve) => setTimeout(resolve, 80));
      await parallel.stop();

      expect(gaps).toEqual([
        { topic: TOPIC, partition: 0, key: 'order-1', expected: '2', got: '3', held: 1 },
      ]);
      expect(sent).toHaveLength(1);
      expect(parallel.metrics().deadLettered.gap).toBe(1);
    });

    it('reports an invalid sequence number as an OrderGuardError', async () => {
      const fake = fakeConsumer();
      const { producer } = dlqProducer();
      const errors: unknown[] = [];
      const parallel = new ParallelConsumer(fake.consumer, {
        orderGuard: { sequence: () => -1 },
        dlq: { topic: 'x.dlq', producer },
      });
      parallel.on('error', (error) => errors.push(error));
      await parallel.run(() => undefined);

      fake.assign(0);
      await fake.deliver(0, [fake.message('0', 'a')]);
      await new Promise((resolve) => setTimeout(resolve, 20));
      await parallel.stop();

      expect(errors[0]).toBeInstanceOf(OrderGuardError);
      expect(errors[0]).toMatchObject({ failure: 'invalid-sequence', offset: '0' });
    });

    it('returns zeros before run() and live numbers with string offsets after', async () => {
      const fake = fakeConsumer();
      const parallel = new ParallelConsumer(fake.consumer);
      expect(parallel.metrics()).toMatchObject({ running: 0, processed: 0, partitions: [] });

      await parallel.run(() => undefined);
      fake.assign(0);
      await fake.deliver(0, [fake.message('0', 'a'), fake.message('1', 'b')]);
      await flush();
      await parallel.stop();

      expect(parallel.metrics()).toMatchObject({
        processed: 2,
        commits: 1,
        partitions: [{ topic: TOPIC, partition: 0, committedOffset: '2', safeOffset: '2' }],
      });
    });
  });

  it('explains a wrong delay topic setup', () => {
    const producer = { send: () => Promise.resolve([]) } as unknown as KafkaJsProducer;
    const make = (options: object) => () => new ParallelConsumer(fakeConsumer().consumer, options);
    const delayTopic = { topic: 'order-events.retry', delayMs: 60_000 };
    const dlq = { topic: 'order-events.dlq', producer };

    expect(make({ retry: { delayTopic }, ordering: 'none' })).toThrow(
      /options\.retry\.delayTopic needs options\.dlq/,
    );
    expect(make({ retry: { delayTopic }, dlq })).toThrow(/cannot keep key order/);
    expect(
      make({ retry: { delayTopic: { ...delayTopic, delayMs: 0 } }, dlq, ordering: 'none' }),
    ).toThrow(/delayTopic\.delayMs must be a positive number/);
    expect(
      make({ retry: { delayTopic: { ...delayTopic, attempts: 0 } }, dlq, ordering: 'none' }),
    ).toThrow(/delayTopic\.attempts must be a whole number/);
    expect(make({ retry: { delayTopic }, dlq, onKeyFailure: 'continue' })).not.toThrow();
  });

  it('subscribes the consumer to the delay topic on run()', async () => {
    const fake = fakeConsumer();
    const subscribed: unknown[] = [];
    (fake.consumer as unknown as { subscribe: (s: unknown) => Promise<void> }).subscribe = (s) => {
      subscribed.push(s);
      return Promise.resolve();
    };
    const parallel = new ParallelConsumer(fake.consumer, {
      ordering: 'none',
      retry: { delayTopic: { topic: 'order-events.retry', delayMs: 60_000 } },
      dlq: {
        topic: 'order-events.dlq',
        producer: { send: () => Promise.resolve([]) } as unknown as KafkaJsProducer,
      },
    });
    await parallel.run(() => undefined);
    await parallel.stop();

    expect(subscribed).toEqual([{ topics: ['order-events.retry'], fromBeginning: true }]);
  });

  it('explains invalid retry settings', () => {
    expect(
      () => new ParallelConsumer(fakeConsumer().consumer, { retry: { initialDelayMs: 0 } }),
    ).toThrow(/options\.retry\.initialDelayMs must be a positive number/);
    expect(
      () =>
        new ParallelConsumer(fakeConsumer().consumer, {
          retry: { initialDelayMs: 5000, maxDelayMs: 100 },
        }),
    ).toThrow(/options\.retry\.maxDelayMs must be at least retry\.initialDelayMs/);
  });
});
