import { afterEach, describe, expect, it, vi } from 'vitest';
import type {
  AdapterEvents,
  ClientAdapter,
  ConsumedMessage,
  OffsetToCommit,
  TopicPartition,
} from '../../../src/core/client-adapter.js';
import type { DeadLetterRecord, DeadLetterSink } from '../../../src/core/dead-letter.js';
import {
  Engine,
  type AttemptContext,
  type AttemptInfo,
  type EngineOptions,
  type Sleep,
} from '../../../src/core/engine.js';
import { HandlerTimeoutError, ParallelConsumerError } from '../../../src/errors.js';

const TOPIC = 'order-events';

/** Stands in for a Kafka client: the test decides what it delivers and sees what it commits. */
class FakeAdapter implements ClientAdapter {
  events: AdapterEvents | undefined;
  readonly commits: OffsetToCommit[][] = [];
  readonly paused: TopicPartition[] = [];
  stopped = false;
  failNextCommit = false;

  start(events: AdapterEvents): Promise<void> {
    this.events = events;
    return Promise.resolve();
  }

  commit(offsets: readonly OffsetToCommit[]): Promise<void> {
    if (this.failNextCommit) {
      this.failNextCommit = false;
      return Promise.reject(new Error('coordinator not available'));
    }
    this.commits.push([...offsets]);
    return Promise.resolve();
  }

  pause(partitions: readonly TopicPartition[]): void {
    this.paused.push(...partitions);
  }

  readonly resumed: TopicPartition[] = [];

  resume(partitions: readonly TopicPartition[]): void {
    this.resumed.push(...partitions);
  }

  stop(): Promise<void> {
    this.stopped = true;
    return Promise.resolve();
  }

  assign(...partitions: number[]): void {
    this.events?.onAssignment(partitions.map((partition) => ({ topic: TOPIC, partition })));
  }

  /** Deliver messages to one partition: [offset, key] pairs. */
  deliver(partition: number, ...messages: [offset: number, key: string | null][]): void {
    this.events?.onMessages(
      messages.map(([offset, key]) => ({
        topic: TOPIC,
        partition,
        offset: BigInt(offset),
        key: key === null ? null : Buffer.from(key),
        original: `${String(partition)}:${String(offset)}`,
      })),
    );
  }
}

/** A DLQ stand-in: records what is sent; can fail a number of writes first. */
class FakeSink implements DeadLetterSink {
  readonly records: DeadLetterRecord[] = [];
  failWrites = 0;

  send(record: DeadLetterRecord): Promise<void> {
    if (this.failWrites > 0) {
      this.failWrites--;
      return Promise.reject(new Error('dlq topic not available'));
    }
    this.records.push(record);
    return Promise.resolve();
  }

  get summary(): string[] {
    return this.records.map((r) => `${String(r.message.offset)}:${r.reason}:${String(r.attempts)}`);
  }
}

/** Let pending promise callbacks run. */
const flush = (): Promise<void> =>
  new Promise((resolve) => {
    setImmediate(resolve);
  });

/** An engine whose handler waits until the test finishes each message ("partition:offset"). */
async function setup(options: Partial<EngineOptions> = {}) {
  const adapter = new FakeAdapter();
  const started: string[] = [];
  const pending = new Map<string, { resolve: () => void; reject: (e: Error) => void }>();
  const handlerErrors: unknown[] = [];
  const attempts: AttemptInfo[] = [];
  const commitErrors: unknown[] = [];
  const contexts: AttemptContext[] = [];

  const engine = new Engine({
    adapter,
    concurrency: 10,
    handler: (message, context) =>
      new Promise<void>((resolve, reject) => {
        const id = message.original as string;
        started.push(id);
        contexts.push(context);
        pending.set(id, { resolve, reject });
      }),
    onHandlerError: (error, _message, info) => {
      handlerErrors.push(error);
      attempts.push(info);
    },
    onCommitError: (error) => {
      commitErrors.push(error);
    },
    sleep: () => Promise.resolve(), // retry at once unless a test says otherwise
    ...options,
  });
  await engine.start();

  const finish = async (...ids: string[]): Promise<void> => {
    for (const id of ids) {
      pending.get(id)?.resolve();
    }
    await flush();
  };
  const fail = async (id: string, error: Error): Promise<void> => {
    pending.get(id)?.reject(error);
    await flush();
  };
  const commitsFor = (partition: number) =>
    adapter.commits
      .flat()
      .filter((c) => c.partition === partition)
      .map((c) => c.offset);

  return {
    engine,
    adapter,
    started,
    finish,
    fail,
    handlerErrors,
    attempts,
    commitErrors,
    commitsFor,
    contexts,
  };
}

const TIMEOUT_MS = 50_000; // longer than any retry wait, so the fake clock can tell them apart

/** A fake clock for handler timeouts: retry waits pass at once, time limits pass on expire(). */
function timeoutClock() {
  const limits: { expire: () => void; signal: AbortSignal }[] = [];
  const sleep: Sleep = (ms, signal) => {
    if (ms !== TIMEOUT_MS) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      limits.push({ expire: resolve, signal });
      signal.addEventListener('abort', () => {
        reject(new Error('aborted'));
      });
    });
  };
  const expire = async (): Promise<void> => {
    for (const limit of limits.splice(0)) {
      limit.expire();
    }
    await flush();
  };
  return { sleep, expire, limits };
}

describe('Engine', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('rejects an invalid commit interval', () => {
    const make = (commitIntervalMs: number) =>
      new Engine({
        adapter: new FakeAdapter(),
        concurrency: 1,
        handler: () => undefined,
        commitIntervalMs,
        onHandlerError: () => undefined,
        onCommitError: () => undefined,
      });

    expect(() => make(0)).toThrow(ParallelConsumerError);
    expect(() => make(Number.NaN)).toThrow(ParallelConsumerError);
  });

  it('cannot be started twice', async () => {
    const { engine } = await setup();

    await expect(engine.start()).rejects.toThrow(ParallelConsumerError);
    await engine.stop();
  });

  it('runs different keys of one partition in parallel, same key in order', async () => {
    const { adapter, started, finish, engine } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123'], [1, '456'], [2, '123'], [3, '456'], [4, '123']);

    expect(started).toEqual(['2:0', '2:1']); // one head per key

    await finish('2:0', '2:1');
    expect(started).toEqual(['2:0', '2:1', '2:2', '2:3']);

    await finish('2:2', '2:3');
    await finish('2:4');
    await engine.stop();
  });

  it('commits the next offset to read once messages are finished', async () => {
    const { adapter, finish, engine, commitsFor } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123'], [1, '456']);

    await engine.commit();
    expect(commitsFor(2)).toEqual([0n]); // nothing finished: commit stays at the start

    await finish('2:0', '2:1');
    await engine.commit();
    expect(commitsFor(2)).toEqual([0n, 2n]);
  });

  it('never commits past a slow message (the PDF example)', async () => {
    const { adapter, finish, engine, commitsFor } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123'], [1, '456'], [2, '123'], [3, '456'], [4, '123']);

    await finish('2:0', '2:1'); // round 1
    await finish('2:3'); // 456 PAID done, 123 PAID (offset 2) is slow
    await engine.commit();

    expect(commitsFor(2).at(-1)).toBe(2n);
  });

  it('does not send a commit when nothing moved', async () => {
    const { adapter, finish, engine } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123']);
    await finish('2:0');

    await engine.commit();
    await engine.commit();

    expect(adapter.commits).toHaveLength(1);
  });

  it('skips offsets delivered again after a rebalance', async () => {
    const { adapter, started, finish } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123'], [1, '456']);
    await finish('2:0');

    adapter.assign(2); // rejoin keeps partition 2
    adapter.deliver(2, [0, '123'], [1, '456'], [2, '789']); // KafkaJS restarts from the commit

    expect(started.filter((id) => id === '2:0')).toHaveLength(1);
    expect(started.filter((id) => id === '2:1')).toHaveLength(1);
    expect(started).toContain('2:2');
  });

  it('ignores messages of partitions it does not own', async () => {
    const { adapter, started } = await setup();
    adapter.assign(1);
    adapter.deliver(2, [0, '123']);

    expect(started).toEqual([]);
  });

  it('drops queued work of a lost partition and stops committing it', async () => {
    const { adapter, started, finish, engine, commitsFor } = await setup();
    adapter.assign(1, 2);
    adapter.deliver(2, [0, '123'], [1, '123']); // offset 1 waits behind offset 0

    adapter.assign(1); // partition 2 is taken away
    await finish('2:0'); // the running one finishes anyway

    expect(started).toEqual(['2:0']); // offset 1 never runs here: the new owner gets it
    await engine.commit();
    expect(commitsFor(2)).toEqual([]);
  });

  it('runs a message again on its new owner without mixing up old state', async () => {
    const { adapter, started, finish } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123']);

    adapter.assign(); // lost
    adapter.assign(2); // and given back
    adapter.deliver(2, [0, '123']); // fresh tracker: delivered again
    await finish('2:0');

    expect(started.filter((id) => id === '2:0')).toHaveLength(2);
  });

  it('reports a failed handler and holds the commit point', async () => {
    const { adapter, finish, fail, engine, handlerErrors, commitsFor } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123'], [1, '456']);

    const boom = new Error('payment API down');
    await fail('2:0', boom);
    await finish('2:1');
    await engine.commit();

    expect(handlerErrors).toEqual([boom]);
    expect(commitsFor(2)).toEqual([0n]); // never past the failed offset 0
  });

  it('reports a failed commit and retries it on the next commit', async () => {
    const { adapter, finish, engine, commitErrors, commitsFor } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123']);
    await finish('2:0');

    adapter.failNextCommit = true;
    await engine.commit();
    expect(commitErrors).toHaveLength(1);
    expect(commitsFor(2)).toEqual([]);

    await engine.commit();
    expect(commitsFor(2)).toEqual([1n]);
  });

  it('commits on a timer', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const { adapter, finish, commitsFor } = await setup({ commitIntervalMs: 1000 });
    adapter.assign(2);
    adapter.deliver(2, [0, '123']);
    await finish('2:0');

    expect(commitsFor(2)).toEqual([]);
    await vi.advanceTimersByTimeAsync(1000);
    expect(commitsFor(2)).toEqual([1n]);
  });

  it('stops by pausing, finishing the work, committing, then leaving', async () => {
    const { adapter, finish, engine, commitsFor } = await setup();
    adapter.assign(2);
    adapter.deliver(2, [0, '123']);

    const stopping = engine.stop();
    expect(adapter.paused).toEqual([expect.objectContaining({ topic: TOPIC, partition: 2 })]);
    expect(adapter.stopped).toBe(false); // still waiting for offset 0

    await finish('2:0');
    await stopping;

    expect(commitsFor(2)).toEqual([1n]);
    expect(adapter.stopped).toBe(true);
  });

  describe('backpressure', () => {
    const partitionsOf = (list: TopicPartition[]) => list.map((tp) => tp.partition);

    it('pauses every owned partition once the buffer is full', async () => {
      const { adapter } = await setup({ maxBufferedMessages: 4 });
      adapter.assign(1, 2);
      adapter.deliver(2, [0, 'a'], [1, 'b'], [2, 'c']);
      expect(adapter.paused).toEqual([]); // 3 buffered, limit 4

      adapter.deliver(1, [0, 'd']); // 4 buffered: full
      expect(partitionsOf(adapter.paused)).toEqual([1, 2]);
    });

    it('resumes only after the buffer drains to half', async () => {
      const { adapter, finish } = await setup({ maxBufferedMessages: 4 });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b'], [2, 'c'], [3, 'd']);

      await finish('2:0'); // 3 left: not yet
      expect(adapter.resumed).toEqual([]);

      await finish('2:1'); // 2 left = half: resume
      expect(partitionsOf(adapter.resumed)).toEqual([2]);
    });

    it('counts messages waiting behind a busy key, not only running ones', async () => {
      const { adapter } = await setup({ maxBufferedMessages: 3, concurrency: 1 });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'a'], [2, 'a']); // 1 running + 2 waiting

      expect(partitionsOf(adapter.paused)).toEqual([2]);
    });

    it('keeps a newly assigned partition paused while the buffer is full', async () => {
      const { adapter } = await setup({ maxBufferedMessages: 2 });
      adapter.assign(1);
      adapter.deliver(1, [0, 'a'], [1, 'b']); // full: partition 1 paused

      adapter.assign(1, 2); // rebalance adds partition 2
      expect(partitionsOf(adapter.paused)).toEqual([1, 2]);
    });

    it('does not resume after stop() started', async () => {
      const { adapter, engine, finish } = await setup({ maxBufferedMessages: 2 });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b']);

      const stopping = engine.stop();
      await finish('2:0', '2:1');
      await stopping;

      expect(adapter.resumed).toEqual([]);
    });

    it('rejects an invalid buffer limit', () => {
      expect(
        () =>
          new Engine({
            adapter: new FakeAdapter(),
            concurrency: 1,
            handler: () => undefined,
            maxBufferedMessages: 0,
            onHandlerError: () => undefined,
            onCommitError: () => undefined,
          }),
      ).toThrow(ParallelConsumerError);
    });
  });

  describe('retries', () => {
    const boom = new Error('database down');
    const count = (list: string[], id: string) => list.filter((x) => x === id).length;

    it('retries a failed message until it succeeds, and only then commits past it', async () => {
      const { adapter, started, finish, fail, engine, commitsFor, attempts } = await setup();
      adapter.assign(2);
      adapter.deliver(2, [0, '123'], [1, '123']);

      await fail('2:0', boom);
      await fail('2:0', boom);
      expect(count(started, '2:0')).toBe(3); // first try + 2 retries
      expect(attempts).toEqual([
        { attempt: 1, willRetry: true },
        { attempt: 2, willRetry: true },
      ]);
      await engine.commit();
      expect(commitsFor(2)).toEqual([0n]); // never past the failing message

      await finish('2:0');
      await finish('2:1');
      await engine.commit();
      expect(commitsFor(2).at(-1)).toBe(2n);
    });

    it('keeps the key blocked while it retries, so its order holds', async () => {
      const { adapter, started, fail, finish } = await setup();
      adapter.assign(2);
      adapter.deliver(2, [0, '123'], [1, '123']);

      await fail('2:0', boom);
      expect(started).not.toContain('2:1'); // PAID waits for CREATED

      await finish('2:0');
      expect(started).toContain('2:1');
    });

    it('keeps other keys running while one key retries', async () => {
      const { adapter, started, fail, finish } = await setup({ concurrency: 2 });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b'], [2, 'c']);

      await fail('2:0', boom); // a keeps retrying, holding one slot
      await finish('2:1'); // b is done: its slot goes to c
      expect(started).toContain('2:2');
    });

    it('waits longer after each failure, with jitter', async () => {
      const waits: number[] = [];
      const { adapter, fail } = await setup({
        retry: { initialDelayMs: 100, maxDelayMs: 1000 },
        sleep: (ms) => {
          waits.push(ms);
          return Promise.resolve();
        },
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      for (let i = 0; i < 5; i++) {
        await fail('2:0', boom);
      }

      const bases = [100, 200, 400, 800, 1000];
      waits.forEach((ms, i) => {
        const base = bases[i] ?? 0;
        expect(ms).toBeGreaterThanOrEqual(base / 2);
        expect(ms).toBeLessThanOrEqual(base);
      });
      expect(waits).toHaveLength(5);
    });

    it('stop() cancels a waiting retry and keeps the message uncommitted', async () => {
      const waitUntilAborted = (_ms: number, signal: AbortSignal) =>
        new Promise<void>((_resolve, reject) => {
          signal.addEventListener('abort', () => {
            reject(new Error('aborted'));
          });
        });
      const { adapter, started, finish, fail, engine, commitsFor } = await setup({
        sleep: waitUntilAborted,
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b']);
      await finish('2:1');
      await fail('2:0', boom); // now waiting before its retry

      await engine.stop(); // must not hang

      expect(count(started, '2:0')).toBe(1); // the retry never ran
      expect(commitsFor(2).at(-1)).toBe(0n); // offset 0 runs again after a restart
      expect(adapter.stopped).toBe(true);
    });

    it('does not retry a failure that happens while stopping', async () => {
      const { adapter, started, fail, engine, attempts } = await setup();
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      const stopping = engine.stop();
      await fail('2:0', boom);
      await stopping;

      expect(count(started, '2:0')).toBe(1);
      expect(attempts.at(-1)).toEqual({ attempt: 1, willRetry: false });
    });

    it('stops retrying once the partition is taken away', async () => {
      const { adapter, started, fail } = await setup();
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);
      await fail('2:0', boom); // retried at once: running again

      adapter.assign(); // partition 2 lost
      await fail('2:0', boom);

      expect(count(started, '2:0')).toBe(2); // no third try: the new owner handles it
    });
  });

  describe('graceful stop', () => {
    it('starts no queued message once stopping, so stop() is quick', async () => {
      const { adapter, started, finish, engine, commitsFor } = await setup({ concurrency: 1 });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b'], [2, 'c']); // 0 runs, 1 and 2 wait

      const stopping = engine.stop();
      await finish('2:0');
      await stopping;

      expect(started).toEqual(['2:0']); // 1 and 2 were never started
      expect(commitsFor(2).at(-1)).toBe(1n); // they run again after a restart
      expect(adapter.stopped).toBe(true);
    });

    it('gives up on a hanging handler after the time limit and reports it', async () => {
      const timeouts: number[] = [];
      const { adapter, finish, engine, commitsFor } = await setup({
        shutdownTimeoutMs: 20,
        onShutdownTimeout: (unfinished) => timeouts.push(unfinished),
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b']);
      await finish('2:1'); // offset 0 hangs forever

      await engine.stop(); // must not hang

      expect(timeouts).toEqual([1]);
      expect(commitsFor(2).at(-1)).toBe(0n); // never past the unfinished message
      expect(adapter.stopped).toBe(true);
    });

    it('does not report a timeout when everything finishes in time', async () => {
      const timeouts: number[] = [];
      const { adapter, finish, engine } = await setup({
        onShutdownTimeout: (unfinished) => timeouts.push(unfinished),
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      const stopping = engine.stop();
      await finish('2:0');
      await stopping;

      expect(timeouts).toEqual([]);
    });

    it('returns the same shutdown when stop() is called twice', async () => {
      const { engine } = await setup();

      const first = engine.stop();
      expect(engine.stop()).toBe(first);
      await first;
    });

    it('accepts a time limit of zero: stop at once', async () => {
      const timeouts: number[] = [];
      const { adapter, engine } = await setup({
        shutdownTimeoutMs: 0,
        onShutdownTimeout: (unfinished) => timeouts.push(unfinished),
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      await engine.stop();
      expect(timeouts).toEqual([1]);
    });

    it('rejects a negative time limit', () => {
      expect(
        () =>
          new Engine({
            adapter: new FakeAdapter(),
            concurrency: 1,
            handler: () => undefined,
            shutdownTimeoutMs: -1,
            onHandlerError: () => undefined,
            onCommitError: () => undefined,
          }),
      ).toThrow(ParallelConsumerError);
    });
  });

  describe('dead-letter queue', () => {
    const boom = new Error('poison message');
    const failTimes = async (
      fail: (id: string, e: Error) => Promise<void>,
      id: string,
      n: number,
    ) => {
      for (let i = 0; i < n; i++) {
        await fail(id, boom);
      }
    };

    it('sends a message to the DLQ after maxAttempts and moves the commit past it', async () => {
      const sink = new FakeSink();
      const { adapter, fail, engine, commitsFor, attempts } = await setup({
        deadLetter: sink,
        maxAttempts: 3,
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      await failTimes(fail, '2:0', 3);
      await engine.commit();

      expect(sink.summary).toEqual(['0:failed:3']);
      expect(sink.records[0]?.error).toBe(boom);
      expect(attempts.map((a) => a.willRetry)).toEqual([true, true, false]);
      expect(commitsFor(2).at(-1)).toBe(1n); // safely in the DLQ, so it counts as finished
    });

    it('parks the key: its later messages follow to the DLQ without running', async () => {
      const sink = new FakeSink();
      const { adapter, started, fail, finish, engine, commitsFor } = await setup({
        deadLetter: sink,
        maxAttempts: 2,
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b'], [2, 'a'], [3, 'a']);

      await failTimes(fail, '2:0', 2);
      await finish('2:1');
      await engine.commit();

      expect(sink.summary).toEqual(['0:failed:2', '2:parked:0', '3:parked:0']); // in order
      expect(started).not.toContain('2:2');
      expect(started).not.toContain('2:3');
      expect(commitsFor(2).at(-1)).toBe(4n);
    });

    it('keeps running later messages of the key with onKeyFailure "continue"', async () => {
      const sink = new FakeSink();
      const { adapter, started, fail } = await setup({
        deadLetter: sink,
        maxAttempts: 1,
        onKeyFailure: 'continue',
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'a']);

      await fail('2:0', boom);

      expect(sink.summary).toEqual(['0:failed:1']);
      expect(started).toContain('2:1');
    });

    it('retries a failed DLQ write and holds the commit until it is stored', async () => {
      const sink = new FakeSink();
      sink.failWrites = 2;
      const dlqErrors: unknown[] = [];
      const { adapter, fail, engine, commitsFor } = await setup({
        deadLetter: sink,
        maxAttempts: 1,
        onDeadLetterError: (error) => dlqErrors.push(error),
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      await fail('2:0', boom);
      await engine.commit();

      expect(dlqErrors).toHaveLength(2);
      expect(sink.summary).toEqual(['0:failed:1']); // stored on the third try
      expect(commitsFor(2).at(-1)).toBe(1n);
    });

    it('holds the commit when stopping interrupts a failing DLQ write', async () => {
      const sink = new FakeSink();
      sink.failWrites = Number.POSITIVE_INFINITY;
      const waitUntilAborted = (_ms: number, signal: AbortSignal) =>
        new Promise<void>((_resolve, reject) => {
          signal.addEventListener('abort', () => {
            reject(new Error('aborted'));
          });
        });
      const { adapter, fail, engine, commitsFor } = await setup({
        deadLetter: sink,
        maxAttempts: 1,
        sleep: waitUntilAborted,
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);
      await fail('2:0', boom); // now waiting to retry the DLQ write

      await engine.stop();

      expect(sink.records).toEqual([]);
      expect(commitsFor(2).at(-1)).toBe(0n); // never committed before it is in the DLQ
    });

    it('releases a parked key when the partition is reassigned', async () => {
      const sink = new FakeSink();
      const { adapter, started, fail } = await setup({ deadLetter: sink, maxAttempts: 1 });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);
      await fail('2:0', boom); // key a parked

      adapter.assign(); // rebalance: lost
      adapter.assign(2); // and given back: fresh state
      adapter.deliver(2, [5, 'a']);

      expect(started).toContain('2:5'); // runs normally again
    });

    it('reports every message written to the DLQ', async () => {
      const sink = new FakeSink();
      const events: string[] = [];
      const { adapter, fail, finish } = await setup({
        deadLetter: sink,
        maxAttempts: 1,
        onDeadLetter: (info) => events.push(`${String(info.message.offset)}:${info.reason}`),
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'a']);
      await fail('2:0', boom);
      await finish();

      expect(events).toEqual(['0:failed', '1:parked']);
    });

    it('defaults to 5 attempts when a DLQ is set', async () => {
      const sink = new FakeSink();
      const { adapter, fail } = await setup({ deadLetter: sink });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      await failTimes(fail, '2:0', 4);
      expect(sink.records).toEqual([]);
      await fail('2:0', boom);
      expect(sink.summary).toEqual(['0:failed:5']);
    });

    it('refuses a limited maxAttempts without a DLQ, and invalid values', () => {
      const make = (extra: Partial<EngineOptions>) =>
        new Engine({
          adapter: new FakeAdapter(),
          concurrency: 1,
          handler: () => undefined,
          onHandlerError: () => undefined,
          onCommitError: () => undefined,
          ...extra,
        });

      expect(() => make({ maxAttempts: 3 })).toThrow(/needs a dead-letter queue/);
      expect(() => make({ maxAttempts: 0, deadLetter: new FakeSink() })).toThrow(
        ParallelConsumerError,
      );
      expect(() => make({ maxAttempts: 2.5, deadLetter: new FakeSink() })).toThrow(
        ParallelConsumerError,
      );
    });
  });

  describe('handler timeout', () => {
    const boom = new Error('payment API down');

    it('rejects an invalid time limit', () => {
      for (const handlerTimeoutMs of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
        expect(
          () =>
            new Engine({
              adapter: new FakeAdapter(),
              concurrency: 1,
              handler: () => undefined,
              onHandlerError: () => undefined,
              onCommitError: () => undefined,
              handlerTimeoutMs,
            }),
        ).toThrow(ParallelConsumerError);
      }
    });

    it('gives the handler its attempt number and a signal', async () => {
      const { adapter, fail, contexts } = await setup();
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);
      await fail('2:0', boom); // retried at once

      expect(contexts.map((c) => c.attempt)).toEqual([1, 2]);
      expect(contexts.every((c) => !c.signal.aborted)).toBe(true);
    });

    it('aborts a slow attempt, reports it at once, and waits for it before retrying', async () => {
      const clock = timeoutClock();
      const { adapter, started, finish, handlerErrors, attempts, contexts, commitsFor, engine } =
        await setup({ handlerTimeoutMs: TIMEOUT_MS, sleep: clock.sleep });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'a']);

      await clock.expire();

      expect(handlerErrors).toHaveLength(1);
      expect(handlerErrors[0]).toBeInstanceOf(HandlerTimeoutError);
      expect(attempts).toEqual([{ attempt: 1, willRetry: true }]);
      expect(contexts[0]?.signal.aborted).toBe(true);
      expect(contexts[0]?.signal.reason).toBe(handlerErrors[0]);
      expect(started).toEqual(['2:0']); // still running: no retry, no next message of the key

      await finish('2:0'); // the old run ends late; it still counts as failed
      expect(started).toEqual(['2:0', '2:0']);
      expect(contexts[1]?.attempt).toBe(2);

      await finish('2:0'); // the retry succeeds: now the key moves on
      expect(started).toEqual(['2:0', '2:0', '2:1']);
      await finish('2:1');
      await engine.commit();
      expect(commitsFor(2).at(-1)).toBe(2n);
    });

    it('reports a timed-out run only once, even if it fails later', async () => {
      const clock = timeoutClock();
      const { adapter, fail, handlerErrors } = await setup({
        handlerTimeoutMs: TIMEOUT_MS,
        sleep: clock.sleep,
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      await clock.expire();
      await fail('2:0', boom); // the abandoned run rejects afterwards

      expect(handlerErrors).toHaveLength(1);
      expect(handlerErrors[0]).toBeInstanceOf(HandlerTimeoutError);
    });

    it('cancels the time limit when the handler finishes or fails first', async () => {
      const clock = timeoutClock();
      const { adapter, finish, fail, handlerErrors } = await setup({
        handlerTimeoutMs: TIMEOUT_MS,
        sleep: clock.sleep,
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a'], [1, 'b']);
      const [first, second] = clock.limits;

      await finish('2:0');
      await fail('2:1', boom);

      expect(first?.signal.aborted).toBe(true);
      expect(second?.signal.aborted).toBe(true);
      expect(handlerErrors).toEqual([boom]); // a normal failure, not a timeout
    });

    it('sends a message that times out on every attempt to the DLQ', async () => {
      const clock = timeoutClock();
      const sink = new FakeSink();
      const { adapter, finish } = await setup({
        handlerTimeoutMs: TIMEOUT_MS,
        sleep: clock.sleep,
        maxAttempts: 2,
        deadLetter: sink,
      });
      adapter.assign(2);
      adapter.deliver(2, [0, 'a']);

      await clock.expire();
      await finish('2:0'); // attempt 1 settles late: attempt 2 starts
      await clock.expire();
      await finish('2:0'); // attempt 2 settles late: out of attempts

      expect(sink.summary).toEqual(['0:failed:2']);
      expect(sink.records[0]?.error).toBeInstanceOf(HandlerTimeoutError);
    });
  });

  it('keeps a message object unchanged for the handler', async () => {
    const seen: ConsumedMessage[] = [];
    const adapter = new FakeAdapter();
    const engine = new Engine({
      adapter,
      concurrency: 1,
      handler: (message) => {
        seen.push(message);
      },
      onHandlerError: () => undefined,
      onCommitError: () => undefined,
    });
    await engine.start();
    adapter.assign(2);
    adapter.deliver(2, [7, null]);
    await flush();

    expect(seen[0]).toMatchObject({ topic: TOPIC, partition: 2, offset: 7n, original: '2:7' });
    await engine.stop();
  });
});
