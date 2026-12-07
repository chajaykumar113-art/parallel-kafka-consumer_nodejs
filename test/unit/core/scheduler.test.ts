import { describe, expect, it } from 'vitest';
import { Scheduler, type SettledResult } from '../../../src/core/scheduler.js';
import { ParallelConsumerError } from '../../../src/errors.js';

/** A promise we can resolve or reject from the test, to control when a handler finishes. */
function deferred(): { promise: Promise<void>; resolve: () => void; reject: (e: Error) => void } {
  let resolve!: () => void;
  let reject!: (e: Error) => void;
  const promise = new Promise<void>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** Let pending promise callbacks run. */
const flush = (): Promise<void> =>
  new Promise((resolve) => {
    setImmediate(resolve);
  });

/** A scheduler whose handlers wait until the test finishes them. */
function controlled(concurrency: number) {
  const started: string[] = [];
  const handlers = new Map<string, ReturnType<typeof deferred>>();
  const settled: SettledResult<string>[] = [];

  const scheduler = new Scheduler<string>({
    concurrency,
    process: (item) => {
      started.push(item);
      const handler = deferred();
      handlers.set(item, handler);
      return handler.promise;
    },
    onSettled: (result) => {
      settled.push(result);
    },
  });

  const finish = async (item: string): Promise<void> => {
    handlers.get(item)?.resolve();
    await flush();
  };
  const fail = async (item: string, error: Error): Promise<void> => {
    handlers.get(item)?.reject(error);
    await flush();
  };

  return { scheduler, started, settled, finish, fail };
}

describe('Scheduler', () => {
  it.each([0, -1, 1.5, Number.NaN])('rejects concurrency %s', (concurrency) => {
    expect(
      () =>
        new Scheduler<string>({
          concurrency,
          process: () => undefined,
          onSettled: () => undefined,
        }),
    ).toThrow(ParallelConsumerError);
  });

  it('runs different keys at the same time, up to the limit', async () => {
    const { scheduler, started, finish } = controlled(2);
    scheduler.push('123', '123 CREATED');
    scheduler.push('456', '456 CREATED');
    scheduler.push('789', '789 CREATED');

    expect(started).toEqual(['123 CREATED', '456 CREATED']);
    expect(scheduler.inFlight).toBe(2);
    expect(scheduler.waiting).toBe(1); // 789 waits for a free slot

    await finish('123 CREATED');
    expect(started).toEqual(['123 CREATED', '456 CREATED', '789 CREATED']);
  });

  it('never runs two items of the same key at once', async () => {
    const { scheduler, started, finish } = controlled(10);
    scheduler.push('123', '123 CREATED');
    scheduler.push('123', '123 PAID');

    expect(started).toEqual(['123 CREATED']); // PAID waits even with free slots

    await finish('123 CREATED');
    expect(started).toEqual(['123 CREATED', '123 PAID']);
  });

  it('keeps each key in order while keys finish out of order', async () => {
    const { scheduler, started, finish } = controlled(3);
    for (const event of ['CREATED', 'PAID', 'SHIPPED']) {
      scheduler.push('123', `123 ${event}`);
      scheduler.push('456', `456 ${event}`);
    }

    await finish('456 CREATED'); // 456 runs ahead of 123
    await finish('456 PAID');
    await finish('123 CREATED');
    await finish('456 SHIPPED');
    await finish('123 PAID');

    const order123 = started.filter((item) => item.startsWith('123'));
    const order456 = started.filter((item) => item.startsWith('456'));
    expect(order123).toEqual(['123 CREATED', '123 PAID', '123 SHIPPED']);
    expect(order456).toEqual(['456 CREATED', '456 PAID', '456 SHIPPED']);
  });

  it('reports a failure and moves on to the next item of the key', async () => {
    const { scheduler, started, settled, fail } = controlled(1);
    scheduler.push('123', '123 CREATED');
    scheduler.push('123', '123 PAID');

    const boom = new Error('payment API down');
    await fail('123 CREATED', boom);

    expect(settled[0]).toEqual({ key: '123', item: '123 CREATED', ok: false, error: boom });
    expect(started).toEqual(['123 CREATED', '123 PAID']); // retries are not its job
  });

  it('reports a handler that throws synchronously', async () => {
    const settled: SettledResult<string>[] = [];
    const scheduler = new Scheduler<string>({
      concurrency: 1,
      process: () => {
        throw new Error('bad message');
      },
      onSettled: (result) => {
        settled.push(result);
      },
    });

    scheduler.push('123', '123 CREATED');
    await scheduler.whenIdle();

    expect(settled).toHaveLength(1);
    expect(settled[0]?.ok).toBe(false);
  });

  it('reports every success through onSettled', async () => {
    const { scheduler, settled, finish } = controlled(2);
    scheduler.push('123', '123 CREATED');
    await finish('123 CREATED');

    expect(settled).toEqual([{ key: '123', item: '123 CREATED', ok: true }]);
  });

  it('whenIdle resolves at once when empty, and after the last item otherwise', async () => {
    const { scheduler, finish } = controlled(2);
    await scheduler.whenIdle();

    scheduler.push('123', '123 CREATED');
    let idle = false;
    void scheduler.whenIdle().then(() => {
      idle = true;
    });
    await flush();
    expect(idle).toBe(false);

    await finish('123 CREATED');
    expect(idle).toBe(true);
  });
});
