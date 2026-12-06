import { describe, expect, it } from 'vitest';
import { KeyQueue } from '../../../src/core/key-queue.js';
import { ParallelConsumerError } from '../../../src/errors.js';

describe('KeyQueue', () => {
  it('returns undefined when empty', () => {
    const queue = new KeyQueue<string>();

    expect(queue.take()).toBeUndefined();
  });

  it('gives out one item per key at a time', () => {
    const queue = new KeyQueue<string>();
    queue.push('123', 'CREATED');
    queue.push('123', 'PAID');

    expect(queue.take()).toEqual({ key: '123', item: 'CREATED' });
    expect(queue.take()).toBeUndefined(); // PAID waits for CREATED

    queue.done('123');
    expect(queue.take()).toEqual({ key: '123', item: 'PAID' });
  });

  it('gives out different keys at the same time', () => {
    const queue = new KeyQueue<string>();
    queue.push('123', 'CREATED');
    queue.push('456', 'CREATED');
    queue.push('789', 'CREATED');

    expect(queue.take()?.key).toBe('123');
    expect(queue.take()?.key).toBe('456');
    expect(queue.take()?.key).toBe('789');
    expect(queue.runningCount).toBe(3);
  });

  it('runs the orders example in key order', () => {
    const queue = new KeyQueue<string>();
    for (const [key, item] of [
      ['123', 'CREATED'],
      ['456', 'CREATED'],
      ['123', 'PAID'],
      ['789', 'CREATED'],
      ['456', 'PAID'],
      ['123', 'SHIPPED'],
    ] as const) {
      queue.push(key, item);
    }

    // round 1: one head per key
    const round1 = [queue.take(), queue.take(), queue.take(), queue.take()];
    expect(round1).toEqual([
      { key: '123', item: 'CREATED' },
      { key: '456', item: 'CREATED' },
      { key: '789', item: 'CREATED' },
      undefined,
    ]);

    // round 2
    queue.done('123');
    queue.done('456');
    queue.done('789');
    expect(queue.take()).toEqual({ key: '123', item: 'PAID' });
    expect(queue.take()).toEqual({ key: '456', item: 'PAID' });
    expect(queue.take()).toBeUndefined();

    // round 3
    queue.done('123');
    queue.done('456');
    expect(queue.take()).toEqual({ key: '123', item: 'SHIPPED' });
    queue.done('123');

    expect(queue.keyCount).toBe(0);
  });

  it('queues items pushed while their key is running', () => {
    const queue = new KeyQueue<string>();
    queue.push('123', 'PAID');
    queue.take();

    queue.push('123', 'SHIPPED'); // arrives while PAID runs
    expect(queue.take()).toBeUndefined();

    queue.done('123');
    expect(queue.take()).toEqual({ key: '123', item: 'SHIPPED' });
  });

  it('puts a finished key at the back of the line (fairness)', () => {
    const queue = new KeyQueue<string>();
    queue.push('123', 'CREATED');
    queue.push('123', 'PAID');
    queue.push('456', 'CREATED');

    queue.take(); // 123 CREATED
    queue.done('123'); // 123 is ready again, behind 456

    expect(queue.take()?.key).toBe('456');
    expect(queue.take()?.key).toBe('123');
  });

  it('deletes a key from memory once it is empty and done', () => {
    const queue = new KeyQueue<string>();
    queue.push('123', 'CREATED');
    expect(queue.keyCount).toBe(1);

    queue.take();
    expect(queue.keyCount).toBe(1); // still running

    queue.done('123');
    expect(queue.keyCount).toBe(0);
  });

  it('keeps the counts right', () => {
    const queue = new KeyQueue<string>();
    queue.push('123', 'CREATED');
    queue.push('123', 'PAID');
    queue.push('456', 'CREATED');
    expect(queue.waitingCount).toBe(3);

    queue.take();
    expect(queue.waitingCount).toBe(2);
    expect(queue.runningCount).toBe(1);
  });

  it('throws when done() is called for a key that is not running', () => {
    const queue = new KeyQueue<string>();

    expect(() => {
      queue.done('123');
    }).toThrow(ParallelConsumerError);
  });
});
