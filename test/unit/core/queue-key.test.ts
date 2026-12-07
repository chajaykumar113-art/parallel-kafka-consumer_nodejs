import { describe, expect, it } from 'vitest';
import { toQueueKey, type MessageLocation } from '../../../src/core/queue-key.js';

const at = (offset: bigint, partition = 2, topic = 'order-events'): MessageLocation => ({
  topic,
  partition,
  offset,
});

describe('toQueueKey', () => {
  it('gives the same queue to every message of one key', () => {
    const created = toQueueKey(Buffer.from('123'), at(0n));
    const paid = toQueueKey(Buffer.from('123'), at(2n));

    expect(paid).toBe(created);
  });

  it('gives different keys different queues', () => {
    expect(toQueueKey(Buffer.from('123'), at(0n))).not.toBe(toQueueKey(Buffer.from('456'), at(1n)));
  });

  it('treats a string key and the same bytes as one key', () => {
    expect(toQueueKey('123', at(0n))).toBe(toQueueKey(Buffer.from('123'), at(5n)));
  });

  it('accepts a plain Uint8Array, including a view into a larger buffer', () => {
    const whole = new Uint8Array([0x78, 0x31, 0x32, 0x33, 0x78]); // "x123x"
    const view = whole.subarray(1, 4); // "123"

    expect(toQueueKey(view, at(0n))).toBe(toQueueKey('123', at(1n)));
  });

  it('never merges two different byte keys (no lossy UTF-8 decoding)', () => {
    const a = new Uint8Array([0xff]);
    const b = new Uint8Array([0xfe]);
    // As UTF-8 text both would become the same replacement character.
    expect(Buffer.from(a).toString('utf8')).toBe(Buffer.from(b).toString('utf8'));

    expect(toQueueKey(a, at(0n))).not.toBe(toQueueKey(b, at(1n)));
  });

  it('gives every null-key message its own queue (ADR 0005)', () => {
    expect(toQueueKey(null, at(7n))).not.toBe(toQueueKey(null, at(8n)));
    expect(toQueueKey(undefined, at(7n))).toBe(toQueueKey(null, at(7n)));
  });

  it('keeps an empty key as a real key, different from null', () => {
    const empty = new Uint8Array(0);

    expect(toQueueKey(empty, at(1n))).toBe(toQueueKey(empty, at(2n)));
    expect(toQueueKey(empty, at(1n))).not.toBe(toQueueKey(null, at(1n)));
  });

  it('never lets a null-key queue collide with a real key', () => {
    const nullQueue = toQueueKey(null, at(5n));
    const lookalike = toQueueKey(nullQueue, at(5n)); // a key whose text equals that queue id

    expect(lookalike).not.toBe(nullQueue);
  });

  it('separates the same key in different partitions or topics', () => {
    const base = toQueueKey('123', at(0n, 2, 'order-events'));

    expect(toQueueKey('123', at(0n, 1, 'order-events'))).not.toBe(base);
    expect(toQueueKey('123', at(0n, 2, 'payment-events'))).not.toBe(base);
  });

  it('separates null-key messages with the same offset in different partitions', () => {
    expect(toQueueKey(null, at(9n, 0))).not.toBe(toQueueKey(null, at(9n, 1)));
  });
});
