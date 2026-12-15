import { describe, expect, it } from 'vitest';
import { OrderGuardState, toSequence } from '../../../src/core/order-guard.js';

describe('OrderGuardState', () => {
  const loaded = (last?: bigint) => {
    const guard = new OrderGuardState<string>();
    guard.load('k', last);
    return guard;
  };

  it('takes the first event of a key without a known last value as the baseline', () => {
    const guard = loaded();
    expect(guard.classify('k', 7n)).toBe('run');
  });

  it('runs the next number, skips old ones, holds later ones', () => {
    const guard = loaded(4n);
    expect(guard.classify('k', 5n)).toBe('run');
    expect(guard.classify('k', 4n)).toBe('duplicate');
    expect(guard.classify('k', 2n)).toBe('duplicate');
    expect(guard.classify('k', 7n)).toBe('hold');
  });

  it('releases held events in sequence order as the gap fills', () => {
    const guard = loaded(1n);
    expect(guard.hold('k', 4n, 'four')).toBe(true); // first held: start the gap timer
    expect(guard.hold('k', 3n, 'three')).toBe(false);
    expect(guard.heldCount).toBe(2);
    expect(guard.takeNext('k')).toBeUndefined(); // 2 is still missing

    guard.accept('k', 2n);
    expect(guard.takeNext('k')).toEqual({ sequence: 3n, item: 'three' });
    guard.accept('k', 3n);
    expect(guard.takeNext('k')).toEqual({ sequence: 4n, item: 'four' });
    expect(guard.heldCount).toBe(0);
  });

  it('treats a second copy of a held event as a duplicate', () => {
    const guard = loaded(1n);
    guard.hold('k', 3n, 'three');
    expect(guard.classify('k', 3n)).toBe('duplicate');
  });

  it('gives all held events in order for escalation, and the number it waits for', () => {
    const guard = loaded(1n);
    guard.hold('k', 9n, 'nine');
    guard.hold('k', 3n, 'three');
    guard.hold('k', 5n, 'five');

    expect(guard.expected('k')).toBe(2n);
    expect(guard.keysWithGaps).toBe(1);
    expect(guard.takeAll('k').map((h) => h.item)).toEqual(['three', 'five', 'nine']);
    expect(guard.heldCount).toBe(0);
    expect(guard.keysWithGaps).toBe(0);
  });

  it('keeps keys apart and drains everything when the partition is lost', () => {
    const guard = new OrderGuardState<string>();
    guard.load('a', 1n);
    guard.load('b', 10n);
    guard.hold('a', 3n, 'a3');
    guard.hold('b', 12n, 'b12');

    expect(guard.classify('a', 2n)).toBe('run');
    expect(guard.classify('b', 11n)).toBe('run');
    expect(guard.drain().sort()).toEqual(['a3', 'b12']);
    expect(guard.heldCount).toBe(0);
  });

  it('loads each key once per assignment', () => {
    const guard = new OrderGuardState<string>();
    expect(guard.needsLoad('k')).toBe(true);
    guard.load('k', undefined);
    expect(guard.needsLoad('k')).toBe(false);
  });
});

describe('toSequence', () => {
  it('accepts whole numbers and bigints of at least 0, and undefined', () => {
    expect(toSequence(0)).toBe(0n);
    expect(toSequence(42)).toBe(42n);
    expect(toSequence(9_007_199_254_740_993n)).toBe(9_007_199_254_740_993n);
    expect(toSequence(undefined)).toBeUndefined();
  });

  it.each([-1, 1.5, Number.NaN, '3', null, -2n, {}])('rejects %s with an explanation', (value) => {
    expect(() => toSequence(value)).toThrow(/A sequence number must be a whole number/);
  });
});
