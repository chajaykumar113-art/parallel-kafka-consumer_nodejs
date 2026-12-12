import { describe, expect, it } from 'vitest';
import { RetryPolicy } from '../../../src/core/retry.js';
import { ParallelConsumerError } from '../../../src/errors.js';

describe('RetryPolicy', () => {
  const highest = () => 1; // the top of the jitter range
  const lowest = () => 0; // the bottom of the jitter range

  it('doubles the wait after each failure', () => {
    const policy = new RetryPolicy({ initialDelayMs: 100, maxDelayMs: 100_000 }, highest);

    expect([1, 2, 3, 4].map((n) => policy.delayFor(n))).toEqual([100, 200, 400, 800]);
  });

  it('never waits longer than maxDelayMs', () => {
    const policy = new RetryPolicy({ initialDelayMs: 1000, maxDelayMs: 30_000 }, highest);

    expect(policy.delayFor(5)).toBe(16_000);
    expect(policy.delayFor(6)).toBe(30_000); // 32,000 capped
    expect(policy.delayFor(60)).toBe(30_000); // no overflow after many failures
  });

  it('spreads waits between half and all of the backoff (jitter)', () => {
    expect(new RetryPolicy({ initialDelayMs: 100, maxDelayMs: 1000 }, lowest).delayFor(3)).toBe(
      200,
    );
    expect(new RetryPolicy({ initialDelayMs: 100, maxDelayMs: 1000 }, highest).delayFor(3)).toBe(
      400,
    );

    const real = new RetryPolicy({ initialDelayMs: 100, maxDelayMs: 1000 });
    for (let i = 0; i < 100; i++) {
      const delay = real.delayFor(3);
      expect(delay).toBeGreaterThanOrEqual(200);
      expect(delay).toBeLessThanOrEqual(400);
    }
  });

  it.each([0, -1, Number.NaN, Number.POSITIVE_INFINITY])('rejects initialDelayMs %s', (value) => {
    expect(() => new RetryPolicy({ initialDelayMs: value, maxDelayMs: 1000 })).toThrow(
      ParallelConsumerError,
    );
  });

  it('rejects a maxDelayMs below initialDelayMs', () => {
    expect(() => new RetryPolicy({ initialDelayMs: 1000, maxDelayMs: 500 })).toThrow(
      /retry\.maxDelayMs must be at least retry\.initialDelayMs/,
    );
  });
});
