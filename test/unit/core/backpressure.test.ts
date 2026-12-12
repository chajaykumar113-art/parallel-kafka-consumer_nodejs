import { describe, expect, it } from 'vitest';
import { Backpressure } from '../../../src/core/backpressure.js';
import { ParallelConsumerError } from '../../../src/errors.js';

describe('Backpressure', () => {
  it('does nothing while the buffer is below the limit', () => {
    const bp = new Backpressure(10);

    expect(bp.update(0)).toBe('none');
    expect(bp.update(9)).toBe('none');
    expect(bp.paused).toBe(false);
  });

  it('pauses once the buffer reaches the limit, and only once', () => {
    const bp = new Backpressure(10);

    expect(bp.update(10)).toBe('pause');
    expect(bp.paused).toBe(true);
    expect(bp.update(12)).toBe('none'); // already paused: a fetched batch can overshoot
  });

  it('resumes only after draining to half (hysteresis)', () => {
    const bp = new Backpressure(10);
    bp.update(10);

    expect(bp.update(9)).toBe('none'); // still well above half
    expect(bp.update(6)).toBe('none');
    expect(bp.update(5)).toBe('resume');
    expect(bp.paused).toBe(false);
  });

  it('can pause again after resuming', () => {
    const bp = new Backpressure(4);
    bp.update(4);
    bp.update(2);

    expect(bp.update(4)).toBe('pause');
  });

  it('works with a limit of 1', () => {
    const bp = new Backpressure(1);

    expect(bp.update(1)).toBe('pause');
    expect(bp.update(0)).toBe('resume');
  });

  it.each([0, -5, 2.5, Number.NaN])('rejects a limit of %s', (limit) => {
    expect(() => new Backpressure(limit)).toThrow(ParallelConsumerError);
  });
});
