import { describe, expect, it } from 'vitest';
import { OffsetTracker } from '../../../src/core/offset-tracker.js';
import { ParallelConsumerError } from '../../../src/errors.js';

function trackAll(tracker: OffsetTracker, offsets: bigint[]): void {
  for (const offset of offsets) {
    tracker.track(offset);
  }
}

describe('OffsetTracker', () => {
  it('has nothing to commit before anything is tracked', () => {
    expect(new OffsetTracker().committableOffset).toBeUndefined();
  });

  it('does not move past the first unfinished offset', () => {
    const tracker = new OffsetTracker();
    trackAll(tracker, [1000n, 1001n, 1002n]);

    expect(tracker.committableOffset).toBe(1000n); // nothing finished yet
  });

  it('commits the next offset to read once everything is finished', () => {
    const tracker = new OffsetTracker();
    trackAll(tracker, [1000n, 1001n, 1002n]);
    tracker.markDone(1000n);
    tracker.markDone(1001n);
    tracker.markDone(1002n);

    expect(tracker.committableOffset).toBe(1003n);
  });

  it('waits at a gap when messages finish out of order', () => {
    const tracker = new OffsetTracker();
    trackAll(tracker, [1000n, 1001n, 1002n, 1003n]);

    tracker.markDone(1001n);
    tracker.markDone(1003n);
    expect(tracker.committableOffset).toBe(1000n); // 1000 is still running

    tracker.markDone(1000n);
    expect(tracker.committableOffset).toBe(1002n); // 1002 is still running

    tracker.markDone(1002n);
    expect(tracker.committableOffset).toBe(1004n);
  });

  it('follows the PDF example: slow offset 2 holds the commit at 2', () => {
    const tracker = new OffsetTracker();
    trackAll(tracker, [0n, 1n, 2n, 3n, 4n]);
    tracker.markDone(0n);
    tracker.markDone(1n);
    tracker.markDone(3n);

    expect(tracker.committableOffset).toBe(2n);
  });

  it('handles holes in the offsets (compaction, transaction markers)', () => {
    const tracker = new OffsetTracker();
    trackAll(tracker, [1000n, 1002n, 1005n]); // 1001, 1003, 1004 do not exist

    tracker.markDone(1000n);
    expect(tracker.committableOffset).toBe(1002n);

    tracker.markDone(1002n);
    tracker.markDone(1005n);
    expect(tracker.committableOffset).toBe(1006n);
  });

  it('works with offsets beyond the safe integer range', () => {
    const tracker = new OffsetTracker();
    const big = 9_007_199_254_740_993n; // Number.MAX_SAFE_INTEGER + 2
    tracker.track(big);
    tracker.markDone(big);

    expect(tracker.committableOffset).toBe(big + 1n);
  });

  it('reports the highest tracked offset', () => {
    const tracker = new OffsetTracker();
    expect(tracker.highestTracked).toBeUndefined();

    trackAll(tracker, [5n, 7n]);
    tracker.markDone(7n);
    expect(tracker.highestTracked).toBe(7n);
  });

  it('counts unfinished offsets', () => {
    const tracker = new OffsetTracker();
    trackAll(tracker, [1n, 2n, 3n]);
    tracker.markDone(2n);

    expect(tracker.unfinishedCount).toBe(2);
  });

  it('stays correct across many offsets (memory compaction)', () => {
    const tracker = new OffsetTracker();
    for (let offset = 0n; offset < 5000n; offset++) {
      tracker.track(offset);
    }
    for (let offset = 0n; offset < 4000n; offset++) {
      tracker.markDone(offset);
    }

    expect(tracker.committableOffset).toBe(4000n);
    expect(tracker.unfinishedCount).toBe(1000);
  });

  it('rejects offsets tracked out of order or twice', () => {
    const tracker = new OffsetTracker();
    tracker.track(10n);

    expect(() => {
      tracker.track(10n);
    }).toThrow(ParallelConsumerError);
    expect(() => {
      tracker.track(9n);
    }).toThrow(ParallelConsumerError);
  });

  it('rejects marking an unknown or already finished offset', () => {
    const tracker = new OffsetTracker();
    tracker.track(10n);
    tracker.markDone(10n);

    expect(() => {
      tracker.markDone(10n);
    }).toThrow(ParallelConsumerError);
    expect(() => {
      tracker.markDone(99n);
    }).toThrow(ParallelConsumerError);
  });
});
