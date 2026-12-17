import { describe, expect, it } from 'vitest';
import { OffsetTracker } from '../../../src/core/offset-tracker.js';
import { Scheduler } from '../../../src/core/scheduler.js';

// Property tests: hundreds of random scenarios, each checked against a simple model of what must
// be true. Every scenario comes from a seed; a failure names its seed so it can be replayed.

/** Small seeded random number generator (mulberry32): the same seed gives the same scenario. */
function random(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4_294_967_296;
  };
}

const pick = <T>(rand: () => number, list: readonly T[]): T => {
  const item = list[Math.floor(rand() * list.length)];
  if (item === undefined) {
    throw new Error('empty list');
  }
  return item;
};

const flush = (): Promise<void> =>
  new Promise((resolve) => {
    setImmediate(resolve);
  });

describe('OffsetTracker with random finish order', () => {
  it.each([
    { seeds: 300, offsets: 60 },
    { seeds: 20, offsets: 3000 }, // crosses the internal compaction point several times
  ])(
    'commits exactly the first unfinished offset ($seeds seeds × $offsets offsets)',
    ({ seeds, offsets }) => {
      for (let seed = 1; seed <= seeds; seed++) {
        const rand = random(seed);
        const tracker = new OffsetTracker();

        // Increasing offsets with random holes (compaction, transaction markers).
        const tracked: bigint[] = [];
        let next = BigInt(Math.floor(rand() * 1000));
        for (let i = 0; i < offsets; i++) {
          tracked.push(next);
          next += rand() < 0.2 ? BigInt(2 + Math.floor(rand() * 5)) : 1n;
        }

        // Track and finish interleaved, finishing in random order.
        const open: bigint[] = [];
        const done = new Set<bigint>();
        let toTrack = 0;
        let firstOpenIndex = 0;
        while (done.size < tracked.length) {
          const offset = tracked[toTrack];
          if (offset !== undefined && (open.length === 0 || rand() < 0.5)) {
            tracker.track(offset);
            open.push(offset);
            toTrack++;
          } else {
            const index = Math.floor(rand() * open.length);
            const [finished] = open.splice(index, 1);
            if (finished === undefined) {
              throw new Error('nothing open');
            }
            tracker.markDone(finished);
            done.add(finished);
          }

          // Model: the first tracked offset not finished yet, or highest tracked + 1.
          while (firstOpenIndex < toTrack && done.has(tracked[firstOpenIndex] ?? -1n)) {
            firstOpenIndex++;
          }
          const last = tracked[toTrack - 1];
          const expected =
            firstOpenIndex < toTrack
              ? tracked[firstOpenIndex]
              : last === undefined
                ? undefined
                : last + 1n;
          if (tracker.committableOffset !== expected) {
            expect.fail(
              `seed ${String(seed)}: committable ${String(tracker.committableOffset)}, expected ${String(expected)}`,
            );
          }
        }
        expect(tracker.unfinishedCount).toBe(0);
      }
    },
  );
});

describe('Scheduler with random keys and finish order', () => {
  it('keeps every key in order, never overlaps a key, and respects the limit (200 seeds)', async () => {
    for (let seed = 1; seed <= 200; seed++) {
      const rand = random(seed);
      const concurrency = 1 + Math.floor(rand() * 8);
      const keys = Array.from({ length: 1 + Math.floor(rand() * 10) }, (_, i) => `k${String(i)}`);

      const running = new Map<string, () => void>(); // item -> finish it
      const runningKeys = new Set<string>();
      const started = new Map<string, number[]>(); // key -> sequence numbers in start order
      const pushed = new Map<string, number[]>();
      let settled = 0;
      let maxInFlight = 0;
      const problems: string[] = [];

      const scheduler = new Scheduler<{ key: string; seq: number; fail: boolean }>({
        concurrency,
        process: ({ key, seq, fail }) => {
          if (runningKeys.has(key)) {
            problems.push(`${key} overlapped`);
          }
          runningKeys.add(key);
          started.set(key, [...(started.get(key) ?? []), seq]);
          maxInFlight = Math.max(maxInFlight, running.size + 1);
          return new Promise<void>((resolve, reject) => {
            running.set(`${key}:${String(seq)}`, () => {
              runningKeys.delete(key);
              if (fail) {
                reject(new Error('random failure'));
              } else {
                resolve();
              }
            });
          });
        },
        onSettled: () => {
          settled++;
        },
      });

      const total = 20 + Math.floor(rand() * 60);
      let sent = 0;
      while (settled < total) {
        if (sent < total && (running.size === 0 || rand() < 0.5)) {
          const key = pick(rand, keys);
          const seq = (pushed.get(key)?.length ?? 0) + 1;
          pushed.set(key, [...(pushed.get(key) ?? []), seq]);
          scheduler.push(key, { key, seq, fail: rand() < 0.1 });
          sent++;
        } else {
          const ids = [...running.keys()];
          const id = pick(rand, ids);
          const finish = running.get(id);
          running.delete(id);
          finish?.();
          await flush();
        }
      }

      const context = `seed ${String(seed)}`;
      expect(problems, context).toEqual([]);
      expect(maxInFlight, context).toBeLessThanOrEqual(concurrency);
      expect(Object.fromEntries(started), context).toEqual(Object.fromEntries(pushed));
      expect(scheduler.inFlight + scheduler.waiting, context).toBe(0);
    }
  });
});
