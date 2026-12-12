import { ParallelConsumerError } from '../errors.js';

/** What to do with fetching after the buffer size changed. */
export type BackpressureAction = 'pause' | 'resume' | 'none';

/**
 * Decides when to pause and resume fetching so memory stays bounded.
 *
 * - Pause once the buffered messages (queued + running) reach `maxBuffered`.
 * - Resume once they drain to `resumeAt` (half of `maxBuffered` by default).
 *
 * The gap between the two (hysteresis) avoids flipping pause/resume on every message.
 * The limit is soft: a batch that is already fetched is still accepted, so the buffer can briefly
 * exceed it by up to one batch per partition.
 */
export class Backpressure {
  readonly #maxBuffered: number;
  readonly #resumeAt: number;
  #paused = false;

  constructor(maxBuffered: number) {
    if (!Number.isInteger(maxBuffered) || maxBuffered < 1) {
      throw new ParallelConsumerError(
        `maxBuffered must be a whole number of at least 1, but got ${String(maxBuffered)}.`,
      );
    }
    this.#maxBuffered = maxBuffered;
    this.#resumeAt = Math.floor(maxBuffered / 2);
  }

  /** Report the current number of buffered messages; returns what fetching should do. */
  update(buffered: number): BackpressureAction {
    if (!this.#paused && buffered >= this.#maxBuffered) {
      this.#paused = true;
      return 'pause';
    }
    if (this.#paused && buffered <= this.#resumeAt) {
      this.#paused = false;
      return 'resume';
    }
    return 'none';
  }

  /** Whether fetching is currently paused because the buffer is full. */
  get paused(): boolean {
    return this.#paused;
  }
}
