import { ParallelConsumerError } from '../errors.js';

/** What to do with fetching after the buffer size changed. */
export type BackpressureAction = 'pause' | 'resume' | 'none';

/**
 * Decides when to pause and resume fetching so memory stays bounded.
 *
 * - Pause once the buffered messages (queued + running) reach `maxBuffered`, or their bytes reach
 *   `maxBytes`.
 * - Resume once both have drained to half of their limit.
 *
 * The gap between the two (hysteresis) avoids flipping pause/resume on every message.
 * The limit is soft: a batch that is already fetched is still accepted, so the buffer can briefly
 * exceed it by up to one batch per partition.
 */
export class Backpressure {
  readonly #maxBuffered: number;
  readonly #resumeAt: number;
  readonly #maxBytes: number;
  readonly #resumeAtBytes: number;
  #paused = false;

  constructor(maxBuffered: number, maxBytes = Number.POSITIVE_INFINITY) {
    if (!Number.isInteger(maxBuffered) || maxBuffered < 1) {
      throw new ParallelConsumerError(
        `maxBuffered must be a whole number of at least 1, but got ${String(maxBuffered)}.`,
      );
    }
    this.#maxBuffered = maxBuffered;
    this.#resumeAt = Math.floor(maxBuffered / 2);
    if (maxBytes !== Number.POSITIVE_INFINITY && (!Number.isInteger(maxBytes) || maxBytes < 1)) {
      throw new ParallelConsumerError(
        `maxBytes must be a whole number of at least 1, but got ${String(maxBytes)}.`,
      );
    }
    this.#maxBytes = maxBytes;
    this.#resumeAtBytes = maxBytes / 2;
  }

  /** Report what is buffered now (messages and their bytes); returns what fetching should do. */
  update(buffered: number, bytes = 0): BackpressureAction {
    if (!this.#paused && (buffered >= this.#maxBuffered || bytes >= this.#maxBytes)) {
      this.#paused = true;
      return 'pause';
    }
    if (this.#paused && buffered <= this.#resumeAt && bytes <= this.#resumeAtBytes) {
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
