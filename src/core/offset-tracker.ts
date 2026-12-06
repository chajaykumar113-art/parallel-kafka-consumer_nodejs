import { ParallelConsumerError } from '../errors.js';

/** Compact the internal list once this many finished offsets sit at its front. */
const COMPACT_AFTER = 1024;

/**
 * Tracks the offsets of one partition and works out the safe commit point.
 *
 * Messages may finish in any order, but Kafka keeps a single committed offset per
 * partition, and it may only move past messages that are finished. The committed
 * value is the next offset to read: the first unfinished offset, or the highest
 * tracked offset + 1 when everything is finished.
 *
 * Offsets do not have to be contiguous: compaction and transaction markers leave holes,
 * so only the offsets passed to {@link track} count.
 */
export class OffsetTracker {
  /** Tracked offsets in increasing order; entries before #head are finished. */
  #offsets: bigint[] = [];
  #head = 0;
  /** Tracked offsets that are not finished yet. */
  readonly #unfinished = new Set<bigint>();
  #highest: bigint | undefined;

  /** Start tracking an offset. Offsets must be tracked in increasing order. */
  track(offset: bigint): void {
    if (this.#highest !== undefined && offset <= this.#highest) {
      throw new ParallelConsumerError(
        `Offsets must be tracked in increasing order, but got ${String(offset)} after ${String(this.#highest)}.`,
      );
    }
    this.#offsets.push(offset);
    this.#unfinished.add(offset);
    this.#highest = offset;
  }

  /** Mark a tracked offset as finished (processed, or safely moved to the DLQ). */
  markDone(offset: bigint): void {
    if (!this.#unfinished.delete(offset)) {
      throw new ParallelConsumerError(
        `Offset ${String(offset)} cannot be marked done: it is not tracked, or it is already done.`,
      );
    }
    this.#advance();
  }

  /**
   * The offset to commit: the next offset to read after every finished message
   * before the first unfinished one. `undefined` while nothing is tracked.
   */
  get committableOffset(): bigint | undefined {
    if (this.#highest === undefined) {
      return undefined;
    }
    return this.#head < this.#offsets.length ? this.#offsets[this.#head] : this.#highest + 1n;
  }

  /** The highest offset tracked so far, or `undefined` while nothing is tracked. */
  get highestTracked(): bigint | undefined {
    return this.#highest;
  }

  /** Tracked offsets that are not finished yet. */
  get unfinishedCount(): number {
    return this.#unfinished.size;
  }

  #advance(): void {
    while (this.#head < this.#offsets.length) {
      const offset = this.#offsets[this.#head] as bigint;
      if (this.#unfinished.has(offset)) {
        break;
      }
      this.#head++;
    }

    // Drop finished offsets from the front now and then, so memory stays flat.
    if (this.#head >= COMPACT_AFTER && this.#head * 2 >= this.#offsets.length) {
      this.#offsets = this.#offsets.slice(this.#head);
      this.#head = 0;
    }
  }
}
