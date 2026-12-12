import { ParallelConsumerError } from '../errors.js';

export interface RetryOptions {
  /** Wait before the first retry, in milliseconds. */
  readonly initialDelayMs: number;
  /** The longest wait between retries, in milliseconds. */
  readonly maxDelayMs: number;
}

/**
 * How long to wait before each retry: exponential backoff with jitter.
 *
 * The wait doubles after each failure (initial, 2×, 4×, …) up to `maxDelayMs`. Each wait is then
 * picked at random between half and all of that value, so many keys that failed at the same time
 * (for example when a database went down) do not all retry at the same instant.
 */
export class RetryPolicy {
  readonly #initialDelayMs: number;
  readonly #maxDelayMs: number;
  readonly #random: () => number;

  constructor(options: RetryOptions, random: () => number = Math.random) {
    const { initialDelayMs, maxDelayMs } = options;
    if (!Number.isFinite(initialDelayMs) || initialDelayMs <= 0) {
      throw new ParallelConsumerError(
        `retry.initialDelayMs must be a positive number of milliseconds, but got ${String(initialDelayMs)}.`,
      );
    }
    if (!Number.isFinite(maxDelayMs) || maxDelayMs < initialDelayMs) {
      throw new ParallelConsumerError(
        `retry.maxDelayMs must be at least retry.initialDelayMs (${String(initialDelayMs)}), but got ${String(maxDelayMs)}.`,
      );
    }
    this.#initialDelayMs = initialDelayMs;
    this.#maxDelayMs = maxDelayMs;
    this.#random = random;
  }

  /** The wait before the next try, after `failures` failed attempts (1 = after the first). */
  delayFor(failures: number): number {
    const exponent = Math.max(0, failures - 1);
    const base = Math.min(this.#maxDelayMs, this.#initialDelayMs * 2 ** exponent);
    return base / 2 + this.#random() * (base / 2);
  }
}
