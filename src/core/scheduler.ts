import { ParallelConsumerError } from '../errors.js';
import { KeyQueue } from './key-queue.js';

/** The outcome of one processed item, reported through {@link SchedulerOptions.onSettled}. */
export type SettledResult<T> =
  | { readonly key: string; readonly item: T; readonly ok: true }
  | { readonly key: string; readonly item: T; readonly ok: false; readonly error: unknown };

export interface SchedulerOptions<T> {
  /** The most items processed at the same time, across all keys. A whole number of at least 1. */
  readonly concurrency: number;
  /** Processes one item. May return a promise; a thrown error or rejection is reported as a failure. */
  readonly process: (item: T, key: string) => Promise<void> | void;
  /** Called once per item after `process` finishes or fails. Must not throw. */
  readonly onSettled: (result: SettledResult<T>) => void;
}

/**
 * Runs items with a concurrency limit while keeping per-key order.
 *
 * - Different keys run at the same time, up to `concurrency`.
 * - Items of the same key never overlap and keep their push order.
 *
 * It only decides when an item runs. Retries, commits and logging are other modules' jobs:
 * they react to `onSettled`.
 */
export class Scheduler<T> {
  readonly #queue = new KeyQueue<T>();
  readonly #concurrency: number;
  readonly #process: SchedulerOptions<T>['process'];
  readonly #onSettled: SchedulerOptions<T>['onSettled'];
  #inFlight = 0;
  #idleWaiters: (() => void)[] = [];

  constructor(options: SchedulerOptions<T>) {
    if (!Number.isInteger(options.concurrency) || options.concurrency < 1) {
      throw new ParallelConsumerError(
        `concurrency must be a whole number of at least 1, but got ${String(options.concurrency)}.`,
      );
    }
    this.#concurrency = options.concurrency;
    this.#process = options.process;
    this.#onSettled = options.onSettled;
  }

  /** Queue an item; it starts as soon as its key is free and a slot is available. */
  push(key: string, item: T): void {
    this.#queue.push(key, item);
    this.#pump();
  }

  /** Items being processed right now. */
  get inFlight(): number {
    return this.#inFlight;
  }

  /** Items waiting for their key or for a free slot. */
  get waiting(): number {
    return this.#queue.waitingCount;
  }

  /** Resolves once nothing is waiting or running. */
  whenIdle(): Promise<void> {
    if (this.#isIdle()) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.#idleWaiters.push(resolve);
    });
  }

  #pump(): void {
    while (this.#inFlight < this.#concurrency) {
      const next = this.#queue.take();
      if (next === undefined) {
        break;
      }
      this.#inFlight++;
      void this.#run(next.key, next.item);
    }

    if (this.#isIdle()) {
      const waiters = this.#idleWaiters;
      this.#idleWaiters = [];
      for (const resolve of waiters) {
        resolve();
      }
    }
  }

  async #run(key: string, item: T): Promise<void> {
    let result: SettledResult<T>;
    try {
      await this.#process(item, key);
      result = { key, item, ok: true };
    } catch (error) {
      result = { key, item, ok: false, error };
    }

    this.#inFlight--;
    this.#queue.done(key);
    this.#onSettled(result);
    this.#pump();
  }

  #isIdle(): boolean {
    return this.#inFlight === 0 && this.#queue.waitingCount === 0;
  }
}
