import { ParallelConsumerError } from '../errors.js';

/** An item handed out by {@link KeyQueue.take}, together with its key. */
export interface KeyedItem<T> {
  readonly key: string;
  readonly item: T;
}

/**
 * Per-key FIFO queues: the heart of key-ordered processing.
 *
 * - Items with the same key come out one at a time, in the order they were pushed.
 * - Items with different keys can be out at the same time.
 * - A key's queue is deleted as soon as it is empty and nothing of that key is running.
 *
 * It does not decide how many items run at once; that is the scheduler's job.
 */
export class KeyQueue<T> {
  /** Waiting items per key. */
  readonly #queues = new Map<string, T[]>();
  /** Keys whose current item has been taken and is not done yet. */
  readonly #running = new Set<string>();
  /** Keys that have a waiting item and are not running, in the order they became ready. */
  readonly #ready: string[] = [];
  #waitingCount = 0;

  /** Add an item to the end of its key's queue. */
  push(key: string, item: T): void {
    let queue = this.#queues.get(key);
    if (queue === undefined) {
      queue = [];
      this.#queues.set(key, queue);
    }
    queue.push(item);
    this.#waitingCount++;

    // First waiting item of a key that is not running: the key can be taken now.
    if (queue.length === 1 && !this.#running.has(key)) {
      this.#ready.push(key);
    }
  }

  /**
   * Take the next item whose key is not running, and mark that key as running.
   * Returns `undefined` when every waiting item belongs to a running key.
   */
  take(): KeyedItem<T> | undefined {
    const key = this.#ready.shift();
    if (key === undefined) {
      return undefined;
    }

    const queue = this.#queues.get(key);
    if (queue === undefined || queue.length === 0) {
      throw new ParallelConsumerError(`KeyQueue is inconsistent: ready key "${key}" has no items.`);
    }

    const item = queue.shift() as T;
    this.#running.add(key);
    this.#waitingCount--;
    return { key, item };
  }

  /** Mark the running item of `key` as finished, so the key's next item can be taken. */
  done(key: string): void {
    if (!this.#running.delete(key)) {
      throw new ParallelConsumerError(
        `KeyQueue.done("${key}") was called, but that key is not running.`,
      );
    }

    const queue = this.#queues.get(key);
    if (queue !== undefined && queue.length > 0) {
      this.#ready.push(key);
    } else {
      this.#queues.delete(key);
    }
  }

  /** Items waiting in queues (not running). */
  get waitingCount(): number {
    return this.#waitingCount;
  }

  /** Keys with an item currently running. */
  get runningCount(): number {
    return this.#running.size;
  }

  /** Keys currently held in memory (waiting or running). */
  get keyCount(): number {
    return this.#queues.size;
  }
}
