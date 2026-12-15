/**
 * The order guard's bookkeeping for one partition (ADR 0003): the last processed sequence number
 * per key, and events held back because an earlier sequence number is missing.
 *
 * It only decides; it never runs handlers or touches Kafka. The engine asks it what to do with
 * each event, runs what it is told, and reports back.
 */

/** What to do with an event, given its key's last processed sequence number. */
export type GuardVerdict = 'run' | 'duplicate' | 'hold';

/** An event waiting for the missing sequence numbers before it. */
export interface Held<T> {
  readonly sequence: bigint;
  readonly item: T;
}

interface KeyState<T> {
  /** Last processed sequence number; undefined until the key's first event or its loaded value. */
  last: bigint | undefined;
  /** Whether the last value was loaded (or found missing) for this assignment. */
  loaded: boolean;
  /** Held events by sequence number. */
  readonly held: Map<bigint, T>;
}

export class OrderGuardState<T> {
  readonly #keys = new Map<string, KeyState<T>>();
  #heldCount = 0;

  #state(key: string): KeyState<T> {
    let state = this.#keys.get(key);
    if (state === undefined) {
      state = { last: undefined, loaded: false, held: new Map() };
      this.#keys.set(key, state);
    }
    return state;
  }

  /** Whether the key's last sequence number still needs loading for this assignment. */
  needsLoad(key: string): boolean {
    return !this.#state(key).loaded;
  }

  /** Set the key's last processed sequence number as loaded from outside (undefined: unknown). */
  load(key: string, last: bigint | undefined): void {
    const state = this.#state(key);
    state.last = last;
    state.loaded = true;
  }

  /**
   * `run` when the event is the next one (or the key has no known last value yet: it becomes the
   * baseline), `duplicate` when it was processed or is already held, `hold` when numbers are
   * missing before it.
   */
  classify(key: string, sequence: bigint): GuardVerdict {
    const state = this.#state(key);
    if (state.held.has(sequence)) {
      return 'duplicate';
    }
    if (state.last === undefined || sequence === state.last + 1n) {
      return 'run';
    }
    return sequence <= state.last ? 'duplicate' : 'hold';
  }

  /** Record that the event with this sequence number is handled (processed or dead-lettered). */
  accept(key: string, sequence: bigint): void {
    this.#state(key).last = sequence;
  }

  /** Hold an event until the numbers before it arrive. True if it is the key's first held event. */
  hold(key: string, sequence: bigint, item: T): boolean {
    const { held } = this.#state(key);
    held.set(sequence, item);
    this.#heldCount++;
    return held.size === 1;
  }

  /** The held event that comes next, removed from the held set; undefined if it is not here. */
  takeNext(key: string): Held<T> | undefined {
    const state = this.#state(key);
    if (state.last === undefined) {
      return undefined;
    }
    const sequence = state.last + 1n;
    const item = state.held.get(sequence);
    if (item === undefined) {
      return undefined;
    }
    state.held.delete(sequence);
    this.#heldCount--;
    return { sequence, item };
  }

  /** Every held event of the key in sequence order, removed from the held set. */
  takeAll(key: string): Held<T>[] {
    const state = this.#state(key);
    const all = [...state.held]
      .map(([sequence, item]) => ({ sequence, item }))
      .sort((a, b) => (a.sequence < b.sequence ? -1 : 1));
    this.#heldCount -= state.held.size;
    state.held.clear();
    return all;
  }

  /** Every held event of every key, removed (the partition was lost). */
  drain(): T[] {
    const all: T[] = [];
    for (const state of this.#keys.values()) {
      all.push(...state.held.values());
      state.held.clear();
    }
    this.#heldCount = 0;
    return all;
  }

  /** How many events of the key are held. */
  heldFor(key: string): number {
    return this.#keys.get(key)?.held.size ?? 0;
  }

  /** The sequence number the key waits for: last + 1. */
  expected(key: string): bigint | undefined {
    const last = this.#keys.get(key)?.last;
    return last === undefined ? undefined : last + 1n;
  }

  /** How many events are held across all keys of the partition. */
  get heldCount(): number {
    return this.#heldCount;
  }

  /** How many keys have held events (a gap). */
  get keysWithGaps(): number {
    let count = 0;
    for (const state of this.#keys.values()) {
      if (state.held.size > 0) {
        count++;
      }
    }
    return count;
  }
}

/**
 * Turns what the user's `sequence` function returned into a bigint, or explains what is wrong.
 * Undefined means "this event carries no sequence number": it is not guarded.
 */
export function toSequence(value: unknown): bigint | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value === 'bigint' && value >= 0n) {
    return value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }
  const shown =
    typeof value === 'bigint'
      ? `${String(value)}n`
      : typeof value === 'number' || typeof value === 'boolean' || value === null
        ? String(value)
        : typeof value === 'string'
          ? JSON.stringify(value)
          : `a ${typeof value}`;
  throw new TypeError(
    `A sequence number must be a whole number of at least 0 (number or bigint), but got ${shown}.`,
  );
}
