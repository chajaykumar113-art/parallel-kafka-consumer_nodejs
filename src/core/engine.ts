import { setTimeout as wait } from 'node:timers/promises';
import { HandlerTimeoutError, ParallelConsumerError } from '../errors.js';
import { Backpressure } from './backpressure.js';
import type { DeadLetterReason, DeadLetterRecord, DeadLetterSink } from './dead-letter.js';
import type {
  ClientAdapter,
  ConsumedMessage,
  OffsetToCommit,
  TopicPartition,
} from './client-adapter.js';
import { OffsetTracker } from './offset-tracker.js';
import { toQueueKey } from './queue-key.js';
import { RetryPolicy, type RetryOptions } from './retry.js';
import { Scheduler, type SettledResult } from './scheduler.js';

const DEFAULT_COMMIT_INTERVAL_MS = 5000;
const DEFAULT_MAX_BUFFERED_MESSAGES = 10_000;
const DEFAULT_RETRY: RetryOptions = { initialDelayMs: 1000, maxDelayMs: 30_000 };
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 30_000;

/** Details of one failed attempt, reported with the error. */
export interface AttemptInfo {
  /** Which attempt failed: 1 for the first try. */
  readonly attempt: number;
  /** Whether the message will be tried again. False on the last attempt and while stopping. */
  readonly willRetry: boolean;
}

/** What the handler gets besides the message, for one attempt. */
export interface AttemptContext {
  /** Aborted when the attempt runs longer than handlerTimeoutMs. Pass it on to cancel the work. */
  readonly signal: AbortSignal;
  /** 1 for the first try, 2 for the first retry, and so on. */
  readonly attempt: number;
}

/** What to do with later messages of a key whose message went to the DLQ (ADR 0004). */
export type KeyFailureMode = 'park-key' | 'continue';

/** A message was written to the dead-letter queue. */
export interface DeadLetterInfo {
  readonly message: ConsumedMessage;
  readonly reason: DeadLetterReason;
  readonly attempts: number;
}

/** Waits `ms`, or rejects early when `signal` aborts. Replaceable in tests. */
export type Sleep = (ms: number, signal: AbortSignal) => Promise<void>;

const realSleep: Sleep = async (ms, signal) => {
  await wait(ms, undefined, { signal });
};

export interface EngineOptions {
  readonly adapter: ClientAdapter;
  /** The most messages processed at the same time, across all partitions. */
  readonly concurrency: number;
  /** The user's handler for one message. */
  readonly handler: (message: ConsumedMessage, context: AttemptContext) => Promise<void> | void;
  /**
   * The longest one handler attempt may run, in milliseconds. Off when left out. A timed-out
   * attempt counts as failed, but its key's next attempt or message starts only once it settles.
   */
  readonly handlerTimeoutMs?: number;
  /** How often finished progress is committed. Default 5000 ms. */
  readonly commitIntervalMs?: number;
  /** Pause fetching once this many messages are queued or running. Default 10,000. */
  readonly maxBufferedMessages?: number;
  /** Backoff between retries of a failed message. Default 1 s doubling up to 30 s. */
  readonly retry?: Partial<RetryOptions>;
  /**
   * How many attempts a message gets before it goes to the DLQ. Default: unlimited without a DLQ,
   * 5 with one. A limited number needs `deadLetter`, otherwise the message would be skipped.
   */
  readonly maxAttempts?: number;
  /** Where messages go after their last attempt. */
  readonly deadLetter?: DeadLetterSink;
  /** What happens to later messages of a key after one went to the DLQ. Default park-key. */
  readonly onKeyFailure?: KeyFailureMode;
  /** A message was written to the DLQ. */
  readonly onDeadLetter?: (info: DeadLetterInfo) => void;
  /** Writing to the DLQ failed; it is retried and the commit point holds. */
  readonly onDeadLetterError?: (error: unknown, message: ConsumedMessage) => void;
  /** A handler attempt failed. Until it succeeds, the commit point holds at this message. */
  readonly onHandlerError: (error: unknown, message: ConsumedMessage, info: AttemptInfo) => void;
  /** A commit failed. The same offsets are tried again on the next commit. */
  readonly onCommitError: (error: unknown) => void;
  /** The longest stop() waits for running handlers. Default 30,000 ms. */
  readonly shutdownTimeoutMs?: number;
  /** stop() gave up waiting: this many handlers were still running. */
  readonly onShutdownTimeout?: (unfinished: number) => void;
  /** For tests: how to wait between retries and for handler timeouts. */
  readonly sleep?: Sleep;
}

/** The state the engine keeps for one owned partition. */
interface PartitionState extends TopicPartition {
  readonly tracker: OffsetTracker;
  lastCommitted: bigint | undefined;
  /** Queue keys whose messages go straight to the DLQ (ADR 0004). Reset on reassignment. */
  readonly parked: Set<string>;
}

/** One unit of work: a message plus the state of the partition it came from. */
interface Work {
  readonly message: ConsumedMessage;
  readonly state: PartitionState;
}

const partitionId = (tp: TopicPartition): string => `${tp.topic}\u0000${String(tp.partition)}`;

/**
 * Connects a client adapter to the scheduler and the offset trackers (a mediator).
 *
 * - Messages are queued by key and run in parallel, in order per key.
 * - Each partition has its own tracker; only its safe offset is ever committed.
 * - Re-delivered offsets (KafkaJS restarts fetching from the last commit after a rebalance)
 *   are skipped, and queued work of partitions this consumer lost is dropped (ADR 0006).
 * - Fetching pauses while too many messages are buffered, and resumes once they drain.
 * - A failed message is retried with backoff until it succeeds. Its key waits meanwhile, so the
 *   key's order holds; other keys keep running. Stopping cancels the waits.
 * - stop() starts no new messages, waits for running ones up to a time limit, then commits.
 * - With handlerTimeoutMs, an attempt that runs too long is aborted and counts as failed; its key
 *   waits until it really settles, because JavaScript cannot stop a running promise.
 * - With a DLQ, a message that fails maxAttempts times goes there, and later messages of its key
 *   follow it unprocessed (park-key) until the partition is reassigned (ADR 0004).
 *
 * The order guard is a separate module, added later.
 */
export class Engine {
  readonly #adapter: ClientAdapter;
  readonly #handler: EngineOptions['handler'];
  readonly #handlerTimeoutMs: number | undefined;
  readonly #onHandlerError: EngineOptions['onHandlerError'];
  readonly #onCommitError: EngineOptions['onCommitError'];
  readonly #commitIntervalMs: number;
  readonly #shutdownTimeoutMs: number;
  readonly #onShutdownTimeout: (unfinished: number) => void;
  readonly #scheduler: Scheduler<Work>;
  readonly #backpressure: Backpressure;
  readonly #retry: RetryPolicy;
  readonly #maxAttempts: number;
  readonly #deadLetter: DeadLetterSink | undefined;
  readonly #onKeyFailure: KeyFailureMode;
  readonly #onDeadLetter: (info: DeadLetterInfo) => void;
  readonly #onDeadLetterError: (error: unknown, message: ConsumedMessage) => void;
  readonly #sleep: Sleep;
  readonly #partitions = new Map<string, PartitionState>();
  /** Aborted by stop(): cancels waiting retries. */
  readonly #stopping = new AbortController();
  #timer: ReturnType<typeof setInterval> | undefined;
  #started = false;
  #stopped: Promise<void> | undefined;
  /** Commits run one after another; this is the latest one. */
  #commitChain: Promise<void> = Promise.resolve();

  constructor(options: EngineOptions) {
    const commitIntervalMs = options.commitIntervalMs ?? DEFAULT_COMMIT_INTERVAL_MS;
    if (!Number.isFinite(commitIntervalMs) || commitIntervalMs <= 0) {
      throw new ParallelConsumerError(
        `commitIntervalMs must be a positive number of milliseconds, but got ${String(commitIntervalMs)}.`,
      );
    }

    const shutdownTimeoutMs = options.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS;
    if (!Number.isFinite(shutdownTimeoutMs) || shutdownTimeoutMs < 0) {
      throw new ParallelConsumerError(
        `shutdownTimeoutMs must be zero or a positive number of milliseconds, but got ${String(shutdownTimeoutMs)}.`,
      );
    }
    this.#shutdownTimeoutMs = shutdownTimeoutMs;
    this.#onShutdownTimeout = options.onShutdownTimeout ?? (() => undefined);

    const { handlerTimeoutMs } = options;
    if (
      handlerTimeoutMs !== undefined &&
      (!Number.isFinite(handlerTimeoutMs) || handlerTimeoutMs <= 0)
    ) {
      throw new ParallelConsumerError(
        `handlerTimeoutMs must be a positive number of milliseconds, but got ${String(handlerTimeoutMs)}.`,
      );
    }
    this.#handlerTimeoutMs = handlerTimeoutMs;

    this.#adapter = options.adapter;
    this.#handler = options.handler;
    this.#onHandlerError = options.onHandlerError;
    this.#onCommitError = options.onCommitError;
    this.#commitIntervalMs = commitIntervalMs;
    this.#backpressure = new Backpressure(
      options.maxBufferedMessages ?? DEFAULT_MAX_BUFFERED_MESSAGES,
    );
    this.#retry = new RetryPolicy({ ...DEFAULT_RETRY, ...options.retry });
    const maxAttempts = options.maxAttempts ?? (options.deadLetter ? 5 : Number.POSITIVE_INFINITY);
    if (
      maxAttempts !== Number.POSITIVE_INFINITY &&
      (!Number.isInteger(maxAttempts) || maxAttempts < 1)
    ) {
      throw new ParallelConsumerError(
        `maxAttempts must be a whole number of at least 1, but got ${String(maxAttempts)}.`,
      );
    }
    if (Number.isFinite(maxAttempts) && !options.deadLetter) {
      throw new ParallelConsumerError(
        'maxAttempts needs a dead-letter queue: a message that gives up must go somewhere, ' +
          'otherwise it would be skipped.',
      );
    }
    this.#maxAttempts = maxAttempts;
    this.#deadLetter = options.deadLetter;
    this.#onKeyFailure = options.onKeyFailure ?? 'park-key';
    this.#onDeadLetter = options.onDeadLetter ?? (() => undefined);
    this.#onDeadLetterError = options.onDeadLetterError ?? (() => undefined);
    this.#sleep = options.sleep ?? realSleep;
    this.#scheduler = new Scheduler<Work>({
      concurrency: options.concurrency,
      process: (work, queueKey) => this.#process(work, queueKey),
      onSettled: (result) => {
        this.#settled(result);
      },
    });
  }

  /** Start consuming and committing. */
  async start(): Promise<void> {
    if (this.#started) {
      throw new ParallelConsumerError('The engine is already started.');
    }
    this.#started = true;

    await this.#adapter.start({
      onMessages: (messages) => {
        this.#onMessages(messages);
      },
      onAssignment: (partitions) => {
        this.#onAssignment(partitions);
      },
    });
    this.#timer = setInterval(() => {
      void this.commit();
    }, this.#commitIntervalMs);
  }

  /**
   * Stop gracefully. Calling it again returns the same shutdown.
   *
   * 1. Pause fetching and cancel waiting retries.
   * 2. Start no queued message: they stay unfinished and run again after a restart.
   * 3. Wait for running handlers, at most shutdownTimeoutMs.
   * 4. Commit the safe point, then leave the group.
   *
   * Handlers still running after the time limit are not committed; they run again after a restart.
   */
  stop(): Promise<void> {
    this.#stopped ??= this.#shutdown();
    return this.#stopped;
  }

  async #shutdown(): Promise<void> {
    if (!this.#started) {
      return;
    }
    this.#started = false;
    clearInterval(this.#timer);
    this.#timer = undefined;

    this.#adapter.pause([...this.#partitions.values()]);
    this.#stopping.abort();

    const finished = await this.#waitForRunning();
    if (!finished) {
      this.#onShutdownTimeout(this.#scheduler.inFlight);
    }
    await this.commit();
    await this.#adapter.stop();
  }

  /** Wait until no handler runs, or the shutdown time limit passes. True if all finished. */
  async #waitForRunning(): Promise<boolean> {
    const timeLimit = new AbortController();
    const idle = this.#scheduler.whenIdle().then(() => true);
    // ref: false so a pending time limit never keeps the process alive on its own.
    const timeout = wait(this.#shutdownTimeoutMs, false, { signal: timeLimit.signal, ref: false });
    try {
      return await Promise.race([idle, timeout]);
    } finally {
      timeLimit.abort();
      timeout.catch(() => undefined); // the aborted timer rejects; nothing to report
    }
  }

  /** Commit every partition whose safe offset moved since its last commit. */
  commit(): Promise<void> {
    this.#commitChain = this.#commitChain.then(() => this.#commitDue());
    return this.#commitChain;
  }

  async #commitDue(): Promise<void> {
    const due: { state: PartitionState; offset: bigint }[] = [];
    for (const state of this.#partitions.values()) {
      const offset = state.tracker.committableOffset;
      if (offset !== undefined && offset !== state.lastCommitted) {
        due.push({ state, offset });
      }
    }
    if (due.length === 0) {
      return;
    }

    const offsets: OffsetToCommit[] = due.map(({ state, offset }) => ({
      topic: state.topic,
      partition: state.partition,
      offset,
    }));
    try {
      await this.#adapter.commit(offsets);
      for (const { state, offset } of due) {
        state.lastCommitted = offset;
      }
    } catch (error) {
      this.#onCommitError(error);
    }
  }

  #onAssignment(partitions: readonly TopicPartition[]): void {
    const owned = new Set(partitions.map(partitionId));

    // Lost partitions: forget them; their queued work and retries stop in #process.
    for (const id of this.#partitions.keys()) {
      if (!owned.has(id)) {
        this.#partitions.delete(id);
      }
    }

    for (const tp of partitions) {
      const id = partitionId(tp);
      if (!this.#partitions.has(id)) {
        this.#partitions.set(id, {
          topic: tp.topic,
          partition: tp.partition,
          tracker: new OffsetTracker(),
          lastCommitted: undefined,
          parked: new Set(),
        });
        if (this.#backpressure.paused) {
          this.#adapter.pause([tp]); // the buffer is still full: do not fetch it yet
        }
      }
    }
  }

  #onMessages(messages: readonly ConsumedMessage[]): void {
    for (const message of messages) {
      const state = this.#partitions.get(partitionId(message));
      if (state === undefined) {
        continue; // not ours (any more)
      }

      const highest = state.tracker.highestTracked;
      if (highest !== undefined && message.offset <= highest) {
        continue; // re-delivered after a rebalance: already queued or done
      }

      state.tracker.track(message.offset);
      this.#scheduler.push(toQueueKey(message.key, message), { message, state });
    }
    this.#applyBackpressure();
  }

  /** Whether stop() has begun. */
  #isStopping(): boolean {
    return this.#stopping.signal.aborted;
  }

  /** Whether this consumer still owns the partition the work came from. */
  #owns(work: Work): boolean {
    return this.#partitions.get(partitionId(work.message)) === work.state;
  }

  /**
   * Run the handler until it succeeds, or until maxAttempts and then send it to the DLQ. The key
   * stays busy meanwhile, so its later messages wait. Rejects only when stopping interrupts it;
   * the message is then not marked done and runs again after a restart.
   */
  async #process(work: Work, queueKey: string): Promise<void> {
    if (this.#isStopping()) {
      throw new Error('not started: stopping'); // stays unfinished; runs again after a restart
    }
    if (!this.#owns(work)) {
      return; // the partition was lost: another consumer owns it now
    }
    if (work.state.parked.has(queueKey)) {
      await this.#sendToDeadLetter(work, { message: work.message, reason: 'parked', attempts: 0 });
      return;
    }

    for (let attempt = 1; ; attempt++) {
      if (!this.#owns(work)) {
        return;
      }
      const lastAttempt = attempt >= this.#maxAttempts;
      try {
        await this.#runAttempt(work.message, attempt, (error) => {
          const willRetry = !lastAttempt && !this.#isStopping(); // stopping can begin meanwhile
          this.#onHandlerError(error, work.message, { attempt, willRetry });
        });
        return;
      } catch (error) {
        if (this.#isStopping()) {
          throw error;
        }
        if (lastAttempt) {
          await this.#sendToDeadLetter(work, {
            message: work.message,
            reason: 'failed',
            attempts: attempt,
            error,
          });
          if (this.#onKeyFailure === 'park-key') {
            work.state.parked.add(queueKey);
          }
          return;
        }
        try {
          await this.#sleep(this.#retry.delayFor(attempt), this.#stopping.signal);
        } catch {
          throw error; // stopping cancelled the wait
        }
      }
    }
  }

  /**
   * Run the handler once. Reports a failure through `report` and rejects with it.
   *
   * With handlerTimeoutMs: when the limit passes first, the attempt's signal is aborted and the
   * timeout is reported at once. JavaScript cannot stop the running promise, so this then waits
   * until it settles before rejecting: the key stays busy, and no later work of the key overlaps it.
   */
  async #runAttempt(
    message: ConsumedMessage,
    attempt: number,
    report: (error: unknown) => void,
  ): Promise<void> {
    const attemptSignal = new AbortController();
    const run = (async () => {
      await this.#handler(message, { signal: attemptSignal.signal, attempt });
    })();

    const timeoutMs = this.#handlerTimeoutMs;
    if (timeoutMs === undefined) {
      try {
        await run;
      } catch (error) {
        report(error);
        throw error;
      }
      return;
    }

    const limit = new AbortController();
    const timedOut = this.#sleep(timeoutMs, limit.signal).then(() => true);
    let expired: boolean;
    try {
      expired = await Promise.race([run.then(() => false), timedOut]);
    } catch (error) {
      report(error); // the handler failed before the limit
      throw error;
    } finally {
      limit.abort();
      timedOut.catch(() => undefined); // the cancelled limit rejects; nothing to report
    }
    if (!expired) {
      return;
    }

    const timeout = new HandlerTimeoutError(timeoutMs);
    attemptSignal.abort(timeout);
    report(timeout);
    await run.catch(() => undefined); // its own result no longer counts: the attempt timed out
    throw timeout;
  }

  /** Write to the DLQ, retrying with backoff until it is stored. Rejects only when stopping. */
  async #sendToDeadLetter(work: Work, record: DeadLetterRecord): Promise<void> {
    const sink = this.#deadLetter;
    if (!sink) {
      throw new ParallelConsumerError('No dead-letter queue is configured.'); // ruled out in the constructor
    }
    for (let attempt = 1; ; attempt++) {
      if (!this.#owns(work)) {
        return;
      }
      try {
        await sink.send(record);
        this.#onDeadLetter({
          message: record.message,
          reason: record.reason,
          attempts: record.attempts,
        });
        return;
      } catch (error) {
        this.#onDeadLetterError(error, record.message);
        if (this.#isStopping()) {
          throw error;
        }
        try {
          await this.#sleep(this.#retry.delayFor(attempt), this.#stopping.signal);
        } catch {
          throw error;
        }
      }
    }
  }

  #settled(result: SettledResult<Work>): void {
    if (result.ok) {
      const { message, state } = result.item;
      state.tracker.markDone(message.offset);
    }
    // Not ok: stopping cancelled its retries or it was never started. It stays unfinished, so the
    // commit point holds and it runs again after a restart. Failures were reported in #process.
    this.#applyBackpressure();
  }

  /** Pause or resume fetching for every owned partition, based on how full the buffer is. */
  #applyBackpressure(): void {
    const action = this.#backpressure.update(this.#scheduler.inFlight + this.#scheduler.waiting);
    if (action === 'pause') {
      this.#adapter.pause([...this.#partitions.values()]);
    } else if (action === 'resume' && this.#started) {
      this.#adapter.resume([...this.#partitions.values()]);
    }
  }
}
