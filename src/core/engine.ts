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
import { delayedAttemptOf, dueAtOf, type DelaySink } from './delay-retry.js';
import { OffsetTracker } from './offset-tracker.js';
import { OrderGuardState, toSequence } from './order-guard.js';
import { queueKeyFor, type OrderingMode } from './queue-key.js';
import { RetryPolicy, type RetryOptions } from './retry.js';
import { Scheduler, type SettledResult } from './scheduler.js';

const DEFAULT_COMMIT_INTERVAL_MS = 5000;
const DEFAULT_MAX_BUFFERED_MESSAGES = 10_000;
const DEFAULT_RETRY: RetryOptions = { initialDelayMs: 1000, maxDelayMs: 30_000 };
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 30_000;
const DEFAULT_GAP_TIMEOUT_MS = 30_000;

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
  /**
   * A stable id for the message: `topic-partition-offset`. The same on every attempt and after a
   * restart or rebalance, so it can serve as an idempotency key.
   */
  readonly messageId: string;
}

/** The stable id of a message: topic, partition and offset (unique within a Kafka cluster). */
export const messageIdOf = (message: ConsumedMessage): string =>
  `${message.topic}-${String(message.partition)}-${String(message.offset)}`;

/** What to do with later messages of a key whose message went to the DLQ (ADR 0004). */
export type KeyFailureMode = 'park-key' | 'continue';

/** A message was written to the dead-letter queue. */
export interface DeadLetterInfo {
  readonly message: ConsumedMessage;
  readonly reason: DeadLetterReason;
  readonly attempts: number;
}

/** The order guard's settings (ADR 0003). */
export interface OrderGuardOptions {
  /**
   * The event's per-key sequence number: a whole number (number or bigint), or undefined when the
   * event carries none (then it is not guarded).
   */
  readonly sequence: (message: ConsumedMessage) => unknown;
  /**
   * The last sequence number processed for a key, from your own store; null or undefined when
   * unknown. Called once per key after each assignment. Without it, the first event seen for a
   * key is the baseline.
   */
  readonly getLastSequence?: (key: string, partition: TopicPartition) => unknown;
  /** How long a key waits for a missing sequence number before its held events go to the DLQ. */
  readonly gapTimeoutMs?: number;
}

/** A key's gap was not filled in time: its held events went to the DLQ and the key is parked. */
export interface GapInfo extends TopicPartition {
  /** The message key, as text. */
  readonly key: string;
  /** The sequence number the key was waiting for. */
  readonly expected: bigint;
  /** The lowest sequence number that was held. */
  readonly got: bigint;
  /** How many held events went to the DLQ. */
  readonly held: number;
}

/** Retries that wait in a delay topic instead of memory (ADR 0015). */
export interface DelayRetryOptions {
  /** The delay topic. The consumer must be subscribed to it too. */
  readonly topic: string;
  /** How long a message waits there before it runs again. */
  readonly delayMs: number;
  /** Delayed rounds before the message goes to the DLQ. */
  readonly attempts: number;
  /** Writes messages to the delay topic. */
  readonly sink: DelaySink;
}

/** Per-partition numbers in a metrics snapshot. */
export interface PartitionMetrics extends TopicPartition {
  /** The last offset committed by this consumer, if any. */
  readonly committedOffset: bigint | undefined;
  /** The offset that would be committed now: the first unfinished one, or the next to read. */
  readonly safeOffset: bigint | undefined;
  /** Messages of the partition that are queued, running or held. */
  readonly unfinished: number;
  /** The partition's end offset at the last fetch, if known. */
  readonly highWatermark: bigint | undefined;
  /** highWatermark - safeOffset: messages not yet finished or not yet fetched. */
  readonly lag: bigint | undefined;
  /** Keys whose messages go straight to the DLQ. */
  readonly parkedKeys: number;
  /** Order guard: keys waiting for a missing sequence number. */
  readonly keysWithGaps: number;
}

/** A snapshot of what the engine is doing, and counters since it started. */
export interface EngineMetrics {
  /** Handlers running now. */
  readonly running: number;
  /** Messages waiting for their key or a free slot. */
  readonly queued: number;
  /** Order guard: events held until a missing sequence number arrives. */
  readonly held: number;
  /** Delay topic: fetched messages waiting for their due time. */
  readonly delayed: number;
  /** Bytes of the queued, running and held messages. */
  readonly bufferedBytes: number;
  /** Whether fetching is paused because the buffer is full. */
  readonly paused: boolean;
  /** Messages whose handler succeeded. */
  readonly processed: number;
  /** Handler attempts that failed (each retry counts). */
  readonly failedAttempts: number;
  /** Messages written to the DLQ, by reason. */
  readonly deadLettered: Readonly<Record<DeadLetterReason, number>>;
  /** Messages written to the delay topic. */
  readonly sentToDelayTopic: number;
  /** Order guard: events skipped because their sequence number was already processed. */
  readonly duplicatesSkipped: number;
  /** Order guard: gaps that timed out. */
  readonly gapsTimedOut: number;
  /** Successful commits, and failed ones. */
  readonly commits: number;
  readonly commitErrors: number;
  /** Assignment changes (group joins and rebalances). */
  readonly rebalances: number;
  readonly partitions: readonly PartitionMetrics[];
}

/** Why the order guard could not decide about a message. */
export type GuardFailure = 'invalid-sequence' | 'lookup-failed';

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
  /** Pause fetching once the queued or running messages take this many bytes. Default: no limit. */
  readonly maxBufferedBytes?: number;
  /** Backoff between retries of a failed message. Default 1 s doubling up to 30 s. */
  readonly retry?: Partial<RetryOptions>;
  /**
   * How many attempts a message gets before it goes to the DLQ. Default: unlimited without a DLQ,
   * 5 with one. A limited number needs `deadLetter`, otherwise the message would be skipped.
   */
  readonly maxAttempts?: number;
  /**
   * Decides whether a failed attempt is worth retrying. False sends the message to the DLQ at
   * once (needs `deadLetter`). Default: every error is retried. If it throws, the error is retried.
   */
  readonly isRetryable?: (error: unknown) => boolean;
  /** Where messages go after their last attempt. */
  readonly deadLetter?: DeadLetterSink;
  /** Which messages must run one after another. Default `key`. */
  readonly ordering?: OrderingMode;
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
  /** Guard per-key sequence numbers (ADR 0003). Needs ordering 'key' and a DLQ. */
  readonly orderGuard?: OrderGuardOptions;
  /** A gap timed out (order guard). */
  readonly onGap?: (info: GapInfo) => void;
  /** The order guard could not read a sequence number or load a key's last one. */
  readonly onGuardError?: (error: unknown, message: ConsumedMessage, failure: GuardFailure) => void;
  /** Retries through a delay topic. Needs a DLQ, and ordering 'none' or onKeyFailure 'continue'. */
  readonly delayRetry?: DelayRetryOptions;
  /** For tests: the clock, in epoch milliseconds. */
  readonly now?: () => number;
  /** For tests: how to wait between retries, for handler timeouts and gap timeouts. */
  readonly sleep?: Sleep;
}

/** The state the engine keeps for one owned partition. */
interface PartitionState extends TopicPartition {
  readonly tracker: OffsetTracker;
  lastCommitted: bigint | undefined;
  /** Queue keys whose messages go straight to the DLQ (ADR 0004). Reset on reassignment. */
  readonly parked: Set<string>;
  /** Order guard: last sequence numbers and held events per key (ADR 0003). */
  readonly guard: OrderGuardState<Work>;
  /** Order guard: the running gap timer of each key with held events. */
  readonly gapTimers: Map<string, AbortController>;
  /** The partition's end offset at the last fetch, if the client reports it. */
  highWatermark: bigint | undefined;
  /** Delay topic: fetched messages that are not due yet, in due order (not in the scheduler). */
  readonly notDue: Work[];
  /** Delay topic: the timer that releases them; the partition is paused meanwhile. */
  dueTimer: AbortController | undefined;
}

/** One unit of work: a message plus the state of the partition it came from. */
interface Work {
  readonly message: ConsumedMessage;
  readonly state: PartitionState;
  /** Held by the order guard: it left the scheduler but is not finished. */
  held?: boolean;
  /** Not a message to run: check the key's gap timeout (runs in the key's slot). */
  readonly escalate?: boolean;
}

/** A message key as text, for the user (getLastSequence, gap events). */
const keyText = (message: ConsumedMessage): string =>
  message.key === null ? '' : Buffer.from(message.key).toString('utf8');

const partitionId = (tp: TopicPartition): string => `${tp.topic}\u0000${String(tp.partition)}`;

/**
 * Connects a client adapter to the scheduler and the offset trackers (a mediator).
 *
 * - Messages are queued by key and run in parallel, in order per key.
 * - Each partition has its own tracker; only its safe offset is ever committed.
 * - Re-delivered offsets (KafkaJS restarts fetching from the last commit after a rebalance)
 *   are skipped, and queued work of partitions this consumer lost is dropped (ADR 0006). Their
 *   finished work gets a best-effort farewell commit first (ADR 0010).
 * - Fetching pauses while too many messages are buffered, and resumes once they drain.
 * - A failed message is retried with backoff until it succeeds. Its key waits meanwhile, so the
 *   key's order holds; other keys keep running. Stopping cancels the waits.
 * - stop() starts no new messages, waits for running ones up to a time limit, then commits.
 * - With handlerTimeoutMs, an attempt that runs too long is aborted and counts as failed; its key
 *   waits until it really settles, because JavaScript cannot stop a running promise.
 * - With a DLQ, a message whose error isRetryable rejects goes there at once.
 * - With a DLQ, a message that fails maxAttempts times goes there, and later messages of its key
 *   follow it unprocessed (park-key) until the partition is reassigned (ADR 0004).
 *
 * - With an order guard, events of a key run in per-key sequence order: duplicates are skipped,
 *   early events are held until the missing ones arrive, and a gap that lasts gapTimeoutMs sends
 *   the held events to the DLQ and parks the key (ADR 0003).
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
  /** Bytes of the messages queued or running. */
  #bufferedBytes = 0;
  readonly #retry: RetryPolicy;
  readonly #maxAttempts: number;
  readonly #isRetryable: ((error: unknown) => boolean) | undefined;
  readonly #deadLetter: DeadLetterSink | undefined;
  readonly #onKeyFailure: KeyFailureMode;
  readonly #ordering: OrderingMode;
  readonly #onDeadLetter: (info: DeadLetterInfo) => void;
  readonly #onDeadLetterError: (error: unknown, message: ConsumedMessage) => void;
  readonly #sleep: Sleep;
  readonly #orderGuard: OrderGuardOptions | undefined;
  readonly #gapTimeoutMs: number;
  readonly #onGap: (info: GapInfo) => void;
  readonly #onGuardError: NonNullable<EngineOptions['onGuardError']>;
  /** Events held by the order guard, across partitions (they count toward the buffer). */
  #held = 0;
  readonly #delayRetry: DelayRetryOptions | undefined;
  readonly #now: () => number;
  /** Delay topic: messages waiting for their due time, across partitions. */
  #delayed = 0;
  #sentToDelay = 0;
  /** Order guard: events skipped as duplicates, and gaps that timed out. */
  #duplicates = 0;
  #gaps = 0;
  /** Counters for metrics(). */
  #processed = 0;
  #failedAttempts = 0;
  readonly #deadLettered: Record<DeadLetterReason, number> = { failed: 0, parked: 0, gap: 0 };
  #commits = 0;
  #commitErrors = 0;
  #rebalances = 0;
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
      options.maxBufferedBytes,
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
    if (options.isRetryable !== undefined && !options.deadLetter) {
      throw new ParallelConsumerError(
        'isRetryable needs a dead-letter queue: a message whose error is not retryable must go ' +
          'somewhere, otherwise it would be skipped.',
      );
    }
    this.#maxAttempts = maxAttempts;
    this.#isRetryable = options.isRetryable;
    this.#deadLetter = options.deadLetter;
    this.#onKeyFailure = options.onKeyFailure ?? 'park-key';
    this.#ordering = options.ordering ?? 'key';
    this.#onDeadLetter = options.onDeadLetter ?? (() => undefined);
    this.#onDeadLetterError = options.onDeadLetterError ?? (() => undefined);
    this.#sleep = options.sleep ?? realSleep;
    this.#delayRetry = options.delayRetry;
    this.#now = options.now ?? Date.now;
    const delay = options.delayRetry;
    if (delay) {
      if (!options.deadLetter) {
        throw new ParallelConsumerError(
          'delayRetry needs a dead-letter queue: a message that fails every delayed round must go somewhere.',
        );
      }
      if (this.#ordering === 'key' && (options.onKeyFailure ?? 'park-key') === 'park-key') {
        throw new ParallelConsumerError(
          "delayRetry cannot keep key order: use ordering 'none' or onKeyFailure 'continue'.",
        );
      }
      if (options.orderGuard) {
        throw new ParallelConsumerError(
          'delayRetry cannot be used with orderGuard: a retried event would be skipped as a duplicate.',
        );
      }
      if (!Number.isFinite(delay.delayMs) || delay.delayMs <= 0) {
        throw new ParallelConsumerError(
          'delayRetry.delayMs must be a positive number of milliseconds.',
        );
      }
      if (!Number.isInteger(delay.attempts) || delay.attempts < 1) {
        throw new ParallelConsumerError(
          'delayRetry.attempts must be a whole number of at least 1.',
        );
      }
    }
    this.#orderGuard = options.orderGuard;
    this.#gapTimeoutMs = options.orderGuard?.gapTimeoutMs ?? DEFAULT_GAP_TIMEOUT_MS;
    this.#onGap = options.onGap ?? (() => undefined);
    this.#onGuardError = options.onGuardError ?? (() => undefined);
    if (options.orderGuard) {
      if (typeof options.orderGuard.sequence !== 'function') {
        throw new ParallelConsumerError('orderGuard.sequence must be a function.');
      }
      if (!options.deadLetter) {
        throw new ParallelConsumerError(
          'orderGuard needs a dead-letter queue: events of a gap that never closes must go somewhere.',
        );
      }
      if (this.#ordering !== 'key') {
        throw new ParallelConsumerError(
          "orderGuard needs ordering 'key': sequence numbers are per key.",
        );
      }
      if (!Number.isFinite(this.#gapTimeoutMs) || this.#gapTimeoutMs <= 0) {
        throw new ParallelConsumerError(
          `orderGuard.gapTimeoutMs must be a positive number of milliseconds, but got ${String(this.#gapTimeoutMs)}.`,
        );
      }
    }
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

  /**
   * A farewell commit for partitions this consumer just lost (ADR 0010): what is finished is
   * committed, so the new owner does not run it again. It only succeeds if it reaches Kafka before
   * the group's new generation exists; a late commit is rejected, which is expected and not
   * reported (the new owner then starts from the last regular commit, at-least-once as always).
   */
  #commitLost(states: readonly PartitionState[]): Promise<void> {
    this.#commitChain = this.#commitChain.then(async () => {
      const offsets: OffsetToCommit[] = [];
      for (const state of states) {
        const offset = state.tracker.committableOffset;
        if (offset !== undefined && offset !== state.lastCommitted) {
          offsets.push({ topic: state.topic, partition: state.partition, offset });
        }
      }
      if (offsets.length === 0) {
        return;
      }
      try {
        await this.#adapter.commit(offsets);
      } catch {
        // Too late: the group already moved on. Nothing is lost; the new owner re-runs from the
        // last regular commit.
      }
    });
    return this.#commitChain;
  }

  /** A snapshot of the engine's state and its counters since start. Cheap: O(partitions). */
  metrics(): EngineMetrics {
    const partitions: PartitionMetrics[] = [];
    for (const state of this.#partitions.values()) {
      const safeOffset = state.tracker.committableOffset;
      partitions.push({
        topic: state.topic,
        partition: state.partition,
        committedOffset: state.lastCommitted,
        safeOffset,
        unfinished: state.tracker.unfinishedCount,
        highWatermark: state.highWatermark,
        lag:
          state.highWatermark === undefined
            ? undefined
            : state.highWatermark - (safeOffset ?? state.lastCommitted ?? state.highWatermark),
        parkedKeys: state.parked.size,
        keysWithGaps: state.guard.keysWithGaps,
      });
    }
    return {
      running: this.#scheduler.inFlight,
      queued: this.#scheduler.waiting,
      held: this.#held,
      delayed: this.#delayed,
      bufferedBytes: this.#bufferedBytes,
      paused: this.#backpressure.paused,
      processed: this.#processed,
      failedAttempts: this.#failedAttempts,
      deadLettered: { ...this.#deadLettered },
      sentToDelayTopic: this.#sentToDelay,
      duplicatesSkipped: this.#duplicates,
      gapsTimedOut: this.#gaps,
      commits: this.#commits,
      commitErrors: this.#commitErrors,
      rebalances: this.#rebalances,
      partitions,
    };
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
      this.#commits++;
      for (const { state, offset } of due) {
        state.lastCommitted = offset;
      }
    } catch (error) {
      this.#commitErrors++;
      this.#onCommitError(error);
    }
  }

  #onAssignment(partitions: readonly TopicPartition[]): void {
    const owned = new Set(partitions.map(partitionId));
    this.#rebalances++;

    // Lost partitions: forget them; their queued work and retries stop in #process.
    const lost: PartitionState[] = [];
    for (const [id, state] of this.#partitions) {
      if (!owned.has(id)) {
        lost.push(state);
        this.#partitions.delete(id);
        this.#releaseGuardState(state);
      }
    }
    if (lost.length > 0) {
      void this.#commitLost(lost);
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
          guard: new OrderGuardState<Work>(),
          gapTimers: new Map(),
          highWatermark: undefined,
          notDue: [],
          dueTimer: undefined,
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

      if (message.highWatermark !== undefined) {
        state.highWatermark = message.highWatermark;
      }
      state.tracker.track(message.offset);
      this.#bufferedBytes += message.size ?? 0;
      const work: Work = { message, state };
      if (
        this.#delayRetry !== undefined &&
        message.topic === this.#delayRetry.topic &&
        (state.notDue.length > 0 || dueAtOf(message) > this.#now())
      ) {
        state.notDue.push(work); // waits outside the scheduler: it holds no concurrency slot
        this.#delayed++;
        this.#scheduleDue(state);
        continue;
      }
      this.#scheduler.push(queueKeyFor(this.#ordering, message.key, message), work);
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
   * Process one unit of work in its key's slot: the order guard decides first (when on), then the
   * message runs through #execute. Rejects only when stopping interrupts it; the message is then not
   * marked done and runs again after a restart.
   */
  async #process(work: Work, queueKey: string): Promise<void> {
    if (this.#isStopping()) {
      throw new Error('not started: stopping'); // stays unfinished; runs again after a restart
    }
    if (!this.#owns(work)) {
      return; // the partition was lost: another consumer owns it now
    }
    if (work.escalate === true) {
      await this.#escalateGap(work, queueKey);
      return;
    }
    const guard = this.#orderGuard;
    if (guard === undefined || work.message.key === null || work.state.parked.has(queueKey)) {
      await this.#execute(work, queueKey);
      return;
    }

    let sequence: bigint | undefined;
    try {
      sequence = toSequence(guard.sequence(work.message));
    } catch (error) {
      // Without a valid sequence number the event cannot be ordered: it goes to the DLQ.
      this.#onGuardError(error, work.message, 'invalid-sequence');
      await this.#sendToDeadLetter(work, {
        message: work.message,
        reason: 'failed',
        attempts: 0,
        error,
      });
      if (this.#onKeyFailure === 'park-key') {
        work.state.parked.add(queueKey);
      }
      return;
    }
    if (sequence === undefined) {
      await this.#execute(work, queueKey); // the event carries no sequence number: not guarded
      return;
    }

    await this.#loadLastSequence(work, queueKey);
    const { guard: state } = work.state;
    switch (state.classify(queueKey, sequence)) {
      case 'duplicate':
        this.#duplicates++;
        return; // already processed (or already held): finished without running
      case 'hold':
        work.held = true;
        this.#held++;
        if (state.hold(queueKey, sequence, work)) {
          this.#startGapTimer(work, queueKey);
        }
        return;
      case 'run':
        await this.#execute(work, queueKey);
        state.accept(queueKey, sequence);
        await this.#releaseHeld(work.state, queueKey);
    }
  }

  /**
   * Run the handler until it succeeds, or until maxAttempts and then send it to the DLQ. The key
   * stays busy meanwhile, so its later messages wait. Rejects only when stopping interrupts it.
   */
  async #execute(work: Work, queueKey: string): Promise<void> {
    if (!this.#owns(work)) {
      return;
    }
    if (work.state.parked.has(queueKey)) {
      await this.#sendToDeadLetter(work, { message: work.message, reason: 'parked', attempts: 0 });
      return;
    }

    for (let attempt = 1; ; attempt++) {
      if (!this.#owns(work)) {
        return;
      }
      const outcome = { giveUp: false, delay: false };
      try {
        await this.#runAttempt(work.message, attempt, (error) => {
          this.#failedAttempts++;
          const retryable = this.#retryable(error);
          outcome.giveUp = attempt >= this.#maxAttempts || !retryable;
          outcome.delay = outcome.giveUp && retryable && this.#canDelay(work.message);
          // stopping can begin meanwhile
          const willRetry = (!outcome.giveUp || outcome.delay) && !this.#isStopping();
          this.#onHandlerError(error, work.message, { attempt, willRetry });
        });
        this.#processed++;
        return;
      } catch (error) {
        if (this.#isStopping()) {
          throw error;
        }
        if (outcome.delay) {
          await this.#sendToDelayTopic(work, error);
          return;
        }
        if (outcome.giveUp) {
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
   * Load the key's last processed sequence number once per assignment, through getLastSequence.
   * A failing lookup is reported and retried with backoff (the key waits); it never guesses.
   */
  async #loadLastSequence(work: Work, queueKey: string): Promise<void> {
    const { guard } = work.state;
    if (!guard.needsLoad(queueKey)) {
      return;
    }
    const lookup = this.#orderGuard?.getLastSequence;
    if (lookup === undefined) {
      guard.load(queueKey, undefined); // the first event seen is the baseline
      return;
    }
    const { topic, partition } = work.state;
    for (let attempt = 1; ; attempt++) {
      try {
        const last: unknown = await lookup(keyText(work.message), { topic, partition });
        guard.load(queueKey, toSequence(last ?? undefined));
        return;
      } catch (error) {
        this.#onGuardError(error, work.message, 'lookup-failed');
        try {
          await this.#sleep(this.#retry.delayFor(attempt), this.#stopping.signal);
        } catch {
          throw error; // stopping cancelled the wait
        }
        if (!this.#owns(work)) {
          return;
        }
      }
    }
  }

  /** Run the key's held events that are next in sequence, one after another, in the key's slot. */
  async #releaseHeld(state: PartitionState, queueKey: string): Promise<void> {
    for (;;) {
      const next = state.guard.takeNext(queueKey);
      if (next === undefined) {
        break;
      }
      this.#held--;
      await this.#execute(next.item, queueKey);
      state.guard.accept(queueKey, next.sequence);
      this.#finishHeld(next.item);
    }
    if (state.guard.heldFor(queueKey) === 0) {
      state.gapTimers.get(queueKey)?.abort(); // the gap closed
      state.gapTimers.delete(queueKey);
    }
  }

  /** A held event is handled: it is done, and leaves the buffer. */
  #finishHeld(work: Work): void {
    work.held = false;
    this.#bufferedBytes -= work.message.size ?? 0;
    work.state.tracker.markDone(work.message.offset);
    this.#applyBackpressure();
  }

  /** Start the key's gap timer. When it fires, the check runs in the key's own slot. */
  #startGapTimer(work: Work, queueKey: string): void {
    const timer = new AbortController();
    work.state.gapTimers.set(queueKey, timer);
    const signal = AbortSignal.any([timer.signal, this.#stopping.signal]);
    this.#sleep(this.#gapTimeoutMs, signal).then(
      () => {
        if (work.state.gapTimers.get(queueKey) !== timer || !this.#owns(work)) {
          return;
        }
        work.state.gapTimers.delete(queueKey);
        this.#scheduler.push(queueKey, {
          message: work.message,
          state: work.state,
          escalate: true,
        });
      },
      () => undefined, // cancelled: the gap closed, the partition was lost, or stopping
    );
  }

  /** The gap did not close in time: held events go to the DLQ in order and the key is parked. */
  async #escalateGap(work: Work, queueKey: string): Promise<void> {
    const { guard } = work.state;
    const expected = guard.expected(queueKey);
    const held = guard.takeAll(queueKey);
    const first = held[0];
    if (first === undefined || expected === undefined) {
      return; // the gap closed meanwhile
    }
    this.#held -= held.length;
    this.#gaps++;
    work.state.parked.add(queueKey);
    this.#onGap({
      topic: work.state.topic,
      partition: work.state.partition,
      key: keyText(work.message),
      expected,
      got: first.sequence,
      held: held.length,
    });
    for (const { item } of held) {
      await this.#sendToDeadLetter(item, { message: item.message, reason: 'gap', attempts: 0 });
      this.#finishHeld(item);
    }
  }

  /** A partition was lost: cancel its gap timers and drop its held events from the buffer. */
  #releaseGuardState(state: PartitionState): void {
    state.dueTimer?.abort();
    state.dueTimer = undefined;
    for (const work of state.notDue.splice(0)) {
      this.#delayed--;
      this.#bufferedBytes -= work.message.size ?? 0; // not committed here: the new owner runs it
    }
    for (const timer of state.gapTimers.values()) {
      timer.abort();
    }
    state.gapTimers.clear();
    for (const work of state.guard.drain()) {
      this.#held--;
      this.#bufferedBytes -= work.message.size ?? 0; // not committed here: the new owner runs it
    }
  }

  /** Whether a failed attempt should be retried. A classifier that throws counts as "retry". */
  #retryable(error: unknown): boolean {
    if (this.#isRetryable === undefined) {
      return true;
    }
    try {
      return this.#isRetryable(error);
    } catch {
      return true; // never skip a message because the classifier failed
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
      await this.#handler(message, {
        signal: attemptSignal.signal,
        attempt,
        messageId: messageIdOf(message),
      });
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

  /** Whether a message that used up its attempts gets another round in the delay topic. */
  #canDelay(message: ConsumedMessage): boolean {
    const delay = this.#delayRetry;
    return delay !== undefined && delayedAttemptOf(message, delay.topic) < delay.attempts;
  }

  /** Write to the delay topic, retrying with backoff until stored. Rejects only when stopping. */
  async #sendToDelayTopic(work: Work, error: unknown): Promise<void> {
    const delay = this.#delayRetry;
    if (!delay) {
      throw new ParallelConsumerError('No delay topic is configured.'); // ruled out by #canDelay
    }
    const record = {
      message: work.message,
      attempt: delayedAttemptOf(work.message, delay.topic) + 1,
      dueAt: this.#now() + delay.delayMs,
      error,
    };
    for (let attempt = 1; ; attempt++) {
      if (!this.#owns(work)) {
        return;
      }
      try {
        await delay.sink.send(record);
        this.#sentToDelay++;
        return;
      } catch (writeError) {
        this.#onDeadLetterError(writeError, work.message);
        if (this.#isStopping()) {
          throw writeError;
        }
        try {
          await this.#sleep(this.#retry.delayFor(attempt), this.#stopping.signal);
        } catch {
          throw writeError;
        }
      }
    }
  }

  /**
   * Pause a delay-topic partition until its first waiting message is due, then hand the due ones
   * to the scheduler. Messages in a delay topic are in due order, so waiting for the head is right.
   */
  #scheduleDue(state: PartitionState): void {
    const first = state.notDue[0];
    if (state.dueTimer !== undefined || first === undefined) {
      return;
    }
    this.#adapter.pause([state]);
    const timer = new AbortController();
    state.dueTimer = timer;
    const wait = Math.max(0, dueAtOf(first.message) - this.#now());
    this.#sleep(wait, AbortSignal.any([timer.signal, this.#stopping.signal])).then(
      () => {
        state.dueTimer = undefined;
        if (this.#partitions.get(partitionId(state)) !== state) {
          return; // lost meanwhile
        }
        const now = this.#now();
        while (state.notDue[0] !== undefined && dueAtOf(state.notDue[0].message) <= now) {
          const work = state.notDue.shift();
          if (work !== undefined) {
            this.#delayed--;
            const { message } = work;
            this.#scheduler.push(queueKeyFor(this.#ordering, message.key, message), work);
          }
        }
        if (state.notDue.length > 0) {
          this.#scheduleDue(state);
        } else if (this.#started && !this.#backpressure.paused) {
          this.#adapter.resume([state]);
        }
        this.#applyBackpressure();
      },
      () => undefined, // stopping or lost: the messages stay unfinished and run after a restart
    );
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
        this.#deadLettered[record.reason]++;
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
    if (result.item.escalate === true || result.item.held === true) {
      // A gap check is no message; a held event is still buffered and not finished.
      this.#applyBackpressure();
      return;
    }
    this.#bufferedBytes -= result.item.message.size ?? 0; // it left the buffer, whatever the outcome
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
    const action = this.#backpressure.update(
      this.#scheduler.inFlight + this.#scheduler.waiting + this.#held + this.#delayed,
      this.#bufferedBytes,
    );
    if (action === 'pause') {
      this.#adapter.pause([...this.#partitions.values()]);
    } else if (action === 'resume' && this.#started) {
      // A delay-topic partition stays paused until its messages are due.
      this.#adapter.resume([...this.#partitions.values()].filter((s) => s.notDue.length === 0));
    }
  }
}
