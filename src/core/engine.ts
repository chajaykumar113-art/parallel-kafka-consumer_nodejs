import { ParallelConsumerError } from '../errors.js';
import { Backpressure } from './backpressure.js';
import type {
  ClientAdapter,
  ConsumedMessage,
  OffsetToCommit,
  TopicPartition,
} from './client-adapter.js';
import { OffsetTracker } from './offset-tracker.js';
import { toQueueKey } from './queue-key.js';
import { Scheduler, type SettledResult } from './scheduler.js';

const DEFAULT_COMMIT_INTERVAL_MS = 5000;
const DEFAULT_MAX_BUFFERED_MESSAGES = 10_000;

export interface EngineOptions {
  readonly adapter: ClientAdapter;
  /** The most messages processed at the same time, across all partitions. */
  readonly concurrency: number;
  /** The user's handler for one message. */
  readonly handler: (message: ConsumedMessage) => Promise<void> | void;
  /** How often finished progress is committed. Default 5000 ms. */
  readonly commitIntervalMs?: number;
  /** Pause fetching once this many messages are queued or running. Default 10,000. */
  readonly maxBufferedMessages?: number;
  /** A handler failed. The message is not marked done, so the commit point holds. */
  readonly onHandlerError: (error: unknown, message: ConsumedMessage) => void;
  /** A commit failed. The same offsets are tried again on the next commit. */
  readonly onCommitError: (error: unknown) => void;
}

/** The state the engine keeps for one owned partition. */
interface PartitionState extends TopicPartition {
  readonly tracker: OffsetTracker;
  lastCommitted: bigint | undefined;
}

/** One unit of work: a message plus the tracker of the partition it came from. */
interface Work {
  readonly message: ConsumedMessage;
  readonly tracker: OffsetTracker;
}

const partitionId = (tp: TopicPartition): string => `${tp.topic}\u0000${String(tp.partition)}`;

/**
 * Connects a client adapter to the scheduler and the offset trackers (a mediator).
 *
 * - Messages are queued by key and run in parallel, in order per key.
 * - Each partition has its own tracker; only its safe offset is ever committed.
 * - Re-delivered offsets (KafkaJS restarts fetching from the last commit after a rebalance)
 *   are skipped, and queued work of partitions this consumer lost is dropped (ADR 0006).
 *
 * - Fetching pauses while too many messages are buffered, and resumes once they drain.
 *
 * Retries, the DLQ and the order guard are separate modules, added later.
 */
export class Engine {
  readonly #adapter: ClientAdapter;
  readonly #handler: EngineOptions['handler'];
  readonly #onHandlerError: EngineOptions['onHandlerError'];
  readonly #onCommitError: EngineOptions['onCommitError'];
  readonly #commitIntervalMs: number;
  readonly #scheduler: Scheduler<Work>;
  readonly #backpressure: Backpressure;
  readonly #partitions = new Map<string, PartitionState>();
  #timer: ReturnType<typeof setInterval> | undefined;
  #started = false;
  /** Commits run one after another; this is the latest one. */
  #commitChain: Promise<void> = Promise.resolve();

  constructor(options: EngineOptions) {
    const commitIntervalMs = options.commitIntervalMs ?? DEFAULT_COMMIT_INTERVAL_MS;
    if (!Number.isFinite(commitIntervalMs) || commitIntervalMs <= 0) {
      throw new ParallelConsumerError(
        `commitIntervalMs must be a positive number of milliseconds, but got ${String(commitIntervalMs)}.`,
      );
    }

    this.#adapter = options.adapter;
    this.#handler = options.handler;
    this.#onHandlerError = options.onHandlerError;
    this.#onCommitError = options.onCommitError;
    this.#commitIntervalMs = commitIntervalMs;
    this.#backpressure = new Backpressure(
      options.maxBufferedMessages ?? DEFAULT_MAX_BUFFERED_MESSAGES,
    );
    this.#scheduler = new Scheduler<Work>({
      concurrency: options.concurrency,
      process: (work) => this.#process(work),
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
   * Stop: pause fetching, let running and queued work finish, commit, then leave the group.
   * (Basic version; graceful shutdown with time limits comes with the shutdown module.)
   */
  async stop(): Promise<void> {
    if (!this.#started) {
      return;
    }
    this.#started = false;
    clearInterval(this.#timer);
    this.#timer = undefined;

    this.#adapter.pause([...this.#partitions.values()]);
    await this.#scheduler.whenIdle();
    await this.commit();
    await this.#adapter.stop();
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

    // Lost partitions: forget them; their queued work is skipped in #process.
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
      this.#scheduler.push(toQueueKey(message.key, message), { message, tracker: state.tracker });
    }
    this.#applyBackpressure();
  }

  async #process(work: Work): Promise<void> {
    if (this.#partitions.get(partitionId(work.message))?.tracker !== work.tracker) {
      return; // the partition was lost while this waited: another consumer owns it now
    }
    await this.#handler(work.message);
  }

  #settled(result: SettledResult<Work>): void {
    const { message, tracker } = result.item;
    if (result.ok) {
      tracker.markDone(message.offset);
    } else {
      this.#onHandlerError(result.error, message);
    }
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
