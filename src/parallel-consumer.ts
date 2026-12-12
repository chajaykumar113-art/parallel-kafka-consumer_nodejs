import { EventEmitter } from 'node:events';
import {
  KafkaJsAdapter,
  type KafkaJsConsumer,
  type KafkaJsMessage,
} from './adapters/kafkajs/kafkajs-adapter.js';
import type { ConsumedMessage } from './core/client-adapter.js';
import { Engine } from './core/engine.js';
import { RetryPolicy } from './core/retry.js';
import {
  CommitError,
  HandlerError,
  ParallelConsumerError,
  ShutdownTimeoutError,
} from './errors.js';

/** What your handler receives: the same payload as KafkaJS `eachMessage`. */
export type MessagePayload = KafkaJsMessage;

/** Your code for one message. Messages with the same key are never run at the same time. */
export type MessageHandler = (payload: MessagePayload) => Promise<void> | void;

export interface ParallelConsumerOptions {
  /**
   * The most messages processed at the same time, across all partitions.
   * Set it close to what your database or API can handle. Default: 10.
   */
  readonly concurrency?: number;
  /** How often finished progress is committed to Kafka, in milliseconds. Default: 5000. */
  readonly commitIntervalMs?: number;
  /**
   * The most messages held in memory (queued or running). When full, fetching pauses until half
   * of them are done, so memory stays bounded however large the backlog is. Default: 10,000.
   */
  readonly maxBufferedMessages?: number;
  /**
   * Waits between retries of a failed message. A failed message is retried until it succeeds;
   * its key waits meanwhile, other keys keep running. Defaults: 1000 ms, doubling up to 30,000 ms.
   */
  readonly retry?: {
    readonly initialDelayMs?: number;
    readonly maxDelayMs?: number;
  };
  /**
   * The longest stop() waits for running handlers, in milliseconds. After that it commits what is
   * finished and stops; unfinished messages run again after the next start. Default: 30,000.
   */
  readonly shutdownTimeoutMs?: number;
}

/** Events emitted by {@link ParallelConsumer}. */
export interface ParallelConsumerEvents {
  error: [error: HandlerError | CommitError | ShutdownTimeoutError];
}

const DEFAULTS = {
  concurrency: 10,
  commitIntervalMs: 5000,
  maxBufferedMessages: 10_000,
  retry: { initialDelayMs: 1000, maxDelayMs: 30_000 },
  shutdownTimeoutMs: 30_000,
} as const;

interface ResolvedOptions {
  readonly concurrency: number;
  readonly commitIntervalMs: number;
  readonly maxBufferedMessages: number;
  readonly retry: { readonly initialDelayMs: number; readonly maxDelayMs: number };
  readonly shutdownTimeoutMs: number;
}

function validate(options: ParallelConsumerOptions): ResolvedOptions {
  const merged: ResolvedOptions = {
    ...DEFAULTS,
    ...options,
    retry: { ...DEFAULTS.retry, ...options.retry },
  };

  if (!Number.isInteger(merged.concurrency) || merged.concurrency < 1) {
    throw new ParallelConsumerError(
      `options.concurrency must be a whole number of at least 1, but got ${String(merged.concurrency)}. ` +
        'It is the number of messages processed at the same time, for example ' +
        '`new ParallelConsumer(consumer, { concurrency: 10 })`.',
    );
  }
  if (!Number.isFinite(merged.commitIntervalMs) || merged.commitIntervalMs <= 0) {
    throw new ParallelConsumerError(
      `options.commitIntervalMs must be a positive number of milliseconds, but got ${String(merged.commitIntervalMs)}. ` +
        'Leave it out to use the default of 5000.',
    );
  }
  if (
    !Number.isInteger(merged.maxBufferedMessages) ||
    merged.maxBufferedMessages < merged.concurrency
  ) {
    throw new ParallelConsumerError(
      `options.maxBufferedMessages must be a whole number of at least concurrency (${String(merged.concurrency)}), ` +
        `but got ${String(merged.maxBufferedMessages)}. A smaller buffer would pause fetching before all ` +
        'concurrency slots can be used. Leave it out to use the default of 10,000.',
    );
  }
  if (!Number.isFinite(merged.shutdownTimeoutMs) || merged.shutdownTimeoutMs < 0) {
    throw new ParallelConsumerError(
      `options.shutdownTimeoutMs must be zero or a positive number of milliseconds, but got ${String(merged.shutdownTimeoutMs)}. ` +
        'It is how long stop() waits for running handlers. Leave it out to use the default of 30,000.',
    );
  }
  try {
    new RetryPolicy(merged.retry); // validates the retry settings
  } catch (error) {
    throw new ParallelConsumerError(
      `options.${(error as Error).message} Leave retry out to use the defaults (1000 ms up to 30,000 ms).`,
    );
  }
  return merged;
}

/**
 * Processes many messages of a partition at the same time while keeping order per key and
 * committing only offsets whose messages are all finished.
 *
 * ```ts
 * const parallel = new ParallelConsumer(consumer, { concurrency: 50 });
 * parallel.on('error', (error) => console.error(error));
 * await parallel.run(async ({ topic, partition, message }) => {
 *   await handle(message);
 * });
 * ```
 *
 * Pass a KafkaJS consumer that is already connected and subscribed. `run` replaces
 * `consumer.run({ eachMessage })`; do not call `consumer.run` yourself.
 */
export class ParallelConsumer extends EventEmitter<ParallelConsumerEvents> {
  readonly #consumer: KafkaJsConsumer;
  readonly #options: ResolvedOptions;
  #engine: Engine | undefined;

  constructor(consumer: KafkaJsConsumer, options: ParallelConsumerOptions = {}) {
    super();
    if (typeof consumer !== 'object' || typeof consumer.run !== 'function') {
      throw new ParallelConsumerError(
        'The first argument must be a KafkaJS consumer, for example `kafka.consumer({ groupId })`, ' +
          'connected and subscribed before calling run().',
      );
    }
    this.#consumer = consumer;
    this.#options = validate(options);
  }

  /** Start consuming. Resolves once the consumer is running. Call it once. */
  async run(handler: MessageHandler): Promise<void> {
    if (typeof handler !== 'function') {
      throw new ParallelConsumerError(
        'run() needs a handler function, for example `run(async ({ message }) => { ... })`.',
      );
    }
    if (this.#engine !== undefined) {
      throw new ParallelConsumerError(
        'run() was already called. Create a new ParallelConsumer to run again.',
      );
    }

    this.#engine = new Engine({
      adapter: new KafkaJsAdapter(this.#consumer),
      concurrency: this.#options.concurrency,
      commitIntervalMs: this.#options.commitIntervalMs,
      maxBufferedMessages: this.#options.maxBufferedMessages,
      retry: this.#options.retry,
      shutdownTimeoutMs: this.#options.shutdownTimeoutMs,
      onShutdownTimeout: (unfinished) => {
        this.#report(new ShutdownTimeoutError(unfinished, this.#options.shutdownTimeoutMs));
      },
      handler: (consumed: ConsumedMessage) => handler(consumed.original as MessagePayload),
      onHandlerError: (error, consumed, info) => {
        this.#report(
          new HandlerError(
            {
              topic: consumed.topic,
              partition: consumed.partition,
              offset: consumed.offset.toString(),
            },
            error,
            info,
          ),
        );
      },
      onCommitError: (error) => {
        this.#report(new CommitError(error));
      },
    });
    await this.#engine.start();
  }

  /**
   * Stop gracefully: no new messages start, running handlers get up to shutdownTimeoutMs to finish,
   * finished work is committed, and the KafkaJS consumer stops. Calling it twice is safe.
   * Messages that did not finish run again after the next start.
   */
  async stop(): Promise<void> {
    await this.#engine?.stop();
  }

  /** Emit an error; without an 'error' listener, warn instead of crashing the process. */
  #report(error: HandlerError | CommitError | ShutdownTimeoutError): void {
    if (this.listenerCount('error') > 0) {
      this.emit('error', error);
    } else {
      process.emitWarning(error);
    }
  }
}
