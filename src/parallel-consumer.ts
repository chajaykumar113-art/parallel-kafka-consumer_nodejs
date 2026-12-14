import { EventEmitter } from 'node:events';
import {
  KafkaJsAdapter,
  type KafkaJsConsumer,
  type KafkaJsMessage,
} from './adapters/kafkajs/kafkajs-adapter.js';
import {
  KafkaJsDeadLetterSink,
  type KafkaJsProducer,
} from './adapters/kafkajs/kafkajs-dead-letter.js';
import type { ConsumedMessage } from './core/client-adapter.js';
import type { DeadLetterReason } from './core/dead-letter.js';
import { Engine, type AttemptContext, type KeyFailureMode } from './core/engine.js';
import { RetryPolicy } from './core/retry.js';
import {
  CommitError,
  DeadLetterError,
  HandlerError,
  ParallelConsumerError,
  ShutdownTimeoutError,
  type MessagePosition,
} from './errors.js';

/** What your handler receives: the same payload as KafkaJS `eachMessage`. */
export type MessagePayload = KafkaJsMessage;

/** The second argument of your handler: details of the current attempt. */
export type HandlerContext = AttemptContext;

/**
 * Your code for one message. Messages with the same key are never run at the same time.
 * The second argument is optional to use: `context.signal` aborts when handlerTimeoutMs passes,
 * and `context.attempt` is 1 for the first try, 2 for the first retry, and so on.
 */
export type MessageHandler = (
  payload: MessagePayload,
  context: HandlerContext,
) => Promise<void> | void;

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
   * Retries of a failed message. Its key waits meanwhile; other keys keep running.
   * Waits default to 1000 ms, doubling up to 30,000 ms.
   */
  readonly retry?: {
    readonly initialDelayMs?: number;
    readonly maxDelayMs?: number;
    /**
     * Attempts before the message goes to the dead-letter queue. Needs `dlq`; without a DLQ a
     * message is retried until it succeeds. Default with a DLQ: 5.
     */
    readonly maxAttempts?: number;
  };
  /**
   * Dead-letter queue for messages that fail every attempt. They are written to `topic` with their
   * original key, value and headers plus `dlq-*` headers (origin, reason, attempts, error), and
   * then committed. The producer must be connected and the topic must exist.
   */
  readonly dlq?: {
    readonly topic: string;
    readonly producer: KafkaJsProducer;
  };
  /**
   * After a message of a key goes to the DLQ: `'park-key'` (default) sends the key's later messages
   * to the DLQ too, in order and unprocessed, so the key's order holds; `'continue'` keeps
   * processing them. A key stays parked until its partition is reassigned (restart or rebalance).
   */
  readonly onKeyFailure?: KeyFailureMode;
  /**
   * The longest stop() waits for running handlers, in milliseconds. After that it commits what is
   * finished and stops; unfinished messages run again after the next start. Default: 30,000.
   */
  readonly shutdownTimeoutMs?: number;
  /**
   * The longest one handler attempt may run, in milliseconds. Off by default. When it passes, the
   * attempt counts as failed (retried, then the DLQ) and `context.signal` is aborted: pass the
   * signal to calls that can hang, such as `fetch(url, { signal })`. Later work of the same key
   * starts only after the timed-out run really ends, so key order holds.
   */
  readonly handlerTimeoutMs?: number;
}

/** A message was written to the dead-letter queue. */
export interface DeadLetterEvent extends MessagePosition {
  /** `failed`: every attempt failed. `parked`: an earlier message of its key is in the DLQ. */
  readonly reason: DeadLetterReason;
  /** How many times the handler ran for it (0 when parked). */
  readonly attempts: number;
}

/** Events emitted by {@link ParallelConsumer}. */
export interface ParallelConsumerEvents {
  error: [error: HandlerError | CommitError | DeadLetterError | ShutdownTimeoutError];
  dlq: [event: DeadLetterEvent];
}

const DEFAULTS = {
  concurrency: 10,
  commitIntervalMs: 5000,
  maxBufferedMessages: 10_000,
  retry: { initialDelayMs: 1000, maxDelayMs: 30_000 },
  onKeyFailure: 'park-key',
  shutdownTimeoutMs: 30_000,
} as const;

interface ResolvedOptions {
  readonly concurrency: number;
  readonly commitIntervalMs: number;
  readonly maxBufferedMessages: number;
  readonly retry: {
    readonly initialDelayMs: number;
    readonly maxDelayMs: number;
    readonly maxAttempts: number;
  };
  readonly dlq: ParallelConsumerOptions['dlq'];
  readonly onKeyFailure: KeyFailureMode;
  readonly shutdownTimeoutMs: number;
  readonly handlerTimeoutMs: number | undefined;
}

const fail = (message: string): never => {
  throw new ParallelConsumerError(message);
};

function validate(options: ParallelConsumerOptions): ResolvedOptions {
  const { dlq } = options;
  const maxAttempts = options.retry?.maxAttempts ?? (dlq ? 5 : Number.POSITIVE_INFINITY);
  const merged: ResolvedOptions = {
    ...DEFAULTS,
    ...options,
    retry: { ...DEFAULTS.retry, ...options.retry, maxAttempts },
    dlq,
    handlerTimeoutMs: options.handlerTimeoutMs,
  };

  if (!Number.isInteger(merged.concurrency) || merged.concurrency < 1) {
    fail(
      `options.concurrency must be a whole number of at least 1, but got ${String(merged.concurrency)}. ` +
        'It is the number of messages processed at the same time, for example ' +
        '`new ParallelConsumer(consumer, { concurrency: 10 })`.',
    );
  }
  if (!Number.isFinite(merged.commitIntervalMs) || merged.commitIntervalMs <= 0) {
    fail(
      `options.commitIntervalMs must be a positive number of milliseconds, but got ${String(merged.commitIntervalMs)}. ` +
        'Leave it out to use the default of 5000.',
    );
  }
  if (
    !Number.isInteger(merged.maxBufferedMessages) ||
    merged.maxBufferedMessages < merged.concurrency
  ) {
    fail(
      `options.maxBufferedMessages must be a whole number of at least concurrency (${String(merged.concurrency)}), ` +
        `but got ${String(merged.maxBufferedMessages)}. A smaller buffer would pause fetching before all ` +
        'concurrency slots can be used. Leave it out to use the default of 10,000.',
    );
  }
  if (!Number.isFinite(merged.shutdownTimeoutMs) || merged.shutdownTimeoutMs < 0) {
    fail(
      `options.shutdownTimeoutMs must be zero or a positive number of milliseconds, but got ${String(merged.shutdownTimeoutMs)}. ` +
        'It is how long stop() waits for running handlers. Leave it out to use the default of 30,000.',
    );
  }
  const { handlerTimeoutMs } = merged;
  if (
    handlerTimeoutMs !== undefined &&
    (typeof handlerTimeoutMs !== 'number' ||
      !Number.isFinite(handlerTimeoutMs) ||
      handlerTimeoutMs <= 0)
  ) {
    fail(
      `options.handlerTimeoutMs must be a positive number of milliseconds, but got ${String(handlerTimeoutMs)}. ` +
        'It is the longest one handler attempt may run. Leave it out for no limit.',
    );
  }
  try {
    new RetryPolicy(merged.retry); // validates the waits
  } catch (error) {
    fail(
      `options.${(error as Error).message} Leave retry out to use the defaults (1000 ms up to 30,000 ms).`,
    );
  }
  if (
    maxAttempts !== Number.POSITIVE_INFINITY &&
    (!Number.isInteger(maxAttempts) || maxAttempts < 1)
  ) {
    fail(
      `options.retry.maxAttempts must be a whole number of at least 1, but got ${String(maxAttempts)}.`,
    );
  }
  if (Number.isFinite(maxAttempts) && !dlq) {
    fail(
      'options.retry.maxAttempts needs options.dlq: a message that gives up must go somewhere, ' +
        'otherwise it would be skipped. Add `dlq: { topic, producer }`, or remove maxAttempts to ' +
        'retry until success.',
    );
  }
  if (dlq) {
    if (typeof dlq.topic !== 'string' || dlq.topic.length === 0) {
      fail(
        'options.dlq.topic must be the name of an existing topic, for example "order-events.dlq".',
      );
    }
    if (typeof dlq.producer !== 'object' || typeof dlq.producer.send !== 'function') {
      fail(
        'options.dlq.producer must be a connected KafkaJS producer, for example `kafka.producer()` ' +
          'after `await producer.connect()`.',
      );
    }
  }
  const mode: unknown = merged.onKeyFailure; // types allow only two values; JavaScript users may pass anything
  if (mode !== 'park-key' && mode !== 'continue') {
    fail(`options.onKeyFailure must be 'park-key' or 'continue', but got ${JSON.stringify(mode)}.`);
  }
  return merged;
}

const positionOf = (message: ConsumedMessage): MessagePosition => ({
  topic: message.topic,
  partition: message.partition,
  offset: message.offset.toString(),
});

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

    const { retry, dlq } = this.#options;
    this.#engine = new Engine({
      adapter: new KafkaJsAdapter(this.#consumer),
      concurrency: this.#options.concurrency,
      commitIntervalMs: this.#options.commitIntervalMs,
      maxBufferedMessages: this.#options.maxBufferedMessages,
      retry: { initialDelayMs: retry.initialDelayMs, maxDelayMs: retry.maxDelayMs },
      maxAttempts: retry.maxAttempts,
      ...(dlq ? { deadLetter: new KafkaJsDeadLetterSink(dlq.producer, dlq.topic) } : {}),
      onKeyFailure: this.#options.onKeyFailure,
      shutdownTimeoutMs: this.#options.shutdownTimeoutMs,
      ...(this.#options.handlerTimeoutMs === undefined
        ? {}
        : { handlerTimeoutMs: this.#options.handlerTimeoutMs }),
      handler: (consumed: ConsumedMessage, context) =>
        handler(consumed.original as MessagePayload, context),
      onHandlerError: (error, consumed, info) => {
        this.#report(new HandlerError(positionOf(consumed), error, info));
      },
      onCommitError: (error) => {
        this.#report(new CommitError(error));
      },
      onDeadLetter: ({ message, reason, attempts }) => {
        this.emit('dlq', { ...positionOf(message), reason, attempts });
      },
      onDeadLetterError: (error, consumed) => {
        this.#report(new DeadLetterError(positionOf(consumed), error));
      },
      onShutdownTimeout: (unfinished) => {
        this.#report(new ShutdownTimeoutError(unfinished, this.#options.shutdownTimeoutMs));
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
  #report(error: HandlerError | CommitError | DeadLetterError | ShutdownTimeoutError): void {
    if (this.listenerCount('error') > 0) {
      this.emit('error', error);
    } else {
      process.emitWarning(error);
    }
  }
}
