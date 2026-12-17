import { EventEmitter } from 'node:events';
import {
  KafkaJsAdapter,
  type KafkaJsConsumer,
  type KafkaJsMessage,
} from './adapters/kafkajs/kafkajs-adapter.js';
import {
  ConfluentAdapter,
  isConfluentConsumer,
  type ConfluentConsumer,
} from './adapters/confluent/confluent-adapter.js';
import {
  KafkaJsDeadLetterSink,
  KafkaJsDelaySink,
  type KafkaJsProducer,
} from './adapters/kafkajs/kafkajs-dead-letter.js';
import type { ConsumedMessage } from './core/client-adapter.js';
import type { DeadLetterReason } from './core/dead-letter.js';
import {
  Engine,
  type AttemptContext,
  type EngineMetrics,
  type KeyFailureMode,
} from './core/engine.js';
import type { OrderingMode } from './core/queue-key.js';
import { RetryPolicy } from './core/retry.js';
import {
  CommitError,
  DeadLetterError,
  HandlerError,
  OrderGuardError,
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

/** Which messages must run one after another. */
export type Ordering = OrderingMode;

/** A whole number of at least 0, as a number or a bigint. */
export type SequenceNumber = number | bigint;

/** Settings of the order guard (per-key sequence numbers). */
export interface OrderGuardOptions {
  /**
   * Read the event's per-key sequence number, usually a version your producer increases with
   * every change of the entity, for example from a header or the value. Return undefined for an
   * event without one: it is not guarded.
   */
  readonly sequence: (payload: MessagePayload) => SequenceNumber | undefined;
  /**
   * The last sequence number your service processed for a key, from your own database; null or
   * undefined when unknown. Called once per key after each start or rebalance. Without it, the
   * first event seen for a key is accepted as the starting point.
   */
  readonly getLastSequence?: (
    key: string,
    where: { readonly topic: string; readonly partition: number },
  ) => Promise<SequenceNumber | null | undefined> | SequenceNumber | null | undefined;
  /**
   * How long a key waits for a missing sequence number. Then its held events go to the DLQ in
   * order, a `gap` event fires and the key is parked. Default: 30,000.
   */
  readonly gapTimeoutMs?: number;
}

/** A key waited longer than gapTimeoutMs for a missing sequence number. */
export interface GapEvent {
  readonly topic: string;
  readonly partition: number;
  /** The message key, as text. */
  readonly key: string;
  /** The sequence number that never arrived. */
  readonly expected: string;
  /** The lowest sequence number that was waiting for it. */
  readonly got: string;
  /** How many waiting events went to the DLQ. */
  readonly held: number;
}

/** Numbers for one partition in a metrics snapshot. Offsets are strings, like KafkaJS's. */
export interface PartitionMetrics {
  readonly topic: string;
  readonly partition: number;
  /** The last offset this consumer committed. */
  readonly committedOffset: string | undefined;
  /** The offset that would be committed now. */
  readonly safeOffset: string | undefined;
  /** Messages queued, running or held. */
  readonly unfinished: number;
  /** The partition's end offset at the last fetch. */
  readonly highWatermark: string | undefined;
  /** Messages not finished or not fetched yet: highWatermark - safeOffset. */
  readonly lag: number | undefined;
  /** Keys whose messages go straight to the DLQ. */
  readonly parkedKeys: number;
  /** Order guard: keys waiting for a missing sequence number. */
  readonly keysWithGaps: number;
}

/** A snapshot from {@link ParallelConsumer.metrics}. Counters count since run(). */
export interface ParallelConsumerMetrics extends Omit<EngineMetrics, 'partitions'> {
  readonly partitions: readonly PartitionMetrics[];
}

export interface ParallelConsumerOptions {
  /**
   * Which messages must run one after another:
   * - `'key'` (default): messages with the same key; different keys run in parallel.
   * - `'partition'`: every message of a partition, one at a time (like `eachMessage`), with the
   *   library's retries, DLQ and safe commits; partitions run in parallel.
   * - `'none'`: no order at all, full parallelism. Commits stay safe.
   */
  readonly ordering?: Ordering;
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
   * The most bytes (keys, values and headers) held in memory, queued or running. Fetching pauses
   * when either this or maxBufferedMessages is reached, so a few large messages cannot exhaust
   * memory. Default: 104,857,600 (100 MiB).
   */
  readonly maxBufferedBytes?: number;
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
    /**
     * Decides whether a failed attempt is worth retrying, from the error your handler threw.
     * Return false for errors a retry cannot fix (invalid data, a 4xx answer): the message goes to
     * the DLQ at once. Needs `dlq`. Default: every error is retried. If it throws, the message is
     * retried, so a bug in it never skips a message.
     *
     * ```ts
     * retry: { retryable: (error) => !(error instanceof ValidationError) }
     * ```
     */
    readonly retryable?: (error: unknown) => boolean;
    /**
     * Retry later through a delay topic instead of memory, for waits of minutes or hours. After
     * `maxAttempts` attempts fail, the message is written to `topic` and its offset counts as done;
     * after `delayMs` it runs again (up to `attempts` rounds, default 3), then goes to the DLQ.
     * The consumer is subscribed to `topic` for you; the topic must exist. Needs `dlq`, and
     * `ordering: 'none'` or `onKeyFailure: 'continue'`: a delayed event no longer keeps its key's
     * order. Not with `orderGuard`.
     */
    readonly delayTopic?: {
      readonly topic: string;
      readonly delayMs: number;
      readonly attempts?: number;
    };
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
  /**
   * Guard per-key sequence numbers: events of a key run in sequence order, never skipping a
   * number. Duplicates are skipped; an event that arrives early waits for the missing ones. Needs
   * `dlq` and `ordering: 'key'`. Off by default, because producers must add the numbers.
   */
  readonly orderGuard?: OrderGuardOptions;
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
  error: [
    error: HandlerError | CommitError | DeadLetterError | ShutdownTimeoutError | OrderGuardError,
  ];
  dlq: [event: DeadLetterEvent];
  gap: [event: GapEvent];
}

const DEFAULTS = {
  concurrency: 10,
  commitIntervalMs: 5000,
  maxBufferedMessages: 10_000,
  maxBufferedBytes: 100 * 1024 * 1024,
  retry: { initialDelayMs: 1000, maxDelayMs: 30_000 },
  onKeyFailure: 'park-key',
  ordering: 'key',
  shutdownTimeoutMs: 30_000,
} as const;

interface ResolvedOptions {
  readonly concurrency: number;
  readonly commitIntervalMs: number;
  readonly maxBufferedMessages: number;
  readonly maxBufferedBytes: number;
  readonly retry: {
    readonly initialDelayMs: number;
    readonly maxDelayMs: number;
    readonly maxAttempts: number;
    readonly retryable: ((error: unknown) => boolean) | undefined;
    readonly delayTopic:
      { readonly topic: string; readonly delayMs: number; readonly attempts?: number } | undefined;
  };
  readonly dlq: ParallelConsumerOptions['dlq'];
  readonly onKeyFailure: KeyFailureMode;
  readonly ordering: Ordering;
  readonly shutdownTimeoutMs: number;
  readonly handlerTimeoutMs: number | undefined;
  readonly orderGuard: OrderGuardOptions | undefined;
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
    retry: {
      ...DEFAULTS.retry,
      ...options.retry,
      maxAttempts,
      retryable: options.retry?.retryable,
      delayTopic: options.retry?.delayTopic,
    },
    dlq,
    handlerTimeoutMs: options.handlerTimeoutMs,
    orderGuard: options.orderGuard,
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
  if (!Number.isInteger(merged.maxBufferedBytes) || merged.maxBufferedBytes < 1) {
    fail(
      `options.maxBufferedBytes must be a whole number of bytes, at least 1, but got ${String(merged.maxBufferedBytes)}. ` +
        'Leave it out to use the default of 100 MiB.',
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
  const { retryable } = merged.retry;
  if (retryable !== undefined && typeof retryable !== 'function') {
    fail(
      'options.retry.retryable must be a function that gets the error and returns true to retry, ' +
        'for example `retryable: (error) => !(error instanceof ValidationError)`.',
    );
  }
  if (retryable !== undefined && !dlq) {
    fail(
      'options.retry.retryable needs options.dlq: a message whose error is not retryable must go ' +
        'somewhere, otherwise it would be skipped. Add `dlq: { topic, producer }`.',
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
  const { delayTopic } = merged.retry;
  if (delayTopic !== undefined) {
    if (typeof delayTopic.topic !== 'string' || delayTopic.topic.length === 0) {
      fail(
        'options.retry.delayTopic.topic must be the name of an existing topic, for example "order-events.retry".',
      );
    }
    if (
      typeof delayTopic.delayMs !== 'number' ||
      !Number.isFinite(delayTopic.delayMs) ||
      delayTopic.delayMs <= 0
    ) {
      fail(
        `options.retry.delayTopic.delayMs must be a positive number of milliseconds, but got ${String(delayTopic.delayMs)}.`,
      );
    }
    const rounds = delayTopic.attempts;
    if (rounds !== undefined && (!Number.isInteger(rounds) || rounds < 1)) {
      fail(
        `options.retry.delayTopic.attempts must be a whole number of at least 1, but got ${String(rounds)}.`,
      );
    }
    if (!dlq) {
      fail(
        'options.retry.delayTopic needs options.dlq: a message that fails every delayed round must go somewhere. ' +
          'Add `dlq: { topic, producer }`.',
      );
    }
    if (merged.ordering === 'key' && merged.onKeyFailure === 'park-key') {
      fail(
        "options.retry.delayTopic cannot keep key order: while an event waits in the delay topic, later events of its key would run first. Use ordering: 'none', or onKeyFailure: 'continue' if that is acceptable.",
      );
    }
    if (merged.orderGuard !== undefined) {
      fail(
        'options.retry.delayTopic cannot be combined with orderGuard: the guard would skip the retried event as a duplicate.',
      );
    }
  }
  const { orderGuard } = merged;
  if (orderGuard !== undefined) {
    if (typeof orderGuard !== 'object' || typeof orderGuard.sequence !== 'function') {
      fail(
        "options.orderGuard.sequence must be a function that returns the event's sequence number, " +
          'for example `sequence: ({ message }) => Number(message.headers?.version)`.',
      );
    }
    if (
      orderGuard.getLastSequence !== undefined &&
      typeof orderGuard.getLastSequence !== 'function'
    ) {
      fail('options.orderGuard.getLastSequence must be a function, or left out.');
    }
    const gap = orderGuard.gapTimeoutMs;
    if (gap !== undefined && (typeof gap !== 'number' || !Number.isFinite(gap) || gap <= 0)) {
      fail(
        `options.orderGuard.gapTimeoutMs must be a positive number of milliseconds, but got ${String(gap)}. ` +
          'Leave it out to use the default of 30,000.',
      );
    }
    if (!dlq) {
      fail(
        'options.orderGuard needs options.dlq: events of a gap that never closes must go somewhere. ' +
          'Add `dlq: { topic, producer }`.',
      );
    }
    if (merged.ordering !== 'key') {
      fail("options.orderGuard needs ordering 'key': sequence numbers are counted per key.");
    }
  }
  const ordering: unknown = merged.ordering;
  if (ordering !== 'key' && ordering !== 'partition' && ordering !== 'none') {
    fail(
      `options.ordering must be 'key', 'partition' or 'none', but got ${JSON.stringify(ordering)}.`,
    );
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
  readonly #consumer: KafkaJsConsumer | ConfluentConsumer;
  readonly #options: ResolvedOptions;
  #engine: Engine | undefined;

  /**
   * @param consumer A KafkaJS consumer, or a @confluentinc/kafka-javascript consumer created with
   *   `confluentConsumer()`; connected and subscribed.
   */
  constructor(
    consumer: KafkaJsConsumer | ConfluentConsumer,
    options: ParallelConsumerOptions = {},
  ) {
    super();
    if (typeof consumer !== 'object' || typeof consumer.run !== 'function') {
      throw new ParallelConsumerError(
        'The first argument must be a KafkaJS consumer, for example `kafka.consumer({ groupId })`, ' +
          'connected and subscribed before calling run().',
      );
    }
    if (!isConfluentConsumer(consumer)) {
      try {
        Reflect.get(consumer, 'events'); // a Confluent consumer throws "Not implemented" here
      } catch {
        throw new ParallelConsumerError(
          'This looks like a @confluentinc/kafka-javascript consumer that was not created with ' +
            'confluentConsumer(). Create it with `confluentConsumer(kafka, { kafkaJS: { groupId } })`, ' +
            'so the library can follow rebalances and control commits.',
        );
      }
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
      adapter: isConfluentConsumer(this.#consumer)
        ? new ConfluentAdapter(this.#consumer)
        : new KafkaJsAdapter(this.#consumer as KafkaJsConsumer),
      concurrency: this.#options.concurrency,
      commitIntervalMs: this.#options.commitIntervalMs,
      maxBufferedMessages: this.#options.maxBufferedMessages,
      maxBufferedBytes: this.#options.maxBufferedBytes,
      retry: { initialDelayMs: retry.initialDelayMs, maxDelayMs: retry.maxDelayMs },
      maxAttempts: retry.maxAttempts,
      ...(retry.retryable === undefined ? {} : { isRetryable: retry.retryable }),
      ...(retry.delayTopic === undefined || dlq === undefined
        ? {}
        : {
            delayRetry: {
              topic: retry.delayTopic.topic,
              delayMs: retry.delayTopic.delayMs,
              attempts: retry.delayTopic.attempts ?? 3,
              sink: new KafkaJsDelaySink(dlq.producer, retry.delayTopic.topic),
            },
          }),
      ...(dlq ? { deadLetter: new KafkaJsDeadLetterSink(dlq.producer, dlq.topic) } : {}),
      onKeyFailure: this.#options.onKeyFailure,
      ordering: this.#options.ordering,
      shutdownTimeoutMs: this.#options.shutdownTimeoutMs,
      ...(this.#options.handlerTimeoutMs === undefined
        ? {}
        : { handlerTimeoutMs: this.#options.handlerTimeoutMs }),
      ...(this.#options.orderGuard === undefined
        ? {}
        : { orderGuard: this.#engineGuard(this.#options.orderGuard) }),
      onGap: ({ topic, partition, key, expected, got, held }) => {
        this.emit('gap', {
          topic,
          partition,
          key,
          expected: expected.toString(),
          got: got.toString(),
          held,
        });
      },
      onGuardError: (error, consumed, failure) => {
        this.#report(new OrderGuardError(positionOf(consumed), failure, error));
      },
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
    const { delayTopic } = this.#options.retry;
    if (delayTopic !== undefined) {
      // Retried messages come back through the delay topic: consume it too.
      await this.#consumer.subscribe({ topics: [delayTopic.topic], fromBeginning: true });
    }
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

  /**
   * A snapshot of what the consumer is doing, cheap enough to call on every scrape. Feed it to
   * Prometheus, OpenTelemetry or your logs (see examples/metrics-prometheus.ts). Before run() all
   * numbers are zero.
   */
  metrics(): ParallelConsumerMetrics {
    const snapshot = this.#engine?.metrics();
    if (snapshot === undefined) {
      return {
        running: 0,
        queued: 0,
        held: 0,
        delayed: 0,
        bufferedBytes: 0,
        paused: false,
        processed: 0,
        failedAttempts: 0,
        deadLettered: { failed: 0, parked: 0, gap: 0 },
        sentToDelayTopic: 0,
        duplicatesSkipped: 0,
        gapsTimedOut: 0,
        commits: 0,
        commitErrors: 0,
        rebalances: 0,
        partitions: [],
      };
    }
    const text = (value: bigint | undefined): string | undefined => value?.toString();
    return {
      ...snapshot,
      partitions: snapshot.partitions.map((p) => ({
        topic: p.topic,
        partition: p.partition,
        committedOffset: text(p.committedOffset),
        safeOffset: text(p.safeOffset),
        unfinished: p.unfinished,
        highWatermark: text(p.highWatermark),
        lag: p.lag === undefined ? undefined : Number(p.lag),
        parkedKeys: p.parkedKeys,
        keysWithGaps: p.keysWithGaps,
      })),
    };
  }

  /** The order guard in the engine's terms: it sees core messages, the user sees payloads. */
  #engineGuard(guard: OrderGuardOptions) {
    const { getLastSequence } = guard;
    return {
      sequence: (consumed: ConsumedMessage) => guard.sequence(consumed.original as MessagePayload),
      ...(getLastSequence === undefined
        ? {}
        : {
            getLastSequence: (
              key: string,
              { topic, partition }: { topic: string; partition: number },
            ) => getLastSequence(key, { topic, partition }),
          }),
      ...(guard.gapTimeoutMs === undefined ? {} : { gapTimeoutMs: guard.gapTimeoutMs }),
    };
  }

  /** Emit an error; without an 'error' listener, warn instead of crashing the process. */
  #report(
    error: HandlerError | CommitError | DeadLetterError | ShutdownTimeoutError | OrderGuardError,
  ): void {
    if (this.listenerCount('error') > 0) {
      this.emit('error', error);
    } else {
      process.emitWarning(error);
    }
  }
}
