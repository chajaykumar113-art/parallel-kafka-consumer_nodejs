/**
 * Base class for every error thrown by parallel-kafka-consumer.
 *
 * Catch this to handle any library error in one place:
 *
 * ```ts
 * try { ... } catch (err) {
 *   if (err instanceof ParallelConsumerError) { ... }
 * }
 * ```
 */
export class ParallelConsumerError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'ParallelConsumerError';
  }
}

/** Where a failed message lives. Never contains the message's key or value. */
export interface MessagePosition {
  readonly topic: string;
  readonly partition: number;
  /** The offset as a string, like KafkaJS reports it (offsets can exceed Number's range). */
  readonly offset: string;
}

/** Which attempt failed, and whether the library will try again. */
export interface AttemptDetails {
  /** 1 for the first try, 2 for the first retry, and so on. */
  readonly attempt: number;
  /** Whether the message will be tried again. False on its last attempt and while stopping. */
  readonly willRetry: boolean;
}

/**
 * Your handler threw or rejected for one message. The original error is in `cause`.
 *
 * The message is retried with backoff until it succeeds or reaches retry.maxAttempts (then it goes
 * to the dead-letter queue). The commit point does not move past it meanwhile, so it is never
 * skipped. Other messages of the same key wait for it.
 */
export class HandlerError extends ParallelConsumerError {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
  readonly attempt: number;
  readonly willRetry: boolean;

  constructor(
    position: MessagePosition,
    cause: unknown,
    details: AttemptDetails = { attempt: 1, willRetry: false },
  ) {
    const next = details.willRetry
      ? 'It will be retried.'
      : 'It is not retried: it goes to the dead-letter queue, or runs again after a restart if the consumer is stopping.';
    super(
      `The handler failed for ${position.topic}[${String(position.partition)}] at offset ${position.offset} ` +
        `(attempt ${String(details.attempt)}). ${next} See \`cause\` for the original error.`,
      { cause },
    );
    this.name = 'HandlerError';
    this.topic = position.topic;
    this.partition = position.partition;
    this.offset = position.offset;
    this.attempt = details.attempt;
    this.willRetry = details.willRetry;
  }
}

/** Committing offsets to Kafka failed. The same offsets are tried again on the next commit. */
export class CommitError extends ParallelConsumerError {
  constructor(cause: unknown) {
    super(
      'Committing offsets failed; they are retried on the next commit. ' +
        'See `cause` for the original error.',
      { cause },
    );
    this.name = 'CommitError';
  }
}

/**
 * stop() reached its time limit (shutdownTimeoutMs) while handlers were still running.
 * Those messages are not committed, so they run again after the next start; nothing is lost.
 */
export class ShutdownTimeoutError extends ParallelConsumerError {
  /** How many handlers were still running when stop() gave up waiting. */
  readonly unfinished: number;

  constructor(unfinished: number, timeoutMs: number) {
    super(
      `stop() waited ${String(timeoutMs)} ms, but ${String(unfinished)} handler(s) were still running. ` +
        'Their messages are not committed and run again after the next start. ' +
        'If your handlers need longer to finish, raise shutdownTimeoutMs.',
    );
    this.name = 'ShutdownTimeoutError';
    this.unfinished = unfinished;
  }
}

/**
 * Writing a message to the dead-letter queue failed. The write is retried with backoff, and the
 * commit point does not move past the message until it is safely stored.
 */
export class DeadLetterError extends ParallelConsumerError {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;

  constructor(position: MessagePosition, cause: unknown) {
    super(
      `Writing ${position.topic}[${String(position.partition)}] offset ${position.offset} to the dead-letter queue failed. ` +
        'It is retried, and the offset is not committed until the message is stored. ' +
        'Check that the DLQ topic exists and the producer is connected. See `cause` for the original error.',
      { cause },
    );
    this.name = 'DeadLetterError';
    this.topic = position.topic;
    this.partition = position.partition;
    this.offset = position.offset;
  }
}

/**
 * A handler attempt ran longer than handlerTimeoutMs. It arrives as the `cause` of a
 * {@link HandlerError} and counts as a failed attempt (retried, then the dead-letter queue).
 *
 * The attempt's AbortSignal is aborted. JavaScript cannot stop a running promise, so the next
 * attempt or message of the same key starts only after this run settles: key order holds.
 */
export class HandlerTimeoutError extends ParallelConsumerError {
  /** The limit that was passed, in milliseconds. */
  readonly timeoutMs: number;

  constructor(timeoutMs: number) {
    super(
      `The handler did not finish within handlerTimeoutMs (${String(timeoutMs)} ms), so its AbortSignal ` +
        'was aborted. Later work of the same key waits until this run settles. If the handler needs ' +
        'longer, raise handlerTimeoutMs; if it hangs, pass the signal to the calls that can hang.',
    );
    this.name = 'HandlerTimeoutError';
    this.timeoutMs = timeoutMs;
  }
}

/**
 * The order guard could not decide about a message (it never ran the handler for it):
 *
 * - `invalid-sequence`: your `sequence` function threw or returned something that is not a whole
 *   number of at least 0. The message goes to the dead-letter queue, like a failed one.
 * - `lookup-failed`: your `getLastSequence` threw. It is retried with backoff; the key waits.
 *
 * The original error is in `cause`.
 */
export class OrderGuardError extends ParallelConsumerError {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
  readonly failure: 'invalid-sequence' | 'lookup-failed';

  constructor(
    position: MessagePosition,
    failure: 'invalid-sequence' | 'lookup-failed',
    cause: unknown,
  ) {
    const what =
      failure === 'invalid-sequence'
        ? 'its sequence number is missing or invalid, so it cannot be ordered. It goes to the dead-letter queue. Check orderGuard.sequence.'
        : 'loading the last sequence number of its key failed. It is retried; the key waits. Check orderGuard.getLastSequence.';
    super(
      `Order guard: ${position.topic}[${String(position.partition)}] offset ${position.offset}: ${what} ` +
        'See `cause` for the original error.',
      { cause },
    );
    this.name = 'OrderGuardError';
    this.topic = position.topic;
    this.partition = position.partition;
    this.offset = position.offset;
    this.failure = failure;
  }
}
