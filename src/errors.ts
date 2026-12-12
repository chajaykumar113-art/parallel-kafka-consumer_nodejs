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

/**
 * Your handler threw or rejected for one message. The original error is in `cause`.
 * The commit point does not move past this message, so it is never skipped.
 */
export class HandlerError extends ParallelConsumerError {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;

  constructor(position: MessagePosition, cause: unknown) {
    super(
      `The handler failed for ${position.topic}[${String(position.partition)}] at offset ${position.offset}. ` +
        'The offset is not committed past this message. See `cause` for the original error.',
      { cause },
    );
    this.name = 'HandlerError';
    this.topic = position.topic;
    this.partition = position.partition;
    this.offset = position.offset;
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
