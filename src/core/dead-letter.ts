import type { ConsumedMessage } from './client-adapter.js';

/** Why a message went to the dead-letter queue. */
export type DeadLetterReason =
  /** Its handler failed on every attempt. */
  | 'failed'
  /** An earlier message of the same key went to the DLQ, so this one followed it unprocessed. */
  | 'parked'
  /** Order guard: a sequence number before it never arrived within gapTimeoutMs (ADR 0003). */
  | 'gap';

/** One message on its way to the dead-letter queue. */
export interface DeadLetterRecord {
  readonly message: ConsumedMessage;
  readonly reason: DeadLetterReason;
  /** How many times the handler ran for it (0 for a parked or gap message). */
  readonly attempts: number;
  /** The last handler error, for `failed` messages. */
  readonly error?: unknown;
}

/**
 * Where the core sends dead letters. Each Kafka client gets an implementation (dependency
 * inversion: the core never talks to a producer directly). `send` resolves only once the record
 * is safely stored; a rejection makes the core retry and hold the commit point.
 */
export interface DeadLetterSink {
  send(record: DeadLetterRecord): Promise<void>;
}
