import type { ConsumedMessage } from './client-adapter.js';

/**
 * Headers of a message waiting in a delay topic (ADR 0015). The first three keep the message's
 * first origin, so a dead letter or a replay always points back to the original topic.
 */
export const DELAY_HEADERS = {
  topic: 'pkc-retry-original-topic',
  partition: 'pkc-retry-original-partition',
  offset: 'pkc-retry-original-offset',
  attempt: 'pkc-retry-attempt',
  dueAt: 'pkc-retry-due-at',
  error: 'pkc-retry-error',
} as const;

/** A message on its way to the delay topic. */
export interface DelayRecord {
  readonly message: ConsumedMessage;
  /** Which delayed round this is: 1 for the first. */
  readonly attempt: number;
  /** When it may run again, in epoch milliseconds. */
  readonly dueAt: number;
  /** The last handler error. */
  readonly error: unknown;
}

/** Where the core sends messages to wait. `send` resolves once the record is stored. */
export interface DelaySink {
  send(record: DelayRecord): Promise<void>;
}

/** How many delayed rounds the message has had: 0 unless it came from the delay topic. */
export function delayedAttemptOf(message: ConsumedMessage, delayTopic: string): number {
  if (message.topic !== delayTopic) {
    return 0;
  }
  const attempt = Number(message.header?.(DELAY_HEADERS.attempt));
  return Number.isInteger(attempt) && attempt > 0 ? attempt : 0;
}

/** When a message from the delay topic may run, in epoch milliseconds (0: now). */
export function dueAtOf(message: ConsumedMessage): number {
  const dueAt = Number(message.header?.(DELAY_HEADERS.dueAt));
  return Number.isFinite(dueAt) ? dueAt : 0;
}
