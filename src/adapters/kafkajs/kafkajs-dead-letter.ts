import type { IHeaders, Producer } from 'kafkajs';
import type { DeadLetterRecord, DeadLetterSink } from '../../core/dead-letter.js';
import type { KafkaJsMessage } from './kafkajs-adapter.js';

/** The part of a KafkaJS producer the DLQ uses. */
export type KafkaJsProducer = Pick<Producer, 'send'>;

/** Headers added to every dead letter, next to the message's own headers. */
export const DEAD_LETTER_HEADERS = {
  topic: 'dlq-original-topic',
  partition: 'dlq-original-partition',
  offset: 'dlq-original-offset',
  reason: 'dlq-reason',
  attempts: 'dlq-attempts',
  error: 'dlq-error',
} as const;

const MAX_ERROR_LENGTH = 1000;

/** The error's name and message only: no stack trace, bounded in size. */
function describeError(error: unknown): string {
  const text = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
  return text.slice(0, MAX_ERROR_LENGTH);
}

/**
 * Writes dead letters with a KafkaJS producer. The original key, value and headers are kept, so a
 * replay can send the message back unchanged; `dlq-*` headers say where it came from and why.
 * The producer must be connected, and the topic must exist.
 */
export class KafkaJsDeadLetterSink implements DeadLetterSink {
  readonly #producer: KafkaJsProducer;
  readonly #topic: string;

  constructor(producer: KafkaJsProducer, topic: string) {
    this.#producer = producer;
    this.#topic = topic;
  }

  async send(record: DeadLetterRecord): Promise<void> {
    const { message } = record.message.original as KafkaJsMessage;
    const headers: IHeaders = {
      ...message.headers,
      [DEAD_LETTER_HEADERS.topic]: record.message.topic,
      [DEAD_LETTER_HEADERS.partition]: String(record.message.partition),
      [DEAD_LETTER_HEADERS.offset]: record.message.offset.toString(),
      [DEAD_LETTER_HEADERS.reason]: record.reason,
      [DEAD_LETTER_HEADERS.attempts]: String(record.attempts),
    };
    if (record.error !== undefined) {
      headers[DEAD_LETTER_HEADERS.error] = describeError(record.error);
    }

    await this.#producer.send({
      topic: this.#topic,
      messages: [{ key: message.key, value: message.value, headers }],
    });
  }
}
