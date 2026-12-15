import type { IHeaders, Producer } from 'kafkajs';
import type { DeadLetterRecord, DeadLetterSink } from '../../core/dead-letter.js';
import { DELAY_HEADERS, type DelayRecord, type DelaySink } from '../../core/delay-retry.js';
import { headerText, type KafkaJsMessage } from './kafkajs-adapter.js';

/**
 * The part of a producer the DLQ and the delay topic use: `send`, as in KafkaJS and in
 * @confluentinc/kafka-javascript's KafkaJS-compatible API. Both producers fit.
 */
export interface KafkaJsProducer {
  send(record: {
    topic: string;
    messages: { key: Buffer | string | null; value: Buffer | string | null; headers?: IHeaders }[];
  }): Promise<unknown>;
}

/** A KafkaJS producer, as before: it fits {@link KafkaJsProducer}. */
export type KafkaJsNativeProducer = Pick<Producer, 'send'>;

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

/** The message's own headers, without the delay-topic ones (`pkc-retry-*`). */
function withoutDelayHeaders(headers: IHeaders | undefined): IHeaders {
  const delay = new Set<string>(Object.values(DELAY_HEADERS));
  const result: IHeaders = {};
  for (const [name, value] of Object.entries(headers ?? {})) {
    if (!delay.has(name)) {
      result[name] = value;
    }
  }
  return result;
}

/** Where the message first came from: a delay-topic message carries its origin in headers. */
function originOf(
  original: KafkaJsMessage,
  record: { message: { topic: string; partition: number; offset: bigint } },
) {
  const { message } = original;
  return {
    topic: headerText(message, DELAY_HEADERS.topic) ?? record.message.topic,
    partition: headerText(message, DELAY_HEADERS.partition) ?? String(record.message.partition),
    offset: headerText(message, DELAY_HEADERS.offset) ?? record.message.offset.toString(),
  };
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
    const original = record.message.original as KafkaJsMessage;
    const { message } = original;
    const origin = originOf(original, record);
    const headers: IHeaders = {
      ...withoutDelayHeaders(message.headers),
      [DEAD_LETTER_HEADERS.topic]: origin.topic,
      [DEAD_LETTER_HEADERS.partition]: origin.partition,
      [DEAD_LETTER_HEADERS.offset]: origin.offset,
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

/**
 * Writes messages to the delay topic (ADR 0015): original key, value and headers, plus
 * `pkc-retry-*` headers with the first origin, the delayed round, the due time and the error.
 */
export class KafkaJsDelaySink implements DelaySink {
  readonly #producer: KafkaJsProducer;
  readonly #topic: string;

  constructor(producer: KafkaJsProducer, topic: string) {
    this.#producer = producer;
    this.#topic = topic;
  }

  async send(record: DelayRecord): Promise<void> {
    const original = record.message.original as KafkaJsMessage;
    const { message } = original;
    const origin = originOf(original, record);
    await this.#producer.send({
      topic: this.#topic,
      messages: [
        {
          key: message.key,
          value: message.value,
          headers: {
            ...withoutDelayHeaders(message.headers),
            [DELAY_HEADERS.topic]: origin.topic,
            [DELAY_HEADERS.partition]: origin.partition,
            [DELAY_HEADERS.offset]: origin.offset,
            [DELAY_HEADERS.attempt]: String(record.attempt),
            [DELAY_HEADERS.dueAt]: String(record.dueAt),
            [DELAY_HEADERS.error]: describeError(record.error),
          },
        },
      ],
    });
  }
}
