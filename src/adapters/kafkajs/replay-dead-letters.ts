import type { IHeaders, Kafka, KafkaMessage } from 'kafkajs';
import { ParallelConsumerError } from '../../errors.js';
import { DEAD_LETTER_HEADERS } from './kafkajs-dead-letter.js';

/** One dead letter, as the replay filter sees it. */
export interface DeadLetter {
  /** Where the message originally came from. */
  readonly originalTopic: string | undefined;
  readonly originalPartition: number | undefined;
  readonly originalOffset: string | undefined;
  /** `failed`, `parked` or `gap`. */
  readonly reason: string | undefined;
  readonly attempts: number | undefined;
  /** The error name and message, for `failed`. */
  readonly error: string | undefined;
  /** The message as stored in the DLQ: key, value and all headers. */
  readonly message: KafkaMessage;
}

export interface ReplayOptions {
  /** A KafkaJS instance with your connection settings; the replay creates its own clients. */
  readonly kafka: Pick<Kafka, 'consumer' | 'producer' | 'admin'>;
  /** The dead-letter topic to read. */
  readonly dlqTopic: string;
  /**
   * Consumer group that remembers how far the replay got, so a stopped replay continues where it
   * ended and a finished one does not send everything twice. Default: `<dlqTopic>.replay`.
   */
  readonly groupId?: string;
  /** Replay only the dead letters this returns true for (for example one key or one reason). */
  readonly filter?: (deadLetter: DeadLetter) => boolean;
  /** Send everything to this topic instead of each message's original topic. */
  readonly toTopic?: string;
  /** Count what would be replayed without sending or committing anything. Default false. */
  readonly dryRun?: boolean;
}

export interface ReplayResult {
  /** Messages sent back (or that would be, in a dry run). */
  readonly replayed: number;
  /** Messages the filter skipped. */
  readonly filtered: number;
  /** Messages without a `dlq-original-topic` header and no `toTopic`: not sent. */
  readonly invalid: number;
}

const text = (value: IHeaders[string]): string | undefined => {
  const first = Array.isArray(value) ? value[0] : value;
  return first === undefined ? undefined : first.toString();
};

const number = (value: IHeaders[string]): number | undefined => {
  const parsed = Number(text(value));
  return Number.isFinite(parsed) ? parsed : undefined;
};

/** Read a dead letter's `dlq-*` headers. */
export function describeDeadLetter(message: KafkaMessage): DeadLetter {
  const headers = message.headers ?? {};
  return {
    originalTopic: text(headers[DEAD_LETTER_HEADERS.topic]),
    originalPartition: number(headers[DEAD_LETTER_HEADERS.partition]),
    originalOffset: text(headers[DEAD_LETTER_HEADERS.offset]),
    reason: text(headers[DEAD_LETTER_HEADERS.reason]),
    attempts: number(headers[DEAD_LETTER_HEADERS.attempts]),
    error: text(headers[DEAD_LETTER_HEADERS.error]),
    message,
  };
}

/** The message's own headers, without the `dlq-*` ones the DLQ added. */
function originalHeaders(message: KafkaMessage): IHeaders {
  const dlq = new Set<string>(Object.values(DEAD_LETTER_HEADERS));
  const headers: IHeaders = {};
  for (const [name, value] of Object.entries(message.headers ?? {})) {
    if (!dlq.has(name)) {
      headers[name] = value;
    }
  }
  return headers;
}

/**
 * Send dead letters back to their original topic, with their original key, value and headers.
 *
 * - Replays what is in the DLQ when it starts, then resolves; it never waits for new dead letters.
 * - Keeps the order per key: each DLQ partition is read one message at a time, and each send is
 *   acknowledged before the next (idempotent producer, one request in flight).
 * - Remembers its progress in a consumer group, so running it again continues instead of repeating.
 *
 * Fix the cause first: a replayed message runs through your consumer again. With park-key, a key
 * stays parked until its partition is reassigned (restart or rebalance), so restart consumers
 * after fixing, then replay. The replayed events land after newer events of the same key; with the
 * order guard their old sequence numbers are skipped as duplicates if newer ones already ran.
 */
export async function replayDeadLetters(options: ReplayOptions): Promise<ReplayResult> {
  const { kafka, dlqTopic, filter, toTopic, dryRun = false } = options;
  if (typeof dlqTopic !== 'string' || dlqTopic.length === 0) {
    throw new ParallelConsumerError('replayDeadLetters needs dlqTopic, the topic to read.');
  }
  const groupId = options.groupId ?? `${dlqTopic}.replay`;
  const result = { replayed: 0, filtered: 0, invalid: 0 };

  const admin = kafka.admin();
  await admin.connect();
  let remaining: Map<number, bigint>; // partition → end offset to reach
  try {
    const ends = await admin.fetchTopicOffsets(dlqTopic);
    const [progress] = await admin.fetchOffsets({ groupId, topics: [dlqTopic] });
    remaining = new Map();
    for (const { partition, low, high } of ends) {
      const committed = progress?.partitions.find((p) => p.partition === partition)?.offset;
      const start = committed !== undefined && committed !== '-1' ? BigInt(committed) : BigInt(low);
      if (start < BigInt(high)) {
        remaining.set(partition, BigInt(high));
      }
    }
  } finally {
    await admin.disconnect();
  }
  if (remaining.size === 0) {
    return result; // nothing new since the last replay
  }

  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  const consumer = kafka.consumer({ groupId });
  await producer.connect();
  try {
    await consumer.connect();
    await consumer.subscribe({ topics: [dlqTopic], fromBeginning: true });

    await new Promise<void>((resolve, reject) => {
      const finishPartition = (partition: number): void => {
        remaining.delete(partition);
        if (remaining.size === 0) {
          resolve();
        }
      };
      consumer
        .run({
          autoCommit: !dryRun,
          partitionsConsumedConcurrently: 1,
          eachMessage: async ({ partition, message }) => {
            const end = remaining.get(partition);
            if (end === undefined) {
              return; // this partition is done (or a dead letter written after the replay began)
            }
            const offset = BigInt(message.offset);
            if (offset < end) {
              const deadLetter = describeDeadLetter(message);
              const topic = toTopic ?? deadLetter.originalTopic;
              if (topic === undefined) {
                result.invalid++;
              } else if (filter !== undefined && !filter(deadLetter)) {
                result.filtered++;
              } else {
                if (!dryRun) {
                  await producer.send({
                    topic,
                    messages: [
                      { key: message.key, value: message.value, headers: originalHeaders(message) },
                    ],
                  });
                }
                result.replayed++;
              }
            }
            if (offset + 1n >= end) {
              finishPartition(partition);
            }
          },
        })
        .catch(reject);
    });
  } finally {
    await consumer.disconnect(); // commits the progress (unless dry run)
    await producer.disconnect();
  }
  return result;
}
