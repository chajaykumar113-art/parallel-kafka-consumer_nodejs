import type { Consumer, EachBatchPayload, KafkaMessage } from 'kafkajs';
import type {
  AdapterEvents,
  ClientAdapter,
  ConsumedMessage,
  OffsetToCommit,
  TopicPartition,
} from '../../core/client-adapter.js';

/** The part of a KafkaJS consumer the adapter uses (only what it needs). */
export type KafkaJsConsumer = Pick<
  Consumer,
  'run' | 'commitOffsets' | 'pause' | 'resume' | 'stop' | 'on' | 'events' | 'subscribe'
>;

/** What the user's handler receives for one message: the same shape as KafkaJS `eachMessage`. */
export interface KafkaJsMessage {
  readonly topic: string;
  readonly partition: number;
  readonly message: KafkaMessage;
}

/** Groups partitions by topic, the shape KafkaJS pause/resume expect. */
export function byTopic(
  partitions: readonly TopicPartition[],
): { topic: string; partitions: number[] }[] {
  const topics = new Map<string, number[]>();
  for (const { topic, partition } of partitions) {
    const list = topics.get(topic) ?? [];
    list.push(partition);
    topics.set(topic, list);
  }
  return [...topics].map(([topic, list]) => ({ topic, partitions: list }));
}

/** Approximate bytes a message holds in memory: key, value and header names and values. */
function sizeOf(message: KafkaMessage): number {
  let size = (message.key?.length ?? 0) + (message.value?.length ?? 0);
  for (const [name, value] of Object.entries(message.headers ?? {})) {
    size += name.length;
    for (const part of Array.isArray(value) ? value : [value]) {
      size += part?.length ?? 0;
    }
  }
  return size;
}

/** A header as text: its first value, decoded as UTF-8. */
export function headerText(message: KafkaMessage, name: string): string | undefined {
  const value = message.headers?.[name];
  const first = Array.isArray(value) ? value[0] : value;
  return first === undefined ? undefined : first.toString();
}

/** A fetched batch in the shape KafkaJS (and KafkaJS-compatible clients) hand to eachBatch. */
export interface KafkaJsBatch {
  readonly topic: string;
  readonly partition: number;
  readonly highWatermark: string;
  readonly messages: readonly KafkaMessage[];
}

/** Turn a batch into core messages; the user's handler later gets `{ topic, partition, message }`. */
export function toConsumedMessages(batch: KafkaJsBatch): ConsumedMessage[] {
  const { topic, partition } = batch;
  // The partition's end offset at this fetch (for lag). Clients send it; tolerate its absence.
  const end: unknown = batch.highWatermark;
  const highWatermark = typeof end === 'string' && /^\d+$/.test(end) ? BigInt(end) : undefined;
  return batch.messages.map((message) => ({
    topic,
    partition,
    offset: BigInt(message.offset),
    key: message.key,
    size: sizeOf(message),
    ...(highWatermark === undefined ? {} : { highWatermark }),
    header: (name: string) => headerText(message, name),
    original: { topic, partition, message } satisfies KafkaJsMessage,
  }));
}

/**
 * Connects a KafkaJS consumer to the core (ADR 0006).
 *
 * - `eachBatch` hands messages over and returns at once, so one slow key never stalls
 *   fetching for other partitions, and heartbeats keep flowing.
 * - `autoCommit` is off. Only the explicit offsets the core passes to {@link commit} are
 *   committed: never KafkaJS's own fetch position, which can be past unfinished messages.
 * - KafkaJS uses eager rebalancing: when a rebalance starts, every partition is given up,
 *   so the core is told it owns nothing until the next group join.
 *
 * The user connects and subscribes the consumer as usual; the adapter runs it.
 */
export class KafkaJsAdapter implements ClientAdapter {
  readonly #consumer: KafkaJsConsumer;
  #removeListeners: (() => void)[] = [];

  constructor(consumer: KafkaJsConsumer) {
    this.#consumer = consumer;
  }

  async start(events: AdapterEvents): Promise<void> {
    const { GROUP_JOIN, REBALANCING } = this.#consumer.events;

    this.#removeListeners = [
      this.#consumer.on(GROUP_JOIN, (event) => {
        const assignment = Object.entries(event.payload.memberAssignment).flatMap(
          ([topic, partitions]) => partitions.map((partition) => ({ topic, partition })),
        );
        events.onAssignment(assignment);
      }),
      this.#consumer.on(REBALANCING, () => {
        events.onAssignment([]);
      }),
    ];

    await this.#consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: true,
      eachBatch: (payload) => {
        this.#handOver(payload, events);
        return Promise.resolve();
      },
    });
  }

  async commit(offsets: readonly OffsetToCommit[]): Promise<void> {
    if (offsets.length === 0) {
      return;
    }
    await this.#consumer.commitOffsets(
      offsets.map(({ topic, partition, offset }) => ({
        topic,
        partition,
        offset: offset.toString(),
      })),
    );
  }

  pause(partitions: readonly TopicPartition[]): void {
    if (partitions.length > 0) {
      this.#consumer.pause(byTopic(partitions));
    }
  }

  resume(partitions: readonly TopicPartition[]): void {
    if (partitions.length > 0) {
      this.#consumer.resume(byTopic(partitions));
    }
  }

  async stop(): Promise<void> {
    for (const remove of this.#removeListeners) {
      remove();
    }
    this.#removeListeners = [];
    await this.#consumer.stop();
  }

  #handOver(payload: EachBatchPayload, events: AdapterEvents): void {
    if (!payload.isRunning() || payload.isStale()) {
      return;
    }
    events.onMessages(toConsumedMessages(payload.batch));
  }
}
