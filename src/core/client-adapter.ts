/**
 * The contract between the core and a Kafka client.
 *
 * The core only talks to this interface, never to KafkaJS or any other client directly
 * (dependency inversion). Each client gets its own adapter that implements it.
 */

/** One partition of one topic. */
export interface TopicPartition {
  readonly topic: string;
  readonly partition: number;
}

/** A message as the core sees it, whatever client delivered it. */
export interface ConsumedMessage extends TopicPartition {
  readonly offset: bigint;
  /** The Kafka key bytes, or `null` when the message has no key. */
  readonly key: Uint8Array | null;
  /** The partition's end offset when the message was fetched, if the client knows it (for lag). */
  readonly highWatermark?: bigint;
  /** Approximate memory the message takes (key, value and headers), in bytes. Default 0. */
  readonly size?: number;
  /** Read a header as text (first value), if the client supports headers. */
  readonly header?: (name: string) => string | undefined;
  /** The client's own message object, handed unchanged to the user's handler. */
  readonly original: unknown;
}

/** An offset to commit: the next offset to read for that partition. */
export interface OffsetToCommit extends TopicPartition {
  readonly offset: bigint;
}

/** What the adapter reports to the core. Both callbacks must return quickly. */
export interface AdapterEvents {
  /** A fetched batch. The adapter hands it over and returns at once (ADR 0006). */
  onMessages(messages: readonly ConsumedMessage[]): void;
  /** The full set of partitions this consumer owns, after every (re)assignment. */
  onAssignment(partitions: readonly TopicPartition[]): void;
}

export interface ClientAdapter {
  /** Connect, join the group and start delivering events. */
  start(events: AdapterEvents): Promise<void>;
  /** Commit exactly these offsets, nothing else. */
  commit(offsets: readonly OffsetToCommit[]): Promise<void>;
  /** Stop fetching from these partitions until resumed. */
  pause(partitions: readonly TopicPartition[]): void;
  /** Start fetching from these partitions again. */
  resume(partitions: readonly TopicPartition[]): void;
  /** Leave the group and disconnect. */
  stop(): Promise<void>;
}
