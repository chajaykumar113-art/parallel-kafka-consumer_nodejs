/** Where a message lives in Kafka. */
export interface MessageLocation {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
}

/** A Kafka message key as clients hand it over: bytes, text, or nothing. */
export type RawKey = Uint8Array | string | null | undefined;

// Kafka topic names cannot contain this character, so it can never appear inside a part.
const SEPARATOR = '\u0000';

/**
 * Turns a message's Kafka key into the key of its queue.
 *
 * - Messages with the same key in the same topic-partition share one queue (kept in order).
 * - A null key means "no order needed" (ADR 0005): every such message gets its own queue.
 * - Key bytes are compared exactly. Decoding them as UTF-8 could turn different invalid
 *   byte sequences into the same text and wrongly merge two keys, so bytes map 1:1 instead.
 */
export function toQueueKey(rawKey: RawKey, location: MessageLocation): string {
  const scope = `${location.topic}${SEPARATOR}${String(location.partition)}${SEPARATOR}`;

  if (rawKey === null || rawKey === undefined) {
    return `${scope}n${SEPARATOR}${String(location.offset)}`;
  }

  const bytes =
    typeof rawKey === 'string'
      ? Buffer.from(rawKey, 'utf8')
      : Buffer.from(rawKey.buffer, rawKey.byteOffset, rawKey.byteLength);

  return `${scope}k${SEPARATOR}${bytes.toString('latin1')}`;
}

/**
 * Which messages must run one after another:
 *
 * - `key`: messages with the same key in a partition (the default).
 * - `partition`: every message of a partition, one at a time; partitions run in parallel.
 * - `none`: nothing; every message runs as soon as a slot is free. Commits stay safe.
 */
export type OrderingMode = 'key' | 'partition' | 'none';

/** The queue a message joins under the given ordering mode. */
export function queueKeyFor(mode: OrderingMode, rawKey: RawKey, location: MessageLocation): string {
  switch (mode) {
    case 'key':
      return toQueueKey(rawKey, location);
    case 'partition':
      return `${location.topic}${SEPARATOR}${String(location.partition)}${SEPARATOR}p`;
    case 'none':
      return toQueueKey(null, location);
  }
}
