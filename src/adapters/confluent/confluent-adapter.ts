import type {
  AdapterEvents,
  ClientAdapter,
  OffsetToCommit,
  TopicPartition,
} from '../../core/client-adapter.js';
import { ParallelConsumerError } from '../../errors.js';
import { byTopic, toConsumedMessages, type KafkaJsBatch } from '../kafkajs/kafkajs-adapter.js';

// librdkafka's rebalance codes, as @confluentinc/kafka-javascript reports them in rebalance_cb.
const ASSIGN_PARTITIONS = -175;
const REVOKE_PARTITIONS = -174;

/** What rebalance_cb receives: an error-like object with a code, and the changed partitions. */
type RebalanceCallback = (
  error: { readonly code: number },
  assignment: readonly { readonly topic: string; readonly partition: number }[],
  ...rest: unknown[]
) => void;

/**
 * The part of a @confluentinc/kafka-javascript (KafkaJS-compatible API) consumer the library uses.
 * Declared here, not imported, so the package's types never require that client to be installed.
 */
export interface ConfluentConsumer {
  run(config: {
    eachBatchAutoResolve?: boolean;
    eachBatch: (payload: {
      batch: KafkaJsBatch;
      isRunning(): boolean;
      isStale(): boolean;
    }) => Promise<void>;
  }): Promise<void>;
  commitOffsets(offsets: { topic: string; partition: number; offset: string }[]): Promise<void>;
  pause(topics: { topic: string; partitions: number[] }[]): unknown;
  resume(topics: { topic: string; partitions: number[] }[]): unknown;
  subscribe(subscription: { topics: string[]; fromBeginning?: boolean }): Promise<void>;
}

/** The part of a Confluent KafkaJS-compatible `Kafka` instance used to create the consumer. */
export interface ConfluentKafka<C> {
  consumer(config: never): C;
}

/** Your consumer config: the same object you would pass to `kafka.consumer(...)`. */
export interface ConfluentConsumerConfig {
  readonly kafkaJS?: Readonly<Record<string, unknown>>;
  readonly rebalance_cb?: RebalanceCallback;
  readonly [librdkafkaProperty: string]: unknown;
}

/**
 * Follows the consumer's partitions through rebalance_cb. With cooperative-sticky rebalancing the
 * callback only reports what changed, so the full set is kept here; eager rebalancing (revoke all,
 * assign all) works the same way.
 */
class Assignment {
  readonly #owned = new Map<string, TopicPartition>();
  #listener: ((partitions: readonly TopicPartition[]) => void) | undefined;

  onRebalance(code: number, changed: readonly TopicPartition[]): void {
    for (const { topic, partition } of changed) {
      const id = `${topic}\u0000${String(partition)}`;
      if (code === ASSIGN_PARTITIONS) {
        this.#owned.set(id, { topic, partition });
      } else if (code === REVOKE_PARTITIONS) {
        this.#owned.delete(id);
      }
    }
    if (code === ASSIGN_PARTITIONS || code === REVOKE_PARTITIONS) {
      this.#listener?.(this.current);
    }
  }

  get current(): TopicPartition[] {
    return [...this.#owned.values()];
  }

  listen(listener: ((partitions: readonly TopicPartition[]) => void) | undefined): void {
    this.#listener = listener;
  }
}

/** Consumers created by confluentConsumer(), with the assignment their callback follows. */
const created = new WeakMap<object, Assignment>();

/**
 * Create a @confluentinc/kafka-javascript consumer that ParallelConsumer can drive. The client has
 * no events to follow rebalances afterwards, so this adds a rebalance callback (yours, if any, is
 * still called) and turns auto-commit off; then use it like any consumer:
 *
 * ```ts
 * const consumer = confluentConsumer(kafka, { kafkaJS: { groupId: 'order-service' } });
 * await consumer.connect();
 * await consumer.subscribe({ topics: ['order-events'] });
 * const parallel = new ParallelConsumer(consumer, { concurrency: 50 });
 * ```
 */
export function confluentConsumer<C extends ConfluentConsumer>(
  kafka: ConfluentKafka<C>,
  config: ConfluentConsumerConfig,
): C {
  const assignment = new Assignment();
  const userCallback = config.rebalance_cb;
  const consumer = kafka.consumer({
    ...config,
    kafkaJS: { ...config.kafkaJS, autoCommit: false },
    rebalance_cb: ((error, changed, ...rest) => {
      assignment.onRebalance(error.code, changed);
      userCallback?.(error, changed, ...rest);
    }) satisfies RebalanceCallback,
  } as never);
  created.set(consumer, assignment);
  return consumer;
}

/** Whether a consumer was created by confluentConsumer(). */
export function isConfluentConsumer(consumer: object): boolean {
  return created.has(consumer);
}

/**
 * Connects a Confluent consumer to the core, like the KafkaJS adapter (ADR 0016): eachBatch hands
 * batches over and returns at once, only explicit offsets are committed, and the rebalance
 * callback reports the assignment. The client has no stop(), so stop() pauses every partition and
 * ignores further batches; disconnect the consumer afterwards as usual.
 */
export class ConfluentAdapter implements ClientAdapter {
  readonly #consumer: ConfluentConsumer;
  readonly #assignment: Assignment;
  #stopped = false;

  constructor(consumer: ConfluentConsumer) {
    const assignment = created.get(consumer);
    if (assignment === undefined) {
      throw new ParallelConsumerError(
        'This Confluent consumer was not created with confluentConsumer(). Create it with ' +
          '`confluentConsumer(kafka, { kafkaJS: { groupId } })` so the library can follow rebalances.',
      );
    }
    this.#consumer = consumer;
    this.#assignment = assignment;
  }

  async start(events: AdapterEvents): Promise<void> {
    this.#assignment.listen((partitions) => {
      events.onAssignment(partitions);
    });
    if (this.#assignment.current.length > 0) {
      events.onAssignment(this.#assignment.current);
    }
    await this.#consumer.run({
      eachBatchAutoResolve: true,
      eachBatch: (payload) => {
        if (!this.#stopped && payload.isRunning() && !payload.isStale()) {
          events.onMessages(toConsumedMessages(payload.batch));
        }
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
    if (partitions.length > 0 && !this.#stopped) {
      this.#consumer.resume(byTopic(partitions));
    }
  }

  stop(): Promise<void> {
    this.#stopped = true;
    this.#assignment.listen(undefined);
    this.pause(this.#assignment.current);
    return Promise.resolve();
  }
}
