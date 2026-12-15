// Public API of parallel-kafka-consumer.
// Only what is exported here is available to users; everything else is internal.

export {
  ParallelConsumer,
  type DeadLetterEvent,
  type GapEvent,
  type HandlerContext,
  type MessageHandler,
  type MessagePayload,
  type Ordering,
  type OrderGuardOptions,
  type ParallelConsumerMetrics,
  type PartitionMetrics,
  type SequenceNumber,
  type ParallelConsumerEvents,
  type ParallelConsumerOptions,
} from './parallel-consumer.js';
export {
  CommitError,
  DeadLetterError,
  HandlerError,
  HandlerTimeoutError,
  OrderGuardError,
  ParallelConsumerError,
  ShutdownTimeoutError,
  type AttemptDetails,
  type MessagePosition,
} from './errors.js';
export {
  describeDeadLetter,
  replayDeadLetters,
  type DeadLetter,
  type ReplayOptions,
  type ReplayResult,
} from './adapters/kafkajs/replay-dead-letters.js';
export {
  confluentConsumer,
  type ConfluentConsumer,
  type ConfluentConsumerConfig,
  type ConfluentKafka,
} from './adapters/confluent/confluent-adapter.js';
