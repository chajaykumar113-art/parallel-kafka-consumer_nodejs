// Public API of parallel-kafka-consumer.
// Only what is exported here is available to users; everything else is internal.

export {
  ParallelConsumer,
  type DeadLetterEvent,
  type HandlerContext,
  type MessageHandler,
  type MessagePayload,
  type ParallelConsumerEvents,
  type ParallelConsumerOptions,
} from './parallel-consumer.js';
export {
  CommitError,
  DeadLetterError,
  HandlerError,
  HandlerTimeoutError,
  ParallelConsumerError,
  ShutdownTimeoutError,
  type AttemptDetails,
  type MessagePosition,
} from './errors.js';
