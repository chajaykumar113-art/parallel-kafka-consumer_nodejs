// A TypeScript ESM user: the documented quick start must type-check.
import { Kafka } from 'kafkajs';
import {
  HandlerError,
  HandlerTimeoutError,
  ParallelConsumer,
  type MessageHandler,
  type ParallelConsumerOptions,
} from 'parallel-kafka-consumer';

const kafka = new Kafka({ clientId: 'order-service', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'order-service' });

const options: ParallelConsumerOptions = {
  concurrency: 50,
  handlerTimeoutMs: 10_000,
  retry: { retryable: (error) => !(error instanceof TypeError) },
  ordering: 'key',
  maxBufferedBytes: 50 * 1024 * 1024,
  orderGuard: {
    sequence: ({ message }) => Number(message.headers?.version),
    getLastSequence: () => Promise.resolve(null),
  },
  dlq: { topic: 'order-events.dlq', producer: kafka.producer() },
};
export const parallel = new ParallelConsumer(consumer, options);

parallel.on('error', (error) => {
  if (error instanceof HandlerError) {
    const where: string = `${error.topic}[${String(error.partition)}]@${error.offset}`;
    void where;
    if (error.cause instanceof HandlerTimeoutError) {
      const limit: number = error.cause.timeoutMs;
      void limit;
    }
  }
});

const handler: MessageHandler = async (
  { topic, partition, message },
  { signal, attempt, messageId },
) => {
  const id: string = messageId;
  void id;
  const value: Buffer | null = message.value;
  const aborted: boolean = signal.aborted;
  const tries: number = attempt;
  void aborted;
  void tries;
  void topic;
  void partition;
  void value;
  await Promise.resolve();
};

parallel.on('gap', ({ key, expected }) => {
  const what: string = `${key} waits for ${expected}`;
  void what;
});
const lag: number | undefined = parallel.metrics().partitions[0]?.lag;
void lag;

export const started: Promise<void> = parallel.run(handler);
export const stopped = (): Promise<void> => parallel.stop();
