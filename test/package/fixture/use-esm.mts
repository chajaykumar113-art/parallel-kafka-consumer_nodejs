// A TypeScript ESM user: the documented quick start must type-check.
import { Kafka } from 'kafkajs';
import {
  HandlerError,
  ParallelConsumer,
  type MessageHandler,
  type ParallelConsumerOptions,
} from 'parallel-kafka-consumer';

const kafka = new Kafka({ clientId: 'order-service', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'order-service' });

const options: ParallelConsumerOptions = { concurrency: 50 };
export const parallel = new ParallelConsumer(consumer, options);

parallel.on('error', (error) => {
  if (error instanceof HandlerError) {
    const where: string = `${error.topic}[${String(error.partition)}]@${error.offset}`;
    void where;
  }
});

const handler: MessageHandler = async ({ topic, partition, message }) => {
  const value: Buffer | null = message.value;
  void topic;
  void partition;
  void value;
  await Promise.resolve();
};

export const started: Promise<void> = parallel.run(handler);
export const stopped = (): Promise<void> => parallel.stop();
