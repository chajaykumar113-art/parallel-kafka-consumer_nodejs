// A TypeScript CommonJS user: types must resolve.
import { Kafka } from 'kafkajs';
import { ParallelConsumer, ParallelConsumerError } from 'parallel-kafka-consumer';

const consumer = new Kafka({ clientId: 'smoke', brokers: ['localhost:9092'] }).consumer({
  groupId: 'smoke',
});

export const parallel = new ParallelConsumer(consumer, { concurrency: 5 });
export const err: Error = new ParallelConsumerError('boom', { cause: 1 });
