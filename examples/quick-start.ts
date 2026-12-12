/**
 * Quick start: replace `consumer.run({ eachMessage })` with ParallelConsumer.
 *
 *   KAFKA_BROKERS=localhost:9092 KAFKA_TOPIC=order-events npx tsx examples/quick-start.ts
 *
 * Press Ctrl+C to stop: in-flight messages finish and progress is committed first.
 */
import { Kafka } from 'kafkajs';
import { ParallelConsumer } from '../src/index.js';

const kafka = new Kafka({
  clientId: 'order-service',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
});
const consumer = kafka.consumer({ groupId: 'order-service' });

await consumer.connect();
await consumer.subscribe({ topics: [process.env.KAFKA_TOPIC ?? 'order-events'] });

const parallel = new ParallelConsumer(consumer, { concurrency: 50 });

parallel.on('error', (error) => {
  console.error(error.message, error.cause);
});

await parallel.run(async ({ topic, partition, message }) => {
  // Messages with the same key run one after another; different keys run in parallel.
  console.log(`${topic}[${String(partition)}] ${String(message.key)} → ${String(message.value)}`);
  await new Promise((resolve) => setTimeout(resolve, 50)); // your database or API call
});

process.on('SIGINT', () => {
  void parallel.stop().then(() => consumer.disconnect());
});
