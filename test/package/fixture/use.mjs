// An ESM user: import
import assert from 'node:assert/strict';
import { Kafka } from 'kafkajs';
import { ParallelConsumer, ParallelConsumerError } from 'parallel-kafka-consumer';

const consumer = new Kafka({ clientId: 'smoke', brokers: ['localhost:9092'] }).consumer({
  groupId: 'smoke',
});
const parallel = new ParallelConsumer(consumer);
assert.equal(typeof parallel.run, 'function');
assert.throws(
  () => new ParallelConsumer(consumer, { commitIntervalMs: -1 }),
  ParallelConsumerError,
);
