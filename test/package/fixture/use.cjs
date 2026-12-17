// A CommonJS user: require()
const assert = require('node:assert/strict');
const { Kafka } = require('kafkajs');
const {
  ParallelConsumer,
  ParallelConsumerError,
  HandlerError,
  CommitError,
  HandlerTimeoutError,
  OrderGuardError,
} = require('parallel-kafka-consumer');

// The public API is there and usable with a real KafkaJS consumer (no broker needed).
const consumer = new Kafka({ clientId: 'smoke', brokers: ['localhost:9092'] }).consumer({
  groupId: 'smoke',
});
const parallel = new ParallelConsumer(consumer, { concurrency: 5 });
assert.equal(typeof parallel.run, 'function');
assert.equal(typeof parallel.stop, 'function');
assert.equal(typeof parallel.on, 'function');

// Mistakes are explained.
assert.throws(() => new ParallelConsumer(consumer, { concurrency: 0 }), /options\.concurrency/);

// Error classes and their hierarchy.
assert.ok(
  new HandlerError({ topic: 't', partition: 0, offset: '1' }, null) instanceof
    ParallelConsumerError,
);
assert.ok(new CommitError(null) instanceof ParallelConsumerError);
assert.ok(new HandlerTimeoutError(1000) instanceof ParallelConsumerError);
assert.ok(
  new OrderGuardError({ topic: 't', partition: 0, offset: '1' }, 'lookup-failed', null) instanceof
    ParallelConsumerError,
);
assert.equal(parallel.metrics().processed, 0);

// Internal files must stay private.
assert.throws(() => require('parallel-kafka-consumer/dist/errors.js'), {
  code: 'ERR_PACKAGE_PATH_NOT_EXPORTED',
});
