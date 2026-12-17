/**
 * A production-style order consumer: key order, idempotency, a DLQ, a handler timeout,
 * errors that skip retries, and a clean stop on deploy.
 *
 *   KAFKA_BROKERS=localhost:9092 PAYMENT_API_URL=http://localhost:8080/charge \
 *     npx tsx examples/orders-production.ts
 *
 * Producers must send every event of one order with `key: orderId`, so CREATED → PAID → SHIPPED
 * of an order run one after another. The topics `order-events` and `order-events.dlq` must exist.
 */
import { Kafka } from 'kafkajs';
import { HandlerTimeoutError, ParallelConsumer } from '../src/index.js';

interface OrderEvent {
  readonly orderId: string;
  readonly type: 'CREATED' | 'PAID' | 'SHIPPED';
  readonly amount: number;
}

/** Bad data: retrying cannot fix it, so it goes to the DLQ at once. */
class ValidationError extends Error {}

function parse(value: Buffer | null): OrderEvent {
  const event = JSON.parse(String(value)) as Partial<OrderEvent>;
  if (typeof event.orderId !== 'string' || typeof event.amount !== 'number' || event.amount < 0) {
    throw new ValidationError('invalid order event');
  }
  return event as OrderEvent;
}

// Stand-in for your database: messages already handled, by messageId. Use a table with a unique
// key in real code, written in the same transaction as the work itself.
const processed = new Set<string>();

const kafka = new Kafka({
  clientId: 'order-service',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
});
const consumer = kafka.consumer({ groupId: 'order-service', maxWaitTimeInMs: 1000 });
const dlqProducer = kafka.producer();

await Promise.all([consumer.connect(), dlqProducer.connect()]);
await consumer.subscribe({ topics: ['order-events'] });

const parallel = new ParallelConsumer(consumer, {
  concurrency: 50, // close to what the payment API and database can take
  handlerTimeoutMs: 10_000, // a hung call is aborted and retried
  retry: {
    maxAttempts: 5,
    retryable: (error) => !(error instanceof ValidationError),
  },
  dlq: { topic: 'order-events.dlq', producer: dlqProducer },
  onKeyFailure: 'park-key', // after a DLQ'd CREATED, its PAID and SHIPPED follow it, unprocessed
});

parallel.on('error', (error) => {
  const timedOut = error.cause instanceof HandlerTimeoutError ? ' (timed out)' : '';
  console.error(`${error.message}${timedOut}`);
});
parallel.on('dlq', ({ topic, partition, offset, reason, attempts }) => {
  console.warn(`DLQ: ${topic}[${String(partition)}]@${offset} ${reason} after ${String(attempts)}`);
});

await parallel.run(async ({ message }, { signal, messageId }) => {
  if (processed.has(messageId)) {
    return; // already done before a crash or rebalance: delivery is at-least-once
  }
  const event = parse(message.value);

  if (event.type === 'PAID') {
    const response = await fetch(process.env.PAYMENT_API_URL ?? 'http://localhost:8080/charge', {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': messageId },
      body: JSON.stringify(event),
      signal, // aborted when handlerTimeoutMs passes
    });
    if (response.status >= 400 && response.status < 500) {
      throw new ValidationError(`payment rejected: ${String(response.status)}`);
    }
    if (!response.ok) {
      throw new Error(`payment API answered ${String(response.status)}`); // retried
    }
  }

  processed.add(messageId);
});

// On deploy: finish running work (up to shutdownTimeoutMs), commit, then disconnect.
const shutdown = (): void => {
  void parallel.stop().then(() => Promise.all([consumer.disconnect(), dlqProducer.disconnect()]));
};
process.once('SIGTERM', shutdown);
process.once('SIGINT', shutdown);
