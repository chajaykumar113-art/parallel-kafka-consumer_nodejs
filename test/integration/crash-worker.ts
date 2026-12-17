// A consumer process for the crash test. It prints one line per finished event and never stops by
// itself: the test kills it. Settings come from the environment: TOPIC, GROUP_ID and the
// KAFKA_* connection variables (see kafka-env.ts).
import { Kafka, logLevel } from 'kafkajs';
import { ParallelConsumer } from '../../src/index.js';
import { kafkaConfig } from './kafka-env.js';

const { TOPIC: topic, GROUP_ID: groupId } = process.env;
if (!topic || !groupId) {
  throw new Error('TOPIC and GROUP_ID must be set');
}

const kafka = new Kafka({ ...kafkaConfig('pkc-crash-worker'), logLevel: logLevel.NOTHING });
// A short session timeout, so the group notices the killed process quickly.
const consumer = kafka.consumer({ groupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
await consumer.connect();
await consumer.subscribe({ topics: [topic], fromBeginning: true });

const parallel = new ParallelConsumer(consumer, { concurrency: 10, commitIntervalMs: 300 });
parallel.on('error', (error) => {
  process.stderr.write(`${error.message}\n`);
});
await parallel.run(async ({ message }) => {
  const { orderId, seq } = JSON.parse(String(message.value)) as { orderId: string; seq: number };
  await new Promise((resolve) => setTimeout(resolve, 10 + Math.random() * 10));
  process.stdout.write(`done ${orderId} ${String(seq)}\n`);
});
process.stdout.write('ready\n');
