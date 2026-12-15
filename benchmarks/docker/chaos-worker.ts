// One consumer process of the crash + rebalance scenario (run.ts starts and kills these). It
// prints finished events as "order:seq" tokens, a line at a time, for the parent to check.
import { Kafka, logLevel } from 'kafkajs';
import { ParallelConsumer } from '../../src/index.js';
import { kafkaConfig } from '../../test/integration/kafka-env.js';

const { TOPIC: topic, GROUP_ID: groupId, WORKER: name = 'worker' } = process.env;
if (!topic || !groupId) {
  throw new Error('TOPIC and GROUP_ID must be set');
}
const MIN_MS = Number(process.env.HANDLER_MIN_MS ?? 2);
const MAX_MS = Number(process.env.HANDLER_MAX_MS ?? 8);
const CONCURRENCY = Number(process.env.LIBRARY_CONCURRENCY ?? 500);

const kafka = new Kafka({ ...kafkaConfig(`bench-chaos-${name}`), logLevel: logLevel.NOTHING });
// A short session timeout, so the group notices a killed worker quickly.
const consumer = kafka.consumer({
  groupId,
  sessionTimeout: 6000,
  heartbeatInterval: 1000,
  maxBytes: 10_485_760,
});
await consumer.connect();
await consumer.subscribe({ topics: [topic], fromBeginning: true });

let buffer: string[] = [];
setInterval(() => {
  if (buffer.length > 0) {
    process.stdout.write(`${buffer.join(' ')}\n`);
    buffer = [];
  }
}, 50);

const parallel = new ParallelConsumer(consumer, {
  concurrency: CONCURRENCY,
  commitIntervalMs: 1000,
  maxBufferedMessages: 50_000,
});
parallel.on('error', () => undefined);
await parallel.run(async ({ message }) => {
  await new Promise((resolve) => setTimeout(resolve, MIN_MS + Math.random() * (MAX_MS - MIN_MS)));
  buffer.push(String(message.value));
});
