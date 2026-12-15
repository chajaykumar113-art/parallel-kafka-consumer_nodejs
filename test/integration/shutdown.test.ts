import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { ParallelConsumer, ShutdownTimeoutError } from '../../src/index.js';
import { deleteTestTopics, kafkaConfig } from './kafka-env.js';

const MESSAGES = 10;
const HANGING_OFFSET = '3';

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

describe('graceful shutdown against a real cluster', () => {
  const config = kafkaConfig('pkc-shutdown');
  const kafka = new Kafka({ ...config, logLevel: logLevel.WARN });
  const topic = `pkc-stop-${randomUUID()}`;
  const groupId = `pkc-stop-group-${randomUUID()}`;
  const admin = kafka.admin();
  const producer = kafka.producer();

  beforeAll(async () => {
    await admin.connect();
    await admin.createTopics({
      topics: [
        {
          topic,
          numPartitions: 1,
          replicationFactor: Math.min(3, (config.brokers as string[]).length),
        },
      ],
      waitForLeaders: true,
    });
    await producer.connect();
    await producer.send({
      topic,
      messages: Array.from({ length: MESSAGES }, (_, i) => ({
        key: `order-${String(i)}`,
        value: String(i),
      })),
    });
  });

  afterAll(async () => {
    await producer.disconnect();
    if (deleteTestTopics) {
      await admin.deleteTopics({ topics: [topic] }).catch(() => undefined);
    }
    await admin.disconnect();
  });

  it('stops on time despite a hanging handler, and the message runs again after a restart', async () => {
    // First run: the handler for offset 3 hangs forever, like a database call that never returns.
    // A short fetch wait makes KafkaJS's own consumer.stop() quick (see the README).
    const first = kafka.consumer({ groupId, maxWaitTimeInMs: 1000 });
    await first.connect();
    await first.subscribe({ topics: [topic], fromBeginning: true });
    const errors: unknown[] = [];
    let processed = 0;
    const parallel = new ParallelConsumer(first, { shutdownTimeoutMs: 1000 });
    parallel.on('error', (error) => errors.push(error));
    await parallel.run(async ({ message }) => {
      if (message.offset === HANGING_OFFSET) {
        await new Promise<void>(() => undefined);
      }
      processed++;
    });

    const deadline = Date.now() + 60_000;
    while (processed < MESSAGES - 1 && Date.now() < deadline) {
      await sleep(100);
    }
    const stopStarted = Date.now();
    await parallel.stop();
    const stopTookMs = Date.now() - stopStarted;
    await first.disconnect();

    expect(processed).toBe(MESSAGES - 1);
    // Bounded by shutdownTimeoutMs (1 s) plus KafkaJS finishing its current fetch (maxWaitTimeInMs,
    // 1 s here) and some slack. The point: it does not hang on the stuck handler.
    expect(stopTookMs).toBeLessThan(1000 + 1000 + 2000);
    expect(errors).toEqual([expect.any(ShutdownTimeoutError)]);
    const [committed] = await admin.fetchOffsets({ groupId, topics: [topic] });
    expect(committed?.partitions[0]?.offset).toBe(HANGING_OFFSET); // never past the stuck message

    // Second run (a restart): the unfinished message is delivered again. Nothing was lost.
    const second = kafka.consumer({ groupId });
    await second.connect();
    await second.subscribe({ topics: [topic], fromBeginning: true });
    const redelivered: string[] = [];
    const restarted = new ParallelConsumer(second);
    await restarted.run(({ message }) => {
      redelivered.push(message.offset);
    });
    const deadline2 = Date.now() + 60_000;
    while (!redelivered.includes(HANGING_OFFSET) && Date.now() < deadline2) {
      await sleep(100);
    }
    await restarted.stop();
    await second.disconnect();

    expect(redelivered[0]).toBe(HANGING_OFFSET); // starts exactly at the unfinished message
    console.log(
      `stop() took ${String(stopTookMs)} ms; restart began at offset ${String(redelivered[0])}`,
    );
  });
});
