/**
 * Send dead letters back to their original topic after you fixed the cause.
 *
 *   KAFKA_BROKERS=localhost:9092 npx tsx examples/replay-dlq.ts            # dry run: counts only
 *   KAFKA_BROKERS=localhost:9092 REPLAY=yes npx tsx examples/replay-dlq.ts # sends
 *
 * Restart your consumers first if keys are parked (park-key keeps a key parked until its
 * partition is reassigned), then replay. Running it again only sends what arrived since.
 */
import { Kafka } from 'kafkajs';
import { replayDeadLetters } from '../src/index.js';

const kafka = new Kafka({
  clientId: 'order-service-replay',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
});

const result = await replayDeadLetters({
  kafka,
  dlqTopic: 'order-events.dlq',
  // Only what failed (parked and gap events follow their key automatically if you replay all).
  filter: ({ reason, error }) => reason === 'failed' && !error?.startsWith('ValidationError'),
  dryRun: process.env.REPLAY !== 'yes',
});

console.log(
  `${process.env.REPLAY === 'yes' ? 'Replayed' : 'Would replay'} ${String(result.replayed)}, ` +
    `filtered ${String(result.filtered)}, without origin ${String(result.invalid)}`,
);
