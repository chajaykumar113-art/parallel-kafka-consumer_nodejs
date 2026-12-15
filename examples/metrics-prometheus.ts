/**
 * Expose `parallel.metrics()` to Prometheus, with no extra dependency: a tiny HTTP endpoint that
 * writes the Prometheus text format. (With prom-client or OpenTelemetry, read the same snapshot
 * inside a collect callback or an observable gauge instead.)
 *
 *   KAFKA_BROKERS=localhost:9092 npx tsx examples/metrics-prometheus.ts
 *   curl localhost:9464/metrics
 */
import { createServer } from 'node:http';
import { Kafka } from 'kafkajs';
import { ParallelConsumer, type ParallelConsumerMetrics } from '../src/index.js';

const kafka = new Kafka({
  clientId: 'order-service',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
});
const consumer = kafka.consumer({ groupId: 'order-service' });
await consumer.connect();
await consumer.subscribe({ topics: ['order-events'] });

const parallel = new ParallelConsumer(consumer, { concurrency: 50 });
parallel.on('error', (error) => {
  console.error(error.message);
});
await parallel.run(async () => {
  await new Promise((resolve) => setTimeout(resolve, 20)); // your work
});

/** Turn a snapshot into Prometheus text: gauges for "now", counters for "since start". */
function toPrometheus(m: ParallelConsumerMetrics): string {
  const lines: string[] = [];
  const metric = (name: string, type: 'gauge' | 'counter', help: string, value: number): void => {
    lines.push(
      `# HELP pkc_${name} ${help}`,
      `# TYPE pkc_${name} ${type}`,
      `pkc_${name} ${String(value)}`,
    );
  };
  metric('running', 'gauge', 'Handlers running now.', m.running);
  metric('queued', 'gauge', 'Messages waiting for their key or a slot.', m.queued);
  metric('held', 'gauge', 'Events held by the order guard.', m.held);
  metric('buffered_bytes', 'gauge', 'Bytes of buffered messages.', m.bufferedBytes);
  metric('paused', 'gauge', '1 while fetching is paused by backpressure.', m.paused ? 1 : 0);
  metric('processed_total', 'counter', 'Messages whose handler succeeded.', m.processed);
  metric('failed_attempts_total', 'counter', 'Failed handler attempts.', m.failedAttempts);
  metric('duplicates_skipped_total', 'counter', 'Duplicates skipped.', m.duplicatesSkipped);
  metric('gaps_timed_out_total', 'counter', 'Order gaps that timed out.', m.gapsTimedOut);
  metric('commits_total', 'counter', 'Successful commits.', m.commits);
  metric('commit_errors_total', 'counter', 'Failed commits.', m.commitErrors);
  metric('rebalances_total', 'counter', 'Assignment changes.', m.rebalances);

  lines.push(
    '# HELP pkc_dead_lettered_total Messages written to the DLQ.',
    '# TYPE pkc_dead_lettered_total counter',
  );
  for (const [reason, count] of Object.entries(m.deadLettered)) {
    lines.push(`pkc_dead_lettered_total{reason="${reason}"} ${String(count)}`);
  }
  lines.push('# HELP pkc_lag Messages not finished or not fetched yet.', '# TYPE pkc_lag gauge');
  for (const p of m.partitions) {
    if (p.lag !== undefined) {
      lines.push(`pkc_lag{topic="${p.topic}",partition="${String(p.partition)}"} ${String(p.lag)}`);
    }
  }
  return `${lines.join('\n')}\n`;
}

const server = createServer((request, response) => {
  if (request.url !== '/metrics') {
    response.writeHead(404).end();
    return;
  }
  response.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
  response.end(toPrometheus(parallel.metrics()));
});
server.listen(9464);

process.once('SIGTERM', () => {
  server.close();
  void parallel.stop().then(() => consumer.disconnect());
});
