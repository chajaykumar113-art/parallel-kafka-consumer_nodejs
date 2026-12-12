import { defineConfig } from 'vitest/config';

// Integration tests need a running Kafka cluster (KAFKA_BROKERS, default: the local 3-node lab).
export default defineConfig({
  test: {
    include: ['test/integration/**/*.test.ts'],
    environment: 'node',
    // One file at a time: tests share one cluster, and parallel topic creation on a freshly
    // started cluster can fail before its metadata settles.
    fileParallelism: false,
    testTimeout: 90_000,
    hookTimeout: 90_000,
  },
});
