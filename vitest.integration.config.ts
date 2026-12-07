import { defineConfig } from 'vitest/config';

// Integration tests need a running Kafka cluster (KAFKA_BROKERS, default: the local 3-node lab).
export default defineConfig({
  test: {
    include: ['test/integration/**/*.test.ts'],
    environment: 'node',
    testTimeout: 90_000,
    hookTimeout: 90_000,
  },
});
