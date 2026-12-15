import { readFileSync } from 'node:fs';
import type { KafkaConfig } from 'kafkajs';

/**
 * Kafka connection settings for integration tests and benchmarks, from environment variables:
 *
 * - KAFKA_BROKERS: comma-separated, default `localhost:9092,localhost:9094,localhost:9096`
 * - KAFKA_SSL_CA, KAFKA_SSL_CERT, KAFKA_SSL_KEY: PEM file paths for mutual TLS (optional;
 *   without them the connection is plaintext)
 *
 * No hosts, paths or secrets live in the code.
 */
/**
 * Whether tests may delete the topics they create. Off by default: on Windows, Kafka crashes
 * when a topic is deleted (KAFKA-1194). Every run uses a unique topic name, so keeping them is
 * harmless. Set KAFKA_DELETE_TEST_TOPICS=true on Linux or in Docker.
 */
export const deleteTestTopics = process.env.KAFKA_DELETE_TEST_TOPICS === 'true';

export function kafkaConfig(clientId: string): KafkaConfig {
  const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092,localhost:9094,localhost:9096')
    .split(',')
    .map((broker) => broker.trim());

  const { KAFKA_SSL_CA: ca, KAFKA_SSL_CERT: cert, KAFKA_SSL_KEY: key } = process.env;
  const ssl =
    ca && cert && key
      ? {
          ca: [readFileSync(ca, 'utf8')],
          cert: readFileSync(cert, 'utf8'),
          key: readFileSync(key, 'utf8'),
        }
      : undefined;

  return { clientId, brokers, ...(ssl ? { ssl } : {}) };
}

/**
 * The same connection settings for @confluentinc/kafka-javascript, which takes librdkafka
 * properties (TLS files are given as paths).
 */
export function confluentConfig(clientId: string): Record<string, string> {
  const brokers = process.env.KAFKA_BROKERS ?? 'localhost:9092,localhost:9094,localhost:9096';
  const { KAFKA_SSL_CA: ca, KAFKA_SSL_CERT: cert, KAFKA_SSL_KEY: key } = process.env;
  return {
    'bootstrap.servers': brokers,
    'client.id': clientId,
    ...(ca && cert && key
      ? {
          'security.protocol': 'ssl',
          'ssl.ca.location': ca,
          'ssl.certificate.location': cert,
          'ssl.key.location': key,
        }
      : {}),
  };
}
