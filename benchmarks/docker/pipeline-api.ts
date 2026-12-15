/**
 * Pipeline API for the Postman benchmark. Each request publishes one order event to Kafka and
 * answers only when a consumer has actually processed it, so Postman's own response-time,
 * throughput and error graphs measure the whole pipeline: HTTP → Kafka → consumer → done.
 *
 * Three consumers run side by side, each on its own topic, with the same simulated-I/O handler:
 *
 *   POST /orders/plain         KafkaJS eachMessage (one message per partition at a time)
 *   POST /orders/promise-all   eachBatch + Promise.all (all at once, no per-key order)
 *   POST /orders/library       parallel-kafka-consumer (key-ordered parallel)
 *
 * Body: { "orderId": "order-42" } (optional; without it a random order of ORDER_POOL).
 * 200 → { setup, orderId, seq, inOrder, waitedMs }. `inOrder` is false when the event ran before
 * an earlier event of the same order (the Postman collection fails the request then). 504 when
 * processing takes longer than REPLY_TIMEOUT_MS.
 *
 *   GET /health → { ok, setups }
 */
import { randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { Kafka, logLevel, type Consumer } from 'kafkajs';
import { ParallelConsumer } from '../../src/index.js';
import { kafkaConfig } from '../../test/integration/kafka-env.js';

const env = (name: string, fallback: number): number => Number(process.env[name] ?? fallback);
const PORT = env('PORT', 8080);
const ORDER_POOL = env('ORDER_POOL', 1000);
const PARTITIONS = env('PARTITIONS', 12);
const MIN_MS = env('HANDLER_MIN_MS', 5);
const MAX_MS = env('HANDLER_MAX_MS', 25);
const CONCURRENCY = env('LIBRARY_CONCURRENCY', 200);
const REPLY_TIMEOUT_MS = env('REPLY_TIMEOUT_MS', 30_000);
const SETUPS = ['plain', 'promise-all', 'library'] as const;
type Setup = (typeof SETUPS)[number];
const topicOf = (setup: Setup): string => `pipeline-${setup}`;

const kafka = new Kafka({ ...kafkaConfig('pipeline-api'), logLevel: logLevel.ERROR });

// Topics, fresh per start so every run begins empty.
const admin = kafka.admin();
await admin.connect();
const existing = await admin.listTopics();
const stale = SETUPS.map(topicOf).filter((t) => existing.includes(t));
if (stale.length > 0 && process.env.KAFKA_DELETE_TEST_TOPICS === 'true') {
  await admin.deleteTopics({ topics: stale });
  await new Promise((resolve) => setTimeout(resolve, 3000));
}
await admin.createTopics({
  topics: SETUPS.map((setup) => ({
    topic: topicOf(setup),
    numPartitions: PARTITIONS,
    replicationFactor: 3,
  })),
  waitForLeaders: true,
});
await admin.disconnect();

const producer = kafka.producer();
await producer.connect();

/** Requests waiting for their event to be processed, by event id. */
const waiting = new Map<string, (inOrder: boolean) => void>();
/** Per setup and order: the next sequence number (API side) and the last processed (consumer side). */
const nextSeq = new Map<string, number>();
const lastDone = new Map<string, number>();
/** Sends of one order run one after another, so seq order equals Kafka order. */
const chains = new Map<string, Promise<unknown>>();

/** The same handler for every setup: simulated I/O, then an order check, then reply. */
async function handle(setup: Setup, value: Buffer | null): Promise<void> {
  const { id, orderId, seq } = JSON.parse(String(value)) as {
    id: string;
    orderId: string;
    seq: number;
  };
  await new Promise((resolve) => setTimeout(resolve, MIN_MS + Math.random() * (MAX_MS - MIN_MS)));
  const key = `${setup}/${orderId}`;
  const last = lastDone.get(key) ?? 0;
  lastDone.set(key, Math.max(last, seq));
  waiting.get(id)?.(seq === last + 1);
  waiting.delete(id);
}

async function startConsumer(setup: Setup): Promise<void> {
  const consumer: Consumer = kafka.consumer({
    groupId: `pipeline-${setup}-${randomUUID()}`,
    maxWaitTimeInMs: 50,
  });
  await consumer.connect();
  await consumer.subscribe({ topics: [topicOf(setup)], fromBeginning: true });
  if (setup === 'plain') {
    await consumer.run({
      partitionsConsumedConcurrently: PARTITIONS,
      eachMessage: ({ message }) => handle(setup, message.value),
    });
  } else if (setup === 'promise-all') {
    await consumer.run({
      partitionsConsumedConcurrently: PARTITIONS,
      eachBatch: async ({ batch }) => {
        await Promise.all(batch.messages.map((message) => handle(setup, message.value)));
      },
    });
  } else {
    const parallel = new ParallelConsumer(consumer, {
      concurrency: CONCURRENCY,
      commitIntervalMs: 1000,
    });
    parallel.on('error', (error) => {
      console.error(error.message);
    });
    await parallel.run(({ message }) => handle(setup, message.value));
  }
}
await Promise.all(SETUPS.map(startConsumer));

async function placeOrder(setup: Setup, body: unknown): Promise<{ status: number; body: unknown }> {
  const requested =
    typeof body === 'object' && body !== null && 'orderId' in body ? body.orderId : undefined;
  if (
    requested !== undefined &&
    (typeof requested !== 'string' || requested.length === 0 || requested.length > 100)
  ) {
    return {
      status: 400,
      body: { error: 'orderId must be a non-empty string of at most 100 characters' },
    };
  }
  const orderId = requested ?? `order-${String(Math.floor(Math.random() * ORDER_POOL))}`;
  const key = `${setup}/${orderId}`;
  const id = randomUUID();
  const started = Date.now();
  const processed = new Promise<boolean>((resolve) => {
    waiting.set(id, resolve);
  });

  const previous = chains.get(key) ?? Promise.resolve();
  const sent = previous.then(async () => {
    const seq = (nextSeq.get(key) ?? 0) + 1;
    nextSeq.set(key, seq);
    await producer.send({
      topic: topicOf(setup),
      acks: -1,
      messages: [{ key: orderId, value: JSON.stringify({ id, orderId, seq }) }],
    });
    return seq;
  });
  chains.set(
    key,
    sent.catch(() => undefined),
  );
  const seq = await sent;

  const timeout = new Promise<'timeout'>((resolve) => {
    setTimeout(() => {
      resolve('timeout');
    }, REPLY_TIMEOUT_MS).unref();
  });
  const outcome = await Promise.race([processed, timeout]);
  if (outcome === 'timeout') {
    waiting.delete(id);
    return { status: 504, body: { error: 'not processed in time', setup, orderId, seq } };
  }
  return {
    status: 200,
    body: { setup, orderId, seq, inOrder: outcome, waitedMs: Date.now() - started },
  };
}

const json = (res: ServerResponse, status: number, body: unknown): void => {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
};

const readBody = async (req: IncomingMessage): Promise<unknown> => {
  let text = '';
  for await (const chunk of req) {
    text += String(chunk);
    if (text.length > 10_000) {
      throw new Error('body too large');
    }
  }
  return text.length === 0 ? {} : (JSON.parse(text) as unknown);
};

const server = createServer((req, res) => {
  void (async () => {
    try {
      const url = new URL(req.url ?? '/', 'http://localhost');
      const match = /^\/orders\/([a-z-]+)$/.exec(url.pathname);
      if (req.method === 'GET' && url.pathname === '/health') {
        json(res, 200, { ok: true, setups: SETUPS });
      } else if (req.method === 'POST' && match) {
        const setup = SETUPS.find((s) => s === match[1]);
        if (setup === undefined) {
          json(res, 404, { error: `unknown setup; use one of ${SETUPS.join(', ')}` });
          return;
        }
        const result = await placeOrder(setup, await readBody(req));
        json(res, result.status, result.body);
      } else {
        json(res, 404, { error: 'not found' });
      }
    } catch (error) {
      json(res, error instanceof SyntaxError ? 400 : 500, {
        error: error instanceof Error ? error.message : 'error',
      });
    }
  })();
});
server.listen(PORT, () => {
  console.log(`pipeline-api on :${String(PORT)} — POST /orders/{${SETUPS.join('|')}}`);
});

const shutdown = (): void => {
  server.close();
  void producer.disconnect().finally(() => process.exit(0));
};
process.once('SIGTERM', shutdown);
process.once('SIGINT', shutdown);
