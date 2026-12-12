# parallel-kafka-consumer

Key-ordered parallel Kafka consumer for Node.js. Process many messages of one partition at once, keep order per key, and commit only the safe offset.

> **Status: pre-release, not on npm yet.** Everything below works and is tested against a real
> Kafka cluster. See [Current limitations](#current-limitations).

## Why

A normal Kafka consumer handles one message per partition at a time. When each message waits on a
database or an API, throughput is capped by the partition count, and adding servers stops helping.

This library processes many messages of a partition at the same time while keeping the guarantees
you need:

- **Order per key.** Events of the same key (for example one order: CREATED → PAID → SHIPPED) run
  one after another; different keys run in parallel.
- **Safe commits.** Only the offset before the first unfinished message is committed, so a crash
  never skips a message.
- **No lost work on rebalance.** Queued work of partitions taken away is dropped and re-delivered
  to the new owner.

Delivery is at-least-once: after a crash some messages can run again, so handlers should be
idempotent.

## Quick start

Requires Node.js 22 or newer and [KafkaJS](https://kafka.js.org) 2.x (you bring your own).

```ts
import { Kafka } from 'kafkajs';
import { ParallelConsumer } from 'parallel-kafka-consumer';

const kafka = new Kafka({ clientId: 'order-service', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'order-service' });
await consumer.connect();
await consumer.subscribe({ topics: ['order-events'] });

// Before: await consumer.run({ eachMessage: async ({ topic, partition, message }) => { ... } })
const parallel = new ParallelConsumer(consumer, { concurrency: 50 });

parallel.on('error', (error) => console.error(error.message, error.cause));

await parallel.run(async ({ topic, partition, message }) => {
  await handleOrder(JSON.parse(message.value!.toString()));
});

process.on('SIGTERM', () => void parallel.stop()); // finish in-flight work, commit, stop
```

Your handler receives the same `{ topic, partition, message }` as KafkaJS `eachMessage`, so existing
handlers work unchanged. Keep your connection, TLS and subscriptions as they are; just don't call
`consumer.run` yourself. A runnable version is in [examples/quick-start.ts](examples/quick-start.ts).

**Messages need a key** for ordering: events of one order must share a key such as the order id.
Messages without a key have no order to keep and run fully in parallel.

## API

### `new ParallelConsumer(consumer, options?)`

`consumer` is a KafkaJS consumer, connected and subscribed. Options, all optional:

| Option                 | Default                      | Meaning                                                                                                                                                                                    |
| ---------------------- | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `concurrency`          | `10`                         | Messages processed at the same time, across all partitions. Set it close to what your database or API can handle.                                                                          |
| `commitIntervalMs`     | `5000`                       | How often finished progress is committed to Kafka.                                                                                                                                         |
| `maxBufferedMessages`  | `10000`                      | The most messages held in memory, queued or running. When full, fetching pauses until half are done, so memory stays bounded however large the backlog is. Must be at least `concurrency`. |
| `retry.initialDelayMs` | `1000`                       | Wait before the first retry of a failed message.                                                                                                                                           |
| `retry.maxDelayMs`     | `30000`                      | The longest wait between retries. Waits double after each failure up to this value, with random jitter.                                                                                    |
| `retry.maxAttempts`    | unlimited, or `5` with `dlq` | Attempts before a message goes to the dead-letter queue. Needs `dlq`; without one, a message is retried until it succeeds.                                                                 |
| `dlq.topic`            | none                         | Topic for messages that fail every attempt. Must exist.                                                                                                                                    |
| `dlq.producer`         | none                         | A connected KafkaJS producer used to write to `dlq.topic`.                                                                                                                                 |
| `onKeyFailure`         | `'park-key'`                 | After a message of a key goes to the DLQ: `'park-key'` sends the key's later messages to the DLQ too, in order, unprocessed; `'continue'` keeps processing them.                           |
| `shutdownTimeoutMs`    | `30000`                      | The longest `stop()` waits for running handlers. Unfinished messages are not committed and run again after the next start.                                                                 |

Invalid options throw a `ParallelConsumerError` that says what is wrong and how to fix it.

### `parallel.run(handler)`

Starts consuming. Resolves once the consumer is running. Call it once.

### `parallel.stop()`

Stops gracefully, for example on `SIGTERM` during a deploy:

1. Fetching pauses and waiting retries are cancelled.
2. Queued messages are not started; they run again after the next start.
3. Running handlers get up to `shutdownTimeoutMs` to finish.
4. Finished work is committed and the KafkaJS consumer stops.

If handlers are still running after the time limit, `stop()` returns anyway and emits a
`ShutdownTimeoutError`; their messages are not committed, so nothing is lost. Calling `stop()`
twice is safe. Disconnect the consumer afterwards as usual.

KafkaJS's own `consumer.stop()` waits for its current fetch, up to `maxWaitTimeInMs` (5 s by
default). For faster stops, create the consumer with a lower value, for example
`kafka.consumer({ groupId, maxWaitTimeInMs: 1000 })`.

### When your handler fails

A failed message is retried with backoff (1 s, 2 s, 4 s … up to 30 s, with jitter) until it
succeeds. Meanwhile its key waits, so events of that key never run out of order, and other keys
keep running. The commit point stays before the failing message, so a crash or restart never
skips it. `stop()` cancels waiting retries; those messages run again after the next start.

### Dead-letter queue

```ts
const dlqProducer = kafka.producer();
await dlqProducer.connect();

const parallel = new ParallelConsumer(consumer, {
  retry: { maxAttempts: 5 },
  dlq: { topic: 'order-events.dlq', producer: dlqProducer },
});
parallel.on('dlq', ({ topic, partition, offset, reason, attempts }) => alert(...));
```

After its last attempt, a message is written to the DLQ topic with its original key, value and
headers, plus these headers: `dlq-original-topic`, `dlq-original-partition`,
`dlq-original-offset`, `dlq-reason` (`failed` or `parked`), `dlq-attempts` and `dlq-error`
(error name and message, no stack). Then it counts as done and is committed. If the DLQ write
fails, it is retried and the offset is not committed until the message is stored.

With `onKeyFailure: 'park-key'` (the default), the key's later messages follow it to the DLQ in
order, without running, so you never get PAID processed after a failed CREATED. A key stays
parked until its partition is reassigned (restart or rebalance); replay the DLQ before newer
events of that key if their order matters.

### Errors

Listen with `parallel.on('error', (error) => ...)`. Without a listener, errors become process
warnings instead of crashing the process.

| Error                  | When                                                                                                                                                                                                                                          |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HandlerError`         | Your handler threw. Has `topic`, `partition`, `offset`, `attempt`, `willRetry` and the original error in `cause`; never the message contents. The message is retried until it succeeds, and the commit point does not move past it meanwhile. |
| `CommitError`          | A commit to Kafka failed. The same offsets are retried on the next commit.                                                                                                                                                                    |
| `DeadLetterError`      | Writing to the DLQ failed. Has `topic`, `partition`, `offset`. It is retried; the offset is not committed until the message is stored.                                                                                                        |
| `ShutdownTimeoutError` | `stop()` reached `shutdownTimeoutMs` with handlers still running. Has `unfinished` (how many). Their messages run again after the next start.                                                                                                 |

All errors extend `ParallelConsumerError`. Besides `'error'`, the `'dlq'` event fires for every
message written to the dead-letter queue.

## Current limitations

Known limitations:

- **A message that always fails is retried forever without a DLQ**, keeping one concurrency slot
  busy; set `retry.maxAttempts` and `dlq` to give up after a number of attempts.
- **No per-message timeout yet.** A handler that never returns holds its key until `stop()`.
- **KafkaJS only** for now; other clients come later.

## How it works

```
Kafka ──► client adapter ──► queue per key ──► scheduler (concurrency limit) ──► your handler
                 ▲                                                                   │
                 └──────────── commit the safe offset per partition ◄────────────────┘
```

The core knows nothing about any Kafka client; each client gets a small adapter. KafkaJS is
supported first.

## Project layout

```
src/
  index.ts       public API (the only entry point users can import)
  errors.ts      error classes
  core/          engine: per-key queues, scheduler, offset tracking, client contract (no Kafka code)
  adapters/      bindings to Kafka clients (KafkaJS first; Confluent JS, Platformatic later)
test/
  unit/          fast tests, no Kafka needed
  integration/   tests against a real Kafka cluster
  package/       installs the packed package and uses it like a user would
benchmarks/      throughput and correctness comparisons against plain KafkaJS
examples/        runnable usage examples
```

## Development

Requires Node.js 22 or newer.

```bash
npm install                # installs dev tools and the commit-message hook
npm run format             # format all files (Prettier)
npm run lint               # code checks (ESLint, type-aware)
npm run typecheck          # TypeScript checks, no output
npm test                   # unit tests (Vitest); npm run test:watch while coding
npm run test:coverage      # unit tests + coverage report in coverage/
npm run build              # builds dist/ (ESM + CommonJS + type definitions)
npm run check:package      # publint + arethetypeswrong on the packed package
npm run test:package       # installs the packed package in a temp project and uses it
npm run test:integration   # needs a running Kafka cluster (see CONTRIBUTING.md)
npm run bench:preview      # benchmark against a running cluster; bench:charts draws the results
```

## Contributing

Branches flow `dev → staging → main`, commit messages follow
[Conventional Commits](https://www.conventionalcommits.org), and every PR must pass CI on Node 22
and 24. Details in [CONTRIBUTING.md](CONTRIBUTING.md).

Found a security problem? Please report it privately, see [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
