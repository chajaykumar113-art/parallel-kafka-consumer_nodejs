# parallel-kafka-consumer

[![npm](https://img.shields.io/npm/v/parallel-kafka-consumer.svg)](https://www.npmjs.com/package/parallel-kafka-consumer)
[![CI](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Node.js](https://img.shields.io/badge/node-%3E%3D22-brightgreen.svg)](package.json)
[![Types: included](https://img.shields.io/badge/types-included-blue.svg)](#api)

Key-ordered parallel Kafka consumer for Node.js. Process many messages of one partition at once, keep order per key, and commit only the safe offset.

> Tested against a real 3-broker Kafka cluster, including broker failure, crash and rebalance.
> See [Current limitations](#current-limitations).

![2 million Kafka messages, average of 3 runs: 10.3x faster than KafkaJS eachMessage, 0 order violations, 0 lost after a crash and rebalance](docs/images/benchmark-2m.png)

## Why

A normal Kafka consumer handles one message per partition at a time. When each message waits on a
database or an API, throughput is capped by the partition count, and adding servers stops helping.

This library processes many messages of a partition at the same time while keeping the guarantees
you need:

- **Order per key.** Events of the same key (for example one order: CREATED → PAID → SHIPPED) run
  one after another; different keys run in parallel.
- **Safe commits.** Only the offset before the first unfinished message is committed, so a crash
  never skips a message.
- **No lost work on rebalance.** When partitions move to another consumer, their finished work
  is committed first and their queued work is dropped, so the new owner continues where this one
  stopped. Tested with consumers joining, leaving and being killed mid-flight.

And the parts every production consumer needs, built in:

| Feature              | What you get                                                                                                               |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| Retries              | Exponential backoff with jitter; the key waits, other keys keep running.                                                   |
| Dead-letter queue    | After `retry.maxAttempts`, the message goes to a DLQ topic with `dlq-*` headers.                                           |
| Park key             | Later events of a failed key follow it to the DLQ, so you never process PAID after a lost CREATED.                         |
| Handler timeout      | `handlerTimeoutMs` aborts slow attempts through an `AbortSignal`, without breaking key order.                              |
| Order guard          | Per-key sequence numbers: events of a key run in sequence order, never skipping a number. See [Order guard](#order-guard). |
| Backpressure         | Fetching pauses when `maxBufferedMessages` are held, so memory stays bounded.                                              |
| Graceful stop        | `stop()` finishes running work up to a time limit, commits, then leaves the group.                                         |
| Typed errors         | `HandlerError`, `CommitError`, `DeadLetterError` … with position, never message contents.                                  |
| ESM, CommonJS, types | One package for `import`, `require` and TypeScript.                                                                        |

Delivery is at-least-once: after a crash some messages can run again, so handlers should be
idempotent.

### Compared with a plain consumer

|                                                 | `eachMessage` (KafkaJS or Confluent client) | `eachBatch` + `Promise.all`       | parallel-kafka-consumer                   |
| ----------------------------------------------- | ------------------------------------------- | --------------------------------- | ----------------------------------------- |
| Messages running at once                        | 1 per partition                             | a whole batch                     | up to `concurrency`, across partitions    |
| Order per key                                   | yes (the whole partition in order)          | **no**                            | yes                                       |
| One slow message holds up                       | its whole partition                         | the next batch                    | only later messages of its own key        |
| Safe commit when messages finish unevenly       | not needed (one at a time)                  | you write it                      | built in                                  |
| Retries that don't block other keys             | you write it                                | you write it                      | built in                                  |
| Dead-letter queue                               | you write it                                | you write it                      | built in                                  |
| Memory on a big backlog                         | one message per partition                   | one batch                         | capped by `maxBufferedMessages` and bytes |
| Measured, 2M messages ([Benchmark](#benchmark)) | 2,417 msg/s                                 | 141,507 msg/s, 90.6% out of order | 24,800 msg/s, 0 out of order              |

How the safe commit, ordering, backpressure and rebalances work: [How it works](#how-it-works).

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
`consumer.run` yourself. A runnable version is in [examples/quick-start.ts](examples/quick-start.ts); a
production-style setup (DLQ, timeout, idempotency, errors that skip retries, clean stop) is in
[examples/orders-production.ts](examples/orders-production.ts).

### With @confluentinc/kafka-javascript

The library also runs on Confluent's client (librdkafka, KafkaJS-compatible API). That client
has no events to follow rebalances afterwards, so create the consumer through the library:

```ts
import { KafkaJS } from '@confluentinc/kafka-javascript';
import { ParallelConsumer, confluentConsumer } from 'parallel-kafka-consumer';

const kafka = new KafkaJS.Kafka({ 'bootstrap.servers': 'localhost:9092' });
const consumer = confluentConsumer(kafka, { kafkaJS: { groupId: 'order-service' } });
await consumer.connect();
await consumer.subscribe({ topics: ['order-events'] });

const parallel = new ParallelConsumer(consumer, { concurrency: 50 }); // same API from here on
```

`confluentConsumer` adds a rebalance callback (yours, if given, is still called) and turns
auto-commit off. Eager and cooperative-sticky rebalancing both work. The handler gets the same
`{ topic, partition, message }`. After `stop()`, call `consumer.disconnect()` (the client has no
`consumer.stop()`). `replayDeadLetters` uses KafkaJS.

**Messages need a key** for ordering: events of one order must share a key such as the order id.
Messages without a key have no order to keep and run fully in parallel.

## API

### `new ParallelConsumer(consumer, options?)`

`consumer` is a KafkaJS consumer, connected and subscribed. Options, all optional:

| Option                 | Default                      | Meaning                                                                                                                                                                                                                                              |
| ---------------------- | ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `concurrency`          | `10`                         | Messages processed at the same time, across all partitions. Set it close to what your database or API can handle.                                                                                                                                    |
| `ordering`             | `'key'`                      | Which messages run one after another: `'key'` (same key, in order; different keys in parallel), `'partition'` (one message of a partition at a time, like `eachMessage`, with retries, DLQ and safe commits), `'none'` (no order, full parallelism). |
| `commitIntervalMs`     | `5000`                       | How often finished progress is committed to Kafka.                                                                                                                                                                                                   |
| `maxBufferedMessages`  | `10000`                      | The most messages held in memory, queued or running. When full, fetching pauses until half are done, so memory stays bounded however large the backlog is. Must be at least `concurrency`.                                                           |
| `maxBufferedBytes`     | `104857600` (100 MiB)        | The most bytes (keys, values, headers) held in memory, queued or running. Fetching pauses when this or `maxBufferedMessages` is reached, so a few large messages cannot exhaust memory.                                                              |
| `retry.initialDelayMs` | `1000`                       | Wait before the first retry of a failed message.                                                                                                                                                                                                     |
| `retry.maxDelayMs`     | `30000`                      | The longest wait between retries. Waits double after each failure up to this value, with random jitter.                                                                                                                                              |
| `retry.maxAttempts`    | unlimited, or `5` with `dlq` | Attempts before a message goes to the dead-letter queue. Needs `dlq`; without one, a message is retried until it succeeds.                                                                                                                           |
| `retry.retryable`      | every error retried          | `(error) => boolean`. Return `false` for errors a retry cannot fix (invalid data, a 4xx answer): the message goes to the DLQ at once. Needs `dlq`.                                                                                                   |
| `retry.delayTopic`     | none                         | `{ topic, delayMs, attempts? }`: after `retry.maxAttempts`, retry later through a delay topic instead of memory. See [Long waits](#long-waits-delay-topic). Needs `dlq`, and `ordering: 'none'` or `onKeyFailure: 'continue'`.                       |
| `dlq.topic`            | none                         | Topic for messages that fail every attempt. Must exist.                                                                                                                                                                                              |
| `dlq.producer`         | none                         | A connected KafkaJS producer used to write to `dlq.topic`.                                                                                                                                                                                           |
| `onKeyFailure`         | `'park-key'`                 | After a message of a key goes to the DLQ: `'park-key'` sends the key's later messages to the DLQ too, in order, unprocessed; `'continue'` keeps processing them.                                                                                     |
| `shutdownTimeoutMs`    | `30000`                      | The longest `stop()` waits for running handlers. Unfinished messages are not committed and run again after the next start.                                                                                                                           |
| `handlerTimeoutMs`     | off                          | The longest one handler attempt may run. A slower attempt counts as failed (retried, then the DLQ) and its `signal` is aborted. See [Handler timeout](#handler-timeout).                                                                             |

Invalid options throw a `ParallelConsumerError` that says what is wrong and how to fix it.

### `parallel.run(handler)`

Starts consuming. Resolves once the consumer is running. Call it once.

The handler gets two arguments: the same payload as KafkaJS `eachMessage` (`topic`, `partition`,
`message`) and a context with:

- `signal`: an `AbortSignal`, aborted when `handlerTimeoutMs` passes.
- `attempt`: 1 for the first try, 2 for the first retry, and so on.
- `messageId`: a stable id, `topic-partition-offset`. It is the same on every attempt and after a
  restart or rebalance, so you can use it as an idempotency key, for example as a unique key in
  a `processed_messages` table.

The second argument is optional to use.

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

### Errors a retry cannot fix

Some failures will fail the same way every time: invalid data, a 400 from an API, a missing
customer. Retrying them only delays the DLQ. Tell the library which errors are worth a retry:

```ts
const parallel = new ParallelConsumer(consumer, {
  retry: { maxAttempts: 5, retryable: (error) => !(error instanceof ValidationError) },
  dlq: { topic: 'order-events.dlq', producer: dlqProducer },
});
```

When `retryable` returns `false`, the message goes to the DLQ after that attempt, and with
`onKeyFailure: 'park-key'` its key is parked as usual. Every other error is retried up to
`retry.maxAttempts`. If `retryable` itself throws, the message is retried, so a bug in it never
skips a message. It also receives a `HandlerTimeoutError` when an attempt times out.

### Long waits: delay topic

In-memory retries suit waits of seconds. For minutes or hours (a partner that is down for a
while), let failed messages wait in a Kafka topic instead:

```ts
const parallel = new ParallelConsumer(consumer, {
  ordering: 'none', // or onKeyFailure: 'continue'
  retry: {
    maxAttempts: 2, // quick in-memory tries first
    delayTopic: { topic: 'emails.retry', delayMs: 15 * 60_000, attempts: 4 },
  },
  dlq: { topic: 'emails.dlq', producer: dlqProducer },
});
```

After the in-memory attempts fail, the message is written to the delay topic and its offset
counts as done, so nothing waits in memory and no slot is held. The consumer is subscribed to
the delay topic for you. When a waiting message is fetched before it is due, only that delay
partition pauses until then; your main topic keeps running. After `attempts` delayed rounds the
message goes to the DLQ, which records its original topic, so a replay sends it back there.

A delayed event cannot keep its key's order (later events of the key run meanwhile), so this
needs `ordering: 'none'` or `onKeyFailure: 'continue'`, and cannot be combined with the order
guard. The handler sees `payload.topic` as the delay topic for retried messages.

### Handler timeout

```ts
const parallel = new ParallelConsumer(consumer, { handlerTimeoutMs: 10_000 });

await parallel.run(async ({ message }, { signal }) => {
  await fetch(paymentApiUrl, { method: 'POST', body: message.value, signal });
});
```

When an attempt runs longer than `handlerTimeoutMs`, its `signal` is aborted and a `HandlerError`
is emitted at once, with a `HandlerTimeoutError` as `cause`. The attempt counts as failed: it is
retried with backoff, and with a DLQ it goes there after `retry.maxAttempts`.

JavaScript cannot stop a running promise, so the library cannot kill your handler. It waits until
the timed-out run really ends before the key's retry or next message starts; that keeps the key's
order. Pass `signal` to every call that can hang (`fetch`, database drivers, `setTimeout` from
`node:timers/promises`), so a timed-out run ends quickly. A handler that ignores the signal and
never returns keeps its key blocked, but you are told about it.

### Order guard

Kafka keeps events in the order they _reached_ the broker. If a producer sends event 3 before
event 2 (a retry, two instances, an outbox that lags), or event 2 never arrives, a normal consumer
runs them in the wrong order and nobody notices. The order guard uses a sequence number that your
producers put in every event, usually the entity's `version`:

```ts
const parallel = new ParallelConsumer(consumer, {
  orderGuard: {
    sequence: ({ message }) => Number(message.headers?.version), // undefined = not guarded
    getLastSequence: (orderId) => db.lastVersion(orderId), // optional, see below
    gapTimeoutMs: 30_000,
  },
  dlq: { topic: 'order-events.dlq', producer: dlqProducer },
});
parallel.on('gap', ({ key, expected, got }) => alert(`order ${key}: event ${expected} missing`));
```

For each key it remembers the last processed number:

| Event arrives with | What happens                                                                                                            |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------- |
| last + 1           | Runs.                                                                                                                   |
| last or lower      | A duplicate: skipped, counted as done.                                                                                  |
| higher than last+1 | Held. Other keys keep running. When the missing number arrives, it runs, then the held events in order.                 |
| nothing arrives    | After `gapTimeoutMs`, the held events go to the DLQ in order (reason `gap`), a `gap` event fires and the key is parked. |

Held events count toward `maxBufferedMessages` and hold the commit point, so a crash never loses
them. `getLastSequence(key, { topic, partition })` lets the guard continue from your database after
a restart; without it, the first event seen for a key is the starting point. An event whose
`sequence` is invalid goes to the DLQ with an `OrderGuardError`. The guard cannot invent an event
that was never sent: it makes the gap visible instead of hiding it.

### Metrics

`parallel.metrics()` returns a snapshot, cheap enough for every scrape: running, queued and held
messages, buffered bytes, whether fetching is paused, counters (processed, failed attempts, DLQ
writes by reason, duplicates skipped, gaps, commits, commit errors, rebalances) and per partition
the committed offset, safe offset, unfinished count and **lag**. No metrics library is bundled;
[examples/metrics-prometheus.ts](examples/metrics-prometheus.ts) exposes it to Prometheus with
Node's own `http`, and the same snapshot feeds OpenTelemetry observable gauges.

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

**Replaying.** After fixing the cause, send dead letters back to their original topic:

```ts
import { replayDeadLetters } from 'parallel-kafka-consumer';

const result = await replayDeadLetters({
  kafka, // your KafkaJS instance; the replay creates and closes its own clients
  dlqTopic: 'order-events.dlq',
  filter: ({ reason }) => reason === 'failed', // optional; also: originalTopic, attempts, error, message
  dryRun: true, // count first
});
```

It replays what is in the DLQ when it starts, keeps the order per key, removes the `dlq-*`
headers, and remembers its progress in a consumer group (`<dlqTopic>.replay`), so running it
again never sends a message twice. Options: `groupId`, `toTopic`, `filter`, `dryRun`. See
[examples/replay-dlq.ts](examples/replay-dlq.ts).

### Errors

Listen with `parallel.on('error', (error) => ...)`. Without a listener, errors become process
warnings instead of crashing the process.

| Error                  | When                                                                                                                                                                                                                                          |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HandlerError`         | Your handler threw. Has `topic`, `partition`, `offset`, `attempt`, `willRetry` and the original error in `cause`; never the message contents. The message is retried until it succeeds, and the commit point does not move past it meanwhile. |
| `CommitError`          | A commit to Kafka failed. The same offsets are retried on the next commit.                                                                                                                                                                    |
| `DeadLetterError`      | Writing to the DLQ failed. Has `topic`, `partition`, `offset`. It is retried; the offset is not committed until the message is stored.                                                                                                        |
| `HandlerTimeoutError`  | Never emitted alone: it is the `cause` of a `HandlerError` when an attempt passed `handlerTimeoutMs`. Has `timeoutMs`.                                                                                                                        |
| `OrderGuardError`      | The order guard could not decide: `failure` is `invalid-sequence` (the message goes to the DLQ) or `lookup-failed` (`getLastSequence` threw; retried, the key waits). Has `topic`, `partition`, `offset`.                                     |
| `ShutdownTimeoutError` | `stop()` reached `shutdownTimeoutMs` with handlers still running. Has `unfinished` (how many). Their messages run again after the next start.                                                                                                 |

All errors extend `ParallelConsumerError`. Besides `'error'`, the `'dlq'` event fires for every
message written to the dead-letter queue, and `'gap'` when the order guard gives up on a key.

## Benchmark

2,000,000 messages (20,000 keys × 100 events, 12 partitions), the same handler (2-8 ms of
simulated I/O) in three setups, on 3 Kafka brokers in Docker (replication 3), Ryzen 7 laptop
with 14 CPUs and 12 GB given to Docker, Node 24. Library `concurrency: 500`. Three runs, each on a
fresh cluster; every setup processed all 2,000,000 messages in every run.

![Benchmark details: messages processed over time, throughput and per-key order violations for KafkaJS eachMessage, eachBatch + Promise.all and parallel-kafka-consumer](docs/images/benchmark-2m-details.png)

| Setup                      | Messages/s (average) | Lowest - highest  | Time for 2M | Order violations | Duplicates         | Missing |
| -------------------------- | -------------------: | ----------------- | ----------: | ---------------: | ------------------ | ------: |
| KafkaJS `eachMessage`      |                2,417 | 2,415 - 2,418     |      13.8 m |                0 | 0                  |       0 |
| `eachBatch` + Promise.all  |              141,507 | 140,617 - 142,450 |        14 s |     about 1.81 M | 0                  |       0 |
| parallel-kafka-consumer    |               24,800 | 22,445 - 26,018   |   77 - 89 s |                0 | 0                  |       0 |
| ... with crash + rebalance |               31,410 | 28,677 - 34,490   |   58 - 70 s |                0 | 4,685 - 52,244 (1) |       0 |

1. A worker was killed mid-run and a new one joined. Finished work that was not yet committed ran
   again (at-least-once delivery), so handlers should be idempotent. How many depends on where in
   the 5 s commit interval the crash lands. Nothing was lost and no key ran out of order. This run
   uses several consumer processes, so its rate is not comparable with the rows above.

The library is 10.3× faster than `eachMessage` on average (9.3× to 10.8×). `Promise.all` is the
fastest because it ignores order: 90.6% of messages ran out of order in every run. Your numbers
depend on your handler, hardware and cluster. Run it yourself with
`docker compose -f benchmarks/docker/docker-compose.yml --profile bench up --build --abort-on-container-exit`.

## Current limitations

Known limitations:

- **A message that always fails is retried forever without a DLQ**, keeping one concurrency slot
  busy; set `retry.maxAttempts` and `dlq` to give up after a number of attempts.
- **A handler cannot be killed.** After `handlerTimeoutMs` the key waits until the run ends, so
  pass `signal` to the calls that can hang.
- **Two clients:** KafkaJS and @confluentinc/kafka-javascript (KafkaJS-compatible API).
- **The order guard cannot order events across partitions or topics.** Events of one entity
  must share a key, so they land in one partition.

## How it works

```
Kafka ──► client adapter ──► queue per key ──► scheduler (concurrency limit) ──► your handler
                 ▲                                                                   │
                 └──────────── commit the safe offset per partition ◄────────────────┘
```

The core knows nothing about any Kafka client; each client (KafkaJS and
@confluentinc/kafka-javascript) gets a small adapter.

### Safe commits: what if message 9 finishes before message 5?

Kafka stores one number per partition: the offset to start from next. The library commits the
first message that is not finished yet, never a later one:

```
partition 0   offset:  0     1     2     3     4     5     6     7     8     9
              state:   done  done  done  done  done  RUN   done  done  done  done
                                                     ▲
                                     first unfinished message → commit 5
```

- Messages 6 to 9 are finished, but the commit stays at 5 until message 5 finishes. Then it moves
  straight to 10.
- If the process crashes now, the next consumer starts at 5: message 5 runs (it never finished)
  and 6 to 9 run again. Nothing is skipped; some work repeats, so handlers should be idempotent.
- A failing message holds the commit the same way, until it succeeds or is stored in the
  dead-letter queue.
- Commits are explicit (auto-commit is off) and happen every `commitIntervalMs` (5 s), on
  `stop()`, and when partitions are taken away.

### Ordering modes

```ts
// 'key' (default): same key in order, different keys in parallel
new ParallelConsumer(consumer, { ordering: 'key', concurrency: 50 });

// 'partition': one message per partition at a time, like eachMessage,
// plus retries, dead-letter queue and safe commits
new ParallelConsumer(consumer, { ordering: 'partition' });

// 'none': no order at all, full parallelism; commits stay safe
new ParallelConsumer(consumer, { ordering: 'none', concurrency: 200 });
```

| Mode        | Use it when                                                             |
| ----------- | ----------------------------------------------------------------------- |
| `key`       | events of one thing must stay in order (an order, an account, a device) |
| `partition` | every message of a partition must stay in order                         |
| `none`      | every message is independent (emails, notifications, log lines)         |

In `key` mode, messages without a key have nothing to stay in order with, so they run in
parallel.

### Backpressure: what happens when messages arrive faster than they finish

- The library counts the messages it holds (queued plus running) and their bytes.
- When they reach `maxBufferedMessages` (10,000) or `maxBufferedBytes` (100 MiB), it pauses
  fetching. When both drop to half, it resumes.
- The backlog waits in Kafka, not in memory: a sudden spike makes lag grow, not memory.
- Pausing does not leave the consumer group; heartbeats continue, so a pause does not cause a
  rebalance.
- The limit is soft: a batch that was already fetched is still accepted.

### Rebalances: when partitions move to another consumer

1. Queued messages of the lost partitions are dropped. The new owner reads them from Kafka.
2. Finished work of the lost partitions gets a last commit, so the new owner does not repeat it.
   If that commit arrives too late, the new owner starts from the previous commit: some work
   repeats, nothing is lost.
3. Handlers already running for a lost partition finish, but this consumer no longer commits their
   result.

This is tested against a real 3-broker cluster with consumers joining, leaving and being killed
mid-run, and in the crash run of the [benchmark](#benchmark).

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

What each check does, the order to run them in and how a release reaches npm:
[docs/development.md](docs/development.md).

## Contributing

Branches flow `dev → staging → main`, commit messages follow
[Conventional Commits](https://www.conventionalcommits.org), and every PR must pass CI on Node 22
and 24. Details in [CONTRIBUTING.md](CONTRIBUTING.md).

Found a security problem? Please report it privately, see [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
