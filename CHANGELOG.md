# Changelog

## [1.0.2](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/compare/parallel-kafka-consumer-v1.0.1...parallel-kafka-consumer-v1.0.2) (2026-12-23)


### Continuous Integration

* build the package before the publish smoke test ([462b511](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/462b511b6773a383353bc1fa96f0c2174be5b62a))

## [1.0.1](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/compare/parallel-kafka-consumer-v1.0.0...parallel-kafka-consumer-v1.0.1) (2026-12-23)


### Miscellaneous Chores

* release 1.0.1 ([0739bd8](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/0739bd8bc63553269ad321c58c14c8b7f5bf1c50))

## 1.0.0 (2026-12-17)


### Features

* **adapters:** add Confluent adapter, DLQ replay and delay-topic sink ([8793c11](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/8793c111551eda7105c6107b76d140a13706963b))
* **adapters:** add kafkajs adapter ([39670e9](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/39670e988fed67711f19a30fadf7af09bca4e358))
* **adapters:** add kafkajs dead-letter writer ([67abec8](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/67abec85f162d0720a61bdd24e07ffbcac6e4f41))
* add dead-letter error ([c2a5da9](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/c2a5da944eefc60ed546de3e9130a59b185ee1b2))
* add dlq, maxAttempts and onKeyFailure options ([18d117a](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/18d117aca7b84fce7979c4df865ff75c33af299c))
* add handler and commit error classes ([90b71ba](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/90b71bafa01317d4f2c5a323330bb49bce263c20))
* add handlerTimeoutMs option and handler context with signal and attempt ([8af8f24](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/8af8f24387fa368c8e16354ce398cce42bd64a9a))
* add maxBufferedMessages option ([ea81e97](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/ea81e976816580f054181fc11c47435ad896b243))
* add ParallelConsumer public api ([69a87cf](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/69a87cf821fa6462d3e405a3341b3f2687de1707))
* add retry option and attempt details to handler errors ([5570c50](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/5570c50b4daca2d22dac738b52129d87f98e9b7c))
* add shutdown timeout error ([a69595d](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/a69595ddb25659156f3ba69f9fa9bbd215dc933a))
* add shutdownTimeoutMs option ([64a14c7](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/64a14c797e6bd8d6f190b662a04a184b30b6124f))
* **core:** abort handler attempts that pass handlerTimeoutMs without breaking key order ([9788340](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/9788340c98e4724aacb067e388c3cccaad959552))
* **core:** add backpressure decision with pause and resume thresholds ([66ad3bc](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/66ad3bc15fd01775fd4c7ace12d74125b8cc99ea))
* **core:** add client adapter contract and engine ([061d577](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/061d5779fdad8040cda9a937d8c567441c10a70c))
* **core:** add dead-letter sink contract ([5988c97](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/5988c9717602a901dabb68bf6e470c4704c8d262))
* **core:** add offset tracker for safe commits ([dd6fe16](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/dd6fe16c860ca33d422d72a8959b9d5a3e0b5a78))
* **core:** add ordering modes, byte backpressure, order guard, delay retries and metrics ([da99562](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/da99562c30e0045c2cfe680741fe2475525ca1c3))
* **core:** add per-key queue ([527bbb8](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/527bbb80fcc811f192152aeb339acf20fd7097e0))
* **core:** add queue key resolution ([92a38ec](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/92a38ec7910bfdaa2c5fa97a4c6e52a3737d20ee))
* **core:** add retry backoff with jitter ([74d0bcf](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/74d0bcf7d82b9a5ed607933e366d0b9ab041fc86))
* **core:** add scheduler with concurrency limit ([3a966bb](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/3a966bbf8900cfd0fc1aa29c220fc4b5efca8194))
* **core:** expose highest tracked offset ([2149db9](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/2149db9051d0cc44fcfb0f361733d94a7d6b2d38))
* **core:** pause and resume fetching when the buffer is full ([c5c376d](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/c5c376d61b702ecce5e2e18d2cd7d4ff8369be0d))
* **core:** retry failed messages while keeping their key blocked ([9a4a94d](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/9a4a94dc929a8369c3299ec41709be8ff5344967))
* **core:** send failed messages to the dead-letter queue and park their key ([4363a28](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/4363a28cb2b77f8a8cb73bff59c695e9f21359c3))
* **core:** stop gracefully with a time limit ([b9b1cfe](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/b9b1cfebcf7dffc358cd733dc764e40f99b89937))
* **errors:** add HandlerTimeoutError ([16a766c](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/16a766c1561da984911fa8366bce0b68cd062014))
* export the public api ([ba32751](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/ba32751e97058d0d467d86065afb70f51865302b))
* expose ordering, orderGuard, delay topic, byte limit, metrics() and confluentConsumer() ([7a43645](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/7a436456abf463cd61f675944ad55c85d2469cea))
