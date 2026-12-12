# Changelog

## 1.0.0 (2026-12-12)


### Features

* **adapters:** add kafkajs adapter ([39670e9](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/39670e988fed67711f19a30fadf7af09bca4e358))
* add handler and commit error classes ([90b71ba](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/90b71bafa01317d4f2c5a323330bb49bce263c20))
* add maxBufferedMessages option ([ea81e97](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/ea81e976816580f054181fc11c47435ad896b243))
* add ParallelConsumer public api ([69a87cf](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/69a87cf821fa6462d3e405a3341b3f2687de1707))
* add retry option and attempt details to handler errors ([5570c50](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/5570c50b4daca2d22dac738b52129d87f98e9b7c))
* **core:** add backpressure decision with pause and resume thresholds ([66ad3bc](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/66ad3bc15fd01775fd4c7ace12d74125b8cc99ea))
* **core:** add client adapter contract and engine ([061d577](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/061d5779fdad8040cda9a937d8c567441c10a70c))
* **core:** add offset tracker for safe commits ([dd6fe16](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/dd6fe16c860ca33d422d72a8959b9d5a3e0b5a78))
* **core:** add per-key queue ([527bbb8](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/527bbb80fcc811f192152aeb339acf20fd7097e0))
* **core:** add queue key resolution ([92a38ec](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/92a38ec7910bfdaa2c5fa97a4c6e52a3737d20ee))
* **core:** add retry backoff with jitter ([74d0bcf](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/74d0bcf7d82b9a5ed607933e366d0b9ab041fc86))
* **core:** add scheduler with concurrency limit ([3a966bb](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/3a966bbf8900cfd0fc1aa29c220fc4b5efca8194))
* **core:** expose highest tracked offset ([2149db9](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/2149db9051d0cc44fcfb0f361733d94a7d6b2d38))
* **core:** pause and resume fetching when the buffer is full ([c5c376d](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/c5c376d61b702ecce5e2e18d2cd7d4ff8369be0d))
* **core:** retry failed messages while keeping their key blocked ([9a4a94d](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/9a4a94dc929a8369c3299ec41709be8ff5344967))
* export the public api ([ba32751](https://github.com/chajaykumar113-art/parallel-kafka-consumer_nodejs/commit/ba32751e97058d0d467d86065afb70f51865302b))
