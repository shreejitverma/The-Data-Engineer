---
type: concept
track: [streaming, platform, pipelines]
tier: core
status: solid
prereqs: [distributed-systems-fundamentals]
est_hours: 3
aliases: [Kafka clients, Kafka producer, Kafka consumer, Consumer groups, KIP-848, Share groups, Consumer lag]
sources: [Apache Kafka 4.4 documentation - Producer Configs https://kafka.apache.org/44/configuration/producer-configs/, Apache Kafka 4.4 documentation - Consumer Configs https://kafka.apache.org/44/configuration/consumer-configs/, Apache Kafka 4.4 documentation - Broker Configs https://kafka.apache.org/44/configuration/broker-configs/, Apache Kafka 4.4 Javadoc - KafkaShareConsumer https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaShareConsumer.html, Apache Kafka 4.0.0 release announcement (KIP-848 GA and share groups early access) https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/, Apache Kafka 4.2.0 release announcement (share groups production ready) https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/, Apache Kafka KIP-1030 (linger.ms default 5) https://cwiki.apache.org/confluence/display/KAFKA/KIP-1030%3A+Change+constraints+and+default+values+for+various+configurations, Apache Kafka KIP-794 KIP-848 and KIP-932, Arithmetic executed with uv]
---

# Kafka Producers and Consumers

Kafka's internals (the partitioned append-only log, replication with the in-sync replica set, the high watermark, KRaft metadata and compaction) are covered in TDE's [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) note, together with how producer batching, idempotence and cooperative rebalancing work inside the broker.
In one sentence: a topic is a set of partitions, each an ordered replicated log addressed by offset, and a record is durable once the in-sync replicas required by `acks` and `min.insync.replicas` have it.
This note is the client-side practice a data engineer needs: which producer and consumer settings to change and why, how partitioning and rebalancing affect pipelines, how to commit offsets for a chosen delivery guarantee, and how to read consumer lag, all on Kafka 4.x (current release 4.4.0, October 2026), which runs only in KRaft mode.

## TL;DR

- Kafka 4.x producer defaults are already safe: `acks=all`, `enable.idempotence=true`, retries until `delivery.timeout.ms` (2 minutes), and `linger.ms=5` since 4.0; tune throughput with `linger.ms`, `batch.size` and `compression.type`, not by weakening durability.
- The key decides the partition (murmur2 hash modulo the partition count); records with the same key stay ordered, records without a key are spread by the sticky partitioner, and adding partitions remaps keys.
- Consumer groups give each partition to one member; the KIP-848 consumer rebalance protocol (GA in 4.0, opt in with `group.protocol=consumer`) moves assignment to the broker and only touches partitions that actually move.
- Commit offsets after processing for at-least-once, inside a transaction for exactly-once within Kafka, and never auto-commit work you have not finished.
- Lag is the distance between the log end (or last stable offset) and the committed offset; convert it to time and compare consume capacity with produce rate to know whether a consumer will ever catch up.
- Share groups (KIP-932, production ready since 4.2) give queue semantics with per-record acknowledgement and redelivery, at the cost of ordering.

## Learning objectives

- Configure producer acks, idempotence, batching, compression and partitioners for a stated durability and throughput target.
- Explain consumer groups, partition assignment and the classic and consumer rebalance protocols, and choose between consumer groups and share groups.
- Manage offsets and commit strategies for at-least-once and exactly-once.
- Measure consumer lag, convert it to time, and act on it.

## Core concepts

### The producer pipeline

```mermaid
flowchart LR
    A[send record] --> B[Serialize key and value]
    B --> C[Partitioner: key hash or sticky]
    C --> D[Record accumulator: one batch per partition, bounded by buffer.memory]
    D -->|batch.size reached or linger.ms elapsed| E[Sender thread: compress, group batches per broker]
    E --> F[Leader broker]
    F -->|acks=all: after in-sync replicas have it| G[Callback or Future completes]
    E -->|retriable error| E
```

`send()` is asynchronous: it serializes, picks a partition and appends to an in-memory batch, and a background sender thread ships batches.
`send()` blocks only when the accumulator is full (`buffer.memory`, 32 MiB by default) for up to `max.block.ms` (60 seconds), which is the producer's backpressure signal.

| Setting | Kafka 4.4 default | What it controls | When to change it |
| :--- | :--- | :--- | :--- |
| `acks` | `all` | how many replicas must have a batch before success | `1` or `0` only for data you can lose (metrics sampling); never for pipelines |
| `enable.idempotence` | `true` | broker-side deduplication of retried batches, preserving order | leave on; it requires `acks=all` and `max.in.flight.requests.per.connection` of 5 or less |
| `max.in.flight.requests.per.connection` | 5 | unacknowledged requests per broker | keep at 5 or lower with idempotence |
| `delivery.timeout.ms` | 120000 (2 minutes) | total time to deliver a record, including retries | raise for producers that must ride out leader elections or broker restarts |
| `retries` | 2147483647 | retry count for transient errors | leave; bound retrying with `delivery.timeout.ms` instead |
| `linger.ms` | 5 (was 0 before 4.0) | how long a batch waits for more records | 10 to 100 for high-throughput pipelines |
| `batch.size` | 16384 bytes | upper bound of a per-partition batch | 64 to 256 KiB when partitions are hot |
| `compression.type` | `none` | per-batch compression: `gzip`, `snappy`, `lz4`, `zstd` | `lz4` or `zstd` almost always; JSON compresses several-fold |
| `buffer.memory` | 33554432 | total memory for unsent batches | raise with many partitions or large batches |
| `max.request.size` | 1048576 | largest request, which bounds the largest record | align with the broker's `message.max.bytes` (1048588) |

KIP-1030 changed the `linger.ms` default from 0 to 5 in Kafka 4.0, because larger batches usually give similar or lower latency once broker load is accounted for.
Compression applies to whole batches, so batching and compression ratio rise together; compressing at the producer also saves broker disk and network, because the broker stores batches as produced when the topic's `compression.type` is `producer` (the topic default).
The codecs themselves are compared in [Compression Codecs](../05-Storage-and-File-Formats/06-Compression-Codecs.md).

### Partitioning decides ordering and skew

With no custom `partitioner.class`, the producer does one of two things:

- **Key present:** partition = hash of the serialized key (murmur2) modulo the number of partitions, so every record for a key goes to the same partition and stays in order.
- **No key:** the sticky partitioner (KIP-794, Kafka 3.3) fills a batch for one partition, switching after at least `batch.size` bytes, and with `partitioner.adaptive.partitioning.enable=true` (the default) sends more to partitions on faster brokers; Kafka 4.4 can also prefer leaders in the producer's rack when `partitioner.rack.aware=true` and `client.rack` are set.

Three consequences matter for pipeline design:

- Ordering is per partition, so choose the key by the entity whose order matters (account id, not transaction id).
- A dominant key (one big tenant, a null-like default such as `"unknown"`) makes one hot partition that caps the whole topic's throughput and the consumer that owns it.
- Adding partitions changes `hash % n` for most keys, so records for one key land in two partitions and ordering breaks across the change; size partition counts up front ([Kafka Operations and Tuning](06-Kafka-Operations-and-Tuning.md)).

### Consumer groups and rebalancing

A consumer group divides a topic's partitions among its members; each partition is consumed by exactly one member, so parallelism is capped by the partition count.
When members join, leave or fail, partitions must be reassigned, which is a rebalance.

| Protocol | Who computes the assignment | What stops during a rebalance | How to enable |
| :--- | :--- | :--- | :--- |
| Classic, eager (`RangeAssignor`, `RoundRobinAssignor`) | group leader client | every member revokes every partition, then waits for the new assignment | `group.protocol=classic` with an eager assignor |
| Classic, cooperative (`CooperativeStickyAssignor`) | group leader client | only partitions that move, over two rebalance rounds | `partition.assignment.strategy=CooperativeStickyAssignor` alone; the default list `RangeAssignor, CooperativeStickyAssignor` still rebalances eagerly with `RangeAssignor` and only allows the rolling upgrade that later drops it |
| Consumer protocol (KIP-848) | the broker's group coordinator, with the `uniform` or `range` assignor | only partitions that move; members reconcile independently, no group-wide barrier | `group.protocol=consumer` on the client; enabled on 4.x brokers by default |

KIP-848 became generally available in Kafka 4.0.
Under it, liveness settings move to the broker: the client's `session.timeout.ms` and `heartbeat.interval.ms` are not supported, and the broker's `group.consumer.session.timeout.ms` (45 seconds) and `group.consumer.heartbeat.interval.ms` (5 seconds) apply instead; `group.remote.assignor` picks a server-side assignor, defaulting to the first in `group.consumer.assignors` (`uniform,range`).
Existing groups can be upgraded in place by a rolling restart, because the broker's `group.consumer.migration.policy` defaults to `bidirectional`.

Settings that still belong to the client and cause most rebalance incidents:

- `max.poll.interval.ms` (5 minutes): if the application does not call `poll()` within it, the member is considered failed and its partitions are reassigned.
  A slow batch (a long database write, a stuck HTTP call) therefore triggers a rebalance, and the replacement member reprocesses the same uncommitted records: the classic rebalance storm.
  Fix the processing time or lower `max.poll.records` (500), rather than only raising the interval.
- `group.instance.id` (static membership): a restarted pod rejoins with the same identity and keeps its partitions if it returns within the session timeout, so rolling deploys do not reshuffle the group.

### Offsets and commit strategies

The committed offset is the position of the next record to read, stored in the internal `__consumer_offsets` topic.
When to commit it decides the delivery guarantee:

| Strategy | Mechanism | Guarantee | Risk |
| :--- | :--- | :--- | :--- |
| Auto-commit | `enable.auto.commit=true` (default), every `auto.commit.interval.ms` (5 seconds), at `poll()` | at-least-once if all processing happens synchronously inside the poll loop | at-most-once if records are handed to other threads and the commit happens before they finish |
| Manual commit after processing | `enable.auto.commit=false`, `commitSync()` or `commitAsync()` after the batch is durably processed | at-least-once | duplicates after a crash between processing and commit |
| Commit before processing | commit, then process | at-most-once | data loss after a crash |
| Transactional | `sendOffsetsToTransaction` with the output records | exactly-once within Kafka | only covers Kafka outputs ([Exactly Once Processing](04-Exactly-Once-Processing.md)) |
| External offsets | store offsets in the sink in the same transaction as the data, `seek()` on assignment | exactly-once into that sink | you own the offset bookkeeping |

When a group has no committed offset (new group, or offsets expired after `offsets.retention.minutes`, 7 days by default on the broker), `auto.offset.reset` decides where to start: `latest` (the default) silently skips existing data, `earliest` reprocesses everything, and Kafka 4.x also accepts `by_duration:<ISO-8601 duration>` to start a fixed time back.
New pipelines should set it explicitly, usually to `earliest`.

### Consumer lag

Lag for a partition is the log end offset minus the group's committed offset; for `read_committed` consumers the relevant end is the last stable offset.
Offsets are not time, so the operational metric is time lag: how old is the record at the committed position, or lag divided by the produce rate.
Monitor it per partition, because the maximum over partitions matters (one stuck partition is an outage for its keys even when the average is fine).
`kafka-consumer-groups.sh --describe --group <group>` prints current offset, log end offset and lag per partition; the client metric `records-lag-max` gives the same view from inside the consumer.

Whether a lagging consumer recovers depends on spare capacity:

$$
t_{\text{catch-up}} = \frac{\text{lag}}{\text{consume capacity} - \text{produce rate}}
$$

If the denominator is zero or negative the lag grows forever, and the fixes are more consumers (up to the partition count), cheaper per-record work, larger fetches, or more partitions.

### Share groups: queues on Kafka

Share groups (KIP-932) let many consumers read the same partitions cooperatively, with per-record acknowledgement, which is what work queues need.
They were early access in Kafka 4.0 and became production ready in 4.2; Kafka 4.4 added dead-letter queue support (KIP-1191).
A `KafkaShareConsumer` acquires records under a time-limited lock (`group.share.record.lock.duration.ms`, 30 seconds by default) and acknowledges each one as `ACCEPT`, `RELEASE` (retry later), `REJECT` (unprocessable) or `RENEW` (still working, added in 4.2); a record is redelivered until `group.share.delivery.count.limit` (5 by default) is reached.

| | Consumer group | Share group |
| :--- | :--- | :--- |
| Parallelism | at most one consumer per partition | many consumers per partition |
| Ordering | per partition | none guaranteed |
| Progress | one committed offset per partition | per-record state: acquired, acknowledged, released, rejected |
| Retry of one bad record | the application must handle it or block the partition | release for redelivery, reject after the delivery limit |
| Fits | ordered stream processing, CDC, aggregations | independent tasks: sending notifications, resizing images, calling APIs |

Use share groups when work items are independent and processing time is uneven; keep consumer groups for anything where order per key or stateful processing matters.

## Worked examples

### Example 1: a durable, high-throughput producer configuration

Target: 50 MB/s of JSON events to a 48-partition topic, no loss, ordering per user.

```properties
# Kafka 4.x producer, illustrative
acks=all                          # default; with min.insync.replicas=2 on the topic
enable.idempotence=true           # default; prevents duplicates and reordering on retry
compression.type=zstd             # JSON shrinks several-fold, saving network and broker disk
linger.ms=20                      # bigger batches; adds at most 20 ms to latency
batch.size=131072                 # 128 KiB per-partition batches
buffer.memory=134217728           # room for 48 partitions x several in-flight batches
delivery.timeout.ms=300000        # ride out a broker restart without failing sends
```

The key is the user id, serialized as bytes, so each user's events stay in order on one partition.
Why the batching numbers: per partition the load is about 1 MB/s (50 MB/s over 48 partitions), so a 20 ms linger collects about 20 KB before compression, and the 128 KiB limit is rarely the trigger.
The following model shows how linger and per-partition rate determine batch size, assuming 500-byte records and a 16 KiB `batch.size`; it is arithmetic, not a measurement of a real producer:

```python
for rate in (200, 5_000):
    for linger in (1, 5, 20, 100):
        batch = min(16384, max(500, rate * 500 * linger / 1000))
        print(rate, linger, round(batch), round(rate * 500 / batch, 1))
```

| records/s per partition | linger.ms | expected batch (bytes) | batches/s per partition |
| ---: | ---: | ---: | ---: |
| 200 | 1 | 500 | 200.0 |
| 200 | 5 | 500 | 200.0 |
| 200 | 20 | 2,000 | 50.0 |
| 200 | 100 | 10,000 | 10.0 |
| 5000 | 1 | 2,500 | 1,000.0 |
| 5000 | 5 | 12,500 | 200.0 |
| 5000 | 20 | 16,384 | 152.6 |
| 5000 | 100 | 16,384 | 152.6 |

Low-rate partitions get no batching benefit from the default 5 ms, which is why spreading a small topic over many partitions multiplies request counts; high-rate partitions hit the `batch.size` ceiling at 20 ms, after which only a larger `batch.size` reduces the request rate further.

### Example 2: what a scale-out costs under each rebalance protocol

A group of 3 consumers owns 12 partitions (4 each) and a fourth consumer joins.

```python
old = {0: [0, 3, 6, 9], 1: [1, 4, 7, 10], 2: [2, 5, 8, 11]}
moved = {c: old[c][3:] for c in old}                   # sticky: each member gives up its surplus
new = {c: old[c][:3] for c in old} | {3: sorted(p for c in moved for p in moved[c])}
```

```text
new: {0: [0, 3, 6], 1: [1, 4, 7], 2: [2, 5, 8], 3: [9, 10, 11]}
```

| protocol | partitions revoked | partitions that stop processing during the rebalance |
| :--- | ---: | ---: |
| classic eager (range or round robin) | 12 | 12 (all, until the new assignment) |
| classic cooperative-sticky | 3 | 3 (second rebalance hands them to the new member) |
| consumer protocol (KIP-848) | 3 | 3 (broker reconciles each member incrementally) |

Eager rebalancing stops the whole group to move 3 partitions; both incremental protocols keep 9 partitions flowing.
The difference between the last two is coordination: cooperative-sticky still needs two group-wide rounds driven by a client leader, while the KIP-848 coordinator updates each member's target assignment independently, so one slow member no longer delays everyone.

### Example 3: will the consumer catch up?

After a 6-minute downstream outage, a group has 18,000,000 records of lag; producers write 50,000 records/s and the group can consume 80,000 records/s.

```text
catch-up seconds = 18000000 / (80000 - 50000) = 600
time lag at produce rate = 18000000 / 50000 = 360 s
```

The group needs 10 minutes to catch up from a 6-minute backlog because only 30,000 records/s of capacity is spare.
If the SLA is "fresh within 5 minutes", the fix is headroom: size consumers for at least twice the peak produce rate, so backlogs drain about as fast as they built up.

### Example 4: a consumer loop with at-least-once commits

```java
// Illustrative Kafka 4.x consumer; not executed here.
Properties p = new Properties();
p.put("group.id", "orders-to-warehouse");
p.put("group.protocol", "consumer");          // KIP-848 protocol
p.put("enable.auto.commit", "false");
p.put("auto.offset.reset", "earliest");
p.put("isolation.level", "read_committed");    // upstream writes transactionally
p.put("max.poll.records", "200");              // keep one batch well inside max.poll.interval.ms
try (KafkaConsumer<String, Order> c = new KafkaConsumer<>(p, keyDeser, valueDeser)) {
    c.subscribe(List.of("orders"));
    while (running) {
        ConsumerRecords<String, Order> batch = c.poll(Duration.ofMillis(500));
        if (batch.isEmpty()) continue;
        warehouse.upsertAll(batch);            // idempotent by order id, so replays are harmless
        c.commitSync();                        // commit only after the write is durable
    }
}
```

The upsert makes the at-least-once replay window harmless, which is the cheapest route to effectively-once into a database.

## Pitfalls

- Turning off idempotence or setting `acks=1` "for performance" instead of raising `linger.ms` and enabling compression.
- Choosing a low-cardinality or skewed key, producing a hot partition that limits the whole pipeline.
- Adding partitions to a keyed topic and breaking per-key ordering for in-flight consumers.
- Handing records to a thread pool while auto-commit is on, which commits offsets for unfinished work (at-most-once).
- Doing slow I/O per record inside the poll loop until `max.poll.interval.ms` expires, causing a rebalance loop that reprocesses the same batch forever.
- Leaving `auto.offset.reset` at `latest` for a new pipeline and silently skipping the backlog.
- Alerting on average lag instead of maximum per-partition time lag.
- Setting client `session.timeout.ms` after switching to `group.protocol=consumer`; it is not supported there, and the broker's `group.consumer.*` settings govern liveness.
- Using share groups for data that needs per-key ordering or stateful aggregation.

## Interview questions

> [!question]- stream-kclient-defaults | What durability settings does a Kafka 4.x producer use by default, and what does that leave for you to tune?
> `acks=all`, idempotence on, retries bounded by a 2-minute `delivery.timeout.ms`, and `linger.ms=5`.
> Durability is already safe, so tuning is about throughput: `linger.ms`, `batch.size` and `compression.type`, plus the topic's `min.insync.replicas`.

> [!question]- stream-kclient-key-choice | How do you choose a Kafka message key?
> Key by the entity whose events must stay in order, because ordering holds only within a partition.
> Check the key's cardinality and skew, since one dominant key creates a hot partition that caps throughput.

> [!question]- stream-kclient-add-partitions | What happens to a keyed topic when you add partitions?
> The key-to-partition mapping changes for most keys, because it is a hash modulo the partition count.
> Records for one key are split across the old and new partition, so per-key ordering breaks across the change.

> [!question]- stream-kclient-kip848 | What does the KIP-848 consumer protocol change compared with classic cooperative rebalancing?
> The broker's group coordinator computes assignments and reconciles each member incrementally, with no group-wide synchronization barrier.
> Only moving partitions pause, one slow member no longer delays the group, and liveness timeouts move to broker configs.

> [!question]- stream-kclient-poll-interval | A consumer group rebalances every few minutes and keeps reprocessing the same records. What is the likely cause?
> Processing a polled batch takes longer than `max.poll.interval.ms`, so the member is evicted before committing and its replacement reprocesses the batch.
> Reduce per-batch work with `max.poll.records`, speed up processing, or move slow I/O off the poll path with careful commits.

> [!question]- stream-kclient-auto-commit | When does auto-commit give at-most-once instead of at-least-once?
> When records are processed asynchronously after `poll()` returns, so the next poll commits offsets for work that has not finished.
> A crash then loses those records; commit manually after processing instead.

> [!question]- stream-kclient-lag-catchup | Lag is 18 million records, producers write 50k/s and consumers handle 80k/s. How long until caught up, and what does it tell you?
> 600 seconds, because only 30k/s of capacity is spare.
> Backlogs drain slower than they build unless consumers have large headroom over the peak produce rate.

> [!question]- stream-kclient-share-groups | When would you use a share group instead of a consumer group?
> For independent work items such as notifications or API calls, where you want more consumers than partitions and per-record retry.
> Not for ordered or stateful processing, because share groups give no ordering guarantee.

> [!question]- stream-kclient-static-membership | What does group.instance.id buy you during a rolling deploy?
> Static membership: a restarted consumer rejoins with the same identity and keeps its partitions if it returns within the session timeout.
> The group avoids a rebalance per restarted pod.

## Further reading

- Apache Kafka documentation, [Producer Configs](https://kafka.apache.org/44/configuration/producer-configs/) and [Consumer Configs](https://kafka.apache.org/44/configuration/consumer-configs/) for Kafka 4.4.
- Apache Kafka, KIP-848 "The Next Generation of the Consumer Rebalance Protocol" and KIP-932 "Queues for Kafka".
- Apache Kafka, KIP-794 "Strictly Uniform Sticky Partitioner" and KIP-1030 "Change constraints and default values for various configurations".
- Apache Kafka Javadoc, [KafkaShareConsumer](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaShareConsumer.html).
- Gwen Shapira, Todd Palino, Rajini Sivaram and Krit Petty, *Kafka: The Definitive Guide*, 2nd edition, O'Reilly 2021, chapters 3 and 4.
- [Kafka Cheat Sheet](../19-Resources/06-Kafka-Cheat-Sheet.md) for commands and [Streaming and Kafka Interview Questions](../18-Interview-Prep/06-Streaming-and-Kafka-Interview-Questions.md) for drills.

## Related in the library

- [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - the log, ISR and high watermark, KRaft, producer batching and idempotence internals, consumer groups and cooperative-sticky rebalancing.
- [Message Brokers: Kafka and RabbitMQ in Python](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Chapter_76_Message_Brokers_Kafka_and_RabbitMQ.md) - client code in Python and the comparison with a traditional queue.
