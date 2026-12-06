---
type: problem-set
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [kafka-producers-and-consumers, windows-watermarks-and-late-data]
est_hours: 3
aliases: [Kafka interview questions, Stream processing interview questions]
sources: [KIP-1030 Change constraints and default values for various configurations, Apache Kafka 4.3.1 - ProducerConfig ConsumerConfig KafkaConfig and LogConfig defaults read from the release jars, Apache Kafka 4.0.0 release announcement https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/, Apache Kafka documentation - Consumer rebalance protocol https://kafka.apache.org/documentation/#consumer_rebalance_protocol, Apache Kafka documentation - Design (replication and log compaction) https://kafka.apache.org/documentation/#design, KIP-848 The Next Generation of the Consumer Rebalance Protocol, KIP-98 Exactly Once Delivery and Transactional Messaging, Akidau et al. - The Dataflow Model - VLDB 2015, Akidau Chernyak and Lax - Streaming Systems ch. 2-3, CLI output from the apache/kafka 4.3.1 Docker image, Watermark example executed on DuckDB v2.0.1]
---

# Streaming and Kafka Interview Questions

## TL;DR

- Kafka is a partitioned, replicated log: ordering is per partition, parallelism is the partition count, and durability comes from `acks=all` plus `min.insync.replicas` on a replicated topic.
- Kafka 4 runs only in KRaft mode (ZooKeeper was removed in 4.0), and the producer defaults to `acks=all` with idempotence on, so retries no longer reorder or duplicate within a partition.
- Delivery semantics are decided by when the consumer commits offsets relative to its side effects; end-to-end exactly-once needs transactions or an idempotent sink.
- Stream processing questions are about time: event time versus processing time, windows, watermarks that bound out-of-orderness, and an explicit policy for data later than the watermark.
- Debugging answers start from consumer lag per partition: one partition behind means a hot key or a stuck consumer, all partitions behind means too little consumer capacity.

## Learning objectives

- Answer Kafka architecture and configuration questions with the Kafka 4 defaults.
- Reason about delivery guarantees, ordering and idempotence end to end.
- Design windowed aggregations with watermarks and a late-data policy.
- Debug consumer lag, hot partitions and rebalancing scenarios with numbers.

## Core concepts

The mechanics are taught in [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md), [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md), [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md), [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) and [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md).
General messaging trade-offs (Kafka versus RabbitMQ versus SQS) are owned by The Distinguished Engineer and linked at the end.

### The data path interviewers probe

```mermaid
flowchart LR
    P[Producer: key hash picks partition] --> L[Partition leader appends to log]
    L --> F[Followers replicate; ISR tracks caught-up replicas]
    F --> A[Ack after min.insync.replicas have it, with acks=all]
    L --> C[Consumer in a group reads its assigned partitions]
    C --> S[Process and write side effects]
    S --> O[Commit offset]
```

Each arrow is a question: how the partition is chosen, what happens when a follower falls behind, when the producer is told the write succeeded, how partitions are assigned and reassigned, and whether the offset is committed before or after the side effect.

### Kafka 4.3.1 defaults worth quoting

Read from the 4.3.1 release jars (`ProducerConfig`, `ConsumerConfig`, `KafkaConfig`, `LogConfig`):

| Setting | Default | Why interviewers care |
| :--- | :--- | :--- |
| Producer `acks` | `all` | Write acknowledged only after all in-sync replicas have it. |
| Producer `enable.idempotence` | `true` | Broker de-duplicates producer retries per partition. |
| Producer `max.in.flight.requests.per.connection` | 5 | Up to 5 is safe for ordering when idempotence is on. |
| Producer `linger.ms` | 5 | Small wait to fill batches; raised from 0 in Kafka 4.0 by KIP-1030. |
| Producer `delivery.timeout.ms` | 120000 | Upper bound on a send including retries. |
| Consumer `enable.auto.commit` | `true` | Commits on a timer, regardless of whether processing finished. |
| Consumer `auto.offset.reset` | `latest` | A new group skips existing data unless set to `earliest`. |
| Consumer `isolation.level` | `read_uncommitted` | Must be `read_committed` to hide aborted transactional writes. |
| Consumer `group.protocol` | `classic` | The KIP-848 protocol is opt-in on the client with `consumer`. |
| Consumer `max.poll.interval.ms` | 300000 | Exceed it between polls and the consumer is removed from the group. |
| Broker `min.insync.replicas` | 1 | Must be raised (usually to 2 with replication factor 3) for `acks=all` to mean anything. |
| Broker `unclean.leader.election.enable` | `false` | An out-of-sync replica is never elected, trading availability for no data loss. |
| Topic `retention.ms` | 604800000 (7 days) | Time-based retention for `delete` topics. |
| Topic `cleanup.policy` | `delete` | `compact` keeps the latest value per key instead. |

## Worked examples

CLI outputs come from a single-node KRaft broker in the official `apache/kafka` Docker image, version 4.3.1; the watermark simulation ran on DuckDB v2.0.1.
Numbers in sizing answers are computed in the answer from stated assumptions.

### Question 1 (core): how does Kafka guarantee ordering, and what breaks it?

Kafka orders records only within a partition, and the default partitioner sends all records with the same key to the same partition.

```text
$ printf 'k1:v1\nk2:v2\nk1:v3\n' | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
    --reader-property parse.key=true --reader-property key.separator=:
$ kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --group g2 \
    --formatter-property print.key=true --formatter-property print.partition=true \
    --formatter-property print.offset=true --max-messages 3
Partition:3	Offset:0	k2	v2
Partition:5	Offset:0	k1	v1
Partition:5	Offset:1	k1	v3
```

Both `k1` records landed in partition 5 in send order, so any consumer sees `v1` before `v3`.
Ordering breaks when the partition count changes (the key's hash maps to a different partition, so old and new records for a key live in two partitions), when a producer sends without a key, or when the application processes records from one partition on several threads.
Before idempotent producers, retries with several in-flight requests could also reorder; with `enable.idempotence=true` (the default) the broker rejects out-of-sequence batches, so up to 5 in-flight requests stay ordered.

### Question 2 (core): what do `acks`, replication factor and `min.insync.replicas` each control?

Replication factor is how many copies of each partition exist; the in-sync replica set (ISR) is the subset that is caught up within `replica.lag.time.max.ms` (default 30 seconds).
`acks=all` makes the leader wait for every replica currently in the ISR, and `min.insync.replicas` is the floor: if the ISR shrinks below it, `acks=all` writes fail with `NotEnoughReplicas` instead of succeeding on too few copies.
The standard durable configuration is replication factor 3, `min.insync.replicas=2` and `acks=all`, which tolerates one broker down while still accepting writes and never acknowledges a write held by only one broker.
The trap is that the broker default `min.insync.replicas` is 1, so `acks=all` on a default topic still acknowledges when only the leader has the data.

### Question 3 (core): what changed in Kafka 4 for operations?

Kafka 4.0 is the first major release that runs entirely without ZooKeeper; cluster metadata lives in a Raft-replicated metadata log managed by controller nodes (KRaft).
The quorum is inspected with `kafka-metadata-quorum.sh`:

```text
$ kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
ClusterId:              5L6g3nShT-eMCtK--X86sw
LeaderId:               1
LeaderEpoch:            1
HighWatermark:          566
MaxFollowerLag:         0
MaxFollowerLagTimeMs:   0
CurrentVoters:          [{"id": 1, "endpoints": ["CONTROLLER://localhost:9093"]}]
CurrentObservers:       []
```

Kafka 4.0 also made the KIP-848 consumer group protocol generally available: the group coordinator on the broker computes assignments incrementally, so a member joining or leaving no longer stops the whole group.
With the new protocol, session and heartbeat timeouts are broker settings (`group.consumer.session.timeout.ms` and `group.consumer.heartbeat.interval.ms`) rather than client settings.
In 4.3.1 the client still defaults to `group.protocol=classic`, and the console consumer prints a notice that the new protocol is production-ready and enabled with `group.protocol=consumer`; `kafka-groups.sh --list` shows each group's type (`Classic` for the group above).
The operational consequence: upgrading to Kafka 4 requires migrating any ZooKeeper-based cluster to KRaft first, on a 3.x release.

### Question 4 (core): at-most-once, at-least-once and exactly-once: how does a consumer get each?

- At-most-once: commit the offset, then process; a crash after the commit loses the record.
- At-least-once: process, then commit; a crash before the commit reprocesses the record, so the sink sees duplicates.
- Exactly-once within Kafka: a consume-transform-produce loop uses a transactional producer that writes output records and the consumer's offsets in one transaction, and downstream consumers read with `isolation.level=read_committed`.
- Exactly-once to an external sink: Kafka transactions do not cover the sink, so make the write idempotent (upsert keyed on a unique id, or store the offset in the same database transaction as the data).

The default `enable.auto.commit=true` commits every 5 seconds on poll regardless of whether processing finished, which is neither guarantee cleanly; production consumers disable it and commit explicitly after the side effect.
[Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) owns the general argument.

### Question 5 (advanced): what does the idempotent producer actually guarantee?

Each producer gets a producer id and numbers its batches per partition; the broker rejects a batch whose sequence number it has already written, so a retry after a lost acknowledgement does not create a duplicate.
The guarantee is per producer session and per partition: a restarted producer without a `transactional.id` gets a new producer id, and an application that calls `send` twice for the same business event creates two records with different sequence numbers.
So idempotence removes duplicates caused by Kafka retries, not duplicates caused by the application; those still need a business key and downstream deduplication.

### Question 6 (advanced): how many partitions should a topic have?

Partition count is the ceiling on consumer parallelism within a group, and it is hard to change later for keyed topics because adding partitions remaps keys.
Size it from measured throughput:

- Assumed peak ingest: 200 MB/s.
- Measured per-partition throughput of the slowest stage, usually the consumer: 10 MB/s (measure with `kafka-producer-perf-test.sh` and your own consumer).
- Minimum partitions: $200 / 10 = 20$.
- Headroom for two years at 50% yearly growth: $20 \times 1.5^2 = 45$, rounded up to 48 so it divides evenly by common consumer counts (2, 3, 4, 6, 8, 12, 16, 24).

Too many partitions cost broker memory, file handles, longer leader elections and more open files per consumer; [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) has worked bandwidth and disk sizing.

### Question 7 (advanced): one partition has huge lag and the others have none. Why?

Lag per partition is the log-end offset minus the group's committed offset, shown by `kafka-consumer-groups.sh --describe`:

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
g2              orders          3          1               1               0               -               -               -
g2              orders          5          2               2               0               -               -               -
```

Lag concentrated in one partition has three usual causes: a hot key sending a disproportionate share of traffic there; a poison record that the consumer fails on and retries forever; or the consumer owning that partition being slow (GC, a slow downstream call).
Check produce rates per partition to distinguish a hot key from a stuck consumer, and check the consumer's logs for repeated failures at the same offset.
Fixes: for a hot key, add a sub-key or salt where per-key ordering is not required; for a poison record, route it to a dead-letter topic after bounded retries; adding consumers does not help, because one partition is consumed by one member.

### Question 8 (core): lag is growing on every partition. How long until the consumers catch up?

When all partitions lag, the group lacks capacity; add consumers up to the partition count, or make processing faster (batching sink writes is usually the biggest win).
Drain time is backlog divided by net consumption rate.
With a backlog of 36,000,000 records, consumers processing 50,000 records/s and producers still writing 30,000 records/s, the net drain rate is $50{,}000 - 30{,}000 = 20{,}000$ records/s, so catching up takes $36{,}000{,}000 / 20{,}000 = 1{,}800$ s, which is 30 minutes.
If consumption is below production, the lag never drains, and if the backlog outlives `retention.ms` (7 days by default) the oldest unread records are deleted.

### Question 9 (advanced): why do consumers keep rebalancing, and how do you stop it?

In the classic protocol, a member that does not call `poll` within `max.poll.interval.ms` (default 5 minutes) is considered failed and triggers a rebalance, and heartbeats that stop for `session.timeout.ms` (default 45 seconds) do the same.
A slow batch (500 records by default via `max.poll.records`, each calling a slow API) can exceed the poll interval, so the consumer is kicked out, its partitions move, and its uncommitted work is redone by another member, which can be slow too: a rebalance storm.
Fixes: reduce `max.poll.records` or speed up processing, use static membership (`group.instance.id`) so rolling restarts do not rebalance, and use the cooperative sticky assignor or the KIP-848 protocol so only moved partitions pause.
The classic consumer's default `partition.assignment.strategy` lists `RangeAssignor` then `CooperativeStickyAssignor`, which supports a rolling upgrade to cooperative rebalancing.

### Question 10 (core): what is log compaction and when do you use it?

A topic with `cleanup.policy=compact` keeps at least the latest record for every key and removes older ones in the background, instead of deleting whole segments by age.
A record with a `null` value is a tombstone; it deletes the key after compaction and is itself retained for `delete.retention.ms` (default 1 day) so slow consumers still see the delete.
Use compaction for changelog and state topics, such as CDC streams of current rows, Kafka Streams state stores and configuration topics, where a new consumer must rebuild the latest state without reading all history.
It is not a deduplication guarantee: until the cleaner runs, a consumer can see several values for a key, and the active segment is never compacted.

### Question 11 (core): event time versus processing time, and why does it matter?

Event time is when the event happened at the source; processing time is when the stream processor sees it.
Mobile clients buffer offline, networks delay and backfills replay, so the two diverge and arrive out of order.
Aggregating by processing time is simple and has no late data, but the results change when you replay and they attribute events to the wrong hour; aggregating by event time gives correct, reproducible results at the cost of buffering and a policy for late data.
For analytics that must reconcile with batch, use event time.

### Question 12 (advanced): show how a watermark decides which events are late

Tumbling one-minute windows on event time, with a watermark of "maximum event time seen minus 30 seconds"; an event is late when its window has already closed, meaning the window end is at or before the watermark when it arrives.

```sql
CREATE TABLE arrivals AS SELECT * FROM (VALUES
 (1, TIMESTAMP '2026-12-06 10:00:10', 'a'),
 (2, TIMESTAMP '2026-12-06 10:00:50', 'b'),
 (3, TIMESTAMP '2026-12-06 10:01:20', 'c'),
 (4, TIMESTAMP '2026-12-06 10:00:40', 'd'),
 (5, TIMESTAMP '2026-12-06 10:02:05', 'e'),
 (6, TIMESTAMP '2026-12-06 10:00:55', 'f'),
 (7, TIMESTAMP '2026-12-06 10:02:40', 'g')
) t(arrival_seq, event_time, id);

WITH w AS (
  SELECT *, time_bucket(INTERVAL 1 MINUTE, event_time) AS window_start,
         MAX(event_time) OVER (ORDER BY arrival_seq ROWS UNBOUNDED PRECEDING) - INTERVAL 30 SECOND AS watermark_after
  FROM arrivals
), flagged AS (
  SELECT *, COALESCE(LAG(watermark_after) OVER (ORDER BY arrival_seq), TIMESTAMP '1970-01-01') AS watermark_before
  FROM w
)
SELECT arrival_seq, id, strftime(event_time, '%H:%M:%S') AS event_time, strftime(window_start, '%H:%M') AS window,
       strftime(watermark_before, '%H:%M:%S') AS watermark_on_arrival,
       CASE WHEN window_start + INTERVAL 1 MINUTE <= watermark_before THEN 'late: dropped' ELSE 'on time' END AS outcome
FROM flagged ORDER BY arrival_seq;
```

| arrival_seq | id | event_time | window | watermark_on_arrival | outcome |
| ---: | :--- | :--- | :--- | :--- | :--- |
| 1 | a | 10:00:10 | 10:00 | 00:00:00 | on time |
| 2 | b | 10:00:50 | 10:00 | 09:59:40 | on time |
| 3 | c | 10:01:20 | 10:01 | 10:00:20 | on time |
| 4 | d | 10:00:40 | 10:00 | 10:00:50 | on time |
| 5 | e | 10:02:05 | 10:02 | 10:00:50 | on time |
| 6 | f | 10:00:55 | 10:00 | 10:01:35 | late: dropped |
| 7 | g | 10:02:40 | 10:02 | 10:01:35 | on time |

Event `d` arrives after `c` and is out of order, but the watermark on arrival (10:00:50) has not yet reached the end of its window (10:01:00), so it is counted.
Event `e` pushes the watermark to 10:01:35, which closes the 10:00 window, so `f` is late.
The watermark delay is a trade-off: a longer bound drops fewer events but delays every result by that much and holds more state.
Late events should go to a side output or a correction path, not silently vanish; Flink's allowed lateness and Spark's `withWatermark` implement the same rule with engine-specific details covered in [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) and [Spark Structured Streaming](../09-Stream-Processing/09-Spark-Structured-Streaming.md).

### Question 13 (core): tumbling, sliding or session window?

- Tumbling windows are fixed and non-overlapping (per-minute counts); each event belongs to exactly one window.
- Sliding (hopping) windows have a size and a slide (a 10-minute window every minute); each event belongs to size divided by slide windows, which multiplies state and output by that factor.
- Session windows are per key and close after a gap of inactivity; their length is data-dependent, and a late event can merge two sessions.

Choose by the question: per-period metrics are tumbling, smoothed rates and alerts are sliding, user behaviour is session.

### Question 14 (advanced): how does a stream processor recover state after a crash without double counting?

Flink takes periodic checkpoints: barriers flow through the dataflow, each operator snapshots its state when the barrier passes, and the checkpoint records the source offsets consistent with that state.
On failure the job restores the last completed checkpoint and rewinds the sources to its offsets, so state and input position agree and each record affects state exactly once.
Effects on external systems are only exactly-once if the sink participates, either with a two-phase commit tied to checkpoint completion (the transactional Kafka sink) or by being idempotent.
The cost is checkpoint size and duration, which grow with state; large state uses an embedded key-value store such as RocksDB with incremental checkpoints.

### Question 15 (advanced): join a stream of orders with a changing customer table

Model the customer data as a table: a compacted changelog topic materialized as keyed state in the processor.
Each order looks up the customer state for its key at processing, which is a stream-table join; the result reflects the customer row as of the moment the order was processed, not as of the order's event time, unless the engine supports temporal (versioned) joins on event time.
If customer updates can arrive after the orders they apply to, either delay orders with a watermark-based temporal join or accept and document processing-time semantics.
Joining two streams instead (orders and payments) needs a time bound on both sides, because otherwise state grows forever; [Stream-Table Duality and Streaming Joins](../09-Stream-Processing/11-Stream-Table-Duality-and-Streaming-Joins.md) covers the join types.

### Question 16 (core): how do you deduplicate a stream that may deliver the same event twice?

Keep keyed state of event ids seen within a bounded time window, drop any event whose id is already there, and expire entries after the window.
The window must cover the maximum delay between duplicates (retries, replays), and the state size is the number of distinct ids per window: at 50,000 events/s and a one-hour window, $50{,}000 \times 3{,}600 = 180{,}000{,}000$ ids, about 2.9 GB at 16 bytes per id before overhead, which is why the window is kept as small as the duplicate pattern allows.
Duplicates outside the window still reach the sink, so make the sink idempotent too; [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) covers the batch side.

### Question 17 (advanced): a producer team wants to add a field and rename another. What do you tell them?

Use a schema registry with a compatibility mode, so incompatible schemas are rejected at produce time instead of breaking consumers.
Adding an optional field with a default is backward and forward compatible in Avro and Protobuf; renaming a field is a remove plus an add, which breaks consumers that read the old name.
So add the new field, dual-write both for a deprecation period, migrate consumers, then remove the old one, with the change tracked in a data contract.
[Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) and [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) own the rules.

### Question 18 (advanced): what is backpressure and how do systems handle it?

Backpressure is a downstream stage signalling that it cannot keep up, so upstream stages slow down instead of buffering without bound.
Flink propagates it through bounded network buffers, so a slow sink slows the source, and Kafka absorbs the difference as consumer lag.
The danger is that backpressure also delays checkpoint barriers, so checkpoints time out; unaligned checkpoints and buffer debloating are Flink's mitigations.
The fix is still capacity or efficiency at the bottleneck stage, found by looking at which operator is busy while its upstream is backpressured.

## Pitfalls

- Trusting `acks=all` on a topic whose `min.insync.replicas` is still the default 1.
- Leaving `enable.auto.commit=true` and assuming at-least-once.
- Adding partitions to a keyed topic and breaking per-key ordering and co-partitioned joins.
- Starting a new consumer group with the default `auto.offset.reset=latest` and silently skipping the backlog.
- Reading transactional topics with the default `read_uncommitted` isolation and seeing aborted records.
- Treating idempotent producers as end-to-end deduplication.
- Aggregating by processing time and expecting replays to reproduce the same numbers.
- Dropping late events without a side output or a metric.
- Sliding windows with a tiny slide, which multiplies state and output.
- Adding consumers to fix lag on a single hot partition.

## Interview questions

> [!question]- int-stream-ordering-scope | What ordering does Kafka guarantee?
> Order within a single partition only.
> Records with the same key go to the same partition, so per-key order holds as long as the partition count does not change.

> [!question]- int-stream-min-isr | Why is acks=all not enough for durability on its own?
> It waits only for the current ISR, which can shrink to the leader alone.
> Set `min.insync.replicas` to 2 with replication factor 3 so writes fail rather than land on one copy.

> [!question]- int-stream-kraft | What replaced ZooKeeper in Kafka 4?
> KRaft: controller nodes keep cluster metadata in a Raft-replicated metadata log.
> Kafka 4.0 is the first release that runs only in KRaft mode.

> [!question]- int-stream-kip848 | What does the KIP-848 consumer group protocol change?
> The broker-side coordinator computes assignments incrementally, so members joining or leaving do not stop the whole group.
> It is generally available since Kafka 4.0 and enabled on clients with `group.protocol=consumer`.

> [!question]- int-stream-commit-order | How does the order of processing and committing decide delivery semantics?
> Commit then process gives at-most-once, because a crash after the commit skips the record.
> Process then commit gives at-least-once, because a crash before the commit replays it.

> [!question]- int-stream-eos | What does Kafka exactly-once cover, and what does it not?
> A transactional consume-transform-produce loop commits output records and input offsets atomically, read with `read_committed`.
> It does not cover external sinks, which need idempotent writes or offsets stored with the data.

> [!question]- int-stream-idempotent-producer | Which duplicates does the idempotent producer remove?
> Duplicates from producer retries within one producer session and partition, detected by sequence numbers.
> Not duplicates the application sends twice or that a restarted non-transactional producer resends.

> [!question]- int-stream-partition-count | How do you choose a partition count?
> Divide peak throughput by measured per-partition throughput of the slowest stage, then add growth headroom.
> Choose a number divisible by likely consumer counts, because changing it later remaps keys.

> [!question]- int-stream-hot-partition | Lag on one partition only: what do you check?
> Whether that partition receives a hot key's traffic, or whether its consumer is stuck on a poison record or slow.
> More consumers do not help, since one partition is consumed by one group member.

> [!question]- int-stream-lag-drain | How long does a backlog of 36 million records take to drain at 50k/s consume and 30k/s produce?
> 1,800 seconds, or 30 minutes.
> The backlog drains at the net rate of 20,000 records per second.

> [!question]- int-stream-rebalance-storm | Why does a slow consumer cause repeated rebalances?
> Exceeding `max.poll.interval.ms` between polls removes it from the group, its partitions move and the work repeats elsewhere.
> Process smaller batches, use static membership, and use cooperative or KIP-848 rebalancing.

> [!question]- int-stream-compaction | What does log compaction guarantee?
> At least the latest record per key is retained, and tombstones delete keys after `delete.retention.ms`.
> It does not guarantee consumers never see older values, because compaction runs in the background.

> [!question]- int-stream-event-time | Why aggregate on event time rather than processing time?
> Event time gives the same answer on replay and attributes events to when they happened.
> Processing time is simpler but changes with delays and backfills.

> [!question]- int-stream-watermark | What does a watermark assert, and what is its trade-off?
> That no more events older than the watermark are expected, so windows ending before it can close.
> A longer delay drops fewer late events but delays all results and holds more state.

> [!question]- int-stream-late-policy | What should happen to events later than the watermark?
> Route them to a side output or correction path and count them.
> Silently dropping them hides data loss.

> [!question]- int-stream-checkpoint | How does Flink recover state without double counting?
> It restores the last completed checkpoint, which stores operator state together with consistent source offsets, and rewinds the sources.
> External effects are exactly-once only with a transactional or idempotent sink.

> [!question]- int-stream-dedup-state | What bounds the state of streaming deduplication?
> The dedup time window: ids are kept only as long as duplicates can arrive.
> State is the number of distinct ids per window, so size the window to the observed duplicate delay.

> [!question]- int-stream-rename-field | How do you rename a field in a topic with live consumers?
> Add the new field, dual-write both, migrate consumers, then remove the old field.
> A direct rename is a remove plus add and breaks readers of the old name.

## Further reading

- Apache Kafka documentation: [Design](https://kafka.apache.org/documentation/#design) and [Consumer rebalance protocol](https://kafka.apache.org/documentation/#consumer_rebalance_protocol).
- [Apache Kafka 4.0.0 release announcement](https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/) - ZooKeeper removal and KIP-848 general availability.
- KIP-98 "Exactly Once Delivery and Transactional Messaging" and KIP-848 "The Next Generation of the Consumer Rebalance Protocol" on the Kafka wiki.
- Tyler Akidau et al., "The Dataflow Model", VLDB 2015, and Akidau, Chernyak and Lax, *Streaming Systems* (O'Reilly, 2018), chapters 2 and 3 on watermarks and triggers.
- [Kafka Cheat Sheet](../19-Resources/06-Kafka-Cheat-Sheet.md) - commands and configuration for quick recall.

## Related in the library

- [The-Distinguished-Engineer: Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - Kafka as a system-design building block with Staff+ interview questions.
- [The-Distinguished-Engineer: Microservices and Messaging](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/08-Microservices-and-Messaging.md) - Kafka versus RabbitMQ versus SQS questions from the backend side.
