---
type: concept
track: [streaming, platform, pipelines]
tier: advanced
status: solid
prereqs: [stateful-stream-processing]
est_hours: 2.5
aliases: [EOS, Exactly-once semantics, Effectively once, Two-phase commit sink, Kafka transactions]
sources: [Apache Flink 2.3 documentation - Kafka connector (KafkaSink fault tolerance) https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/, Apache Flink source - sink2 SupportsCommitter CommittingSinkWriter and Committer (master), Apache Flink 2.0.0 release announcement https://flink.apache.org/2025/03/24/apache-flink-2.0.0-a-new-era-of-real-time-data-processing/, Apache Kafka 4.4 documentation - producer consumer broker and Connect configs https://kafka.apache.org/44/configuration/producer-configs/, Apache Kafka 4.0.0 release announcement (KIP-890) https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/, Apache Spark 4.3.0 documentation - Structured Streaming output sinks and foreachBatch https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html, Carbone et al. - Lightweight Asynchronous Snapshots for Distributed Dataflows (2015), Simulation executed with uv]
---

# Exactly Once Processing

"Exactly-once" in stream processing never means that each record is processed once; machines fail mid-record and work is redone.
It means the observable result is the same as if each record had been processed once.
The Kafka mechanics (idempotent producer sequence numbers, transaction coordinator, offset commit inside a transaction) are covered in TDE's [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) and [Idempotency and Delivery](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Idempotency-and-Delivery.md) notes, and MillWheel's per-record protocol in the [MillWheel and Dataflow chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md).
This note covers the end-to-end recipe a data engineer has to assemble: replayable sources, consistent state snapshots, and transactional or idempotent sinks, with the Flink two-phase-commit sink as the central example and a catalogue of where the guarantee quietly breaks.

## TL;DR

- End-to-end exactly-once needs three parts: a replayable source, deterministic processing with state snapshotted consistently with source positions, and a sink that is either transactional (commit tied to the snapshot) or idempotent (replays overwrite).
- Kafka transactions make a consume-transform-produce loop atomic: output records and consumed offsets commit together, and `read_committed` consumers never see aborted output.
- Flink sinks implement two-phase commit: writers pre-commit staged data when a checkpoint barrier passes, and a committer commits it only after the checkpoint completes; commits must be idempotent because they are retried after failure.
- Transactional sinks trade latency for correctness: output becomes visible only at checkpoint completion, and transaction timeouts must exceed checkpoint plus recovery time or data is lost.
- The guarantee breaks on side effects outside the protocol (HTTP calls, emails), non-deterministic logic, `read_uncommitted` readers, at-least-once connectors in the chain, and expired transactions.

## Learning objectives

- Explain end-to-end exactly-once with replayable sources and transactional or idempotent sinks.
- Describe Kafka transactions and the read-process-write loop, including the configurations that make them safe.
- Explain two-phase-commit sinks in Flink and how they interact with checkpoints.
- Identify where exactly-once guarantees break, and choose between transactional and idempotent sinks.

## Core concepts

### Three places a duplicate can come from

| Stage | Failure | Without protection | Protection |
| :--- | :--- | :--- | :--- |
| Producer to broker | ack lost after the broker wrote the batch | the retry writes the batch twice | idempotent producer: broker deduplicates by producer id and sequence (default since Kafka 3.0, `enable.idempotence=true` and `acks=all` in Kafka 4.4) |
| Processor state | crash after updating state, before snapshotting offsets | records after the snapshot are applied twice | restore state and offsets from the same consistent snapshot ([Stateful Stream Processing](03-Stateful-Stream-Processing.md)) |
| Processor to sink | crash after writing output, before the snapshot | replayed records write output again | transactional sink committed with the snapshot, or idempotent sink keyed by a deterministic id |

The first two are solved by the platform once configured.
The third is where pipelines lose the guarantee, because every sink is different.
Delivery semantics in general (at-most-once, at-least-once, effectively once) are defined in [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md).

### The end-to-end recipe

```mermaid
flowchart LR
    S[(Replayable source: Kafka offsets)] --> P[Deterministic operators with keyed state]
    P --> K{Sink type}
    K -->|transactional| T[Stage writes in a transaction, commit when checkpoint n completes]
    K -->|idempotent| I[Upsert or overwrite by deterministic key]
    CP[(Checkpoint n: offsets + state + pending transaction ids)] -.- S
    CP -.- P
    CP -.- T
```

1. **Replayable source.**
   The source must be able to rewind to a position stored in the checkpoint: Kafka offsets, Kinesis sequence numbers, file lists.
   A source that cannot rewind (a socket, an HTTP webhook without a durable buffer) caps the pipeline at at-most-once or at-least-once.
2. **Consistent snapshot.**
   Source positions and operator state are captured as one consistent cut; Flink uses checkpoint barriers (the asynchronous barrier snapshotting algorithm, see [Apache Flink Deep Dive](08-Apache-Flink-Deep-Dive.md)), Spark records offsets in a write-ahead log per micro-batch, and Kafka Streams commits offsets and changelog writes in one Kafka transaction.
3. **Deterministic processing.**
   Replaying the same input from the same state must produce the same output, otherwise the replayed output differs from what was already written.
4. **Transactional or idempotent sink.**
   Either output becomes visible atomically with the snapshot, or writing it twice has the same effect as writing it once.

### Kafka transactions in the read-process-write loop

A Kafka transaction lets one producer write to many partitions and include consumer offsets in the same atomic commit.
For a consume-transform-produce application that is enough for exactly-once inside Kafka: either the output records and the advanced offsets are both committed, or neither is.

```java
// Illustrative Kafka 4.x client loop; not executed here.
producer.initTransactions();                       // fences older producers with the same transactional.id
while (running) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
    if (records.isEmpty()) continue;
    producer.beginTransaction();
    try {
        for (ConsumerRecord<String, String> r : records) {
            producer.send(new ProducerRecord<>("payments-enriched", r.key(), enrich(r.value())));
        }
        producer.sendOffsetsToTransaction(nextOffsets(records), consumer.groupMetadata());
        producer.commitTransaction();
    } catch (ProducerFencedException e) {
        producer.close();                          // a newer instance owns this transactional.id
        throw e;
    } catch (KafkaException e) {
        producer.abortTransaction();
        rewindToCommittedOffsets(consumer);        // reprocess the aborted batch
    }
}
```

The configuration that matters in practice:

| Setting | Side | Kafka 4.4 default | Why it matters |
| :--- | :--- | :--- | :--- |
| `transactional.id` | producer | none | stable per logical producer instance; reusing it after restart fences the zombie |
| `transaction.timeout.ms` | producer | 60000 (1 minute) | the coordinator aborts a transaction open longer than this |
| `transaction.max.timeout.ms` | broker | 900000 (15 minutes) | upper bound for the producer's timeout; larger requests fail at `initTransactions` |
| `transactional.id.expiration.ms` | broker | 604800000 (7 days) | idle transactional ids expire, losing fencing state |
| `isolation.level` | consumer | `read_uncommitted` | must be set to `read_committed` downstream, or consumers see aborted records |

Two effects surprise people in production.
A `read_committed` consumer can only read up to the last stable offset (the first offset of the oldest open transaction), so one slow or stuck transaction stalls every downstream reader of that partition and shows up as consumer lag.
And transactions only cover Kafka: the database write, the S3 file and the webhook inside the loop are not rolled back by `abortTransaction`.
Kafka 4.0 completed KIP-890's second phase, server-side defenses that reduce the chance of "zombie" transactions left open by failed producers.
Kafka 4.4's producer also exposes `transaction.two.phase.commit.enable` (KIP-939), which lets an external transaction manager drive Kafka as a participant in a wider two-phase commit; treat it as an advanced integration point rather than a default.

Kafka Streams wraps this loop for you with `processing.guarantee=exactly_once_v2`, covered in [Kafka Streams and ksqlDB](10-Kafka-Streams-and-ksqlDB.md).
Kafka Connect source connectors can use the same mechanism with the worker setting `exactly.once.source.support` (`disabled` by default; set to `preparing` and then `enabled` on an existing cluster).

### Two-phase-commit sinks in Flink

Flink generalises the Kafka pattern to any external system that can stage data and commit it later.
Since Flink 2.0, the only sink API is Sink V2 (the old `SinkFunction`, including `TwoPhaseCommitSinkFunction`, was removed); a two-phase sink implements `SupportsCommitter`, its writer implements `CommittingSinkWriter.prepareCommit()`, and a `Committer` performs the second phase.

```mermaid
sequenceDiagram
    participant JM as JobManager (checkpoint coordinator)
    participant W as Sink writer
    participant C as Committer
    participant X as External system
    JM->>W: barrier for checkpoint n arrives
    W->>X: flush buffered records into open transaction or staged files
    W->>C: prepareCommit returns committables (txn id, file list)
    Note over W,C: committables are stored in checkpoint n state
    JM-->>JM: all tasks acknowledged: checkpoint n complete
    JM->>C: notify checkpoint n complete
    C->>X: commit staged data (phase 2)
    Note over C,X: after a crash Flink restores n and re-commits, so commit must be idempotent
```

- **Phase 1 (pre-commit)** happens inside the checkpoint: the writer flushes and returns committables, which are written into the checkpoint.
- **Phase 2 (commit)** happens after the checkpoint is globally complete; if the job fails between the two, it restores checkpoint n and the committer retries the same committables.
  Flink's `Committer` contract states that a commit must be idempotent, and the committer signals `signalAlreadyCommitted()` for committables already applied.
- **Aborts** happen on recovery for anything staged after the restored checkpoint: open Kafka transactions under the job's prefix are aborted, and in-progress files are discarded.

The two production instances are the `FileSink` (pending part files renamed to their final names on commit) and the `KafkaSink`:

```java
// Illustrative Flink 2.x with the Flink Kafka connector; not executed here.
KafkaSink<Payment> sink = KafkaSink.<Payment>builder()
    .setBootstrapServers(brokers)
    .setRecordSerializer(KafkaRecordSerializationSchema.builder()
        .setTopic("payments-enriched")
        .setValueSerializationSchema(new PaymentSchema())
        .build())
    .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)   // default is NONE
    .setTransactionalIdPrefix("payments-enricher-v1")      // unique per application on the cluster
    .setProperty("transaction.timeout.ms", "900000")        // > max checkpoint duration + max restart time
    .build();
```

The Flink documentation makes three requirements explicit: `EXACTLY_ONCE` needs checkpointing and a `transactionalIdPrefix`, the prefix must be unique across applications on the same cluster, and `transaction.timeout.ms` should exceed the maximum checkpoint duration plus the maximum restart duration "or data loss may happen when Kafka expires an uncommitted transaction".
The timeout has a trap on each side.
Unless you override it, `KafkaSinkBuilder` sets `transaction.timeout.ms` to 1 hour, above the broker's default 15-minute `transaction.max.timeout.ms`, so an untuned exactly-once sink fails when it initialises transactions until one of the two settings is changed.
Set it too low instead, for example to the plain producer default of 1 minute, and a job that takes 10 minutes to restart after a failure finds its pre-committed transaction already aborted by the broker, and the records in it are gone, because the source offsets in the checkpoint have already moved past them.

Latency is the other cost.
Output becomes visible to `read_committed` readers only when the checkpoint completes, so a 1-minute checkpoint interval means up to a minute of end-to-end delay plus checkpoint duration.
Pick the interval as a latency budget, not as a recovery-time knob alone.

### Idempotent sinks

The alternative is to make writes safe to repeat:

- **Upsert by a deterministic key** into a database, key-value store or a lakehouse table with `MERGE` ([DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md)); replaying overwrites the same rows.
- **Deterministic file names** derived from the batch or checkpoint id, so a rewrite replaces rather than adds a file.
- **Batch-id deduplication**: Spark's `foreachBatch` is at-least-once by default, and the Spark documentation suggests using the `batchId` passed to the function to deduplicate and get exactly-once; record the last committed batch id in the target system in the same transaction as the data.

Idempotent sinks make results visible immediately (no checkpoint delay) and need no coordination with the processor.
Their limits: they need a key that is the same on replay, intermediate states can be visible (a reader may see a value that a later replay overwrites with the same value but after a different interleaving), and append-only facts such as counters or ledgers are not naturally idempotent.

### Engine comparison

| Engine | Source positions | State consistency | Exactly-once sinks |
| :--- | :--- | :--- | :--- |
| Flink | in checkpoint state, committed to Kafka only for monitoring | aligned or unaligned barrier checkpoints | two-phase Sink V2: `KafkaSink`, `FileSink`, table-format sinks |
| Spark Structured Streaming | offset log in the checkpoint location, written before each micro-batch | versioned state store per micro-batch | file sink (exactly-once via its metadata log); Kafka sink is at-least-once; `foreachBatch` with batch-id dedup; Delta and Iceberg commits |
| Kafka Streams | consumer offsets in the transaction | changelog topics written in the same transaction | Kafka topics only, with `exactly_once_v2` |

### Where exactly-once breaks

```mermaid
flowchart TB
    A[Exactly-once claimed] --> B{Side effects outside the sink protocol?}
    B -->|HTTP call, email, DB write in a map function| X1[At-least-once effects]
    A --> C{Processing deterministic?}
    C -->|wall clock, random ids, external lookups that change| X2[Replays produce different output]
    A --> D{Every reader read_committed?}
    D -->|no| X3[Readers see aborted records]
    A --> E{Transaction timeout > checkpoint + restart?}
    E -->|no| X4[Broker aborts pre-committed data: loss]
    A --> F{Every hop transactional or idempotent?}
    F -->|an at-least-once connector in the chain| X5[Duplicates downstream]
```

The guarantee is a property of the whole chain, from producer to final reader, and it is only as strong as its weakest hop.

## Worked examples

### Example 1: replay after a crash under three sink strategies

A job reads 10 payments (amounts 10 to 100, total 550), checkpoints after records 3 and 7, and crashes once, either after writing record 5 or after record 9, before the next checkpoint.
On recovery it restores the last checkpoint and replays from there.
The simulation tracks what a normal (or `read_committed`) reader and a `read_uncommitted` reader see.

```python
events = [(f"p{i}", 10 * (i + 1)) for i in range(10)]

def run(crash_after, checkpoints, sink):
    committed_offset, i, crashed = -1, 0, False
    while i < len(events):
        sink.write(i, *events[i])
        if i in checkpoints:
            committed_offset = i
            sink.on_checkpoint()          # transactional sink commits here
        if not crashed and i == crash_after:
            crashed = True
            sink.on_crash()               # transactional sink aborts open writes
            i = committed_offset + 1      # rewind source to the checkpointed offset
            continue
        i += 1
    sink.on_checkpoint()
```

| sink | crash after record | rows seen by read_committed / normal reader | distinct keys | sum of amounts (expected 550) | rows seen by read_uncommitted reader |
| :--- | ---: | ---: | ---: | ---: | ---: |
| append (at-least-once) | 5 | 12 | 10 | 660 | 12 |
| idempotent upsert by key | 5 | 10 | 10 | 550 | 10 |
| transactional, commit on checkpoint | 5 | 10 | 10 | 550 | 12 |
| append (at-least-once) | 9 | 12 | 10 | 740 | 12 |
| idempotent upsert by key | 9 | 10 | 10 | 550 | 10 |
| transactional, commit on checkpoint | 9 | 10 | 10 | 550 | 12 |

- The append sink double-counts exactly the records between the last checkpoint and the crash (records 4 and 5, or 8 and 9), and the error depends on when the crash happened.
- The upsert sink is correct because the payment id is a deterministic key; it would not be if the key were a UUID generated during processing.
- The transactional sink is correct for committed readers, but a `read_uncommitted` reader still sees the 2 aborted rows, which is why the consumer default must be changed downstream.

### Example 2: sizing the transaction timeout for a Flink Kafka sink

A job checkpoints every 60 seconds; the 99th-percentile checkpoint duration is 40 seconds; a full restart (new TaskManager pods, state download, source reconnect) has taken up to 7 minutes in game days.

- A transaction opened right after checkpoint n-1 stays open through the 60-second interval and the 40-second checkpoint n, then waits for the commit; if the job fails just before the commit, it must survive the 7-minute restart.
- Required timeout: $60 + 40 + 420 = 520$ seconds at minimum; with headroom, 900 seconds (15 minutes).
- 900,000 ms equals the broker's default `transaction.max.timeout.ms`, so the setting is accepted without broker changes; anything above it would fail when the producer initialises transactions.
- The cost: a stuck transaction can hold back the last stable offset for up to 15 minutes, so alert on `read_committed` consumer lag on the output topic.

### Example 3: choosing transactional or idempotent for three sinks

| Sink | Choice | Reason |
| :--- | :--- | :--- |
| Kafka topic consumed by other services | transactional (`KafkaSink` `EXACTLY_ONCE`), consumers `read_committed` | append-only log, no natural key to overwrite; latency of one checkpoint is acceptable |
| PostgreSQL table of account balances | idempotent upsert of the full balance per account per window, not increments | increments replay as double-counts; absolute values overwrite safely |
| Iceberg table for analytics | transactional commit per checkpoint via the table-format sink | snapshot commit is atomic, and readers see only committed snapshots |
| Webhook to a partner API | at-least-once with an idempotency key in the request | the partner, not your pipeline, must deduplicate; exactly-once is impossible otherwise |

## Pitfalls

- Leaving `transaction.timeout.ms` at the Flink `KafkaSink` default of 1 hour against a broker whose `transaction.max.timeout.ms` is still the 15-minute default, so the exactly-once sink fails at startup.
- Setting `transaction.timeout.ms` below checkpoint plus restart time with a Flink exactly-once Kafka sink, and losing data after a slow restart.
- Forgetting `isolation.level=read_committed` downstream, so aborted records leak into consumers and dashboards.
- Reusing the same `transactionalIdPrefix` for two jobs on one cluster, so they fence each other.
- Calling external services inside a map function and assuming the job's exactly-once covers them.
- Generating ids with `UUID.randomUUID()` or timestamps with the wall clock in the processing path, which makes replays produce different keys and defeats idempotent sinks.
- Writing increments (`balance = balance + x`) to an upsert sink; only absolute values are idempotent.
- Setting a short checkpoint interval for recovery speed with a transactional sink and then wondering why consumers see output in bursts; the interval is also the visibility interval.
- Claiming end-to-end exactly-once while an at-least-once Kafka Connect sink or a Spark Kafka sink sits later in the chain.

## Interview questions

> [!question]- stream-eos-definition | What does "exactly-once" actually guarantee in a stream processor?
> That the observable result is as if each record were processed once.
> Records are often processed more than once after failures; replays are made invisible by consistent snapshots plus transactional or idempotent sinks.

> [!question]- stream-eos-three-parts | What three properties does end-to-end exactly-once require?
> A replayable source, deterministic processing with state snapshotted consistently with source positions, and a transactional or idempotent sink.
> Missing any one of them reduces the pipeline to at-least-once or at-most-once.

> [!question]- stream-eos-read-committed | Your Flink job writes with an exactly-once KafkaSink, yet a downstream service sees duplicates after a failover. What do you check first?
> The consumer's `isolation.level`, whose default is `read_uncommitted`.
> Such a consumer reads records from transactions that were later aborted, which look like duplicates after the replay.

> [!question]- stream-eos-2pc-phases | Describe the two phases of a Flink two-phase-commit sink.
> Pre-commit: when the checkpoint barrier reaches the writer it flushes staged data and returns committables, which are stored in the checkpoint.
> Commit: after the checkpoint completes globally, the committer commits them; after a failure it retries from the restored checkpoint, so commits must be idempotent.

> [!question]- stream-eos-timeout | Why can an exactly-once Kafka sink lose data, and how do you prevent it?
> If a pre-committed transaction stays open longer than `transaction.timeout.ms` (for example during a long restart), the broker aborts it, while the checkpoint has already advanced past those input records.
> Set the timeout above maximum checkpoint duration plus maximum restart time, within the broker's `transaction.max.timeout.ms`.

> [!question]- stream-eos-lso-lag | Why can one stuck transaction cause lag for every read_committed consumer of a partition?
> `read_committed` consumers can only read up to the last stable offset, which is the start of the oldest open transaction.
> Until that transaction commits or aborts, nothing after it on the partition is delivered.

> [!question]- stream-eos-idempotent-vs-txn | When would you choose an idempotent sink over a transactional one?
> When the target supports upserts by a deterministic key and you need low latency, because results are visible immediately rather than at checkpoint completion.
> Choose a transactional sink for append-only targets such as Kafka topics, where writes cannot be made idempotent, and for files when you cannot derive deterministic file names from the checkpoint or batch id.

> [!question]- stream-eos-side-effects | A Flink job with exactly-once checkpointing sends an email in a map function. How many emails does a customer get after a failure?
> Possibly more than one.
> The map function is re-executed for every replayed record, and email is outside the checkpoint and sink protocol, so the effect is at-least-once unless the email service deduplicates by an idempotency key.

> [!question]- stream-eos-increments | Why is writing increments to an upsert sink not exactly-once?
> A replay re-applies the increment, so `balance + x` becomes `balance + 2x`.
> Write absolute values computed from state, which overwrite to the same result on replay.

## Further reading

- Apache Flink documentation, [Kafka connector: KafkaSink fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/).
- Paris Carbone et al., "Lightweight Asynchronous Snapshots for Distributed Dataflows", arXiv 1506.08603, 2015.
- Apache Kafka, KIP-98 "Exactly Once Delivery and Transactional Messaging" and KIP-447 "Producer scalability for exactly once semantics".
- Apache Kafka, KIP-890 "Transactions Server-Side Defense" and KIP-939 "Support Participation in 2PC".
- Apache Spark documentation, [Structured Streaming output sinks and foreachBatch](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html).
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 11, "Fault Tolerance" in stream processing.

## Related in the library

- [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - idempotent producer sequence numbers, the transaction coordinator and transactional offset commits.
- [Idempotency and Delivery](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Idempotency-and-Delivery.md) - at-most-once, at-least-once and effectively-once in a log, with a worked record.
- [MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) - MillWheel's per-record exactly-once protocol, fencing of zombie writers and Pub/Sub exactly-once limits.
- [Capstone: Resilient Serverless Event Pipeline](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_15_Capstones_Production_Systems/Chapter_01_Capstone_Resilient_Serverless_Event_Pipeline.md) - idempotent sinks in a serverless event pipeline.
