---
type: concept
track: [streaming, platform, pipelines]
tier: advanced
status: solid
prereqs: [stateful-stream-processing, exactly-once-processing]
est_hours: 3.5
aliases: [Flink, Apache Flink, Flink SQL, Checkpoint barriers, Unaligned checkpoints, Backpressure]
sources: [Apache Flink 2.3 documentation - Flink Architecture https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/flink-architecture/, Apache Flink 2.3 documentation - Stateful Stream Processing (barriers and unaligned checkpointing) https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/, Apache Flink 2.3 documentation - Monitoring Back Pressure https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/monitoring/back_pressure/, Apache Flink 2.3 documentation - Checkpointing under backpressure https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpointing_under_backpressure/, Apache Flink 2.3 documentation - Configuration https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/config/, Apache Flink 2.0.0 release announcement https://flink.apache.org/2025/03/24/apache-flink-2.0.0-a-new-era-of-real-time-data-processing/, Apache Flink 2.1.0 2.2.0 and 2.3.0 release announcements https://flink.apache.org/2026/06/25/apache-flink-2.3.0-release-announcement/, Apache Flink downloads page (2.3.1 on 2026-12-05) https://flink.apache.org/downloads/, Carbone et al. - Lightweight Asynchronous Snapshots for Distributed Dataflows (2015), Carbone et al. - Apache Flink: Stream and Batch Processing in a Single Engine (IEEE Data Engineering Bulletin 2015), Simulation executed with uv]
---

# Apache Flink Deep Dive

Apache Flink is the reference engine for stateful, event-time stream processing: record-at-a-time execution, large keyed state, consistent snapshots and exactly-once sinks.
The generic ideas (windows and watermarks, keyed state and savepoints, two-phase-commit sinks) live in [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md), [Stateful Stream Processing](03-Stateful-Stream-Processing.md) and [Exactly Once Processing](04-Exactly-Once-Processing.md).
This note covers what is specific to Flink: its runtime architecture, the DataStream and SQL APIs, the checkpoint barrier algorithm and its unaligned variant, backpressure and how to tune a job, and what changed in the Flink 2.x line (2.3.1 is current as of December 2026).
TDE's [MillWheel and Dataflow chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) contrasts Flink's global snapshots with MillWheel's per-record commits; that comparison is not repeated here.

## TL;DR

- A JobManager (ResourceManager, Dispatcher and one JobMaster per job) schedules work and coordinates checkpoints; TaskManagers are JVMs whose task slots run subtasks, and chained operators run in one thread.
- Flink offers the DataStream API for full control over state, timers and windows, and Flink SQL and the Table API for declarative pipelines compiled to the same runtime; most new pipelines should start in SQL.
- Checkpoints use barriers injected at the sources: an operator snapshots its state when barriers from all inputs have arrived (aligned) or as soon as the first arrives, persisting in-flight buffers (unaligned).
- Backpressure is propagated through bounded network buffers; diagnose it with `backPressuredTimeMsPerSecond`, `busyTimeMsPerSecond` and `idleTimeMsPerSecond` and fix the busiest operator downstream of the backpressured ones.
- Flink 2.0 removed the DataSet API, the Scala APIs, `SourceFunction` and `SinkFunction`, and added disaggregated state (ForSt) with asynchronous state access; state compatibility between 1.x and 2.x is not guaranteed.

## Learning objectives

- Explain JobManager, TaskManager, slots, slot sharing and operator chaining.
- Use the DataStream API and Flink SQL, and choose between them.
- Explain checkpoint barriers, the asynchronous barrier snapshot algorithm and unaligned checkpoints.
- Tune backpressure, parallelism, network buffers, checkpoints and state backends.

## Core concepts

### Runtime architecture

```mermaid
flowchart TB
    subgraph JM[JobManager]
        D[Dispatcher: REST API and Web UI, starts JobMasters]
        RM[ResourceManager: slots, requests TaskManagers from Kubernetes or YARN]
        JMa[JobMaster per job: scheduling, failover, checkpoint coordinator]
    end
    subgraph TM1[TaskManager 1 JVM]
        S1[Slot 1: source -> map chain, window subtask, sink]
        S2[Slot 2: source -> map chain, window subtask, sink]
    end
    subgraph TM2[TaskManager 2 JVM]
        S3[Slot 1]
        S4[Slot 2]
    end
    D --> JMa
    JMa <--> RM
    RM <--> TM1
    RM <--> TM2
    TM1 <-->|network shuffle via buffers| TM2
    JMa -.->|trigger checkpoint, collect acks| TM1
    CS[(Checkpoint storage: S3, HDFS)] <-.-> TM1
    CS <-.-> TM2
```

- **JobManager.**
  The Dispatcher accepts submissions, the ResourceManager manages task slots and asks Kubernetes or YARN for TaskManagers, and each job gets a JobMaster that schedules its tasks, reacts to failures and runs the checkpoint coordinator.
  High availability runs standby JobManagers with leader election.
- **TaskManagers and slots.**
  A TaskManager is a JVM with a fixed number of slots (`taskmanager.numberOfTaskSlots`, default 1); a slot reserves a share of managed memory, but the documentation notes there is no CPU isolation between slots.
- **Operator chaining.**
  Flink fuses consecutive operators with the same parallelism and a forward connection into one task executed by one thread, removing serialization and hand-over between them; a `keyBy`, a rebalance or a parallelism change breaks the chain.
- **Slot sharing.**
  By default one slot can hold a whole pipeline (one subtask of every operator of the job), so a job needs as many slots as its highest parallelism, and light operators do not reserve resources of their own.
- **Deployment modes.**
  Application mode runs the job's `main()` on the cluster, one cluster per application, and is the production default on Kubernetes (usually through the Flink Kubernetes Operator); session clusters share long-running resources across jobs; the per-job mode was removed in Flink 2.0.

### The APIs

| API | Level | You control | Good for |
| :--- | :--- | :--- | :--- |
| Flink SQL and Table API | declarative | the query; the planner picks operators, state layout and optimizations | ETL, joins, windowed aggregates, CDC pipelines, materialized tables |
| DataStream API | imperative | keyed state, timers, windows, side outputs, custom operators | event-driven logic, complex state machines, custom sources and sinks |
| `ProcessFunction` / process table functions | lowest level inside each API | per-record logic with state and event-time or processing-time timers | sessionization rules, alerts, deduplication with custom expiry |

Flink SQL treats a stream as a dynamic table that changes over time: an insert-only stream for append sources, and a changelog of inserts, updates and deletes for anything with a `GROUP BY` or regular join.
That is why a SQL sink must declare a primary key when the query produces updates, and why choosing an upsert-capable sink matters ([Stream-Table Duality and Streaming Joins](11-Stream-Table-Duality-and-Streaming-Joins.md)).

```sql
-- Flink SQL, illustrative for Flink 2.x with the Kafka connector; not executed here.
CREATE TABLE clicks (
  user_id  STRING,
  page     STRING,
  ts       TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '30' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'clicks',
  'properties.bootstrap.servers' = 'kafka:9092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'avro-confluent',
  'avro-confluent.url' = 'https://schema-registry:8081'
);

SELECT window_start, window_end, page, COUNT(*) AS views
FROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, page;
```

The equivalent DataStream program needs a `WatermarkStrategy`, a `keyBy`, a window assigner and an aggregate function, as in [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md); in exchange it can add allowed lateness, side outputs and arbitrary per-key logic.
A practical rule: write the pipeline in SQL, drop to DataStream or a process table function only for the parts SQL cannot express, and keep the two connected through the Table and DataStream conversion APIs.

### Checkpoint barriers: the asynchronous barrier snapshot algorithm

Flink's checkpoints are a variant of the Chandy-Lamport distributed snapshot, described in the 2015 paper "Lightweight Asynchronous Snapshots for Distributed Dataflows".

```mermaid
sequenceDiagram
    participant CC as Checkpoint coordinator
    participant Src as Source subtasks
    participant Op as Two-input operator
    participant Snk as Sink
    CC->>Src: trigger checkpoint n
    Src->>Src: record offsets S_n into state
    Src->>Op: barrier n on every output channel
    Note over Op: aligned: barrier n arrives on input 1 first, block input 1
    Op->>Op: keep processing input 2 until barrier n arrives there
    Op->>Op: snapshot state (synchronous part short, upload asynchronous)
    Op->>Snk: forward barrier n
    Snk->>CC: acknowledge n (with pre-committed transaction handles)
    CC->>CC: all acks: checkpoint n complete, notify committers
```

1. The coordinator triggers checkpoint n at the sources, which record their positions (Kafka offsets) and emit barrier n into every output channel.
2. Barriers flow in line with records and never overtake them, so barrier n splits each stream into "before n" and "after n".
3. An operator with several inputs **aligns**: after barrier n arrives on one input it stops consuming that input until barrier n arrives on all inputs, so its state reflects exactly the records before n.
4. It then snapshots its state (a short synchronous step, with the upload to checkpoint storage done asynchronously) and forwards barrier n downstream.
5. When every sink has acknowledged, the checkpoint is complete, and two-phase-commit sinks are told to commit.

Recovery restores every operator from the latest completed checkpoint and resets sources to the recorded positions.
Several checkpoints can be in flight at once, and the source positions plus operator states form a consistent cut of the whole dataflow without pausing the job.

### Unaligned checkpoints

Alignment has a cost under backpressure: barriers queue behind buffered records, so a slow path can delay barrier arrival for minutes or hours, and checkpoints time out (the default `execution.checkpointing.timeout` is 10 minutes).
Unaligned checkpoints let barriers overtake in-flight data: an operator reacts to the first barrier in its input buffers, forwards it immediately and records the overtaken in-flight records as part of its state.
That is closer to the original Chandy-Lamport algorithm, which records channel state.

| | Aligned | Unaligned |
| :--- | :--- | :--- |
| Checkpoint duration under backpressure | grows with the backlog in the buffers | roughly independent of backpressure |
| Checkpoint size | operator state only | operator state plus in-flight buffers |
| Recovery | restore state | restore state and replay persisted in-flight data first |
| When it does not help | - | when I/O to the checkpoint storage is the bottleneck |
| Savepoints | aligned | always aligned |

`execution.checkpointing.unaligned.enabled` turns it on, and `execution.checkpointing.aligned-checkpoint-timeout` (default 0 ms, meaning start unaligned immediately) lets checkpoints start aligned and switch to unaligned only when alignment takes longer than the timeout, which is usually the best of both.
Flink 2.3 added the ability to take checkpoints while a job is still recovering in-flight data from an unaligned checkpoint, removing a window in which large channel state could block new checkpoints for hours.

### Backpressure and network buffers

Subtasks exchange data through fixed-size network buffers from a bounded pool (`taskmanager.memory.network.fraction`, default 0.1 of total Flink memory, minimum 64 MB).
When a downstream subtask is slow, its input buffers fill, the upstream subtask runs out of output buffers and blocks, and the slowdown propagates hop by hop to the sources, which simply read Kafka more slowly: that is credit-based backpressure, and it degrades latency rather than dropping data or exhausting memory.

Every subtask reports three metrics that add up to about 1000 ms per second:

| Metric | Meaning | Diagnosis |
| :--- | :--- | :--- |
| `backPressuredTimeMsPerSecond` | time blocked waiting for output buffers | this subtask is a victim; the cause is downstream |
| `busyTimeMsPerSecond` | time doing actual work | near 1000 on the first non-backpressured operator downstream means it is the bottleneck |
| `idleTimeMsPerSecond` | time waiting for input | the subtask has spare capacity |

The rule: walk downstream from the backpressured operators to the first operator that is busy but not backpressured; that is the bottleneck.
If only some subtasks of it are busy, the problem is key skew, not parallelism.

Buffer settings trade latency against throughput and checkpoint behavior:

- `execution.buffer-timeout.interval` (default 100 ms) flushes partially filled buffers; lower it for latency, raise it for throughput.
- Buffer debloating (`taskmanager.network.memory.buffer-debloat.enabled`, default false) sizes in-flight data to measured throughput, which shortens barrier travel under backpressure and shrinks unaligned checkpoint size.

### Tuning checklist

| Area | Setting or technique | Guidance |
| :--- | :--- | :--- |
| Parallelism | `parallelism.default`, per-operator `setParallelism` | source parallelism at most the number of Kafka partitions; size the heaviest operator from measured busy time |
| Max parallelism | `pipeline.max-parallelism` | set explicitly before the first production run; it fixes the key-group count ([Stateful Stream Processing](03-Stateful-Stream-Processing.md)) |
| State backend | `state.backend.type`: `hashmap` (default), `rocksdb`, `forst` | RocksDB with `execution.checkpointing.incremental: true` for large state; ForSt is experimental in 2.3 |
| Managed memory | `taskmanager.memory.managed.fraction` (default 0.4) | RocksDB uses managed memory per slot; with the heap backend, the docs recommend setting managed memory to zero |
| Checkpoint interval | `execution.checkpointing.interval` | a latency budget for transactional sinks and a replay budget for recovery; 30 s to a few minutes is common |
| Checkpoint pacing | `execution.checkpointing.min-pause`, `timeout` (10 min), `tolerable-failed-checkpoints` (0) | add a min-pause so slow checkpoints do not run back to back; tolerate a few failures for jobs with flaky storage |
| Under backpressure | aligned-checkpoint timeout, unaligned checkpoints, buffer debloating | fix the bottleneck first, then make checkpoints robust to it |
| Serialization | POJOs, Avro or Flink types instead of Kryo fallback | Kryo is slower and blocks state schema evolution |
| External calls | Async I/O (`AsyncDataStream`) instead of blocking calls in `map` | a blocking lookup caps a subtask at 1 / latency records per second |
| Skew | salting keys with a two-stage aggregation, or local pre-aggregation | `busyTimeMsPerSecond` near 1000 on one subtask while others idle |
| Elasticity | adaptive scheduler and the Kubernetes Operator autoscaler | rescales from checkpoints; Flink 2.3 added rescale history in the Web UI |

### Flink 2.x in one table

| Release | Date | Changes that matter to data engineers |
| :--- | :--- | :--- |
| 2.0.0 | 2025-03-24 | DataSet API, Scala DataStream and DataSet APIs, `SourceFunction`, `SinkFunction` and Sink V1 removed; disaggregated state with the ForSt backend and asynchronous state access; `config.yaml` replaces `flink-conf.yaml`; Java 17 default; per-job mode removed; no state compatibility guarantee from 1.x |
| 2.1.0 | 2025-07-31 | model DDL and `ML_PREDICT` for model inference in SQL; process table functions; `VARIANT` type for semi-structured data; delta join and multi-join operators to cut streaming join state; keyed-state SQL connector for reading savepoints |
| 2.2.0 | 2025-12-04 | vector search in SQL; `SinkUpsertMaterializer` V2; delta join improvements; balanced task scheduling; rate limiter for scan sources |
| 2.3.0 | 2026-06-25 | `FROM_CHANGELOG` and `TO_CHANGELOG` operators; explicit `ON CONFLICT` handling for upsert sinks; materialized table evolution and refresh control; experimental native S3 filesystem; checkpointing during recovery; watermark alignment buffer for fast backlog processing; application-level lifecycle management |

Upgrading a 1.x job to 2.x is a migration, not a version bump: sources and sinks must move to the new connector APIs, configuration files and some option names change, and state may not restore, so plan a replay or a State Processor API migration.

## Worked examples

### Example 1: aligned versus unaligned barriers under backpressure

A two-input operator: channel A is healthy (50 records ahead of the barrier, drained at 10 per tick), channel B is backpressured (400 records ahead of the barrier, drained at 2 per tick).
The simulation applies the aligned rule (block a channel after its barrier until all barriers arrive) and the unaligned rule (forward on the first barrier and persist overtaken in-flight records).

```python
queue = {"A": 50, "B": 400}   # records in front of barrier n
rate = {"A": 10, "B": 2}      # records drained per tick
# aligned: block channels that have delivered barrier n until every channel has
# unaligned: forward barrier n on the first arrival; persist the records it overtook
```

| mode | barrier forwarded at tick | alignment time (ticks) | in-flight records written to the checkpoint | channel A records processed while waiting |
| :--- | ---: | ---: | ---: | ---: |
| aligned | 200 | 195 | 0 | 0 |
| unaligned | 5 | 0 | 390 | 1950 |

Aligned, the barrier waits 195 ticks for the slow channel while the healthy channel is blocked, which both stalls the checkpoint and adds backpressure upstream of channel A.
Unaligned, the barrier leaves after 5 ticks and channel A keeps flowing (1,950 records), at the price of writing 390 in-flight records into the checkpoint and replaying them on recovery.
With an aligned-checkpoint timeout, the operator would start aligned and switch to unaligned once alignment exceeded the timeout, so healthy jobs keep small checkpoints and backpressured ones keep checkpointing.

### Example 2: diagnosing a slow job from the three time metrics

A job `Kafka source -> parse -> keyBy(user) -> session window -> JDBC sink` lags; the Web UI shows, per operator, the maximum over subtasks:

| Operator | backPressured (ms/s) | busy (ms/s) | idle (ms/s) |
| :--- | ---: | ---: | ---: |
| Source and parse (chained) | 930 | 60 | 10 |
| Session window | 880 | 110 | 10 |
| JDBC sink | 0 | 990 | 10 |

The source and window are victims; the sink is busy without being backpressured, so it is the bottleneck.
Raising the window parallelism would change nothing.
Fixes in order of preference: batch the JDBC writes (the sink is doing a round trip per record), raise sink parallelism if the database can absorb it, or write to Kafka and let a separate loader batch into the database.
If only 2 of 16 sink subtasks showed 990 ms/s, the cause would instead be key skew on the sink's partitioning.

### Example 3: a production checkpoint configuration

```yaml
# config.yaml for a Flink 2.x job with ~200 GB of keyed state; illustrative
state.backend.type: rocksdb
execution.checkpointing.incremental: true
execution.checkpointing.dir: s3://flink-checkpoints/orders-enricher
execution.checkpointing.savepoint-dir: s3://flink-savepoints/orders-enricher
execution.checkpointing.interval: 60 s
execution.checkpointing.min-pause: 30 s
execution.checkpointing.timeout: 15 min
execution.checkpointing.tolerable-failed-checkpoints: 3
execution.checkpointing.unaligned.enabled: true
execution.checkpointing.aligned-checkpoint-timeout: 30 s
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
pipeline.max-parallelism: 1024
taskmanager.network.memory.buffer-debloat.enabled: true
```

- Incremental RocksDB checkpoints upload only new SST files, so a 200 GB state does not mean 200 GB per minute.
- The min-pause guarantees 30 seconds of processing between checkpoints even when one takes long.
- Starting aligned and falling back to unaligned after 30 seconds keeps checkpoints small in normal operation and bounded under backpressure.
- Retaining externalized checkpoints on cancellation gives an emergency restore point if someone cancels instead of stopping with a savepoint.
- With an exactly-once Kafka sink, the 60-second interval is also the output visibility delay, and the producer's `transaction.timeout.ms` must cover the 15-minute timeout plus restart time ([Exactly Once Processing](04-Exactly-Once-Processing.md)).

## Pitfalls

- Setting source parallelism above the number of Kafka partitions, leaving idle source subtasks (and, without idleness detection, stalled watermarks).
- Diagnosing the backpressured operator as the bottleneck instead of the first busy operator downstream of it.
- Calling an external service synchronously in a `map` function; use Async I/O or a lookup join with caching.
- Enabling unaligned checkpoints when checkpoint storage bandwidth is the bottleneck, which makes checkpoints larger without making them faster.
- Leaving `execution.checkpointing.incremental` at its default of false with large RocksDB state.
- Letting types fall back to Kryo, which is slow and blocks state evolution.
- Treating a Flink 1.x to 2.x upgrade as a drop-in: removed APIs, new configuration file and no state compatibility guarantee.
- Running many jobs in one session cluster in production, so one job's failure or memory leak takes down the others.

## Interview questions

> [!question]- stream-flink-slots-chaining | What are task slots and operator chaining in Flink, and why do they matter?
> A slot is a fixed share of a TaskManager's managed memory that runs subtasks; operator chaining fuses consecutive operators with the same parallelism and a forward connection into one thread.
> Chaining removes serialization and hand-over between operators, and slot sharing lets one slot hold a whole pipeline, so a job needs as many slots as its highest parallelism.

> [!question]- stream-flink-barrier-alignment | Why does a multi-input operator align barriers in an aligned checkpoint?
> So that its snapshot reflects exactly the records before barrier n on every input.
> It blocks an input after its barrier arrives until barriers arrive on all inputs, then snapshots state and forwards the barrier.

> [!question]- stream-flink-unaligned | When do unaligned checkpoints help, and what do they cost?
> They help when backpressure delays barriers, because barriers overtake in-flight data instead of waiting behind it.
> They cost larger checkpoints and slower recovery, since in-flight buffers are persisted and replayed, and they do not help when checkpoint storage I/O is the bottleneck.

> [!question]- stream-flink-bottleneck | How do you find the bottleneck in a backpressured Flink job?
> Walk downstream from the backpressured operators to the first one with high `busyTimeMsPerSecond` that is not itself backpressured.
> If only some of its subtasks are busy, the cause is key skew rather than insufficient parallelism.

> [!question]- stream-flink-sql-vs-datastream | When would you write a Flink pipeline in the DataStream API instead of SQL?
> When it needs custom per-key state machines, timers, side outputs or allowed lateness that SQL cannot express.
> Otherwise SQL is preferable, because the planner optimizes state layout and joins and the code is easier to review.

> [!question]- stream-flink-checkpoint-interval | What does the checkpoint interval trade off in a job with an exactly-once Kafka sink?
> Output visibility latency and checkpoint overhead against replay time after a failure.
> Transactions commit only when a checkpoint completes, so the interval sets the minimum end-to-end delay seen by `read_committed` consumers.

> [!question]- stream-flink-2x-migration | What makes a Flink 1.x to 2.x upgrade a migration rather than a version bump?
> Flink 2.0 removed the DataSet and Scala APIs, `SourceFunction` and `SinkFunction`, replaced `flink-conf.yaml` with `config.yaml`, and does not guarantee state compatibility with 1.x.
> Connectors and code must be ported, and state may need a replay or a State Processor API migration.

> [!question]- stream-flink-async-io | Why is a synchronous database lookup inside a map function a throughput trap?
> Each subtask waits for one round trip per record, capping it at one divided by the lookup latency in records per second.
> Async I/O keeps many requests in flight per subtask, and a lookup join with a cache avoids most calls.

> [!question]- stream-flink-forst | What problem does the ForSt state backend address, and what is its status in Flink 2.3?
> It keeps state files on remote storage with a local cache, so state can exceed local disk and checkpoints and recovery are lighter.
> The Flink 2.3 documentation still calls it experimental and not fully production ready, and it does not support canonical savepoints.

## Further reading

- Paris Carbone et al., "Lightweight Asynchronous Snapshots for Distributed Dataflows", arXiv 1506.08603, 2015.
- Paris Carbone et al., "Apache Flink: Stream and Batch Processing in a Single Engine", IEEE Data Engineering Bulletin 38(4), 2015.
- Apache Flink documentation, [Flink Architecture](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/flink-architecture/) and [Stateful Stream Processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/).
- Apache Flink documentation, [Monitoring Back Pressure](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/monitoring/back_pressure/) and [Checkpointing under backpressure](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpointing_under_backpressure/).
- Apache Flink, [2.0.0 release announcement](https://flink.apache.org/2025/03/24/apache-flink-2.0.0-a-new-era-of-real-time-data-processing/) and [2.3.0 release announcement](https://flink.apache.org/2026/06/25/apache-flink-2.3.0-release-announcement/).
- Fabian Hueske and Vasiliki Kalavri, *Stream Processing with Apache Flink*, O'Reilly 2019 (predates 2.x API removals, but the runtime chapters hold).
- [Case Study: Real-Time Fraud Detection](../17-System-Design/04-Case-Study-Real-Time-Fraud-Detection.md) applies Flink end to end.

## Related in the library

- [MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) - the contrast between Flink's global snapshots and MillWheel's per-record commits, plus Flink-specific pitfalls.
