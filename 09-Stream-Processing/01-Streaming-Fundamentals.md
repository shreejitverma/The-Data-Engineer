---
type: concept
track: [streaming, platform, pipelines]
tier: core
status: solid
prereqs: [delivery-semantics-and-idempotency]
est_hours: 2
aliases: [Stream processing basics, Event time vs processing time, Bounded and unbounded data]
sources: [Akidau et al. - The Dataflow Model (VLDB 2015), Akidau Chernyak Lax - Streaming Systems (O'Reilly 2018) ch. 1-2, Kleppmann - Designing Data-Intensive Applications ch. 11, Apache Flink 2.3 documentation - Timely Stream Processing https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/, Apache Kafka KIP-1030 (message.timestamp.after.max.ms default in 4.0) https://cwiki.apache.org/confluence/display/KAFKA/KIP-1030%3A+Change+constraints+and+default+values+for+various+configurations, Simulation executed with uv and numpy (seed 42)]
---

# Streaming Fundamentals

Stream processing is the practice of computing over data that never ends, while it is still arriving.
This note gives the vocabulary and the architecture survey that every later note in this section builds on; the formal event-time theory of MillWheel and the Dataflow model lives in [The Distinguished Engineer](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) and is only recapped here.

## TL;DR

- Bounded versus unbounded describes the data; batch versus streaming describes the engine; a streaming engine can process bounded data and a batch engine can process unbounded data in repeated slices.
- Every event has at least three times: when it happened (event time), when the platform first stored it (ingestion time) and when an operator touched it (processing time); only event time gives reproducible answers.
- Because events arrive late and out of order, a streaming result is a trade-off between latency, completeness and cost: you can make any two good, never all three.
- A stream processor is a dataflow graph of sources, keyed operators with state, and sinks, run in parallel and kept correct by replayable inputs plus checkpoints.
- The mainstream architectures are: consumers on a log, a stream processor on a log (Kappa), batch plus speed layer (Lambda), micro-batch, streaming into a lakehouse table, and streaming databases.

## Learning objectives

- Define bounded and unbounded data and streaming versus batch execution.
- Distinguish event time, ingestion time and processing time, and say where each comes from in a Kafka-based pipeline.
- Explain the latency, completeness and cost trade-off and quantify it from an arrival-delay distribution.
- Describe the main stream processing architectures and pick one for a stated requirement.

## Core concepts

### Bounded data, unbounded data and the engine

A bounded dataset has a known end: yesterday's orders, a Parquet snapshot, a finished file drop.
An unbounded dataset has no end: clicks, payments, sensor readings and database change logs keep coming for as long as the business exists.
The distinction is about the data, not the tool.
A batch engine processes unbounded data by cutting it into bounded slices (hourly partitions) and rerunning a job per slice; a streaming engine processes bounded data by reading it to the end and then finishing.
Spark's `Trigger.AvailableNow` and Flink's `BATCH` runtime mode are examples of engines blurring the line from opposite directions.

Why stream at all when hourly batches work?
Three reasons justify the extra machinery:

- **Latency.** The value of the answer decays with time: fraud must be blocked before the card is charged, not discovered tomorrow.
- **Smoothing.** Processing continuously spreads compute over the day instead of a nightly spike, and it removes the scheduling, backfill and "did the 02:00 run finish" coordination that batch needs.
- **Natural fit.** Some computations are defined over sequences, not snapshots: sessions, alerts on the n-th failure in a minute, and change-data-capture replication.

The cost is real.
Streaming jobs run forever, so every bug becomes an incident, every state schema change needs a migration plan, and "rerun the job" becomes "replay the log with the same semantics".
[Batch vs Streaming Decision Framework](../06-Data-Architecture/12-Batch-vs-Streaming-Decision-Framework.md) turns this trade-off into a decision procedure.

### The three clocks

| Time | Set by | Where it lives in a Kafka pipeline | Reproducible on replay |
| :--- | :--- | :--- | :--- |
| Event time | The device or service where the event happened | A field in the payload, or the record timestamp with `message.timestamp.type=CreateTime` | yes |
| Ingestion time | The first durable store | The record timestamp with `message.timestamp.type=LogAppendTime` (broker clock) | yes, once written |
| Processing time | The operator's wall clock | `System.currentTimeMillis()` inside the job | no |

Event time is the only clock that answers business questions ("revenue between 10:00 and 11:00") and the only one that gives the same answer when you replay last week's data.
Processing time is cheap and has no lateness problem, because every event is on time by definition, but its results depend on when the job ran, how far behind it was and whether it restarted.
Ingestion time is a compromise: stable on replay, assigned by one clock per partition leader, but blind to how long the event sat on a phone before upload.

Event time is set by clocks you do not control, so it can be wrong.
Kafka 4.0 changed the broker default of `message.timestamp.after.max.ms` to one hour (KIP-1030), so a producer whose clock runs more than an hour fast now gets its `CreateTime` records rejected instead of silently poisoning downstream windows.
Clock skew, NTP and logical clocks belong to [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md).

### Skew, lateness and out-of-orderness

The gap between event time and processing time is the **skew** of a record.
Skew is not constant: it has a body (network and batching delays of milliseconds to seconds) and a tail (mobile clients offline for hours, a partition that was down, a replay).
Two consequences follow.

- Records arrive **out of order** in event time, so an operator cannot assume that seeing 10:05 means 10:04 is finished.
- Some records arrive **late**: after the system has already declared a window complete and emitted its result.

The Dataflow model answers this with watermarks (a running estimate of "event time up to which input is complete"), triggers (when to emit) and accumulation (how later results relate to earlier ones).
The theory, including how a low watermark is computed and why it can stall or run ahead, is owned by the TDE chapter linked above; the operational side in Flink, Spark and Kafka Streams is in [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md).

### Latency, completeness and cost

Every streaming result sits somewhere on three axes:

- **Latency:** how long after the end of a window its result appears.
- **Completeness:** what fraction of the window's eventual input the result includes.
- **Cost:** the compute, state and storage needed, including recomputation when late data revises a result.

Waiting longer buys completeness with latency.
Emitting early and revising buys latency with cost and complexity, because every consumer must handle updates (retractions or upserts) instead of append-only facts.
Throwing late data away buys low latency and low cost with silent incompleteness.
Worked example 1 measures this trade-off on a realistic delay distribution.

### The dataflow graph

Every modern stream processor (Flink, Spark Structured Streaming, Kafka Streams, Beam runners) compiles a program into a directed graph:

```mermaid
flowchart LR
    S1[Source: orders topic, 12 partitions] --> P[Parse and assign event time]
    S2[Source: payments topic, 12 partitions] --> P2[Parse and assign event time]
    P --> K{{keyBy customer_id: network shuffle}}
    P2 --> K
    K --> W[Keyed operator: window, join or aggregate, with state]
    W --> O[Sink: transactional Kafka topic or lakehouse table]
    CK[(Checkpoint storage: S3 or HDFS)] -. snapshots of offsets and state .- W
```

- **Sources** read a partitioned, replayable input; each parallel source instance owns some partitions and tracks its offsets.
- **Stateless operators** (parse, filter, enrich from a constant) run next to the source with no shuffle.
- **Keyed operators** need all records for a key on one instance, so the engine repartitions the stream by key; this is the streaming equivalent of a shuffle and the main cost after I/O.
- **State** (counts, open windows, join buffers) lives with the keyed operator, in memory or an embedded store, and is the subject of [Stateful Stream Processing](03-Stateful-Stream-Processing.md).
- **Sinks** write results out; whether a failure duplicates output depends on the sink, as [Exactly Once Processing](04-Exactly-Once-Processing.md) explains.
- **Backpressure** slows a fast upstream to the speed of a slow downstream through bounded buffers; a well-behaved pipeline degrades into higher latency, not into dropped data or memory exhaustion.

Correctness after failure comes from two properties working together: the source can rewind to an offset, and the engine periodically snapshots operator state consistently with those offsets.
That is why a durable log such as Kafka sits under almost every serious streaming system, and why the delivery guarantees in [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) are properties of the whole pipeline, not of one component.

### Execution models

| Model | How it runs | Typical latency | Examples |
| :--- | :--- | :--- | :--- |
| Record at a time | Long-running operators pass each record downstream immediately | milliseconds | Flink, Kafka Streams |
| Micro-batch | A driver plans and runs a small batch job per trigger over newly arrived offsets | sub-second to minutes | Spark Structured Streaming default mode |
| Incremental view maintenance | A database keeps SQL views up to date from change streams | milliseconds to seconds | Materialize, RisingWave |
| Scheduled incremental batch | A scheduler runs a batch job over new data every few minutes | minutes | dbt incremental models, Snowflake dynamic tables |

Micro-batching is not a lesser form of streaming; it amortises scheduling and commit overhead over many records, which is why Spark gets high throughput and simple exactly-once file output.
Its floor on latency is the batch planning and commit time, which is the gap Spark's newer real-time mode targets, as covered in [Spark Structured Streaming](09-Spark-Structured-Streaming.md).

### Architecture survey

```mermaid
flowchart TB
    subgraph A[Consumers on a log]
        A1[Kafka topic] --> A2[Service with consumer group] --> A3[(Operational DB)]
    end
    subgraph B[Kappa: processor on a log]
        B1[Kafka topic] --> B2[Flink or Kafka Streams job] --> B3[Kafka topic or OLAP store]
    end
    subgraph C[Lambda]
        C1[Kafka topic] --> C2[Speed layer job] --> C4[(Serving view)]
        C1 --> C3[Nightly batch job] --> C4
    end
    subgraph D[Streaming lakehouse]
        D1[Kafka topic] --> D2[Flink or Spark streaming write] --> D3[(Iceberg or Delta table)]
    end
```

1. **Consumers on a log.**
   Plain applications in a consumer group read a topic and update a database or call an API.
   Cheapest to start with, but every team re-implements windowing, state and failure handling, usually with at-least-once semantics and ad hoc deduplication.
   Use it for simple per-event reactions; see [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md).
2. **Kappa: a stream processor on a log.**
   One streaming code path handles both live data and reprocessing; to recompute, you replay the log (or a compacted or tiered copy of it) into a new job version.
   It requires retention long enough to replay and a processor with event-time semantics, so replayed history produces the same windows as live data.
3. **Lambda: batch plus speed layer.**
   A fast approximate stream path and a slow authoritative batch path write to one serving view.
   It survives weak streaming engines at the cost of two implementations that drift apart; [Lambda and Kappa Architectures](../06-Data-Architecture/06-Lambda-and-Kappa-Architectures.md) owns the comparison.
4. **Micro-batch into files.**
   Spark Structured Streaming or a scheduled job appends new offsets to files every few seconds or minutes, often with exactly-once file commits.
5. **Streaming into a lakehouse table.**
   A processor commits to Apache Iceberg, Delta Lake or Hudi on every checkpoint, so analysts query fresh data with ordinary SQL; the trade-off is commit frequency against small files, covered in [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).
6. **Streaming databases and real-time OLAP.**
   A streaming database maintains SQL views incrementally ([Streaming Databases and Incremental Views](13-Streaming-Databases-and-Incremental-Views.md)); a real-time OLAP engine ingests the stream and aggregates at query time ([Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md)).

Most production platforms mix these: CDC lands in Kafka, a Flink job builds features and alerts, a second sink lands the same topic in an Iceberg table, and dashboards read a real-time OLAP store.

## Worked examples

### Example 1: measuring the latency and completeness trade-off

The simulation below generates one hour of events with a realistic delay mix: 95% of devices online (median delay 2 seconds), 4% on slow networks (median 30 seconds) and 1% offline mobile clients (exponential delay with a one-hour mean).
It then asks, for one-minute tumbling windows, how much of each window's data has arrived a given time after the window ends.

```python
import numpy as np

rng = np.random.default_rng(42)
N = 200_000
event_time = rng.uniform(0, 3600, N)                 # one hour of events, seconds
kind = rng.choice(3, size=N, p=[0.95, 0.04, 0.01])  # online, slow network, offline mobile
delay = np.where(kind == 0, rng.lognormal(np.log(2), 0.5, N),
        np.where(kind == 1, rng.lognormal(np.log(30), 0.7, N),
                 rng.exponential(3600, N)))
arrival = event_time + delay

win = (event_time // 60).astype(int)
ends = (win + 1) * 60.0
for wait in [0, 5, 10, 30, 60, 300, 900, 3600, 21600, 86400]:
    present = arrival <= ends + wait
    missing_per_win = np.bincount(win, weights=~present, minlength=60)
    print(wait, round(100 * present.mean(), 2), round(100 * (missing_per_win == 0).mean(), 1))
```

Output (`uv run --with numpy`, formatted as a table):

| wait after window end (s) | events present (%) | windows 100% complete (%) |
| ---: | ---: | ---: |
| 0 | 93.26 | 0.0 |
| 5 | 97.04 | 0.0 |
| 10 | 97.39 | 0.0 |
| 30 | 98.24 | 0.0 |
| 60 | 98.79 | 0.0 |
| 300 | 99.11 | 0.0 |
| 900 | 99.25 | 0.0 |
| 3600 | 99.63 | 0.0 |
| 21600 | 100.00 | 93.3 |
| 86400 | 100.00 | 100.0 |

Three lessons generalise beyond this data:

- The first few seconds of waiting buy the most completeness (93.3% to 97.0%); after that each extra percent costs minutes, then hours.
- With a heavy tail, no window is ever provably complete within an hour, so "wait until complete" is not a strategy: you must choose a cutoff and a policy for what arrives after it.
- The right cutoff depends on the consumer: an alerting job can emit at 5 seconds and accept 3% missing, a billing job needs a correction path for the 0.37% that arrives after an hour.

### Example 2: choosing the time domain for three requirements

| Requirement | Time domain | Reasoning |
| :--- | :--- | :--- |
| Alert if a service logs more than 100 errors in any minute, now | Processing time, or event time with a small watermark delay | The question is about current operational state; a stale minute is useless, and late records rarely change the decision. |
| Hourly revenue per country for finance | Event time, with allowed lateness and a correction path | The figure must be reproducible on replay and must not move between runs; late payments must land in the hour they occurred. |
| Count of records written to the lake per load, for reconciliation | Ingestion time | The control total is about what the platform received and when, not when the business event happened. |

The most common design error is defaulting to processing time because it is easiest, and then discovering during the first replay or backfill that every historical hour has been assigned to the hour the replay ran.

### Example 3: picking an architecture

A ride-hailing company wants surge pricing per city zone updated every 30 seconds, plus a daily trips table for analysts.

- Surge needs per-zone counts of requests and available drivers over a sliding few-minute window, with state and event-time windows: a stream processor on a log (Kappa) that writes to a low-latency store.
- The daily trips table needs completeness and SQL access: the same Kafka topics landed in an Iceberg or Delta table by a streaming writer, with a nightly compaction.
- Lambda is unnecessary: the stream processor already gives correct event-time results, and the lakehouse table is fed from the same log rather than from a second implementation of the logic.

[Case Study: Ride-Sharing Data Platform](../17-System-Design/06-Case-Study-Ride-Sharing-Data-Platform.md) develops this design in full.

## Pitfalls

- Windowing by processing time and then backfilling: every replayed event lands in the window of the replay, not the window it belongs to.
- Trusting client event times without bounds; a device with its clock set to next year opens windows that never close and drags watermarks forward.
- Assuming a stream is ordered because a single partition is ordered; order holds only per partition and only by offset, never across partitions or in event time.
- Choosing streaming for a requirement that is really daily, and paying 24x7 compute, on-call and state migrations for data nobody reads until morning.
- Treating "exactly-once" as a property of the broker; it is a property of source, processor and sink together.
- Using a consumer group plus a database as a stream processor and re-implementing windowing, state and recovery badly in every service.
- Keeping log retention shorter than the longest reprocessing you might need, which turns a Kappa architecture back into Lambda the first time logic changes.

## Interview questions

> [!question]- stream-fund-bounded-vs-batch | Is "bounded versus unbounded" the same distinction as "batch versus streaming"?
> No.
> Bounded and unbounded describe the data; batch and streaming describe how an engine executes.
> A streaming engine can read a bounded file to the end and stop, and a batch engine can process unbounded data in repeated bounded slices.

> [!question]- stream-fund-why-event-time | Why should business aggregates use event time rather than processing time?
> Event time is a property of the record, so the result is the same on every run and every replay.
> Processing time depends on when the job ran, how far behind it was and whether it restarted, so backfills and recoveries silently move data between windows.

> [!question]- stream-fund-ingestion-time | When is ingestion time the right clock?
> When the question is about the platform itself, such as load reconciliation, freshness SLAs or broker-side retention.
> It is stable on replay once written, but it hides how long an event waited on the client before upload.

> [!question]- stream-fund-latency-completeness | Why can a streaming system not offer low latency, full completeness and low cost at once?
> Late data means completeness requires waiting, which costs latency.
> Emitting early and revising restores latency but costs state, recomputation and consumers that handle updates.
> Dropping late data keeps latency and cost low but sacrifices completeness.

> [!question]- stream-fund-heavy-tail | Your delay distribution has a heavy tail (offline mobile clients). What does that imply for window design?
> No window is ever provably complete within a useful time, so waiting for completeness is not an option.
> Pick a cutoff from the measured distribution, emit at it, and define an explicit policy for later data: allowed lateness with updates, a side output, or a batch correction.

> [!question]- stream-fund-keyed-shuffle | What does keyBy cost in a stream processor and why is it needed?
> It repartitions the stream over the network so all records for a key reach the same parallel instance.
> It is needed because keyed state such as counts, windows and join buffers must be local to one instance to be consistent without distributed locking.

> [!question]- stream-fund-replay-requirement | Which two properties let a stream processor recover from failure without losing or double-counting state?
> A replayable source that can rewind to an offset, and periodic state snapshots taken consistently with those offsets.
> On failure the engine restores the snapshot and rewinds the source to the offsets recorded with it.

> [!question]- stream-fund-kappa-retention | What breaks a Kappa architecture in practice?
> Log retention shorter than the history you need to reprocess, so a logic change cannot be replayed and a batch path creeps back in.
> Tiered storage, compacted topics or a lakehouse copy of the log are the usual fixes.

> [!question]- stream-fund-micro-batch | Is micro-batching "not real streaming"?
> It is a different execution model, not a weaker one.
> It amortises planning and commit overhead over many records, giving high throughput and simple exactly-once file output, at the cost of a latency floor set by per-batch overhead.

## Further reading

- Tyler Akidau et al., "The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing", VLDB 2015.
- Tyler Akidau, Slava Chernyak and Reuven Lax, *Streaming Systems*, O'Reilly 2018, chapters 1 and 2.
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 11, "Stream Processing".
- Apache Flink documentation, [Timely Stream Processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/).
- Jay Kreps, "Questioning the Lambda Architecture", O'Reilly Radar, 2014 - the original Kappa argument.
- Next in this section: [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md).

## Related in the library

- [MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) - event time versus processing time, low watermarks, the What-Where-When-How framing and unified batch and streaming.
- [Cloud Pub/Sub and Dataflow](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_14_Messaging_and_Streaming_Cloud_Pub_Sub_and_Dataflow.md) - how a managed Beam runner executes streaming pipelines on Google Cloud.
- [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - the replayable log underneath most of the architectures above.
