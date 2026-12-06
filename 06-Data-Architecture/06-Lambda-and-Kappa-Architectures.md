---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [streaming-fundamentals]
est_hours: 2
aliases: [Lambda architecture, Kappa architecture, Speed layer, Log replay]
sources: [Nathan Marz - How to beat the CAP theorem (2011-10-13) http://nathanmarz.com/blog/how-to-beat-the-cap-theorem.html, Marz and Warren - Big Data - Principles and best practices of scalable realtime data systems (Manning 2015), Jay Kreps - Questioning the Lambda Architecture (O'Reilly Radar 2014-07-02) https://www.oreilly.com/radar/questioning-the-lambda-architecture/, Akidau et al. - The Dataflow Model (VLDB 2015), Apache Kafka 3.9.0 release announcement - tiered storage production-ready (2024-11-06), Apache Flink 2.0.0 release announcement (2025-03-24), Apache Spark 4.3.0 documentation - Structured Streaming triggers and Real-time Mode, Examples executed on DuckDB v2.0.1]
---

# Lambda and Kappa Architectures

## TL;DR

- Lambda runs two pipelines over the same immutable input: a batch layer that periodically recomputes accurate views from all data, and a speed layer that covers the gap since the last batch with fast, approximate, incremental views; a serving layer merges them at query time.
- Lambda's strength is that the batch layer repairs anything the speed layer got wrong; its cost is two codebases, in two frameworks, that must produce the same answer.
- Kappa (Jay Kreps, 2014) keeps one stream processing codebase and reprocesses by replaying a retained log into a new output table, then switching readers over.
- Kappa's costs move to the log and the replay: long retention, enough throughput to replay months of data, and temporary double output storage.
- Unified engines (Spark Structured Streaming, Flink, Beam) run one program in batch and streaming modes, and lakehouse tables can be both a stream source and a batch table, which blurs the distinction.
- In practice most modern designs are kappa-like for logic and lambda-like for operations: one codebase, with batch backfills over the lakehouse instead of replays of the broker.

## Learning objectives

- Explain the lambda architecture's batch, speed and serving layers and the guarantee each gives.
- Explain the kappa architecture and reprocessing via log replay, step by step.
- Compare their complexity, correctness and cost, and estimate the cost of a kappa replay.
- Describe how unified engines and lakehouse tables blur the distinction.

## Core concepts

### The problem both architectures solve

In 2011 batch systems (Hadoop MapReduce) could compute accurate results over all data but took hours, and stream processors (Storm) were fast but had weak guarantees: at-least-once delivery, no easy way to recompute, and state that was hard to fix after a bug.
Users wanted results that were both fresh and correct, and a way to recover when code was wrong.
Both architectures answer the same question: how do you get low-latency results without giving up the ability to recompute from scratch?
The answer both share is to keep the raw input immutable, because an immutable log is what makes recomputation possible.

### Lambda architecture

Nathan Marz described the architecture in "How to beat the CAP theorem" (October 2011) and the book *Big Data* (Manning, 2015).
Its premise is that a query is a function over all data, $\text{query} = f(\text{all data})$, and that precomputing views from an immutable master dataset is simpler and more robust than mutating state incrementally.

```mermaid
flowchart LR
    IN[New data] --> M[Master dataset: immutable, append-only]
    IN --> SP[Speed layer: incremental, recent data only]
    M --> BL[Batch layer: recompute views from all data]
    BL --> BV[Batch views]
    SP --> RV[Real-time views]
    BV --> Q[Serving layer: merge at query time]
    RV --> Q
    Q --> U[Queries]
```

| Layer | Job | Typical technology in its era | Guarantee |
| :--- | :--- | :--- | :--- |
| Batch | Recompute views from the entire master dataset on a schedule | HDFS plus MapReduce or Spark | Accurate up to the last batch cutoff; hours stale |
| Speed | Incrementally update views for data that arrived since the cutoff | Storm or Flink writing to Cassandra or Redis | Fresh but possibly approximate or wrong |
| Serving | Index batch views and merge them with real-time views per query | ElephantDB, Druid, HBase | Answers combine both |

The key property is complexity isolation: everything the speed layer computes is eventually overwritten by the batch layer, so its bugs, approximations and lost state are transient.
Marz's argument was that the hard, error-prone part (incremental, mutable state) is confined to the small, recent window.

The costs are the ones Kreps later named:

- **Two implementations of the same logic**, in two frameworks with different APIs and semantics, that must agree.
- **Divergence** whenever they do not agree, visible as numbers that change when the batch runs.
- **Two systems to operate**, monitor, upgrade and debug.
- **Merge logic in serving**, which must know the cutoff exactly or double-count and drop data at the boundary.

### Kappa architecture

Jay Kreps proposed the alternative in "Questioning the Lambda Architecture" (O'Reilly Radar, July 2014): use one stream processing system for everything, and do reprocessing by replaying the input log.

```mermaid
flowchart LR
    P[Producers] --> L[Retained log: Kafka topic with long retention]
    L --> J1[Job v1: live]
    J1 --> T1[Output table v1]
    L -. replay from offset 0 .-> J2[Job v2: new code]
    J2 --> T2[Output table v2]
    T1 --> APP[Readers]
    T2 -. switch when caught up .-> APP
```

The reprocessing procedure, as Kreps describes it:

1. Retain the full input in a log that supports long retention and multiple subscribers, such as Kafka.
2. To reprocess, start a second instance of the job that reads from the beginning of the retained log and writes to a new output table.
3. When the second job has caught up, switch the application to read from the new table.
4. Stop the old version of the job and delete the old output table.

Kappa's costs are different, not absent:

- **Retention.**
  Replaying needs the whole history in the log, or at least as far back as any reprocessing must go; Kafka's tiered storage, declared production-ready in Kafka 3.9.0 (November 2024), makes long retention cheaper by moving old segments to object storage.
- **Replay throughput.**
  Reprocessing months of data through a streaming job must run much faster than real time, so the job must scale out during the replay.
- **Double output.**
  Both output tables exist during the switch, and the serving store must absorb a burst of writes.
- **Streaming-only logic.**
  Some computations, such as large historical joins or global sorts, are awkward or expensive as streaming jobs.

### Comparison

| Dimension | Lambda | Kappa |
| :--- | :--- | :--- |
| Codebases | Two (batch and streaming) | One (streaming) |
| Correctness model | Batch layer is the source of truth and periodically repairs the speed layer | The streaming job must be correct; fixes are deployed by replay |
| Reprocessing | Every batch run recomputes from the master dataset | Explicit replay from the retained log into a new table |
| Source of truth for history | Master dataset on distributed storage | The log itself, or a lake copy of it |
| Operational cost | Two systems and a merge layer | One system, plus long retention and replay capacity |
| Typical visible symptom | Numbers change when the nightly batch lands | Replays take hours and double output temporarily |
| Best fit | Logic that is far easier in batch, or a speed layer that is deliberately approximate | Logic expressible as a streaming job, with a log that can hold the history |

### How unified engines blur the distinction

The Dataflow model (Akidau et al., VLDB 2015) treats batch as a special case of streaming: a bounded dataset is a stream that ends, and windowing, triggers and watermarks describe both; The-Distinguished-Engineer's [MillWheel and Dataflow chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) covers the model itself.
The data engineering consequence is that one program can now serve both roles:

- **Apache Beam** runs one pipeline on bounded or unbounded inputs.
- **Spark Structured Streaming** runs the same DataFrame query as a continuous stream or, with the available-now trigger, as a batch job that processes everything available and stops; Spark 4.1.0 added a Real-time Mode for millisecond-scale latency on supported sources and sinks (Spark 4.3.0 documentation, December 2026).
- **Apache Flink** executes the same SQL or DataStream program in streaming or batch runtime mode, and Flink 2.0 (March 2025) positions Materialized Tables as the way to manage real-time and historical data in one pipeline.
- **Lakehouse tables** are both batch tables and stream sources: a streaming job can append to a Delta or Iceberg table that batch jobs query and that other streaming jobs read incrementally.

That gives a third pattern that most current platforms use, sometimes called a unified or lakehouse-kappa design:

```mermaid
flowchart LR
    P[Producers] --> K[Kafka: short or medium retention]
    K --> S[One streaming job, same code as batch]
    S --> B[Bronze table: full history on object storage]
    B --> SV[Silver and gold tables]
    B -. backfill: same code in batch mode .-> SV
```

The log holds days or weeks, the lakehouse bronze table holds the full history, and reprocessing runs the same transformation code in batch mode over bronze.
It keeps kappa's single codebase and lambda's cheap, scalable recomputation from durable storage; see [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md).

## Worked examples

### Example 1: lambda's self-repair and kappa's replay, in SQL

Run in the `duckdb` CLI (v2.0.1).
The log contains one duplicate delivery: offset 6 repeats event `e5`.
The batch logic deduplicates by `event_id`; the speed logic, written separately, forgot to.

```sql
CREATE TABLE event_log AS SELECT * FROM (VALUES
  (1, 'e1', 'home',    TIMESTAMP '2026-12-01 23:10:00'),
  (2, 'e2', 'pricing', TIMESTAMP '2026-12-01 23:40:00'),
  (3, 'e3', 'home',    TIMESTAMP '2026-12-01 23:55:00'),
  (4, 'e4', 'home',    TIMESTAMP '2026-12-02 00:05:00'),
  (5, 'e5', 'pricing', TIMESTAMP '2026-12-02 00:20:00'),
  (6, 'e5', 'pricing', TIMESTAMP '2026-12-02 00:20:00'),
  (7, 'e6', 'home',    TIMESTAMP '2026-12-02 00:30:00')
) t(log_offset, event_id, page, event_time);

-- Batch layer: accurate, up to the last cutoff
CREATE TABLE batch_view AS
SELECT page, COUNT(DISTINCT event_id) AS views
FROM event_log WHERE event_time < TIMESTAMP '2026-12-02 00:00:00'
GROUP BY page;
-- Speed layer: separate code, no dedup
CREATE TABLE speed_view AS
SELECT page, COUNT(*) AS views
FROM event_log WHERE event_time >= TIMESTAMP '2026-12-02 00:00:00'
GROUP BY page;
-- Serving layer: merge at query time
CREATE VIEW lambda_serving AS
SELECT page, SUM(views) AS views FROM (
  SELECT * FROM batch_view UNION ALL SELECT * FROM speed_view) GROUP BY page;
SELECT 'lambda before nightly batch' AS state, page, views FROM lambda_serving ORDER BY page;
```

| state | page | views |
| :--- | :--- | ---: |
| lambda before nightly batch | home | 4 |
| lambda before nightly batch | pricing | 3 |

The next batch run recomputes from the whole master dataset and the speed view for that period is discarded:

```sql
CREATE OR REPLACE TABLE batch_view AS
SELECT page, COUNT(DISTINCT event_id) AS views FROM event_log GROUP BY page;
DELETE FROM speed_view;
SELECT 'lambda after nightly batch' AS state, page, views FROM lambda_serving ORDER BY page;
```

| state | page | views |
| :--- | :--- | ---: |
| lambda after nightly batch | home | 4 |
| lambda after nightly batch | pricing | 2 |

`pricing` drops from 3 to 2 overnight.
That is lambda working as designed, since the batch layer repaired the speed layer's bug, and also lambda's signature symptom: users see numbers change and lose trust.

In kappa there is one job; version 1 has the same bug and writes to `page_views_v1`, exposed through a view.
The fix is deployed by replaying the retained log from offset 0 into a new table and switching the view:

```sql
CREATE TABLE page_views_v1 AS
SELECT page, COUNT(*) AS views FROM event_log GROUP BY page;
CREATE VIEW page_views AS SELECT * FROM page_views_v1;
SELECT 'kappa v1' AS state, page, views FROM page_views ORDER BY page;

CREATE TABLE page_views_v2 AS
SELECT page, COUNT(*) AS views FROM (
  SELECT * FROM event_log QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY log_offset) = 1)
GROUP BY page;
CREATE OR REPLACE VIEW page_views AS SELECT * FROM page_views_v2;
DROP TABLE page_views_v1;
SELECT 'kappa v2 after replay' AS state, page, views FROM page_views ORDER BY page;
```

| state | page | views |
| :--- | :--- | ---: |
| kappa v1 | home | 4 |
| kappa v1 | pricing | 3 |

| state | page | views |
| :--- | :--- | ---: |
| kappa v2 after replay | home | 4 |
| kappa v2 after replay | pricing | 2 |

Kappa reaches the same correct answer, but only because someone noticed the bug and ran the replay; nothing repairs it automatically.
The view swap is the "switch readers when caught up" step, and the two tables coexisting is the temporary double storage Kreps mentions.
In a real streaming job the deduplication would be stateful, keyed by `event_id` with a time bound on state; see [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md).

### Example 2: how long does a kappa replay take?

A clickstream topic receives 20,000 events per second of 500 bytes, and a bug fix must reprocess 30 days.

- Events to replay: $20{,}000 \times 86{,}400 \times 30 = 51.84 \times 10^9$.
- Bytes to replay: $51.84 \times 10^9 \times 500 = 25.92$ TB.
- The live stream keeps arriving at $20{,}000 \times 500 = 10$ MB/s, so the replay job closes the gap at its throughput minus 10 MB/s.
- At an aggregate replay throughput of 0.5 GB/s, catch-up takes $25.92 \times 10^{12} / (0.5 \times 10^9 - 10^7) \approx 52{,}900$ s, about 14.7 hours.
- At 2 GB/s it takes about 3.6 hours.

The replay throughput figures are assumptions to vary, not benchmarks; the arithmetic shows what to ask.
Can the job scale to 2 GB/s, which means enough topic partitions to parallelize the read, enough consumer tasks, and a sink that accepts 26 TB of writes in a few hours?
Does the log still hold 30 days, which at 26 TB per month before replication is a retention cost decision, and the reason tiered storage or a lakehouse copy of the log matters?

### Example 3: choosing for a new requirement

A fraud team needs per-card transaction counts over the last hour with seconds of latency, and finance needs daily settled totals that must match the ledger exactly.

- A lambda design would compute counts in a streaming job and settled totals in a nightly batch job, two codebases with different definitions, which is acceptable here because the two outputs answer different questions.
- A pure kappa design would compute both in streaming, and would make finance's exact daily totals depend on late-data handling and replay correctness of a streaming job.
- The usual answer is the unified pattern: one streaming job writes deduplicated transactions to a bronze table and maintains the hourly counts; finance's settled totals are a batch model over the bronze and silver tables, using the same transaction parsing code.

## Pitfalls

- Implementing the same business logic twice in lambda and assuming the two will agree; test the batch and speed outputs against each other on the same window.
- Merging batch and speed views without an exact, shared cutoff, which double-counts or drops events at the boundary.
- Choosing kappa without sizing retention and replay throughput, then discovering the log holds only 7 days when a 30-day bug is found.
- Replaying into the live output table instead of a new one, so readers see partially reprocessed data.
- Forgetting that replays re-emit side effects such as alerts, emails or API calls unless those sinks are idempotent or disabled during replay.
- Treating "we use Spark for batch and streaming" as kappa when the two jobs are still separate code paths with copied logic.
- Calling an architecture lambda or kappa in an interview without saying which costs you accept.

## Interview questions

> [!question]- arch-lambda-layers | What do lambda's three layers do?
> The batch layer recomputes accurate views from the immutable master dataset on a schedule.
> The speed layer incrementally covers data since the last batch.
> The serving layer merges both at query time.

> [!question]- arch-lambda-complexity-isolation | What is lambda's main correctness advantage?
> Complexity isolation: the speed layer's results are temporary and are overwritten by the next batch recomputation.
> Bugs or approximations in the fast path heal automatically once the batch layer catches up.

> [!question]- arch-lambda-main-cost | What is the main cost of lambda?
> The same logic must be written and maintained in two systems that must produce the same answer.
> Divergence shows up as numbers that change when the batch lands, plus double operational load.

> [!question]- arch-kappa-replay | Describe kappa's reprocessing procedure.
> Retain the full input log, start a second job version from the start of the log writing to a new table, switch readers when it catches up, then stop the old job and delete the old table.
> Readers never see a half-reprocessed table.

> [!question]- arch-kappa-costs | What does kappa cost that lambda does not?
> Long log retention, replay throughput far above real time, a sink that absorbs the replay burst, and temporary double output storage.
> And no automatic repair: correctness depends entirely on the streaming job.

> [!question]- arch-kappa-replay-estimate | How do you estimate a kappa replay's duration?
> Divide the bytes to replay by the replay throughput minus the live ingest rate.
> For example, 25.92 TB at 2 GB/s with 10 MB/s live traffic takes about 3.6 hours.

> [!question]- arch-lambda-kappa-unified | How do unified engines and lakehouse tables change the lambda versus kappa debate?
> One program can run in streaming and batch modes, and a lakehouse table is both a stream sink and a batch table.
> Teams keep one codebase like kappa but reprocess with batch jobs over durable lake history like lambda.

> [!question]- arch-lambda-replay-side-effects | What breaks when you replay a log through a job that sends notifications?
> Every historical event triggers its side effect again, so customers get duplicate emails or downstream APIs get duplicate calls.
> Make side-effecting sinks idempotent or disable them during replay.

## Further reading

- Nathan Marz, [How to beat the CAP theorem](http://nathanmarz.com/blog/how-to-beat-the-cap-theorem.html) (2011) and Marz and Warren, *Big Data* (Manning, 2015) - the lambda architecture.
- Jay Kreps, [Questioning the Lambda Architecture](https://www.oreilly.com/radar/questioning-the-lambda-architecture/) (2014) - the kappa proposal.
- Tyler Akidau et al., "The Dataflow Model", PVLDB 8(12), 2015 - batch as a special case of streaming.
- Spark documentation, [Structured Streaming Real-time Mode](https://spark.apache.org/docs/latest/streaming/real-time-mode.html).
- [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) and [Batch vs Streaming Decision Framework](12-Batch-vs-Streaming-Decision-Framework.md).

## Related in the library

- [The-Distinguished-Engineer: MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) - the papers behind "batch as a special case of streaming" and unified engines.
