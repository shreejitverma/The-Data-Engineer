---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 1.5
aliases: [Data ingestion, Landing zone, Push vs pull ingestion]
sources: [Reis and Housley - Fundamentals of Data Engineering ch. 7 (Ingestion), Kleppmann - Designing Data-Intensive Applications ch. 10 and ch. 11, Examples executed on DuckDB v2.0.1]
---

# Ingestion Patterns

## TL;DR

- Ingestion is the movement of data from a system you do not control into one you do, and every design choice is a trade between freshness, cost, source load and correctness.
- Classify any ingestion path on three independent axes: who initiates (push or pull), how data is grouped (batch, micro-batch or streaming) and how much is moved (full or incremental).
- Worst-case staleness of a scheduled pull is roughly interval plus run time plus source lag, so pick the interval from a freshness requirement, not from habit.
- Land raw data first, unchanged, immutable and partitioned by arrival, so every downstream table can be rebuilt without touching the source again.
- Synchronous ingestion couples the producer's availability to yours; put a durable buffer (a log, a queue or object storage) between them whenever the producer must not wait or fail because of you.

## Learning objectives

- Classify ingestion by push versus pull, batch versus streaming and full versus incremental.
- Choose ingestion frequency from freshness requirements and compute the staleness a schedule actually delivers.
- Design landing zones and raw data retention that make reprocessing possible.
- Explain synchronous versus asynchronous ingestion and when each is appropriate.

## Core concepts

### What ingestion is responsible for

Ingestion sits at the boundary of the [data engineering lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) between source systems and storage.
Its job is narrow and unforgiving: get every record that exists in the source into your platform, exactly as the source had it, with enough metadata to prove it.
Transformation, modeling and serving all assume ingestion was complete; a row that was never ingested cannot be fixed downstream.
That is why the rest of this section is mostly about failure handling: watermarks that miss rows, change logs that arrive out of order, files that arrive half-written and APIs that change shape.

### The three axes

| Axis | Options | The question it answers |
| :--- | :--- | :--- |
| Initiation | Pull, push | Who opens the connection and decides when data moves? |
| Grouping | Batch, micro-batch, streaming | How many records travel together, and how often? |
| Scope | Full, incremental | Does each run move the whole dataset or only what changed? |

The axes are independent.
A nightly full export of a SaaS table is pull, batch, full.
A Debezium connector reading a PostgreSQL write-ahead log is pull (the connector asks the database for changes), streaming, incremental.
A webhook from a payment provider is push, streaming, incremental.
A partner dropping a daily CSV into your bucket is push, batch and usually full.

```mermaid
flowchart LR
    subgraph Pull
      Q[Query or API call on a schedule]
      L[Read the source's change log]
    end
    subgraph Push
      W[Webhook or HTTP collector]
      F[Partner file drop]
      E[Producer writes to a log or queue]
    end
    Q --> R[(Raw landing zone)]
    L --> B[(Durable buffer: Kafka or Kinesis)]
    W --> B
    E --> B
    F --> R
    B --> R
    R --> T[Staging and modeled tables]
```

### Push versus pull

In a pull design your pipeline owns the schedule, the retry logic and the cursor that remembers where it stopped.
That makes pull easy to reason about and easy to replay: rerun with an older cursor and you get the same data again, provided the source still has it.
The cost is load on the source and a freshness floor set by the polling interval.
Pull is the default for databases, SaaS APIs and anything that offers a query interface; see [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) and [API Extraction Pipelines](05-API-Extraction-Pipelines.md).

In a push design the source decides when data moves.
Push gives the lowest latency and puts no polling load on the source, but your endpoint must be available whenever the producer sends, and you cannot ask for a resend unless the producer offers replay.
A webhook receiver that is down for ten minutes loses ten minutes of events unless the sender retries, so push endpoints should do as little as possible: authenticate, write the payload to a durable buffer, acknowledge.
Everything else happens asynchronously from the buffer.
Webhook signature checks, replay windows and idempotent consumption are owned by The-Distinguished-Engineer and linked at the end of this note.

### Batch, micro-batch and streaming

Batch groups records by time window or by file and processes each group as a unit.
Micro-batch is batch with a short interval, typically seconds to minutes, as Spark Structured Streaming does by default.
Streaming processes each record (or small group) as it arrives and keeps state between records.
The [Batch vs Streaming Decision Framework](../06-Data-Architecture/12-Batch-vs-Streaming-Decision-Framework.md) owns the full decision; for ingestion the practical rule is simpler.
Ingest in streaming form whenever the source is naturally a stream (a change log, a clickstream, a message queue), because converting a stream to batches is trivial while reconstructing a stream from snapshots loses every intermediate state.
Downstream processing can still be batch.

### Full versus incremental

A full load re-reads everything and replaces the target.
It is simple, self-healing (it picks up deletes and corrections for free) and expensive in proportion to table size.
An incremental load reads only what changed since the last run, which needs a reliable change signal: a monotonically increasing key, an `updated_at` column, or a change log.
Incremental loads are cheap per run and fragile in the ways [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) catalogues: late commits, hard deletes and clock skew.
[Change Data Capture](03-Change-Data-Capture.md) is the incremental technique that removes most of that fragility by reading the database's own log.

### Choosing a frequency from a freshness requirement

Freshness is a property of the consumer's question, so start from it.
"The finance dashboard must reflect yesterday's orders by 07:00" is a batch requirement with a deadline.
"Fraud scores must see a card's last transaction within seconds" is a streaming requirement.
For a scheduled pull, a row that changes just after an extraction starts waits a full interval for the next run, then the run duration, plus any delay before the row is visible to the extractor (replica lag, a source-side export job).
So the worst-case staleness is approximately:

$$\text{staleness}_{\max} \approx \text{interval} + \text{run duration} + \text{source lag}$$

and the mean over uniformly distributed changes is half the interval plus the other two terms.
Shortening the interval has diminishing returns once run duration and source lag dominate, and every halving doubles the number of runs, connections and API calls.
Example 1 puts numbers on this.

### Landing zones and raw retention

A landing zone (often called the raw or bronze layer, see [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md)) is where ingested data is first written.
Its contract is what makes everything downstream recoverable:

- **Unchanged.**
  Store what the source sent, in the source's format or a lossless encoding of it, including fields you do not use yet.
  Parsing and typing happen in the next layer, so a parser bug never destroys input.
- **Immutable and append-only.**
  A new delivery is a new object; nothing in the landing zone is updated in place.
  That makes reprocessing deterministic and gives you an audit trail.
- **Partitioned by arrival.**
  Partition by ingestion date (and hour for high volume), not by business date, because arrival time is known when you write and never changes.
  Business-date partitioning belongs in the modeled layer, where late data is handled explicitly.
- **Annotated.**
  Every record or file carries ingestion metadata: source system, extraction run id, extraction timestamp, source position (cursor, LSN, offset or file name) and schema version.
  Without the run id you cannot answer "which load produced this row?" during an incident.

A typical path convention:

```text
s3://lake/raw/<source_system>/<entity>/ingest_date=2026-03-01/run_id=<run_id>/part-00000.json.gz
```

Retention is a cost and compliance decision.
Keep raw data at least as long as the longest reprocessing window you would ever need (a full year of history if finance restates annually), and no longer than privacy rules allow; [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md) covers erasure obligations, which apply to raw copies too.
Object storage lifecycle rules can move old raw partitions to colder storage classes instead of deleting them.

### Synchronous versus asynchronous ingestion

Synchronous ingestion means the producer waits for your pipeline to accept the data before it continues, as with a REST call that writes straight to a warehouse.
It is simple and gives immediate feedback, but it couples availability: if your warehouse is slow, the producer is slow; if it is down, the producer fails or drops data.
Asynchronous ingestion puts a durable buffer between them.
The producer writes to Kafka, Kinesis, a queue or object storage and moves on; consumers drain the buffer at their own pace.
The buffer absorbs bursts, lets you pause consumers for maintenance and lets you replay from a retained offset after a bug.
Its costs are another system to operate, at-least-once delivery semantics (so duplicates, see [Deduplication and Late Arriving Data](11-Deduplication-and-Late-Arriving-Data.md)) and end-to-end latency that now includes consumer lag.

> [!TIP]
> When a producer is a user-facing service, default to asynchronous ingestion.
> The rule of thumb is that an analytics outage must never become a product outage.

### Ingestion metadata worth recording for every run

| Field | Why you need it |
| :--- | :--- |
| `run_id` | Joins a row back to the run, its logs and its orchestrator task |
| `source_position_start`, `source_position_end` | Proves which slice of the source the run covered, and lets you resume |
| `extracted_at` | Separates extraction time from event time for lateness analysis |
| `row_count`, `byte_count` | First-line reconciliation against source counts |
| `schema_fingerprint` | Detects drift between runs without parsing every row |
| `status` and error | Makes partial failures queryable instead of buried in logs |

## Worked examples

### Example 1: what freshness does a schedule actually deliver?

The query below computes worst-case and mean staleness for four schedules, assuming source lag of 5 minutes and run durations that shrink with the interval (smaller windows move less data).
It ran on DuckDB v2.0.1.

```sql
SELECT interval_min, run_min, lag_min,
       interval_min + run_min + lag_min        AS worst_case_staleness_min,
       interval_min / 2.0 + run_min + lag_min  AS mean_staleness_min,
       (24 * 60) // interval_min               AS runs_per_day
FROM (VALUES (1440, 40, 5), (60, 8, 5), (15, 4, 5), (5, 3, 5)) t(interval_min, run_min, lag_min)
ORDER BY interval_min DESC;
```

| interval_min | run_min | lag_min | worst_case_staleness_min | mean_staleness_min | runs_per_day |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1440 | 40 | 5 | 1485 | 765.0 | 1 |
| 60 | 8 | 5 | 73 | 43.0 | 24 |
| 15 | 4 | 5 | 24 | 16.5 | 96 |
| 5 | 3 | 5 | 13 | 10.5 | 288 |

Going from 15 to 5 minutes triples the runs per day but improves worst-case staleness only from 24 to 13 minutes, because the fixed 8 minutes of run time and lag now dominate.
If the requirement is "under 5 minutes", no polling schedule meets it with this source lag, and the right answer is log-based CDC or a push stream.

### Example 2: classifying real sources

| Source | Initiation | Grouping | Scope | Landing design |
| :--- | :--- | :--- | :--- | :--- |
| PostgreSQL orders table via Debezium | Pull (connector reads WAL) | Streaming | Incremental | Kafka topic, then raw table partitioned by ingest hour |
| Salesforce objects via a managed connector | Pull (API) | Batch every 15 minutes | Incremental by `SystemModstamp` | Raw JSON per run, merged into a current-state table |
| Stripe webhooks | Push | Streaming | Incremental | Collector writes payloads to a queue, consumer lands to object storage |
| Partner inventory CSV over SFTP | Push | Daily batch | Full | Manifest-gated drop zone, see [File Based Ingestion](06-File-Based-Ingestion.md) |
| Mobile app events | Push | Streaming | Incremental | Collector to Kafka, see [Event Collection and Tracking](09-Event-Collection-and-Tracking.md) |

Writing the table forces the important follow-up questions: who retries on failure, where the cursor lives, and how a replay would work.

### Example 3: sizing raw retention

A source lands 40 GB of compressed JSON per day and finance wants the ability to rebuild 13 months of history.
Retaining $40 \times 396 = 15{,}840$ GB, about 15.8 TB or 14.4 TiB, is the raw footprint.
If only the latest 30 days are reprocessed routinely, the remaining $40 \times 366 = 14{,}640$ GB can sit in an infrequent-access storage class, which keeps the rebuild possible while cutting the storage bill for most of the footprint; check your provider's current storage class prices and retrieval charges before committing.

## Pitfalls

- Transforming before landing, so a parsing bug or a dropped column destroys data you can no longer re-extract.
- Partitioning the landing zone by business date, which forces rewrites of old partitions when late data arrives and hides when a record was actually received.
- Choosing "every 5 minutes" without computing the staleness it delivers, then paying for 288 runs a day that cannot meet the requirement anyway.
- Synchronous writes from a product service into the warehouse, which turns warehouse maintenance into a customer-facing incident.
- Push endpoints that parse, enrich and write to the warehouse inline instead of acknowledging after a durable write, so any downstream slowness causes producer timeouts and retries.
- No run metadata on landed data, which makes reconciliation and incident forensics guesswork.
- Keeping raw data forever by default, which accumulates personal data that later has to be found and erased.

## Interview questions

> [!question]- ingest-patterns-three-axes | Classify a nightly SFTP CSV drop and a Debezium PostgreSQL connector on the three ingestion axes.
> The SFTP drop is push, batch and usually full.
> The Debezium connector is pull, streaming and incremental: it asks the database for changes from its replication slot.
> The axes are independent, so naming all three avoids vague labels like "real-time ingestion".

> [!question]- ingest-patterns-staleness | A job pulls every 15 minutes, runs for 4 minutes and the source replica lags 5 minutes. What is the worst-case staleness?
> About 24 minutes.
> A change made just after an extraction starts waits a full interval, then the run, plus the lag before it was visible.
> Halving the interval only removes 7.5 minutes from that worst case while doubling the run count.

> [!question]- ingest-patterns-landing-partition | Why partition the raw landing zone by ingestion date rather than event date?
> Ingestion date is known at write time and never changes, so raw writes stay append-only.
> Event-date partitioning forces rewrites when late data arrives and loses the record of when data was received.
> Event-date partitioning belongs in modeled tables, where lateness is handled explicitly.

> [!question]- ingest-patterns-raw-unchanged | Why land source data unchanged instead of parsing it on the way in?
> Any parsing or typing bug would otherwise destroy input you may not be able to extract again.
> Raw immutable data lets you fix the parser and rebuild every downstream table without touching the source.

> [!question]- ingest-patterns-sync-async | When should ingestion be asynchronous, and what does it cost?
> When the producer must not wait for or fail because of the analytics platform, for example a user-facing service.
> A durable buffer decouples availability, absorbs bursts and enables replay.
> The cost is another system to run, at-least-once delivery with duplicates, and consumer lag added to latency.

> [!question]- ingest-patterns-push-endpoint | What should a webhook receiver do before acknowledging a delivery?
> Authenticate the request and write the payload to a durable buffer, nothing more.
> Parsing and loading happen asynchronously, so downstream slowness never causes sender timeouts and retries.

> [!question]- ingest-patterns-stream-first | Why ingest a naturally streaming source as a stream even when downstream jobs are batch?
> Turning a stream into batches is trivial, but snapshots cannot reconstruct the intermediate states a stream carries.
> You keep every change and can still batch it later.

> [!question]- ingest-patterns-run-metadata | Which metadata should every ingestion run attach, and why?
> A run id, the source positions covered, the extraction timestamp, row and byte counts, a schema fingerprint and the run status.
> They make reconciliation, resumption, lateness analysis and incident forensics possible.

## Further reading

- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapter 7 - ingestion patterns, push and pull, and batch versus streaming trade-offs.
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), chapters 10 and 11 - batch and stream processing and why logs make replay possible.
- [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) and [Change Data Capture](03-Change-Data-Capture.md) - the two main ways to move only what changed.
- [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md) - the contract of the raw layer this note lands into.

## Related in the library

- [The-Distinguished-Engineer: Webhook Consumer Engineering](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/16-Resilience-Rate-Limiting-and-Idempotency/Webhook-Consumer-Engineering-Signature-Verification-Replay-Windows-and-Idempotency.md) - signature verification, replay windows and idempotent webhook consumption.
- [The-Data-Scientist: Data Acquisition and Wrangling](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/README.md) - acquiring data for a one-off analysis, as opposed to building a repeatable ingestion pipeline.
