---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [streaming-fundamentals, spark-rdds-dataframes-and-datasets]
est_hours: 1.5
aliases: [Batch vs streaming, Micro-batch, Incremental batch, Latency budget]
sources: [Apache Spark 4.3.0 documentation - Structured Streaming triggers https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html, Apache Spark 4.3.0 documentation - Real-time Mode https://spark.apache.org/docs/latest/streaming/real-time-mode.html, Snowflake documentation - Dynamic tables https://docs.snowflake.com/en/user-guide/dynamic-tables-about, Akidau Chernyak and Lax - Streaming Systems (O'Reilly 2018) ch. 1, Kleppmann - Designing Data-Intensive Applications ch. 10 and ch. 11 (O'Reilly 2017), Examples executed on DuckDB v2.0.1]
---

# Batch vs Streaming Decision Framework

## TL;DR

- Choose the processing model from the latency the consumer can act on, not from the latency that is technically possible: a dashboard read once a morning does not need second-level freshness.
- Batch processes bounded chunks on a schedule, micro-batch processes small chunks every few seconds to minutes, and streaming processes records continuously with state held between them; each step down in latency raises cost and operational complexity.
- Lower latency costs more in four places: always-on compute, per-run overhead paid more often, state and late-data handling, and on-call operations.
- Incremental batch (process only what changed since the last run, with a lookback for late data) is the middle ground that serves most "near real time" requirements at batch complexity.
- Many engines now run the same code in batch and streaming modes, so the choice is increasingly a deployment setting, but the operational commitment of a 24/7 job is not.
- Defend the choice in a design review with a latency budget per hop, a cost estimate per option, the failure and replay story, and the trigger that would make you change it.

## Learning objectives

- Choose between batch, micro-batch and streaming from latency, cost, correctness and complexity requirements.
- Quantify the cost of lower latency with a simple, explicit model.
- Explain incremental batch as a middle ground and implement it correctly for late-arriving rows.
- Defend the choice in a design review.

## Core concepts

### The question behind the question

"We need real-time data" is a requirement about a decision, not about a pipeline.
The useful questions are:

- **What action does the consumer take, and how quickly can they take it?**
  A fraud check must decide before the payment completes; a marketing team adjusts budgets weekly.
- **What does staleness cost?**
  Money lost per minute of delay, or nothing measurable.
- **What does wrongness cost?**
  A fast but provisional number may be worse than a slower exact one for finance.
- **How fresh are the inputs?**
  A pipeline cannot be fresher than its source; a SaaS API that updates hourly bounds everything after it.

The bounded versus unbounded distinction and the event-time concepts are in [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md); this note is about choosing.

### The spectrum

| Model | Typical latency | How it runs | Example engines and features |
| :--- | :--- | :--- | :--- |
| Daily or hourly batch | Hours | Scheduled job over a bounded interval | Spark, dbt, warehouse SQL, orchestrated by Airflow or Dagster |
| Incremental batch | Minutes to an hour | Scheduled job over only new or changed data | dbt incremental models, MERGE jobs, Spark with the available-now trigger, Snowflake dynamic tables |
| Micro-batch streaming | Seconds to minutes | Always-on job that processes small batches | Spark Structured Streaming default and fixed-interval triggers |
| Record-at-a-time streaming | Milliseconds to seconds | Always-on job with per-record processing and managed state | Flink, Kafka Streams, Spark Real-time Mode |

Version notes that matter when choosing (December 2026):

- Spark Structured Streaming runs micro-batches by default, offers fixed-interval triggers, and offers an available-now trigger that processes everything available in possibly multiple batches and then stops, which is incremental batch with streaming code; the older one-time trigger is deprecated in its favor.
- Spark 4.1.0 introduced Real-time Mode for millisecond-scale latency on a restricted set of sources, sinks and operators (stateful operators from 4.3.0), and continuous processing remains experimental.
- Snowflake dynamic tables refresh to a target lag, with a minimum target lag of 60 seconds, so anything fresher needs a different path.

### What lower latency costs

```mermaid
flowchart LR
    L1[Daily batch] --> L2[Hourly batch] --> L3[Incremental batch] --> L4[Micro-batch streaming] --> L5[Record-at-a-time streaming]
    L1 -. rising: always-on compute, state, late-data handling, on-call, testing difficulty .-> L5
```

- **Compute shape.**
  Batch pays only while running; streaming pays 24/7 and is sized for peak throughput, not average.
- **Per-run overhead.**
  Every batch run pays startup, planning, listing files and committing; shrinking the interval multiplies that fixed cost.
- **State.**
  Joins, deduplication and aggregations across time require state that must be checkpointed, sized, evolved across code versions and expired; see [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md).
- **Late and out-of-order data.**
  Batch can wait until the data is complete; streaming must choose watermarks and decide what to do with data that arrives after them; see [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).
- **Correctness under failure.**
  Exactly-once results need transactional sinks or idempotent writes and replayable sources; see [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md).
- **Operations.**
  A job that runs forever needs monitoring of lag, alerting, upgrades without data loss and someone on call.
- **Downstream.**
  Frequent small writes create small files and many snapshots in lakehouse tables, which need compaction; see [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).

### Incremental batch: the middle ground

Most "near real time" requirements, meaning fresh within 5 to 60 minutes, are served by incremental batch: a scheduled job that processes only rows that are new or changed since the last successful run.
It keeps batch's operational model (runs start, finish, can be retried and backfilled) while cutting the work per run to the delta.

The hard part is defining "new since the last run" correctly:

- **A high-water mark** on a monotonically increasing column (an ingestion sequence, a log offset) is exact.
- **A high-water mark on a timestamp written by the source** is not: rows can commit with timestamps earlier than ones already seen, for example when a long transaction commits late or clocks differ, so a strict `>` filter misses them.
- **The fix is a lookback**: reprocess a window before the high-water mark on every run and make the write idempotent (`MERGE` or replace by key), so rows seen twice are harmless and late rows are caught.
- **The lookback must exceed the maximum lateness**, which you measure, not guess; rows later than the lookback need a periodic full reconciliation.

[Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md) and [dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md) cover the implementation details.

### The decision framework

```mermaid
flowchart TD
    A[What action does the consumer take with the data?] --> B{Must act within seconds, for example block a payment or alert an operator?}
    B -- yes --> S[Streaming: record-at-a-time or low-interval micro-batch]
    B -- no --> C{Must act within minutes, and staleness has a measurable cost?}
    C -- yes --> D{Is the logic stateless or windowed and inputs available as a stream?}
    D -- yes --> M[Micro-batch streaming or incremental batch every few minutes]
    D -- no --> I[Incremental batch with lookback, as frequent as cost allows]
    C -- no --> E{Is data volume large or the logic expensive to recompute?}
    E -- yes --> I2[Incremental batch, hourly or daily]
    E -- no --> F[Full batch, hourly or daily]
```

| Factor | Pushes toward batch | Pushes toward streaming |
| :--- | :--- | :--- |
| Action latency | Human decisions, reports, model retraining | Automated decisions, alerts, user-facing personalization |
| Correctness requirement | Exact, reconciled figures (finance, billing) | Provisional values acceptable, corrected later |
| Source | Files, SaaS APIs, nightly extracts | Event streams, CDC logs |
| Logic | Large joins over history, global sorts, complex models | Per-event transforms, windows, keyed state |
| Team | No streaming experience, no on-call | Existing streaming platform and on-call |
| Cost tolerance | Tight budget, bursty usage | Value per second of freshness is high |

Two rules keep the decision honest:

- **Freshness is end to end.**
  A streaming job behind an hourly connector delivers hourly data; budget latency per hop (source, ingestion, processing, serving) and fix the largest hop first.
- **One code path where possible.**
  If both a streaming view and a batch-corrected view are needed, write the logic once in an engine that runs in both modes rather than maintaining two implementations; see [Lambda and Kappa Architectures](06-Lambda-and-Kappa-Architectures.md).

### Defending the choice in a design review

A reviewer will ask for five things; have them ready:

1. **The latency requirement and its owner**: who needs it, what action it drives, and what staleness costs.
2. **The latency budget per hop**, showing the chosen design meets the end-to-end target.
3. **The cost of each option**, with the assumptions written down, as in Example 1 below.
4. **The failure and replay story**: what happens on a crash, how far back you can reprocess, and how late data is handled.
5. **The trigger to revisit**: the volume, latency or cost change that would make you switch models.

## Worked examples

### Example 1: the cost curve of lower latency

Assumptions, written down so a reviewer can challenge them: the day's real processing is 240 node-minutes regardless of schedule; each batch run pays a fixed 5 minutes of startup, planning and commit on an 8-node cluster; an always-on streaming job runs on 4 nodes sized for peak; a node costs 0.50 USD per hour.
Run in the `duckdb` CLI (v2.0.1):

```sql
WITH s AS (SELECT * FROM (VALUES
   ('daily batch', 1440), ('hourly batch', 60), ('15-min batch', 15),
   ('5-min batch', 5), ('1-min batch', 1)) t(design, interval_min)),
batch AS (
  SELECT design, interval_min, 1440 // interval_min AS runs_per_day,
         (1440 // interval_min) * 8 * 5 + 240 AS node_minutes
  FROM s)
SELECT design, interval_min AS schedule_interval_min, runs_per_day,
       ROUND(node_minutes / 60.0, 1) AS node_hours_per_day,
       ROUND(node_minutes / 60.0 * 0.50, 2) AS usd_per_day
FROM batch
UNION ALL
SELECT 'always-on streaming', NULL, NULL, 4 * 24.0, 4 * 24 * 0.50
ORDER BY schedule_interval_min DESC NULLS LAST;
```

| design | schedule_interval_min | runs_per_day | node_hours_per_day | usd_per_day |
| :--- | ---: | ---: | ---: | ---: |
| daily batch | 1440 | 1 | 4.7 | 2.33 |
| hourly batch | 60 | 24 | 20.0 | 10.0 |
| 15-min batch | 15 | 96 | 68.0 | 34.0 |
| 5-min batch | 5 | 288 | 196.0 | 98.0 |
| 1-min batch | 1 | 1440 | 964.0 | 482.0 |
| always-on streaming | NULL | NULL | 96.0 | 48.0 |

The per-run overhead dominates as the interval shrinks: the actual work is the same 4 node-hours in every row.
Cold-start batch and always-on streaming cost the same when $\frac{1440}{i} \times 40 + 240 = 5760$ node-minutes, that is at an interval of $i \approx 10.4$ minutes.
Below about 10 minutes it is cheaper to keep compute warm, which is what a micro-batch streaming job does, and the question becomes whether you can operate it.
At an hourly interval batch is about 5 times cheaper than streaming, and the daily batch about 20 times cheaper, under these assumptions.
Every input here is an assumption; the value of the model is that changing the startup cost or the node price shows immediately whether the conclusion holds.

### Example 2: incremental batch and the late row

A job loads orders incrementally using the source's `loaded_at` timestamp.
Between two runs, a long-running source transaction commits order 4 with a `loaded_at` of 09:50, earlier than the 09:55 high-water mark the first run recorded.
Two variants run side by side in the `duckdb` CLI (v2.0.1): a strict high-water mark, and a high-water mark minus a 30-minute lookback with an idempotent upsert.

```sql
CREATE TABLE src_orders (order_id INTEGER, amount DECIMAL(10,2), loaded_at TIMESTAMP);
CREATE TABLE tgt_naive (order_id INTEGER PRIMARY KEY, amount DECIMAL(10,2), loaded_at TIMESTAMP);
CREATE TABLE tgt_lookback (order_id INTEGER PRIMARY KEY, amount DECIMAL(10,2), loaded_at TIMESTAMP);

-- Run 1 at 10:00
INSERT INTO src_orders VALUES (1, 10, '2026-12-01 09:10'), (2, 20, '2026-12-01 09:40'), (3, 30, '2026-12-01 09:55');
INSERT OR REPLACE INTO tgt_naive SELECT * FROM src_orders
  WHERE loaded_at > (SELECT COALESCE(MAX(loaded_at), TIMESTAMP '1970-01-01') FROM tgt_naive);
INSERT OR REPLACE INTO tgt_lookback SELECT * FROM src_orders
  WHERE loaded_at > (SELECT COALESCE(MAX(loaded_at), TIMESTAMP '1970-01-01') FROM tgt_lookback) - INTERVAL 30 MINUTE;

-- Between runs: late commit of order 4, a normal new order 5, and an update to order 2
INSERT INTO src_orders VALUES (4, 40, '2026-12-01 09:50'), (5, 50, '2026-12-01 10:20');
UPDATE src_orders SET amount = 25, loaded_at = '2026-12-01 10:30' WHERE order_id = 2;

-- Run 2 at 11:00
INSERT OR REPLACE INTO tgt_naive SELECT * FROM src_orders
  WHERE loaded_at > (SELECT MAX(loaded_at) FROM tgt_naive);
INSERT OR REPLACE INTO tgt_lookback SELECT * FROM src_orders
  WHERE loaded_at > (SELECT MAX(loaded_at) FROM tgt_lookback) - INTERVAL 30 MINUTE;

SELECT 'source' AS tbl, COUNT(*) AS rows, SUM(amount) AS total FROM src_orders
UNION ALL SELECT 'high-water mark only', COUNT(*), SUM(amount) FROM tgt_naive
UNION ALL SELECT 'high-water mark minus 30 min lookback', COUNT(*), SUM(amount) FROM tgt_lookback;
```

| tbl | rows | total |
| :--- | ---: | ---: |
| source | 5 | 155.00 |
| high-water mark only | 4 | 115.00 |
| high-water mark minus 30 min lookback | 5 | 155.00 |

The strict high-water mark silently lost order 4 forever: no later run will ever select a row older than the mark, and nothing failed.
The lookback variant re-read orders 2 through 5, and because the write is an upsert by `order_id`, re-reading order 3 did no harm.
Both variants picked up the update to order 2, because the source bumped `loaded_at` on update; a source that updates rows without touching the timestamp needs CDC instead.
Measuring how late rows can actually be, for example by comparing commit times with `loaded_at` in the source, is what sets the lookback.

### Example 3: three requirements, three answers

| Requirement | Latency that matters | Choice | Why |
| :--- | :--- | :--- | :--- |
| Block fraudulent card payments | Under 1 second, before authorization completes | Record-at-a-time streaming with keyed state | The action is automatic and the cost of delay is a lost decision |
| Ops dashboard of open support tickets | About 5 minutes; people check it during shifts | Incremental batch every 5 minutes, or micro-batch if a stream already exists | Minutes are actionable, logic is simple, exactness is not critical |
| Monthly revenue for finance | Next morning, but must reconcile to the ledger | Daily batch with reconciliation checks | Exactness and auditability matter more than freshness |

For the fraud case, the same transactions should also land in the lakehouse and feed a daily batch that recomputes features and checks the streaming results, which keeps one source of events and lets the batch path catch streaming errors.

### Example 4: a latency budget

Product wants an "orders in the last hour" tile that is at most 10 minutes stale.

- Source to Kafka via CDC: under 10 seconds.
- Kafka to the lakehouse bronze table: a streaming job committing every minute, so up to about 1 minute.
- Bronze to the gold aggregate: an incremental batch every 5 minutes, so up to 5 minutes plus about 1 minute of run time.
- Dashboard cache: 2 minutes.
- Worst case: about $0.2 + 1 + 6 + 2 \approx 9.2$ minutes, inside the 10-minute target with little margin.

The largest hop is the 5-minute batch, so that is the knob if the target tightens; making ingestion faster than its current 1 minute would buy almost nothing.

## Pitfalls

- Building a streaming pipeline for a dashboard that people read once a day.
- Measuring freshness at one hop and promising it end to end.
- Shrinking a batch interval below the point where per-run overhead exceeds an always-on job.
- Using a strict high-water mark on a source-written timestamp, which silently drops rows that commit late.
- Incremental loads without idempotent writes, so a lookback or a rerun creates duplicates.
- Choosing streaming without a plan for state growth, schema changes in stateful jobs, or replay.
- Maintaining separate batch and streaming implementations of the same business logic without testing that they agree.
- Ignoring the small files and snapshots that frequent commits create in lakehouse tables.

## Interview questions

> [!question]- arch-bvs-first-question | What is the first question to ask when someone says they need real-time data?
> What action the consumer takes with it and how quickly that action happens.
> The required latency comes from the decision and the cost of staleness, not from what the technology can do.

> [!question]- arch-bvs-cost-of-latency | Where does the extra cost of lower latency come from?
> Always-on compute sized for peak, per-run overhead paid more often, state management, late-data handling, exactly-once sinks and 24/7 operations.
> Downstream, frequent commits also create small files that need compaction.

> [!question]- arch-bvs-crossover | Why can a 2-minute batch schedule cost more than a streaming job?
> Each batch run pays fixed startup, planning and commit overhead, which is multiplied by the number of runs.
> Below a certain interval, keeping compute warm in an always-on job is cheaper than paying that overhead hundreds of times a day.

> [!question]- arch-bvs-incremental | What is incremental batch and why is it often the right answer?
> A scheduled job that processes only rows new or changed since the last run.
> It delivers minutes-level freshness with batch's simple operations: discrete runs, retries and backfills.

> [!question]- arch-bvs-hwm-trap | Why can a high-water mark on a source timestamp lose data, and how do you fix it?
> Rows can commit with timestamps earlier than the recorded mark, for example from long transactions or clock skew, and a strict filter never selects them.
> Re-read a lookback window before the mark on every run and write idempotently, with the window sized from measured lateness.

> [!question]- arch-bvs-end-to-end | A team built a streaming job but the dashboard is still an hour stale. What is the likely cause?
> Another hop dominates, such as an hourly connector, an hourly model build or a dashboard cache.
> Freshness is end to end, so budget latency per hop and fix the largest one.

> [!question]- arch-bvs-available-now | What does Spark's available-now trigger give you?
> Streaming code run as a batch: it processes all data available at start, possibly in several micro-batches, then stops.
> It enables incremental batch on a schedule with the same code and checkpoints as a streaming job.

> [!question]- arch-bvs-design-review | What should you bring to a design review to defend a batch or streaming choice?
> The latency requirement and its owner, a per-hop latency budget, a cost estimate with stated assumptions, the failure and replay story, and the trigger to revisit.
> These make the choice falsifiable instead of a matter of taste.

## Further reading

- Tyler Akidau, Slava Chernyak and Reuven Lax, *Streaming Systems* (O'Reilly, 2018), chapter 1 - bounded and unbounded data and what streaming really requires.
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), chapters 10 and 11 - batch and stream processing compared.
- Spark documentation, [Structured Streaming triggers](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html) and [Real-time Mode](https://spark.apache.org/docs/latest/streaming/real-time-mode.html).
- Snowflake documentation, [Dynamic tables](https://docs.snowflake.com/en/user-guide/dynamic-tables-about) - declarative incremental refresh with a target lag.
- [Spark Structured Streaming](../09-Stream-Processing/09-Spark-Structured-Streaming.md) and [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md).
- [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) - the estimation habits used in Example 1.
