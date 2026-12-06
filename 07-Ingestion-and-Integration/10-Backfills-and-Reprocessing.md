---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [delivery-semantics-and-idempotency, full-and-incremental-loads]
est_hours: 2
aliases: [Backfill, Reprocessing, Historical reload, Replay]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 10 and ch. 11, Maxime Beauchemin - Functional Data Engineering (2018), Apache Airflow 3.4 documentation - Backfill https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html, Examples executed on DuckDB v2.0.1]
---

# Backfills and Reprocessing

## TL;DR

- A backfill recomputes historical partitions: after a bug fix, a new column, a late source, a new consumer or a lost load; it is routine work and should be a routine, scripted operation.
- Backfills are safe only when each partition's output is a deterministic function of its inputs and is written with replace semantics, so re-running a partition any number of times yields the same result.
- Plan by partition and bound everything: concurrent partitions, warehouse capacity, source rate limits and the blast radius on downstream consumers.
- Make backfills observable with a per-partition log of what ran, when, with which code version, and how many rows it wrote, so a stopped backfill can resume and a finished one can be audited.
- A backfill is finished when reconciliation says so, not when the jobs say success: compare per-partition counts, sums or key sets with the source of truth.

## Learning objectives

- Plan backfills by partition with bounded resource use.
- Make reprocessing idempotent and observable.
- Coordinate backfills with downstream consumers.
- Verify backfill completeness with reconciliation.

## Core concepts

### Why backfills happen

| Trigger | What is recomputed | Typical scope |
| :--- | :--- | :--- |
| Bug fix in transformation logic | Every partition the bug touched | Days to years |
| New column or metric | All history, so the column is not NULL before launch | Full history |
| Late or corrected source data | Partitions the corrections belong to | Recent days, sometimes months |
| A load that failed or was skipped | The missing partitions | A few partitions |
| New pipeline or new consumer | History from the source's start | Full history |
| Source system restatement | Periods the source restated | Often a fiscal month or quarter |

Because they are routine, a pipeline that cannot be backfilled safely is not finished.
The test is simple: can you rerun any past partition today, without manual steps, and get the right answer?

### The precondition: functional, partitioned pipelines

Backfills are cheap to reason about when every task is a pure function of its inputs that overwrites one output partition.
Maxime Beauchemin's "functional data engineering" essay states the discipline: partitions are immutable values, tasks are idempotent and deterministic, and history is recomputed rather than patched.
Concretely:

- **Parameterize by the partition, never by "now".**
  A task for `2026-03-01` reads inputs for that date and writes the `2026-03-01` output, whatever day it runs.
  Calls to `now()`, `CURRENT_DATE` or "the latest snapshot" inside the logic make reruns return different answers.
- **Replace, do not append.**
  Delete-insert or `INSERT OVERWRITE` of the target partition in one transaction, so a rerun replaces exactly what the earlier run wrote; see [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) and [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md).
- **Read dimensions as of the partition.**
  A backfill of 2024 that joins to today's customer attributes rewrites history with current values; join to the version valid at the event time, as [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) explains.
- **Keep raw inputs.**
  You can only recompute what you still have; raw landing retention, from [Ingestion Patterns](01-Ingestion-Patterns.md), sets the maximum backfill horizon.

[Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) owns the general theory; the rest of this note is about running backfills in practice.

### Planning: scope, order and budget

```mermaid
flowchart TD
    A[Define scope: which outputs, which partitions, why] --> B[Map downstream: who reads these partitions]
    B --> C[Dry run one partition, compare with current output]
    C --> D[Estimate cost and duration at chosen concurrency]
    D --> E[Choose release strategy: in place or shadow and swap]
    E --> F[Run in bounded waves, logging each partition]
    F --> G[Reconcile every partition]
    G -->|mismatch| F
    G -->|all match| H[Publish, notify consumers, close the backfill]
```

**Scope.**
List the exact partitions and every downstream table that depends on them; a fix to a staging model usually means backfilling everything downstream of it too, in dependency order.
Orchestrators can compute this closure for you (asset lineage in Dagster, downstream clearing in Airflow), which is one reason to model dependencies explicitly, see [Scheduling, Backfills and Dependencies](../10-Orchestration/07-Scheduling-Backfills-and-Dependencies.md).

**Order.**
Most recent first when consumers care about recent data and can wait for history; oldest first when partitions depend on the previous one (running balances, cumulative snapshots, SCD2 chains), because those cannot be computed out of order.

**Budget.**
Duration with bounded concurrency is approximately:

$$T \approx \left\lceil \frac{\text{partitions}}{\text{concurrency}} \right\rceil \times \text{time per partition}$$

assuming partitions are similar in cost.
Concurrency is capped by the scarcest resource: warehouse slots or credits, cluster executors, source API quotas, or the orchestrator's own limits.
A backfill that saturates the warehouse delays every production job sharing it, so run backfills in a separate pool, queue or warehouse with lower priority, or outside the daily batch window.

### Running: waves, logs and resumability

Run partitions in bounded waves and log each one:

| Column | Purpose |
| :--- | :--- |
| `backfill_id` | Groups all work for one backfill |
| `partition_key` | The partition processed |
| `code_version` | Git commit or deployment version that produced the output |
| `status`, `started_at`, `finished_at` | Progress, and resumption after interruption |
| `rows_written`, control totals | Input to reconciliation |

With the log, a backfill interrupted after 400 of 730 partitions resumes from the first partition without a `success` row, and an auditor can answer "which code produced March 2025?" months later.
Orchestrator-native backfills (Airflow 3's scheduler-managed backfills with `--max-active-runs` and `--reprocess-behavior`, Dagster partition backfills) give you the waves and run history; you still own idempotent writes and reconciliation.

### Coordinating with consumers

A backfill rewrites data people are reading.
Two release strategies:

- **In place.**
  Overwrite production partitions one by one.
  Simple and cheap, but readers see a mix of old and new logic while it runs, and a dashboard refreshed mid-backfill can show a discontinuity.
  Acceptable for small corrections and for partitions nobody is actively reading.
- **Shadow and swap.**
  Write the backfilled history to a parallel table or a table-format branch, reconcile it there, then swap atomically (a view switch, table rename, or a snapshot or branch publish in Iceberg or Delta).
  Readers see old data until the swap and new data after it, never a mix.
  This is [write-audit-publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) applied to history, and it is the default for large or high-visibility backfills.

Either way, announce scope and timing to consumers, pause or reschedule downstream jobs that would read half-updated inputs, and tell reverse-ETL and ML feature consumers explicitly: they may have copied the old values out of the warehouse.

### Reprocessing streams

In streaming systems, reprocessing means replaying a retained log through corrected code, the Kappa approach in [Lambda and Kappa Architectures](../06-Data-Architecture/06-Lambda-and-Kappa-Architectures.md): start a new consumer group or job version from an earlier offset, write to a new output, and switch readers when it catches up.
The same rules apply: deterministic logic (event time, not processing time), idempotent sinks, and a cutover only after reconciliation.
The horizon is the log's retention, so long-range stream reprocessing usually reads from the lake copy of the stream instead.

### Proving completeness

A backfill whose jobs all succeeded can still be wrong: a partition filtered to zero rows, a join that silently dropped keys, an upstream that was itself incomplete.
Reconcile every backfilled partition against an independent source of truth with control totals (row counts, sums of key measures, distinct key counts, or hashes of key sets) and mark the backfill complete only when every partition matches.
[Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) owns the reconciliation techniques; Example 1 applies them to a backfill.

## Worked examples

### Example 1: repairing a missing and a doubled partition, then proving it

A daily revenue table was loaded by a buggy job that skipped `2026-03-03` and appended `2026-03-04` twice.
Raw events are the source of truth.
A reconciliation macro compares per-partition source revenue with the target and classifies each partition (DuckDB v2.0.1):

```sql
CREATE MACRO recon() AS TABLE
WITH expected AS (SELECT event_date, sum(amount) AS src_revenue FROM raw_events GROUP BY ALL),
     actual   AS (SELECT event_date, sum(revenue) AS tgt_revenue, count(*) AS tgt_rows FROM daily_revenue GROUP BY ALL)
SELECT e.event_date, e.src_revenue, a.tgt_revenue, coalesce(a.tgt_rows, 0) AS tgt_rows,
       CASE WHEN a.tgt_rows IS NULL THEN 'MISSING'
            WHEN a.tgt_rows > 1 THEN 'DUPLICATED'
            WHEN a.tgt_revenue <> e.src_revenue THEN 'MISMATCH'
            ELSE 'OK' END AS verdict
FROM expected e LEFT JOIN actual a USING (event_date)
ORDER BY e.event_date;
FROM recon();
```

| event_date | src_revenue | tgt_revenue | tgt_rows | verdict |
| :--- | ---: | ---: | ---: | :--- |
| 2026-03-01 | 1406 | 1406 | 1 | OK |
| 2026-03-02 | 1399 | 1399 | 1 | OK |
| 2026-03-03 | 1404 | NULL | 0 | MISSING |
| 2026-03-04 | 1396 | 2792 | 2 | DUPLICATED |
| 2026-03-05 | 1401 | 1401 | 1 | OK |

The backfill runs one transaction per partition, replacing it and logging the result; this block was executed for each of the five dates:

```sql
BEGIN;
DELETE FROM daily_revenue WHERE event_date = DATE '2026-03-04';
INSERT INTO daily_revenue
SELECT event_date, count(DISTINCT user_id), sum(amount), 'backfill-7'
FROM raw_events WHERE event_date = DATE '2026-03-04' GROUP BY event_date;
INSERT INTO backfill_log
SELECT 'backfill-7', DATE '2026-03-04', count(*), 'success'
FROM daily_revenue WHERE event_date = DATE '2026-03-04';
COMMIT;
```

Reconciliation afterwards:

| event_date | src_revenue | tgt_revenue | tgt_rows | verdict |
| :--- | ---: | ---: | ---: | :--- |
| 2026-03-01 | 1406 | 1406 | 1 | OK |
| 2026-03-02 | 1399 | 1399 | 1 | OK |
| 2026-03-03 | 1404 | 1404 | 1 | OK |
| 2026-03-04 | 1396 | 1396 | 1 | OK |
| 2026-03-05 | 1401 | 1401 | 1 | OK |

| run_id | partitions | rows_written |
| :--- | ---: | ---: |
| backfill-7 | 5 | 5 |

Rewriting the three partitions that were already correct changed nothing, which is the point of replace semantics: the backfill did not need to know which partitions were broken, and running it twice would also change nothing.
The log row for each partition is written in the same transaction as the data, so the log never claims a partition that was rolled back.

### Example 2: budgeting a two-year backfill

A bug fix requires recomputing 730 daily partitions of a fact table.
One partition takes about 6 minutes on a dedicated warehouse, and the warehouse comfortably runs 8 partitions concurrently without queuing.
$\lceil 730 / 8 \rceil = 92$ waves, so $92 \times 6 = 552$ minutes, about 9.2 hours.
Running it in the shared production warehouse during the 01:00 to 06:00 batch window would push the daily jobs past their deadline, so it runs in a separate warehouse during the day, most recent partitions first so the last 90 days are correct by early afternoon.
The fact table feeds a monthly finance report, so the backfill writes to a shadow table and swaps after all 730 partitions reconcile.

### Example 3: the backfill that was not idempotent

A team backfills a `user_lifetime_value` table whose job computes "revenue to date" with `WHERE order_date <= CURRENT_DATE`.
Every backfilled partition gets today's lifetime value instead of the value as of its partition date, so a year of history becomes a flat line.
The fix is to parameterize by the partition: `WHERE order_date <= :partition_date`, and to add a regression test that recomputes a past partition and compares it with a stored golden value.

## Pitfalls

- Backfilling with logic that reads `now()`, the latest dimension snapshot or "current" configuration, so history is rewritten with today's values.
- Appending during a backfill, so every rerun or retry duplicates data.
- Unbounded concurrency that starves production jobs or exhausts a source's rate limit.
- Backfilling a table but not the tables downstream of it.
- Out-of-order backfills of partitions that depend on their predecessor.
- In-place rewrites of high-visibility tables with no announcement, so consumers see unexplained jumps mid-run.
- No per-partition log, so an interrupted backfill restarts from the beginning and nobody can say which code produced which month.
- Declaring success from job status without reconciliation.
- Forgetting that reverse-ETL syncs and feature stores copied the old values and must be refreshed too.

## Interview questions

> [!question]- ingest-backfill-precondition | What must be true of a pipeline before it can be backfilled safely?
> Each task must be a deterministic function of its partition's inputs and overwrite exactly one output partition.
> No `now()` or latest-snapshot dependencies, replace rather than append, dimensions read as of the partition, and raw inputs still retained.

> [!question]- ingest-backfill-duration | How long does a 730-partition backfill take at 8 concurrent partitions and 6 minutes each?
> 92 waves of 6 minutes, about 552 minutes or 9.2 hours.
> Concurrency is limited by the scarcest shared resource, not by the orchestrator's maximum.

> [!question]- ingest-backfill-order | When must a backfill run oldest partition first?
> When each partition depends on the previous one, such as running balances, cumulative snapshots or SCD2 chains.
> Independent partitions can run newest first so recent data is correct sooner.

> [!question]- ingest-backfill-shadow | When would you backfill into a shadow table and swap instead of rewriting in place?
> For large or high-visibility backfills, where readers must never see a mix of old and new logic.
> The shadow copy is reconciled first and published atomically.

> [!question]- ingest-backfill-completeness | All backfill jobs succeeded. How do you know the backfill is complete?
> Reconcile every partition against an independent source of truth with counts, sums or key-set hashes.
> Only when all partitions match is the backfill done; job status proves nothing about content.

> [!question]- ingest-backfill-log | What should a backfill log record per partition, and why?
> The backfill id, partition, code version, status, timestamps, rows written and control totals.
> It enables resumption, auditability of which code produced which data, and reconciliation.

> [!question]- ingest-backfill-stream | How do you reprocess a streaming pipeline after a logic bug?
> Replay the retained log from an earlier offset through the corrected job into a new output, using event time and an idempotent sink.
> Switch readers after it catches up and reconciles; beyond log retention, replay from the lake copy.

> [!question]- ingest-backfill-downstream | What is commonly forgotten after backfilling a warehouse table?
> Downstream tables built from it, and systems that copied the old values out, such as reverse-ETL syncs, caches and feature stores.

## Further reading

- Maxime Beauchemin, "Functional Data Engineering: a modern paradigm for batch data processing" (2018) - immutable partitions and idempotent tasks as the basis for reprocessing.
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapters 10 and 11 - recomputation from immutable inputs in batch and streaming systems.
- Apache Airflow documentation, [Backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html) - scheduler-managed backfills and reprocess behavior.
- [Scheduling, Backfills and Dependencies](../10-Orchestration/07-Scheduling-Backfills-and-Dependencies.md) - running backfills through an orchestrator.
- [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) - reconciliation and atomic publication.

## Related in the library

- [The-Quant-Prep: EOD Risk Batch](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/13-EOD-Risk-Batch.md) - applied in finance: rerunning an end-of-day batch for a late trade.
- [The-Quant-Prep: Trade Representation and Lifecycle](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/02-Trade-Representation-and-Lifecycle.md) - applied in finance: reproducing a month-end run after a back-dated correction.
