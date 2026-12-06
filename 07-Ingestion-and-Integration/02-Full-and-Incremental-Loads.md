---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [ingestion-patterns, dml-merge-and-upserts]
est_hours: 2
aliases: [Incremental load, High-water mark, Watermark extraction, Delta load]
sources: [Reis and Housley - Fundamentals of Data Engineering ch. 7, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 19 (ETL subsystems), PostgreSQL documentation - Concurrency Control https://www.postgresql.org/docs/current/mvcc.html, DuckDB documentation - MERGE INTO https://duckdb.org/docs/stable/sql/statements/merge_into, Examples executed on DuckDB v2.0.1]
---

# Full and Incremental Loads

## TL;DR

- A full load re-reads the whole source and replaces the target; it is self-healing and simple, and its cost grows with table size, not with change volume.
- A high-water-mark incremental load reads rows whose `updated_at` (or sequence) is past the last value seen, which is cheap but silently misses late-committing rows, hard deletes and rows written by skewed clocks.
- Make incremental loads safe with an overlap (lookback) window plus an idempotent upsert, so re-reading rows is harmless and nothing near the boundary is skipped.
- Pick the load strategy per table: append for immutable events, upsert for mutable entities, partition overwrite for date-scoped facts, full reload for small or delete-heavy tables.
- When an incremental design needs more than a timestamp to be correct, the real answer is usually [Change Data Capture](03-Change-Data-Capture.md).

## Learning objectives

- Implement high-water-mark incremental extraction with a persisted watermark.
- Handle updates, hard deletes and clock skew in incremental loads.
- Compare append, upsert and partition-overwrite load strategies and their rerun behavior.
- Decide when a full reload is the right answer.

## Core concepts

### Why incremental loads exist

A full load costs time proportional to the table, every run.
A 2-billion-row orders table where 0.1% of rows change per day spends 99.9% of each full extraction re-reading unchanged data, loading the source database and paying network and warehouse costs for nothing.
An incremental load moves only the changed slice, so cost tracks change volume.
The price is correctness risk: the load is now only as good as its change signal.

### The high-water-mark pattern

```mermaid
sequenceDiagram
    participant S as Source table
    participant E as Extractor
    participant St as State store
    participant T as Target
    E->>St: read watermark W for stream
    E->>S: SELECT * WHERE updated_at > W - overlap
    S-->>E: changed rows
    E->>T: MERGE on primary key (idempotent)
    E->>St: W := max(updated_at) of the batch
```

The watermark is the largest change-signal value already loaded, stored durably outside the run (a state table, the orchestrator's state store, or the target table's own `max(updated_at)`).
Each run selects rows past the watermark, upserts them and advances the watermark only after the target write committed.
Advancing it first means a crash between the two steps loses a window forever; advancing it after means a crash causes a re-read, which an idempotent write absorbs.
That ordering rule, "commit data, then commit position", is the same one consumers of a log follow, and it is why every incremental load must tolerate duplicates.

### The change signal and how it lies

A watermark is correct only if every change becomes visible with a signal value greater than the current watermark.
Three ordinary situations break that assumption.

**Late-committing transactions.**
An `updated_at` default or trigger is evaluated when the statement runs, but other sessions only see the row when its transaction commits.
In PostgreSQL's [MVCC](https://www.postgresql.org/docs/current/mvcc.html), a transaction that sets `updated_at = 10:04` and commits at 10:06 is invisible to an extraction at 10:05 that then advances the watermark to 10:05.
The next run asks for `updated_at > 10:05` and skips the row forever.
Auto-increment ids have the same problem: sequence values are handed out at insert time and committed in a different order, so a lower id can appear after a higher one was loaded.

**Ties at the boundary.**
With `>` and a watermark equal to `max(updated_at)`, any row that commits later with exactly that timestamp is skipped.
Switching to `>=` re-reads the boundary rows every run, which is fine only if the write is idempotent.

**Clock skew.**
When application servers, not the database, set `updated_at`, a server whose clock runs two minutes slow writes values in the past.
Rows from that server look older than the watermark the moment they are written.
Prefer database-assigned timestamps (`DEFAULT now()` or a trigger) and keep the database clock disciplined; see [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md).

The standard remedy covers all three: subtract an **overlap window** from the watermark, larger than the longest plausible transaction plus clock error, and make the load an upsert keyed on the primary key with a "newer wins" guard.
The overlap trades a little re-read work for correctness, and the guard keeps a re-read old version from overwriting a newer one.
For PostgreSQL sources specifically, the transaction id in `xmin` can serve as a change signal, but wraparound and replica behavior make it a specialist tool rather than a default.

### Hard deletes

A deleted row has no `updated_at` to select, so a watermark load never sees it.
The options, from cheapest to most complete:

| Approach | How it works | Cost and limits |
| :--- | :--- | :--- |
| Soft deletes in the source | Application sets `deleted_at` instead of deleting | Requires source changes; rows still occupy space |
| Periodic key reconciliation | Extract all primary keys, anti-join with the target, delete or flag the missing | One narrow full scan per period; deletes are late by up to the period |
| Full reload | Replace the table | Correct by construction, expensive for large tables |
| Log-based CDC | Read delete events from the database log | Most complete; needs log access, see [Change Data Capture](03-Change-Data-Capture.md) |

Key reconciliation is usually the pragmatic middle: primary keys are narrow, so extracting them is far cheaper than extracting full rows, and it doubles as a completeness check.

### Load strategies on the target side

How you write matters as much as how you extract, because it decides what a rerun does.
The SQL for each is owned by [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md); here is when to use which.

| Strategy | Use for | Rerun behavior | Watch out for |
| :--- | :--- | :--- | :--- |
| Append | Immutable events and logs | Duplicates unless deduplicated by event id | At-least-once sources always need a dedup key |
| Upsert (MERGE on key) | Mutable entities: customers, orders | Idempotent | Needs a unique key in the source batch; cost of updates in columnar storage |
| Partition overwrite (delete-insert or `INSERT OVERWRITE`) | Facts scoped by date or another partition | Idempotent per partition | Late rows for other partitions are not picked up |
| Full reload with atomic swap | Small tables, delete-heavy tables, sources with no change signal | Idempotent | Cost; build into a new table and swap so readers never see a half-loaded table |

### When a full reload is the right answer

Incremental loading is an optimization, and optimizations need a reason.
Reload in full when the table is small enough that a full read is cheap (a few million narrow rows usually is), when the source has no trustworthy change signal, when hard deletes matter and CDC is not available, or when you need a periodic correctness reset for an incremental pipeline that might have drifted.
Many teams run incremental loads hourly and a full reload or key reconciliation weekly, which bounds how long any drift can survive.
Always build the reload into a staging table and swap atomically (rename, `CREATE OR REPLACE ... AS`, or a table-format snapshot commit), so a failed reload leaves the old data in place.

### Incremental loads in transformation tools

The same ideas appear one layer up: dbt incremental models select rows newer than the target's maximum and merge them, with the same lookback and late-data concerns.
[dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md) owns that tool's strategies; the reasoning in this note carries over unchanged.

## Worked examples

All examples ran on DuckDB v2.0.1.

### Example 1: the strict-watermark miss and the overlap fix

```sql
CREATE TABLE src_orders (order_id INT PRIMARY KEY, status VARCHAR, amount DECIMAL(10,2), updated_at TIMESTAMP);
INSERT INTO src_orders VALUES
 (1,'placed',  10.00,'2026-03-01 10:00:00'),
 (2,'placed',  20.00,'2026-03-01 10:05:00'),
 (3,'placed',  30.00,'2026-03-01 10:05:00');
CREATE TABLE tgt_orders (order_id INT PRIMARY KEY, status VARCHAR, amount DECIMAL(10,2), updated_at TIMESTAMP);
CREATE TABLE etl_state (stream VARCHAR PRIMARY KEY, high_water TIMESTAMP);
INSERT INTO etl_state VALUES ('orders', TIMESTAMP '1970-01-01');

-- run 1: extract with strict >, upsert, advance the watermark to the batch maximum
CREATE TEMP TABLE batch AS SELECT * FROM src_orders
WHERE updated_at > (SELECT high_water FROM etl_state WHERE stream='orders');
MERGE INTO tgt_orders t USING batch s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET status = s.status, amount = s.amount, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT VALUES (s.order_id, s.status, s.amount, s.updated_at);
UPDATE etl_state SET high_water = (SELECT max(updated_at) FROM batch) WHERE stream='orders';
```

The watermark is now `2026-03-01 10:05:00`.
Then a transaction that stamped its row at 10:04 commits late, another commits with exactly 10:05, and order 1 is updated normally:

```sql
INSERT INTO src_orders VALUES (4,'placed',40.00,'2026-03-01 10:04:00'), (5,'placed',50.00,'2026-03-01 10:05:00');
UPDATE src_orders SET status='shipped', updated_at='2026-03-01 11:00:00' WHERE order_id=1;
```

A naive second run with `updated_at > high_water` extracts only one row:

| order_id | status | updated_at |
| ---: | :--- | :--- |
| 1 | shipped | 2026-03-01 11:00:00 |

Orders 4 and 5 will never be loaded.
The safe run subtracts a 10-minute overlap and merges with a newer-wins guard:

```sql
CREATE TEMP TABLE batch AS SELECT * FROM src_orders
WHERE updated_at > (SELECT high_water - INTERVAL 10 MINUTE FROM etl_state WHERE stream='orders');
MERGE INTO tgt_orders t USING batch s ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET status = s.status, amount = s.amount, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT VALUES (s.order_id, s.status, s.amount, s.updated_at);
UPDATE etl_state SET high_water = (SELECT max(updated_at) FROM batch) WHERE stream='orders';
```

It re-reads orders 2 and 3, which is harmless, and picks up 4 and 5:

| order_id | status | amount | updated_at |
| ---: | :--- | ---: | :--- |
| 1 | shipped | 10.00 | 2026-03-01 11:00:00 |
| 2 | placed | 20.00 | 2026-03-01 10:05:00 |
| 3 | placed | 30.00 | 2026-03-01 10:05:00 |
| 4 | placed | 40.00 | 2026-03-01 10:04:00 |
| 5 | placed | 50.00 | 2026-03-01 10:05:00 |

Running the same `MERGE` a second time leaves 5 rows totalling 150.00, so a retried run is safe.
The overlap must exceed the longest transaction plus clock error you expect; measure the gap between `updated_at` and commit time if the source can expose it, and alert when rows arrive older than the overlap.

### Example 2: hard deletes need a key comparison

After `DELETE FROM src_orders WHERE order_id = 2`, the watermark query returns 0 rows, because nothing has a new `updated_at`.
Comparing full key sets finds it:

```sql
SELECT t.order_id AS deleted_in_source
FROM tgt_orders t ANTI JOIN src_orders s USING (order_id)
ORDER BY 1;
```

| deleted_in_source |
| ---: |
| 2 |

In production the source side of this anti-join is a key-only extract landed in the warehouse, not a cross-database join.

### Example 3: append versus partition overwrite on a retry

An orchestrator retries the load of partition `2026-03-02` after a timeout, but the first attempt had actually committed.

```sql
-- append: run twice
INSERT INTO fact_append SELECT * FROM events_src WHERE event_date = DATE '2026-03-02';
INSERT INTO fact_append SELECT * FROM events_src WHERE event_date = DATE '2026-03-02';

-- delete-insert in one transaction: run twice
BEGIN;
DELETE FROM fact_overwrite WHERE event_date = DATE '2026-03-02';
INSERT INTO fact_overwrite SELECT * FROM events_src WHERE event_date = DATE '2026-03-02';
COMMIT;
```

| strategy | n_rows | clicks |
| :--- | ---: | ---: |
| append | 4 | 14 |
| delete-insert | 2 | 7 |

The source partition has 2 rows and 7 clicks.
Append doubled it; delete-insert in a single transaction is idempotent because the second run replaces exactly what the first wrote.

## Pitfalls

- Advancing the watermark before the target write commits, so a crash between the two loses a window permanently.
- Using `max(updated_at)` with a strict `>` and no overlap, which misses late-committing transactions and boundary ties.
- Trusting `updated_at` set by application servers with unsynchronized clocks.
- Treating auto-increment ids as a safe append-only watermark; ids commit out of order under concurrency.
- Never reconciling keys, so hard deletes accumulate as phantom rows in the warehouse.
- An overlap window with a plain `INSERT`, which turns every re-read into duplicates.
- A newer-wins guard missing from the upsert, so a re-read old version overwrites a newer one loaded by a parallel run.
- A full reload written directly into the live table, so readers see an empty or half-loaded table while it runs.
- Incremental loads with no periodic full check, so drift from any of the above lives forever.

## Interview questions

> [!question]- ingest-loads-late-commit | Why can a high-water-mark load on updated_at miss rows even when every row has a correct updated_at?
> `updated_at` is assigned when the statement runs, but the row becomes visible only when its transaction commits.
> A transaction that commits after the extraction ran, with a timestamp below the new watermark, is never selected again.
> Use an overlap window with an idempotent upsert, or read the commit-ordered log with CDC.

> [!question]- ingest-loads-watermark-order | In what order must an incremental job write data and advance its watermark, and why?
> Commit the data first, then advance the watermark.
> A crash in between then causes a harmless re-read instead of a permanently skipped window.
> This is why incremental loads must be idempotent.

> [!question]- ingest-loads-hard-deletes | How do you capture hard deletes when the source only offers an updated_at column?
> Periodically extract all primary keys and anti-join them against the target to find missing rows.
> Alternatives are soft deletes in the source, a full reload, or log-based CDC, which sees delete events directly.

> [!question]- ingest-loads-overlap-size | How do you size the overlap window of an incremental load?
> Make it larger than the longest plausible transaction duration plus the worst clock error of whatever sets the timestamp.
> Measure late rows that arrive older than the watermark and alert when they exceed the overlap.

> [!question]- ingest-loads-strategy-choice | Which load strategy fits immutable click events, a customers table and a daily sales fact?
> Click events: append with event-id deduplication.
> Customers: upsert on the primary key with a newer-wins guard.
> Daily sales: partition overwrite of the affected dates, which is idempotent per partition.

> [!question]- ingest-loads-full-reload | When is a full reload better than an incremental load?
> When the table is small, the source has no reliable change signal, deletes matter and CDC is unavailable, or you need a periodic reset of incremental drift.
> Build it into a staging table and swap atomically so readers never see a partial table.

> [!question]- ingest-loads-autoincrement | Why is an auto-increment id not a safe watermark for an append-only table?
> Sequence values are allocated at insert time but transactions commit in a different order.
> A lower id can become visible after a higher id was already loaded, so `id > max_loaded` skips it.

> [!question]- ingest-loads-newer-wins | Why add a "newer wins" condition to the MERGE of an overlapping incremental load?
> The overlap and parallel or retried runs can deliver an older version of a row after a newer one was loaded.
> Updating only when the incoming `updated_at` is at least the stored one keeps the target monotonic.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), chapter 19 - the ETL subsystems, including change data capture and delete detection.
- PostgreSQL documentation, [Concurrency Control](https://www.postgresql.org/docs/current/mvcc.html) - why uncommitted rows are invisible to the extractor.
- DuckDB documentation, [MERGE INTO](https://duckdb.org/docs/stable/sql/statements/merge_into) - the upsert syntax used in the examples.
- [Change Data Capture](03-Change-Data-Capture.md) - reading the commit-ordered log instead of trusting timestamps.
- [Backfills and Reprocessing](10-Backfills-and-Reprocessing.md) - reloading history safely once an incremental pipeline has drifted.
