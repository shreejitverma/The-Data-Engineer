---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [joins-deep-dive]
est_hours: 2.5
aliases: [Upsert, MERGE INTO, ON CONFLICT, Partition overwrite, Delete-insert]
sources: [DuckDB documentation - INSERT Statement https://duckdb.org/docs/stable/sql/statements/insert, DuckDB documentation - MERGE INTO Statement https://duckdb.org/docs/stable/sql/statements/merge_into, DuckDB blog - Announcing DuckDB 1.4.0 LTS (2025-09-16) https://duckdb.org/2025/09/16/announcing-duckdb-140, PostgreSQL documentation - MERGE https://www.postgresql.org/docs/current/sql-merge.html, PostgreSQL documentation - INSERT https://www.postgresql.org/docs/current/sql-insert.html, PostgreSQL 15 and 17 release notes https://www.postgresql.org/docs/release/17.0/, Delta Lake documentation - Selective overwrite https://docs.delta.io/latest/delta-batch.html, ISO/IEC 9075-2 SQL:2003 and SQL:2008 (MERGE), Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# DML, MERGE and Upserts

## TL;DR

- Every load a pipeline runs must be safe to rerun: a retried plain `INSERT` duplicates data, while a keyed upsert, a `MERGE` or an atomic delete-insert of a partition converges to the same result.
- `INSERT ... ON CONFLICT` needs a primary key or unique constraint and resolves one row at a time; `MERGE` joins a whole source to the target on any condition and can insert, update and delete in one statement.
- `MERGE` requires at most one source row per target row; deduplicate the source with `QUALIFY ROW_NUMBER() ... = 1` before merging, because engines disagree on whether duplicates raise an error or silently pick a row.
- Match keys must be non-nullable or compared with `IS NOT DISTINCT FROM`, otherwise `NULL` keys never match and every rerun inserts them again.
- In columnar and file-based table formats an update rewrites whole files or writes delete markers, so a small `MERGE` into a large table can cost as much as rewriting the touched partitions; prefer partition overwrite when the batch is a whole partition.

## Learning objectives

- Write INSERT, UPDATE, DELETE and INSERT ... ON CONFLICT statements, including guards against stale and duplicate input.
- Write MERGE statements and explain their matching rules, clause ordering and the cardinality pitfall.
- Implement idempotent loads with delete-insert, partition overwrite and MERGE, and choose between them.
- Explain the cost of updates in columnar and immutable storage and how it shapes load design.

## Core concepts

### Why DML design matters in pipelines

An application issues DML one request at a time and relies on transactions for correctness.
A pipeline issues DML in batches, gets retried by an orchestrator after partial failure, and replays the same input during backfills.
The question is therefore not "does this statement change the right rows" but "does running it twice leave the same table as running it once".
That property is idempotency, defined in [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md); this note covers the SQL that achieves it.

The four statements and what each costs on a rerun:

| Statement | Effect | Idempotent on rerun |
| :--- | :--- | :--- |
| `INSERT INTO t SELECT ...` | appends rows | no: duplicates every row |
| `INSERT ... ON CONFLICT DO UPDATE` | insert or update by unique key | yes, if the key is unique and non-null |
| `MERGE INTO t USING s ON ...` | insert, update or delete by any match condition | yes, if the source has one row per match key |
| `DELETE` partition, then `INSERT` it, in one transaction | replaces a slice | yes, if the delete predicate covers exactly what the insert writes |

`UPDATE` and `DELETE` with a fixed predicate are idempotent by themselves, but `UPDATE ... SET x = x + 1` is not, so avoid relative updates in anything that can be retried.

### INSERT ... ON CONFLICT

PostgreSQL's upsert syntax, which DuckDB and SQLite also accept, turns a unique-key violation into an update or a no-op.
The row that failed to insert is visible as the pseudo-table `EXCLUDED`.
Bulk-write mechanics and `RETURNING` on PostgreSQL are covered in The-Distinguished-Engineer (see Related in the library); the pipeline-specific points are these:

- The conflict target must be backed by a `PRIMARY KEY` or `UNIQUE` constraint; there is no upsert on an arbitrary predicate.
- A `WHERE` on the `DO UPDATE` branch implements a staleness guard, so a replayed old record cannot overwrite a newer one (Example 1).
- Two input rows with the same key in one statement behave differently by engine: PostgreSQL raises `ON CONFLICT DO UPDATE command cannot affect row a second time`, while DuckDB applies only one of them and does not guarantee which (Example 2).
- DuckDB's `INSERT OR REPLACE` and `INSERT OR IGNORE` are shorthands for `DO UPDATE` on every column and `DO NOTHING`.

### MERGE

`MERGE` entered the SQL standard in SQL:2003 and is the warehouse-native upsert: SQL Server, Oracle, Snowflake, BigQuery, Databricks and Spark with Delta or Iceberg all support it.
PostgreSQL added it in version 15, and version 17 added `WHEN NOT MATCHED BY SOURCE` and `RETURNING` with `merge_action()`.
DuckDB added `MERGE INTO` in 1.4.0 (September 2025), including `WHEN NOT MATCHED BY SOURCE` and `RETURNING merge_action`.

```mermaid
flowchart TD
    S[Source rows] --> J[Full outer join of source and target on the ON condition]
    T[Target rows] --> J
    J --> M{Pair type}
    M -->|source and target| A[WHEN MATCHED clauses]
    M -->|source only| B[WHEN NOT MATCHED BY TARGET clauses]
    M -->|target only| C[WHEN NOT MATCHED BY SOURCE clauses]
    A --> F[First clause whose AND condition is true fires]
    B --> F
    C --> F
    F --> X[UPDATE, DELETE, INSERT or nothing]
```

Rules that follow from the picture:

- Each row pair goes to the first `WHEN` clause of its kind whose extra `AND` condition is true; order specific clauses before general ones (Example 3 puts `AND src.qty = 0 THEN DELETE` before the plain `UPDATE`).
- A pair that matches no clause is left alone, so a missing branch is a silent no-op rather than an error.
- `WHEN NOT MATCHED BY SOURCE` sees every target row the source did not mention, so it must only be used when the source is a complete snapshot of the scope it is merged into; with an incremental batch it would delete or deactivate everything outside the batch.
- The standard requires that one target row is modified at most once; a source with two rows for the same key is a cardinality violation.

### The cardinality rule and what engines actually do

PostgreSQL 18.7 enforces the rule: a second update of the same target row raises `MERGE command cannot affect row a second time`.
DuckDB's documentation states that `MERGE INTO` raises an error when a target row matches several source rows, but the DuckDB v2.0.1 CLI used for this note ran the documentation's own example without error and kept the first source row (Example 4).
`UPDATE ... FROM` with duplicate matches is worse still: both engines silently apply one arbitrary source row, which is documented behavior.
The engineering conclusion is the same whatever the engine does: deduplicate the source to one row per key, with an explicit, deterministic rule for which row wins, before any `MERGE` or `UPDATE ... FROM`.
The dedup itself is a window function, covered in [Window Functions](07-Window-Functions.md) and, for late and duplicate records, in [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).

### Delete-insert and partition overwrite

When a batch is defined by a slice (one day, one tenant, one source file), the simplest idempotent load replaces the slice:

```sql
BEGIN;
DELETE FROM fct_orders WHERE order_date = DATE '2026-03-02';
INSERT INTO fct_orders SELECT * FROM src_orders WHERE order_date = DATE '2026-03-02';
COMMIT;
```

It needs no key, tolerates duplicates within the slice (they are rewritten as delivered), and reruns converge (Example 5).
It requires that the delete and the insert use the same predicate and run in one transaction, or readers see an empty slice between them.

Lake engines express the same idea without a transaction around two statements:

- Spark's `INSERT OVERWRITE ... PARTITION (...)` replaces partitions, and the `spark.sql.sources.partitionOverwriteMode` setting decides whether a dynamic overwrite replaces only the partitions present in the new data (`dynamic`) or every partition matching the static spec (`static`, the default).
- Delta Lake's `replaceWhere` atomically replaces the rows matching a predicate; it is available on DataFrames from Delta 1.1.0 and in SQL as `INSERT INTO ... REPLACE WHERE` from Delta 2.4.0.

Static overwrite with no partition spec truncates the whole table, which is the classic way a backfill of one day deletes a year.

### Why updates are expensive in columnar storage

A row store updates a row in place on its page, so cost is proportional to rows touched.
A column store keeps each column in compressed, immutable chunks (Parquet files, DuckDB row groups, warehouse micro-partitions), so changing one value means rewriting the chunk that holds it or recording a delete and appending a new version.
Open table formats expose that choice directly: copy-on-write rewrites every data file containing a changed row at write time, while merge-on-read writes small delete files or deletion vectors and pays at read time until compaction; see [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md).
Consequences for load design:

- Cost scales with files touched, not rows touched, so a `MERGE` of 1,000 rows scattered across every partition can rewrite the whole table.
- Add a partition or clustering predicate to the `ON` clause (for example `AND tgt.event_date >= DATE '2026-03-01'`) so the engine can prune target files before the join.
- When the batch is a whole partition, overwrite the partition instead of merging into it.
- Many small merges create many small files and delete files; schedule compaction, as described in [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).

### Choosing a load pattern

| Situation | Pattern | Why |
| :--- | :--- | :--- |
| Batch is a complete partition or day | partition overwrite or delete-insert | no key needed, cheapest rewrite, trivially idempotent |
| Keyed changes to an OLTP-style table | `INSERT ... ON CONFLICT` | uses the unique index, row-at-a-time, concurrency-safe in PostgreSQL |
| Keyed changes to a warehouse or lake table | `MERGE` with deduplicated source | set-based, supports deletes and conditional updates |
| Source is a full snapshot and deletions matter | `MERGE ... WHEN NOT MATCHED BY SOURCE` | detects rows that vanished upstream |
| Change history must be kept | SCD Type 2 merge | see [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) |
| Append-only events with replays | append plus downstream dedup, or merge on event id | events have no "update", only duplicates |

[Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md) covers how the batch boundaries themselves are chosen.

## Worked examples

All DuckDB examples run in the `duckdb` CLI v2.0.1; the PostgreSQL error messages come from PostgreSQL 18.7.

### Example 1: upsert with a staleness guard

```sql
CREATE TABLE dim_customer (
  customer_id INTEGER PRIMARY KEY,
  email       VARCHAR,
  tier        VARCHAR,
  updated_at  TIMESTAMP
);
INSERT INTO dim_customer VALUES
  (1, 'ana@x.io', 'gold',   '2026-01-01 09:00'),
  (2, 'bo@x.io',  'silver', '2026-01-01 09:00'),
  (3, 'cy@x.io',  'bronze', '2026-01-01 09:00');

CREATE TABLE stg_customer AS SELECT * FROM (VALUES
  (2, 'bo@new.io', 'gold',   '2026-01-02 10:00'::TIMESTAMP),
  (3, 'cy@x.io',   'silver', '2025-12-31 08:00'::TIMESTAMP),
  (4, 'di@x.io',   'bronze', '2026-01-02 10:00'::TIMESTAMP)
) AS t(customer_id, email, tier, updated_at);

INSERT INTO dim_customer
SELECT * FROM stg_customer
ON CONFLICT (customer_id) DO UPDATE
  SET email = EXCLUDED.email,
      tier = EXCLUDED.tier,
      updated_at = EXCLUDED.updated_at
  WHERE EXCLUDED.updated_at > dim_customer.updated_at;

SELECT * FROM dim_customer ORDER BY customer_id;
```

| customer_id | email | tier | updated_at |
| ---: | :--- | :--- | :--- |
| 1 | ana@x.io | gold | 2026-01-01 09:00:00 |
| 2 | bo@new.io | gold | 2026-01-02 10:00:00 |
| 3 | cy@x.io | bronze | 2026-01-01 09:00:00 |
| 4 | di@x.io | bronze | 2026-01-02 10:00:00 |

Customer 2 is updated, customer 4 is inserted, and customer 3 keeps `bronze` because the staged record is older than the stored one.
Without the `WHERE` guard, a replay of last week's extract would roll customer 3 back to stale data.

### Example 2: duplicate keys inside one upsert

```sql
CREATE TABLE t (id INTEGER PRIMARY KEY, v VARCHAR);
INSERT INTO t VALUES (1, 'old');
INSERT INTO t VALUES (1, 'a'), (1, 'b') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;
INSERT INTO t VALUES (2, 'a'), (2, 'b') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;
SELECT * FROM t ORDER BY id;
```

| id | v |
| ---: | :--- |
| 1 | a |
| 2 | a |

DuckDB accepted both statements and kept `a`, the first value, not the last; its documentation says only one update per conflicting key is applied and the winner is not guaranteed.
The same first `INSERT` on PostgreSQL 18.7 fails:

```text
ERROR:  ON CONFLICT DO UPDATE command cannot affect row a second time
HINT:  Ensure that no rows proposed for insertion within the same command have duplicate constrained values.
```

A pipeline that relies on "last row in the batch wins" is wrong on both engines: one silently keeps an arbitrary row, the other fails the load.

### Example 3: sync a snapshot feed with one MERGE

```sql
CREATE TABLE inventory (sku VARCHAR, qty INTEGER, active BOOLEAN);
INSERT INTO inventory VALUES ('A', 10, true), ('B', 5, true), ('C', 0, true), ('D', 7, true);
CREATE TABLE feed AS SELECT * FROM (VALUES ('A', 12), ('B', 0), ('E', 3)) AS t(sku, qty);

MERGE INTO inventory AS tgt
USING feed AS src
ON tgt.sku = src.sku
WHEN MATCHED AND src.qty = 0 THEN DELETE
WHEN MATCHED THEN UPDATE SET qty = src.qty
WHEN NOT MATCHED THEN INSERT VALUES (src.sku, src.qty, true)
WHEN NOT MATCHED BY SOURCE THEN UPDATE SET active = false;

SELECT * FROM inventory ORDER BY sku;
```

| sku | qty | active |
| :--- | ---: | :--- |
| A | 12 | true |
| C | 0 | false |
| D | 7 | false |
| E | 3 | true |

`A` matched the plain update, `B` matched the earlier, more specific `DELETE` clause, `E` was inserted, and `C` and `D` were absent from the feed, so `NOT MATCHED BY SOURCE` soft-deleted them.
Adding `RETURNING merge_action, *` lists each affected row with `INSERT`, `UPDATE` or `DELETE`, which is a cheap way to log load counts.
If `feed` were an incremental batch rather than a full snapshot, the last clause would wrongly deactivate every SKU that simply did not change.

### Example 4: the MERGE cardinality violation

```sql
CREATE TABLE account (id INTEGER, balance INTEGER);
INSERT INTO account VALUES (1, 100), (2, 200);
CREATE TABLE changes AS SELECT * FROM (VALUES
  (1, 150, 1), (1, 175, 2), (2, 210, 1)
) AS t(id, balance, seq);

MERGE INTO account AS a
USING changes AS c ON a.id = c.id
WHEN MATCHED THEN UPDATE SET balance = c.balance;
```

PostgreSQL 18.7 rejects the statement and changes nothing:

```text
ERROR:  MERGE command cannot affect row a second time
HINT:  Ensure that not more than one source row matches any one target row.
```

DuckDB v2.0.1 completed it with no error and left account 1 at 150, the older source row, although the later change (`seq = 2`) set 175; five reruns gave the same silent result.
When the duplicated key is new instead, DuckDB does fail, because both rows reach the `WHEN NOT MATCHED THEN INSERT` branch: with a primary key on `account.id` and two source rows for `id = 3`, the statement stops with `Constraint Error: PRIMARY KEY or UNIQUE constraint violation: duplicate key "3"`.
So the same defect in the source either corrupts data silently or fails the load, depending only on whether the key already exists.
The fix is to make the source unique on the match key, choosing the winner explicitly:

```sql
MERGE INTO account AS a
USING (SELECT * FROM changes
       QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY seq DESC) = 1) AS c
ON a.id = c.id
WHEN MATCHED THEN UPDATE SET balance = c.balance;

SELECT * FROM account ORDER BY id;
```

| id | balance |
| ---: | ---: |
| 1 | 175 |
| 2 | 210 |

On PostgreSQL, which lacks `QUALIFY`, put the `ROW_NUMBER()` in a subquery and filter it outside.

### Example 5: append versus delete-insert under a retry

```sql
CREATE TABLE fct_orders (order_date DATE, order_id INTEGER, amount INTEGER);
INSERT INTO fct_orders VALUES ('2026-03-01', 1, 10), ('2026-03-01', 2, 20), ('2026-03-02', 3, 30);
CREATE TABLE src_orders AS SELECT * FROM (VALUES
  ('2026-03-02'::DATE, 3, 35), ('2026-03-02'::DATE, 4, 40)
) AS t(order_date, order_id, amount);

-- Non-idempotent: plain append, executed twice by a retry
CREATE TABLE fct_append AS SELECT * FROM fct_orders;
INSERT INTO fct_append SELECT * FROM src_orders WHERE order_date = DATE '2026-03-02';
INSERT INTO fct_append SELECT * FROM src_orders WHERE order_date = DATE '2026-03-02';

-- Idempotent: replace the partition atomically, executed twice
BEGIN TRANSACTION;
DELETE FROM fct_orders WHERE order_date = DATE '2026-03-02';
INSERT INTO fct_orders SELECT * FROM src_orders WHERE order_date = DATE '2026-03-02';
COMMIT;
BEGIN TRANSACTION;
DELETE FROM fct_orders WHERE order_date = DATE '2026-03-02';
INSERT INTO fct_orders SELECT * FROM src_orders WHERE order_date = DATE '2026-03-02';
COMMIT;

SELECT 'append x2' AS strategy, order_date, COUNT(*) AS n_rows, SUM(amount) AS amount
FROM fct_append GROUP BY order_date
UNION ALL
SELECT 'delete-insert x2', order_date, COUNT(*), SUM(amount)
FROM fct_orders GROUP BY order_date
ORDER BY strategy, order_date;
```

| strategy | order_date | n_rows | amount |
| :--- | :--- | ---: | ---: |
| append x2 | 2026-03-01 | 2 | 30 |
| append x2 | 2026-03-02 | 5 | 180 |
| delete-insert x2 | 2026-03-01 | 2 | 30 |
| delete-insert x2 | 2026-03-02 | 2 | 75 |

The append path now holds the original order 3, plus two copies of each new row: revenue for the day is overstated by 105.
Delete-insert replaced the day with the source exactly, and a third or tenth run would give the same table.

### Example 6: NULL keys break MERGE idempotency

```sql
CREATE TABLE tgt_eq (region VARCHAR, product VARCHAR, units INTEGER);
CREATE TABLE tgt_nd (region VARCHAR, product VARCHAR, units INTEGER);
CREATE TABLE src AS SELECT * FROM (VALUES ('eu', 'p1', 5), (NULL, 'p1', 7)) AS t(region, product, units);

-- each MERGE below is executed twice, as a retried job would
MERGE INTO tgt_eq t USING src s
  ON t.region = s.region AND t.product = s.product
  WHEN MATCHED THEN UPDATE SET units = s.units
  WHEN NOT MATCHED THEN INSERT VALUES (s.region, s.product, s.units);

MERGE INTO tgt_nd t USING src s
  ON t.region IS NOT DISTINCT FROM s.region AND t.product = s.product
  WHEN MATCHED THEN UPDATE SET units = s.units
  WHEN NOT MATCHED THEN INSERT VALUES (s.region, s.product, s.units);

SELECT '=' AS match_on, COUNT(*) AS n_rows, COUNT(*) FILTER (WHERE region IS NULL) AS null_region_rows FROM tgt_eq
UNION ALL
SELECT 'IS NOT DISTINCT FROM', COUNT(*), COUNT(*) FILTER (WHERE region IS NULL) FROM tgt_nd
ORDER BY match_on;
```

| match_on | n_rows | null_region_rows |
| :--- | ---: | ---: |
| = | 3 | 2 |
| IS NOT DISTINCT FROM | 2 | 1 |

`NULL = NULL` is unknown, not true, so the `NULL`-region row never matches and is inserted again on every run.
The null-safe comparison from [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md) makes the merge converge; a cleaner fix is a non-null surrogate key.

## Pitfalls

- Retrying a plain `INSERT ... SELECT` after a partial failure, which duplicates every row already written.
- Merging an incremental batch with `WHEN NOT MATCHED BY SOURCE THEN DELETE`, which deletes every target row outside the batch.
- Merging a source with duplicate keys and trusting the engine to error: DuckDB v2.0.1 silently applies one of the matching rows to an existing target row, so deduplicate explicitly with `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY loaded_at DESC, seq DESC) = 1` or an equivalent deterministic rule.
- Using `UPDATE ... FROM` with a one-to-many join, which silently applies an arbitrary matching row.
- Matching on nullable columns with `=`, which re-inserts `NULL`-keyed rows on every run.
- Ordering a general `WHEN MATCHED THEN UPDATE` before a conditional `WHEN MATCHED AND ... THEN DELETE`, so the delete never fires.
- Omitting the staleness guard on upserts, so replays and out-of-order deliveries overwrite newer data with older data.
- Running delete and insert as two autocommitted statements, which exposes an empty partition to readers and leaves it empty if the insert fails.
- Using static `INSERT OVERWRITE` without a partition spec in Spark, which replaces the entire table.
- Merging small batches into a large columnar table without a partition predicate in the `ON` clause, which rewrites far more files than rows changed.

## Interview questions

> [!question]- sql-dml-idempotent-load | Which load statements are idempotent on rerun, and which is not?
> A plain `INSERT ... SELECT` is not: each run appends the rows again.
> Keyed upserts, `MERGE` with a unique source and an atomic delete-insert of a slice all converge to the same table when rerun.

> [!question]- sql-dml-on-conflict-vs-merge | When do you use INSERT ... ON CONFLICT and when MERGE?
> `ON CONFLICT` needs a unique constraint and resolves row by row, which suits OLTP tables and concurrent writers in PostgreSQL.
> `MERGE` matches on any condition, can delete and handle source-absent rows, and is the set-based choice for warehouse and lake tables.

> [!question]- sql-dml-merge-cardinality | What is the MERGE cardinality violation and how do you prevent it?
> It is a target row matched by more than one source row, which the standard forbids because the result would depend on order.
> PostgreSQL raises an error, other engines may pick a row silently, so deduplicate the source with `ROW_NUMBER()` and a deterministic order before merging.

> [!question]- sql-dml-not-matched-by-source | When is WHEN NOT MATCHED BY SOURCE THEN DELETE dangerous?
> When the source is an incremental batch instead of a full snapshot.
> Every target row the batch does not mention counts as "not matched by source" and is deleted.

> [!question]- sql-dml-null-keys | A MERGE job adds rows on every rerun even though the source has not changed. What is the likely cause?
> Some match-key columns are `NULL`, and `NULL = NULL` is unknown, so those rows never match and are inserted again.
> Match with `IS NOT DISTINCT FROM` or replace nullable natural keys with a non-null surrogate key.

> [!question]- sql-dml-staleness-guard | How do you stop a replayed old record from overwriting newer data in an upsert?
> Add a condition on the update branch, such as `WHERE EXCLUDED.updated_at > t.updated_at` or `WHEN MATCHED AND s.updated_at > t.updated_at`.
> Out-of-order or replayed records then become no-ops instead of rollbacks.

> [!question]- sql-dml-delete-insert | What must be true for delete-insert to be a correct idempotent load?
> The delete predicate must cover exactly the slice the insert writes, and both must run in one transaction.
> Otherwise rows leak between slices, or readers see the slice empty or half-written.

> [!question]- sql-dml-columnar-update-cost | Why can a MERGE that changes 1,000 rows be very expensive on a lake or warehouse table?
> Columnar files are immutable, so each changed row forces a rewrite of its whole file (copy-on-write) or a delete marker that readers must apply (merge-on-read).
> If the 1,000 rows are spread across every file, the merge rewrites the table; add a partition predicate to the `ON` clause or overwrite partitions instead.

> [!question]- sql-dml-partition-overwrite-mode | What is the difference between static and dynamic partition overwrite in Spark?
> Static mode, the default, deletes every partition matching the static partition spec before writing, and the whole table if there is no spec.
> Dynamic mode replaces only the partitions that appear in the data being written.

> [!question]- sql-dml-update-from-dupes | What does UPDATE ... FROM do when the join finds two source rows for one target row?
> It applies one of them arbitrarily and reports no error in PostgreSQL and DuckDB.
> The result can change between runs, so the source must be unique on the join key.

## Further reading

- PostgreSQL documentation, [MERGE](https://www.postgresql.org/docs/current/sql-merge.html) and [INSERT ... ON CONFLICT](https://www.postgresql.org/docs/current/sql-insert.html) - exact matching and concurrency semantics.
- DuckDB documentation, [MERGE INTO](https://duckdb.org/docs/stable/sql/statements/merge_into) and [INSERT](https://duckdb.org/docs/stable/sql/statements/insert) - DuckDB syntax and the documented limitations of `ON CONFLICT`.
- Delta Lake documentation, [Selective overwrite](https://docs.delta.io/latest/delta-batch.html) - `replaceWhere` and dynamic partition overwrite.
- [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) - Type 2 history built on `MERGE`.
- [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) and [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md) - how each format executes row-level changes.
- Practice drills: the archived [Transactions and Error Handling in SQL Server](../90-Archive/DataCamp-SQL/Transactions-and-Error-Handling-in-SQL-Server) and [Building and Optimizing Triggers in SQL Server](../90-Archive/DataCamp-SQL/Building-and-Optimizing-Triggers-in-SQL-Server) courses.

## Related in the library

- [High-Throughput Bulk Writes, Upserts and RETURNING in SQLAlchemy 2.x](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/High-Throughput-Bulk-Writes-Upserts-and-RETURNING-in-SQLAlchemy-2-x.md) - PostgreSQL `ON CONFLICT` upserts, bulk inserts and `RETURNING` from application code.
- [Transaction Isolation Levels and Concurrency Anomalies in APIs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Transaction-Isolation-Levels-and-Concurrency-Anomalies-in-APIs.md) - the isolation rules concurrent upserts and merges run under.
