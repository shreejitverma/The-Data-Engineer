---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [dml-merge-and-upserts]
est_hours: 2
aliases: [Materialized views, Stored procedures, Triggers, UDF, Macros]
sources: [PostgreSQL documentation - REFRESH MATERIALIZED VIEW https://www.postgresql.org/docs/current/sql-refreshmaterializedview.html, PostgreSQL documentation - PL/pgSQL Control Structures (trapping errors) https://www.postgresql.org/docs/current/plpgsql-control-structures.html, PostgreSQL documentation - PL/pgSQL Transaction Management https://www.postgresql.org/docs/current/plpgsql-transactions.html, Snowflake documentation - Working with materialized views https://docs.snowflake.com/en/user-guide/views-materialized, BigQuery documentation - Introduction to materialized views https://docs.cloud.google.com/bigquery/docs/materialized-views-intro, Microsoft Learn - CREATE TRIGGER (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/statements/create-trigger-transact-sql, Microsoft Learn - TRY...CATCH (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/language-elements/try-catch-transact-sql, Microsoft Learn - SET XACT_ABORT https://learn.microsoft.com/en-us/sql/t-sql/statements/set-xact-abort-transact-sql, DuckDB documentation - CREATE MACRO https://duckdb.org/docs/stable/sql/statements/create_macro, Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# Views Stored Procedures and Triggers

## TL;DR

- A view is a named query that the engine inlines at query time: it costs nothing to store, is always fresh, and recomputes on every read.
- A materialized view stores the result, so reads are fast but the data is stale until a refresh; PostgreSQL refreshes on demand, while Snowflake and BigQuery maintain materialized views automatically, with tight limits on the query shape.
- Functions return values and compose inside queries; procedures are called on their own and, in PostgreSQL, can commit in the middle, which makes them the database-side tool for batched maintenance.
- Triggers run hidden code on every write: they are the right tool for a few invariants and audit columns, and the wrong tool for pipeline logic, because they multiply write cost and hide behavior from anyone reading the `INSERT`.
- Error handling differs by engine: T-SQL uses `TRY...CATCH` plus `SET XACT_ABORT ON`, PL/pgSQL uses `EXCEPTION` blocks, which roll back the block's changes and are more expensive to enter than plain blocks.
- In a modern data platform, transformation logic lives in version-controlled models (dbt, SQLMesh) that compile to views and tables, not in procedures and triggers inside the warehouse.

## Learning objectives

- Use views and materialized views and choose a refresh strategy for each.
- Write stored procedures and user-defined functions and know when to avoid them.
- Explain trigger types and their impact on performance and debuggability.
- Handle errors with `TRY...CATCH` in T-SQL and `EXCEPTION` blocks in PL/pgSQL.

## Core concepts

The basic `CREATE VIEW` and `CREATE PROCEDURE` syntax is covered at course level in [The Distinguished Engineer's subqueries and views notes](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/09-subqueries-views.md).
This note covers what a data engineer needs beyond the syntax: freshness, refresh cost, schema coupling, hidden write cost and where each object belongs in a pipeline.

### Four kinds of database-side code

```mermaid
flowchart TD
    Q[Logic you want the database to own] --> R{Read path or write path?}
    R -- read --> F{Must the result be fresh on every read?}
    F -- yes --> V[View: inlined at query time]
    F -- no, reads are hot and expensive --> MV[Materialized view or scheduled table]
    R -- write --> W{Triggered by every DML or run on demand?}
    W -- every DML --> T[Trigger: implicit, per row or per statement]
    W -- on demand --> P[Procedure: explicit CALL, may control transactions]
    V -. reusable expression .-> U[Function or macro]
    P -. reusable expression .-> U
```

| Object | Stores data | Freshness | Invoked by | Typical DE use |
| :--- | :--- | :--- | :--- | :--- |
| View | no | always current | any query that names it | stable interface over raw tables, access control, staging models |
| Materialized view | yes | as of last refresh | queries; refresh by schedule or engine | expensive aggregates read often |
| Function or macro | no | not applicable | expressions inside queries | shared business rules such as net amount or fiscal week |
| Stored procedure | no | not applicable | explicit `CALL` or `EXEC` | batched maintenance, legacy ETL, admin tasks |
| Trigger | no | not applicable | every matching `INSERT`, `UPDATE` or `DELETE` | audit columns, audit tables, invariants that constraints cannot express |

### Views: an interface, not a cache

A view solves the "everyone copies the same 40-line query" problem: it names the logic once, and the optimizer inlines it into each query that uses it, so filters and projections are pushed through as if you had written the full query.
Its cost is recomputation: a view over a large aggregate re-runs that aggregate on every read.
Views are also the cheapest access-control boundary, exposing some columns or rows of a table without granting the table; row and column security in warehouses builds on the same idea, as [Access Control and Row and Column Security](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md) shows.

Views couple you to the schema of the tables beneath them, and engines differ on how tightly.
PostgreSQL expands `SELECT *` when the view is created and records a dependency on every referenced column, so a new column does not appear in the view and dropping a referenced column fails.
DuckDB stores the view's query text and binds it on every read, so `SELECT *` picks up new columns and a dropped column surfaces as an error only when someone queries the view (Example 1).
Neither is wrong, but you must know which one you have before a schema migration: one fails at deploy time, the other at read time.

### Materialized views: freshness for speed

A materialized view stores the query result like a table and remembers the query so it can be refreshed.
The trade is explicit: reads become a scan of a small precomputed table, and in exchange the result is stale between refreshes and every refresh costs compute.

| Engine | How it refreshes | Key limits (from the official docs) |
| :--- | :--- | :--- |
| PostgreSQL | on demand with `REFRESH MATERIALIZED VIEW`; a full recompute | `CONCURRENTLY` keeps readers unblocked but needs a unique index on plain columns covering all rows, needs the view to be populated already, and allows only one refresh at a time per view |
| Snowflake | a background service maintains it automatically after base-table changes, consuming credits | Enterprise Edition only; one base table, no joins; no window functions, UDFs, `HAVING` or `ORDER BY` |
| BigQuery | background incremental refresh; queries combine the stored result with base-table changes since the last refresh | `max_staleness` between 30 minutes and 3 days; only incremental materialized views qualify for automatic query rewrite (smart tuning); non-incremental ones re-run the full query on every refresh |
| DuckDB v2.0.1 | none: `CREATE MATERIALIZED VIEW` is a parser error | emulate with `CREATE OR REPLACE TABLE ... AS SELECT` on a schedule |

PostgreSQL's non-concurrent refresh is usually faster and cheaper when many rows change, but blocks readers for its duration; `CONCURRENTLY` diffs the new result against the old one and is faster only when few rows change, according to the PostgreSQL documentation.
Where the engine's materialized views are too restricted, the same pattern appears under other names: a scheduled `CREATE TABLE AS`, a dbt `table` or `incremental` model, Snowflake dynamic tables, or a streaming database that maintains views incrementally (see [Streaming Databases and Incremental Views](../09-Stream-Processing/13-Streaming-Databases-and-Incremental-Views.md) and [dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md)).

### Functions, macros and procedures

A user-defined function returns a value (or a table) and is used inside an expression, so it composes with the rest of the query.
Scalar functions written in a procedural language can be optimization fences: the planner cannot see inside them, so it cannot push predicates through or vectorize them, which is why SQL-bodied functions and macros, which are inlined like views, are preferred in analytical engines.
DuckDB has no procedural language at all; its `CREATE MACRO` defines scalar and table macros that are expanded into the calling query (Example 2).

A stored procedure is invoked with `CALL` (PostgreSQL, Snowflake, BigQuery scripting, MySQL) or `EXEC` (T-SQL) and returns nothing or result sets.
Its distinguishing power is transaction control: a PostgreSQL procedure can `COMMIT` inside a loop, so a large archive or backfill runs in batches that each release their locks (Example 6).
The PostgreSQL documentation restricts this to procedures called from the top level or through nested `CALL`s; functions cannot do it, and a procedure called inside an explicit transaction block fails at its first `COMMIT`.

Procedures fit maintenance work close to the data.
They fit pipeline logic poorly: they are hard to unit-test, hard to review, tied to one engine's dialect, invisible to lineage tools, and they encourage row-by-row loops where one set-based statement would do.
That is why the industry moved transformation logic into version-controlled SQL models compiled by tools such as dbt ([dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md)), with orchestration outside the database.

### Triggers

A trigger runs a function automatically when a table changes.
The design axes are:

- **Timing.**
  `BEFORE` triggers (PostgreSQL) can modify or reject the row before it is written; `AFTER` triggers see the final row and are used for audit and propagation; `INSTEAD OF` triggers replace the statement and make complex views writable.
- **Granularity.**
  PostgreSQL offers `FOR EACH ROW` and `FOR EACH STATEMENT`, and statement triggers can read all changed rows through transition tables (`REFERENCING NEW TABLE AS ...`).
  T-SQL DML triggers have no row option: they fire once per statement, even when no rows change, and read the changed rows from the `inserted` and `deleted` pseudo-tables, so a trigger written as if it handles one row silently mishandles multi-row statements.
- **Scope.**
  T-SQL also has DDL triggers (on `CREATE`, `ALTER`, `DROP`) and logon triggers, used for governance rather than data logic.

The costs are why data engineers treat triggers with suspicion:

- **Write amplification.**
  Every row written now does extra work in the same transaction; Example 5 measures a simple row-level audit trigger making a 200,000-row insert roughly ten times slower.
- **Hidden behavior.**
  The `INSERT` you read in a pipeline is not everything that happens; side effects live in another object, often in another repository.
- **Bypass paths.**
  Bulk paths may skip them: in SQL Server, `TRUNCATE TABLE` does not fire `DELETE` triggers, and replication can be excluded with `NOT FOR REPLICATION`.
- **Chains.**
  Triggers that write to tables with triggers cascade; SQL Server caps nesting at 32 levels and cancels the chain beyond that.

For capturing changes to feed a warehouse, log-based change data capture reads the write-ahead log without touching the write path, which is why it replaced trigger-based capture; see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).
Triggers remain reasonable for `updated_at` columns, small audit tables and cross-table invariants that constraints cannot express.

### Error handling

Error handling decides what is left in the database when step 3 of 5 fails.

| Engine | Construct | What is rolled back |
| :--- | :--- | :--- |
| T-SQL | `BEGIN TRY ... END TRY BEGIN CATCH ... END CATCH` | with `XACT_ABORT OFF` (the default outside triggers) some errors roll back only the failing statement; with `XACT_ABORT ON` any run-time error rolls back the whole transaction |
| PL/pgSQL | `BEGIN ... EXCEPTION WHEN ... THEN ... END` | every change made inside the block; local variables keep their values |
| Snowflake Scripting, BigQuery scripting | `EXCEPTION` blocks in procedures and scripts | engine-specific; check the transaction semantics before relying on partial work |

T-SQL details that matter in practice, from Microsoft's documentation:

- `TRY...CATCH` catches errors with severity above 10 that do not close the connection, but not compile errors or name-resolution errors at the same level as the `TRY`.
- Inside `CATCH`, `XACT_STATE()` returns -1 when the transaction is uncommittable and must be rolled back.
- `THROW` honors `SET XACT_ABORT` and `RAISERROR` does not, so new code should use `THROW`.

PL/pgSQL's `EXCEPTION` block behaves like a savepoint around the block, and the PostgreSQL documentation warns that a block with an `EXCEPTION` clause is significantly more expensive to enter and exit than one without, so do not wrap every row of a loop in one.
In batch pipelines, prefer validating data set-wise before the write (quarantine bad rows with a query) over catching per-row exceptions; see [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md).

## Worked examples

Examples 1 to 3 run in the `duckdb` CLI (v2.0.1).
DuckDB v2.0.1 rejects `CREATE MATERIALIZED VIEW`, `CREATE TRIGGER` and `CREATE PROCEDURE` with parser errors, so Examples 4 to 6 ran on a local PostgreSQL 18.7 server, and Example 7 is T-SQL shown for illustration only, without output, because no SQL Server was available.

The DuckDB examples use this table:

```sql
CREATE TABLE orders (order_id INTEGER, customer_id INTEGER, amount DECIMAL(10,2), status VARCHAR);
INSERT INTO orders VALUES (1, 10, 120.00, 'paid'), (2, 10, 80.00, 'refunded'),
                          (3, 11, 200.00, 'paid'), (4, 12, 50.00, 'paid');
```

### Example 1: views bind late in DuckDB and early in PostgreSQL

```sql
CREATE VIEW paid_orders AS SELECT * FROM orders WHERE status = 'paid';
ALTER TABLE orders ADD COLUMN channel VARCHAR DEFAULT 'web';
SELECT * FROM paid_orders ORDER BY order_id;
```

| order_id | customer_id | amount | status | channel |
| ---: | ---: | ---: | :--- | :--- |
| 1 | 10 | 120.00 | paid | web |
| 3 | 11 | 200.00 | paid | web |
| 4 | 12 | 50.00 | paid | web |

DuckDB re-binds `SELECT *` on every read, so the new `channel` column appears.
Dropping a column that a DuckDB view uses succeeds, and the view fails only when read:

```sql
CREATE VIEW customer_revenue AS
SELECT customer_id, SUM(amount) AS revenue FROM orders WHERE status = 'paid' GROUP BY customer_id;
ALTER TABLE orders DROP COLUMN amount;
SELECT * FROM customer_revenue;
```

```text
Binder Error: Referenced column "amount" not found in FROM clause!
Candidate bindings: "status", "channel", "customer_id"
```

The same sequence on PostgreSQL 18.7 behaves the other way round: after `ADD COLUMN`, `SELECT * FROM paid_orders` still returns only `order_id`, `customer_id`, `amount` and `status`, and the drop is refused at DDL time:

```text
ERROR:  cannot drop column amount of table orders because other objects depend on it
DETAIL:  view paid_orders depends on column amount of table orders
HINT:  Use DROP ... CASCADE to drop the dependent objects too.
```

Name columns explicitly in views that other teams consume, so a new upstream column is an explicit change rather than a silent one.

### Example 2: scalar and table macros in DuckDB

```sql
CREATE MACRO net_amount(amount, status) AS
  CASE WHEN status = 'refunded' THEN -amount ELSE amount END;
CREATE MACRO orders_for(cid) AS TABLE
  SELECT order_id, net_amount(amount, status) AS net FROM orders WHERE customer_id = cid;

SELECT order_id, status, net_amount(amount, status) AS net FROM orders ORDER BY order_id;
SELECT * FROM orders_for(10) ORDER BY order_id;
```

| order_id | status | net |
| ---: | :--- | ---: |
| 1 | paid | 120.00 |
| 2 | refunded | -80.00 |
| 3 | paid | 200.00 |
| 4 | paid | 50.00 |

| order_id | net |
| ---: | ---: |
| 1 | 120.00 |
| 2 | -80.00 |

Macros are expanded into the calling query before planning, so they cost nothing at run time and do not block filter pushdown the way an opaque procedural function can.
The table macro is a parameterized view, which DuckDB offers where other engines would need a set-returning function.

### Example 3: a materialized view emulated with CREATE TABLE AS

```sql
CREATE TABLE customer_revenue_mv AS
SELECT customer_id, SUM(amount) AS revenue
FROM orders WHERE status = 'paid' GROUP BY customer_id;

INSERT INTO orders VALUES (5, 12, 70.00, 'paid');

SELECT 'stale snapshot' AS source, customer_id, revenue FROM customer_revenue_mv WHERE customer_id = 12
UNION ALL
SELECT 'live query', customer_id, SUM(amount) FROM orders
WHERE status = 'paid' AND customer_id = 12 GROUP BY customer_id
ORDER BY source;
```

| source | customer_id | revenue |
| :--- | ---: | ---: |
| live query | 12 | 120.00 |
| stale snapshot | 12 | 50.00 |

```sql
BEGIN TRANSACTION;
CREATE OR REPLACE TABLE customer_revenue_mv AS
SELECT customer_id, SUM(amount) AS revenue FROM orders WHERE status = 'paid' GROUP BY customer_id;
COMMIT;
SELECT customer_id, revenue FROM customer_revenue_mv ORDER BY customer_id;
```

| customer_id | revenue |
| ---: | ---: |
| 10 | 120.00 |
| 11 | 200.00 |
| 12 | 120.00 |

Between the insert and the rebuild the snapshot is stale by exactly the new order, which is the contract of every materialized view.
Rebuilding inside a transaction means readers see either the old table or the new one, never a half-built one; this full rebuild is what a dbt `table` model does on every run.

### Example 4: PostgreSQL materialized view and concurrent refresh

```sql
CREATE TABLE orders (order_id integer PRIMARY KEY, customer_id integer, amount numeric(10,2), status text);
INSERT INTO orders VALUES (1, 10, 120.00, 'paid'), (2, 10, 80.00, 'refunded'),
                          (3, 11, 200.00, 'paid'), (4, 12, 50.00, 'paid');
CREATE MATERIALIZED VIEW customer_revenue AS
SELECT customer_id, sum(amount) AS revenue FROM orders WHERE status = 'paid' GROUP BY customer_id;
INSERT INTO orders VALUES (5, 12, 70.00, 'paid');
SELECT customer_id, revenue FROM customer_revenue WHERE customer_id = 12;   -- 50.00, stale
REFRESH MATERIALIZED VIEW CONCURRENTLY customer_revenue;
```

```text
ERROR:  cannot refresh materialized view "public.customer_revenue" concurrently
HINT:  Create a unique index with no WHERE clause on one or more columns of the materialized view.
```

```sql
CREATE UNIQUE INDEX ON customer_revenue (customer_id);
REFRESH MATERIALIZED VIEW CONCURRENTLY customer_revenue;
SELECT customer_id, revenue FROM customer_revenue ORDER BY customer_id;
```

| customer_id | revenue |
| ---: | ---: |
| 10 | 120.00 |
| 11 | 200.00 |
| 12 | 120.00 |

The unique index is how `CONCURRENTLY` matches old and new rows to apply a diff while readers keep reading the old contents.

### Example 5: triggers for audit, and what they cost

The audit setup on PostgreSQL 18.7 uses a `BEFORE` row trigger to stamp `updated_at`, an `AFTER` row trigger to write an audit row, and an `AFTER` statement trigger with a transition table to log the statement once:

```sql
CREATE TABLE orders (order_id integer PRIMARY KEY, customer_id integer, amount numeric(10,2),
                     status text, updated_at timestamptz);
CREATE TABLE orders_audit (audit_id bigint GENERATED ALWAYS AS IDENTITY, order_id integer, op text,
                           old_status text, new_status text);
CREATE TABLE statement_log (op text, rows_affected integer);

CREATE FUNCTION set_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.updated_at := now();
  RETURN NEW;
END $$;
CREATE TRIGGER orders_set_updated_at BEFORE INSERT OR UPDATE ON orders
  FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE FUNCTION audit_orders() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO orders_audit (order_id, op, old_status, new_status)
  VALUES (COALESCE(NEW.order_id, OLD.order_id), TG_OP,
          CASE WHEN TG_OP <> 'INSERT' THEN OLD.status END,
          CASE WHEN TG_OP <> 'DELETE' THEN NEW.status END);
  RETURN NULL;
END $$;
CREATE TRIGGER orders_audit_row AFTER INSERT OR UPDATE OR DELETE ON orders
  FOR EACH ROW EXECUTE FUNCTION audit_orders();

CREATE FUNCTION log_update_statement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO statement_log SELECT TG_OP, count(*) FROM changed;
  RETURN NULL;
END $$;
CREATE TRIGGER orders_stmt_log AFTER UPDATE ON orders
  REFERENCING NEW TABLE AS changed
  FOR EACH STATEMENT EXECUTE FUNCTION log_update_statement();

INSERT INTO orders (order_id, customer_id, amount, status) VALUES
  (1, 10, 120.00, 'paid'), (2, 10, 80.00, 'paid'), (3, 11, 200.00, 'paid');
UPDATE orders SET status = 'refunded' WHERE customer_id = 10;
DELETE FROM orders WHERE order_id = 3;

SELECT audit_id, order_id, op, old_status, new_status FROM orders_audit ORDER BY audit_id;
SELECT op, rows_affected FROM statement_log;
```

| audit_id | order_id | op | old_status | new_status |
| ---: | ---: | :--- | :--- | :--- |
| 1 | 1 | INSERT | NULL | paid |
| 2 | 2 | INSERT | NULL | paid |
| 3 | 3 | INSERT | NULL | paid |
| 4 | 1 | UPDATE | paid | refunded |
| 5 | 2 | UPDATE | paid | refunded |
| 6 | 3 | DELETE | paid | NULL |

| op | rows_affected |
| :--- | ---: |
| UPDATE | 2 |

The row trigger wrote one audit row per changed row, while the statement trigger fired once for the two-row `UPDATE` and saw both rows in the transition table; both remaining orders also had `updated_at` set by the `BEFORE` trigger.

To measure the write cost, the same `INSERT ... SELECT` of 200,000 rows from `generate_series` ran three times into a plain table and into an identical table with one row-level `AFTER INSERT` trigger that inserts into a log table.
On this machine (Apple M3 Pro, PostgreSQL 18.7, default settings) the plain insert took 280 to 333 ms and the triggered insert took 2,640 to 3,713 ms, roughly ten times slower; the absolute numbers are machine-specific, the order of magnitude is the point.
A statement-level trigger with a transition table does the same audit with one set-based `INSERT ... SELECT` per statement and is the better design for bulk writes.

### Example 6: a batching procedure and an EXCEPTION block

```sql
CREATE TABLE events (event_id bigint PRIMARY KEY, created date);
INSERT INTO events SELECT g, DATE '2025-01-01' + (g % 400) FROM generate_series(1, 10000) AS g;
CREATE TABLE events_archive (LIKE events);

CREATE PROCEDURE archive_events(cutoff date, batch_size integer)
LANGUAGE plpgsql AS $$
DECLARE
  moved integer;
  batches integer := 0;
BEGIN
  LOOP
    WITH batch AS (
      DELETE FROM events
      WHERE event_id IN (SELECT event_id FROM events WHERE created < cutoff
                         ORDER BY event_id LIMIT batch_size)
      RETURNING *
    )
    INSERT INTO events_archive SELECT * FROM batch;
    GET DIAGNOSTICS moved = ROW_COUNT;
    EXIT WHEN moved = 0;
    batches := batches + 1;
    COMMIT;  -- each batch is durable and releases its locks
  END LOOP;
  RAISE NOTICE 'archived in % batches', batches;
END $$;

CALL archive_events(DATE '2025-07-01', 1000);
SELECT (SELECT count(*) FROM events) AS remaining, (SELECT count(*) FROM events_archive) AS archived;
```

```text
NOTICE:  archived in 5 batches
```

| remaining | archived |
| ---: | ---: |
| 5475 | 4525 |

Calling the same procedure inside an explicit transaction block fails at the first `COMMIT`:

```sql
BEGIN;
CALL archive_events(DATE '2026-01-01', 1000);
```

```text
ERROR:  invalid transaction termination
CONTEXT:  PL/pgSQL function archive_events(date,integer) line 17 at COMMIT
```

An `EXCEPTION` block that turns a failure into a logged `NULL`:

```sql
CREATE TABLE load_errors (row_id integer, error text);
CREATE FUNCTION safe_ratio(row_id integer, num numeric, den numeric) RETURNS numeric
LANGUAGE plpgsql AS $$
BEGIN
  RETURN num / den;
EXCEPTION
  WHEN division_by_zero THEN
    INSERT INTO load_errors VALUES (row_id, SQLERRM);
    RETURN NULL;
END $$;
SELECT r, safe_ratio(r, 10, d) AS ratio FROM (VALUES (1, 2), (2, 0), (3, 5)) AS t(r, d) ORDER BY r;
SELECT * FROM load_errors;
```

| r | ratio |
| ---: | ---: |
| 1 | 5.0000000000000000 |
| 2 | NULL |
| 3 | 2.0000000000000000 |

| row_id | error |
| ---: | :--- |
| 2 | division by zero |

This works, but it enters an exception block (a subtransaction) for every row; the set-based alternative is `num / NULLIF(den, 0)` plus a separate query that writes rows with `den = 0` to the error table.

### Example 7: T-SQL TRY...CATCH with XACT_ABORT (illustrative, not run)

```sql
CREATE OR ALTER PROCEDURE dbo.transfer_funds @from INT, @to INT, @amount DECIMAL(10,2)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;               -- any run-time error dooms the whole transaction
    BEGIN TRY
        BEGIN TRANSACTION;
        UPDATE dbo.accounts SET current_balance = current_balance - @amount WHERE account_id = @from;
        UPDATE dbo.accounts SET current_balance = current_balance + @amount WHERE account_id = @to;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        THROW;                         -- re-raise with the original error number and message
    END CATCH
END;
```

`SET XACT_ABORT ON` makes any run-time error roll back both updates, `XACT_STATE()` guards the rollback, and `THROW` without arguments re-raises so the caller (an orchestrator task) sees the failure instead of a silent success.
Swallowing the error in `CATCH` without re-raising is the classic way a nightly job reports green while doing nothing.

## Pitfalls

- Treating a view as a cache: a view over a heavy aggregate recomputes it on every dashboard refresh.
- Using `SELECT *` in a view other teams depend on, so upstream schema changes leak through silently (DuckDB) or block migrations (PostgreSQL).
- Forgetting that a materialized view is stale between refreshes, and not exposing the last refresh time to consumers.
- Running `REFRESH MATERIALIZED VIEW` without `CONCURRENTLY` on a table dashboards read, which blocks readers for the whole refresh.
- Writing a T-SQL trigger that assigns `inserted.column` to a variable, which handles only one row of a multi-row statement.
- Using row-level triggers on tables that receive bulk loads, multiplying load time.
- Relying on triggers for change capture, then losing changes on paths that bypass them, such as `TRUNCATE`.
- Catching an error in `CATCH` or `EXCEPTION` and not re-raising it, so the job reports success.
- Calling a committing procedure from inside an explicit transaction or a function, which fails at the first `COMMIT`.
- Wrapping every row of a loop in a PL/pgSQL `EXCEPTION` block instead of validating set-wise.

## Interview questions

> [!question]- sql-view-vs-materialized | What is the trade-off between a view and a materialized view?
> A view stores only the query, so it is always fresh but recomputes on every read.
> A materialized view stores the result, so reads are fast but stale until the next refresh, which costs compute.

> [!question]- sql-view-refresh-concurrently | What does REFRESH MATERIALIZED VIEW CONCURRENTLY require in PostgreSQL and why?
> A unique index on plain columns covering all rows, and a view that is already populated.
> The refresh diffs new rows against old ones by that key, which lets readers keep reading during the refresh.

> [!question]- sql-view-snowflake-mv-limits | Why can a Snowflake materialized view not hold your joined daily revenue model?
> Snowflake materialized views query a single table and allow no joins, window functions, UDFs or `HAVING`.
> Use a scheduled table, a dynamic table or a dbt model instead.

> [!question]- sql-view-late-binding | A column used by a view is dropped. When does it fail in PostgreSQL and when in DuckDB?
> PostgreSQL refuses the `DROP COLUMN` because the view depends on the column.
> DuckDB allows the drop and the view fails with a binder error the next time it is queried.

> [!question]- sql-view-function-vs-procedure | What can a PostgreSQL procedure do that a function cannot?
> Control transactions: it can `COMMIT` or `ROLLBACK` mid-execution when called from the top level.
> That makes batched maintenance possible; functions run entirely inside the caller's transaction.

> [!question]- sql-view-procedure-commit-error | A batching procedure that commits every 1,000 rows fails with invalid transaction termination. Why?
> It was called inside an explicit transaction block or from a function, where transaction control is not allowed.
> Call it from the top level with `CALL`, outside `BEGIN ... COMMIT`.

> [!question]- sql-view-tsql-trigger-granularity | How many times does a T-SQL AFTER UPDATE trigger fire for an UPDATE that changes 500 rows?
> Once, because T-SQL DML triggers are statement-level.
> The 500 rows are in the `inserted` and `deleted` pseudo-tables, so the trigger must be written set-based.

> [!question]- sql-view-trigger-cost | Why do data engineers avoid row-level triggers on tables that receive bulk loads?
> Each row runs extra work in the same transaction, which measured about ten times slower for a simple audit insert on PostgreSQL.
> The behavior is also hidden from the loading code; prefer statement triggers, log-based CDC or explicit pipeline steps.

> [!question]- sql-view-trigger-vs-cdc | Why did log-based CDC replace trigger-based change capture?
> It reads changes from the write-ahead log, so it adds no work to the write path and cannot be bypassed by paths that skip triggers.
> Triggers add latency to every write and miss operations such as `TRUNCATE` in SQL Server.

> [!question]- sql-view-xact-abort | Why set XACT_ABORT ON in a T-SQL procedure with TRY...CATCH?
> With it off, some errors roll back only the failing statement and the transaction continues half-applied.
> With it on, any run-time error dooms the whole transaction, and `CATCH` rolls back and re-raises with `THROW`.

> [!question]- sql-view-plpgsql-exception-cost | What does a PL/pgSQL EXCEPTION block roll back, and why not use one per row?
> It rolls back every database change made inside the block, like a savepoint.
> Entering such a block is significantly more expensive than a plain block, so per-row use slows loops; validate set-wise instead.

> [!question]- sql-view-swallowed-error | A nightly procedure reports success but loaded nothing. What error-handling bug do you look for first?
> A `CATCH` or `EXCEPTION` handler that logs or ignores the error without re-raising it.
> The orchestrator only sees the procedure return normally.

## Further reading

- PostgreSQL documentation, [REFRESH MATERIALIZED VIEW](https://www.postgresql.org/docs/current/sql-refreshmaterializedview.html), [PL/pgSQL error trapping](https://www.postgresql.org/docs/current/plpgsql-control-structures.html) and [transaction management](https://www.postgresql.org/docs/current/plpgsql-transactions.html).
- Snowflake documentation, [Working with materialized views](https://docs.snowflake.com/en/user-guide/views-materialized), and BigQuery documentation, [Introduction to materialized views](https://docs.cloud.google.com/bigquery/docs/materialized-views-intro).
- Microsoft Learn, [CREATE TRIGGER](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-trigger-transact-sql), [TRY...CATCH](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/try-catch-transact-sql) and [SET XACT_ABORT](https://learn.microsoft.com/en-us/sql/t-sql/statements/set-xact-abort-transact-sql).
- DuckDB documentation, [CREATE MACRO](https://duckdb.org/docs/stable/sql/statements/create_macro).
- Practice drills: the archived [Building and Optimizing Triggers in SQL Server](../90-Archive/DataCamp-SQL/Building-and-Optimizing-Triggers-in-SQL-Server), [Writing Functions and Stored Procedures in SQL Server](../90-Archive/DataCamp-SQL/Writing-Functions-and-Stored-Procedures-in-SQL-Server), [Transactions and Error Handling in SQL Server](../90-Archive/DataCamp-SQL/Transactions-and-Error-Handling-in-SQL-Server) and the views chapter of [Database Design](../90-Archive/DataCamp-SQL/Database-Design/Database%20Views.sql) courses.

## Related in the library

- [The-Distinguished-Engineer: Subqueries and views](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/09-subqueries-views.md) - course-level view basics and correlated subqueries.
- [The-Distinguished-Engineer: Window functions and query optimisation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/08-window-function-query-optimisation.md) - MySQL stored-procedure syntax basics.
