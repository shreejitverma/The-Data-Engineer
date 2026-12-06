---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [joins-deep-dive]
est_hours: 3
aliases: [EXPLAIN, EXPLAIN ANALYZE, Query plan, Sargable predicates, Cardinality estimation]
sources: [PostgreSQL documentation - Using EXPLAIN https://www.postgresql.org/docs/current/using-explain.html, PostgreSQL documentation - Statistics Used by the Planner https://www.postgresql.org/docs/current/planner-stats.html, PostgreSQL documentation - CREATE STATISTICS https://www.postgresql.org/docs/current/sql-createstatistics.html, PostgreSQL 18 release notes https://www.postgresql.org/docs/release/18.0/, DuckDB documentation - Profiling https://duckdb.org/docs/stable/dev/profiling, DuckDB documentation - EXPLAIN https://duckdb.org/docs/stable/guides/meta/explain, Leis et al. - How Good Are Query Optimizers Really? PVLDB 9(3) 2015, Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# Query Plans and Optimization

## TL;DR

- `EXPLAIN` shows the plan the optimizer chose and its row estimates; `EXPLAIN ANALYZE` runs the query and adds actual rows and time per operator, and the gap between estimated and actual rows is the first thing to read.
- The three join algorithms are nested loop (fast for a few outer rows with an index on the inner side), hash join (the default for large unsorted equi-joins, needs memory for the build side) and merge join (equi-joins on inputs that are already sorted).
- A predicate is sargable when the engine can turn it into an index range or a zone-map skip; wrapping the column in a function or arithmetic usually destroys that, while the same condition written as a range on the raw column keeps it.
- Optimizers choose plans from cardinality estimates built on statistics; stale statistics, correlated columns and opaque expressions produce estimates off by orders of magnitude, and bad estimates, not slow operators, cause most bad plans.
- Tune in this order: fix the estimate (statistics), fix the predicate (sargability), fix the data layout (sorting, partitioning, indexes), and only then reach for hints.

## Learning objectives

- Read EXPLAIN and EXPLAIN ANALYZE output in PostgreSQL and DuckDB and find the expensive operator.
- Explain nested-loop, hash and merge join algorithms, their costs and when each is chosen.
- Write sargable predicates and avoid functions and arithmetic on filtered columns.
- Explain statistics and cardinality estimation and diagnose bad plans caused by bad estimates.

## Core concepts

### What a plan is and why you read it

SQL says what result you want, and the optimizer decides how to compute it: which access path to use for each table, the join order, the join algorithm, and where to aggregate.
The plan is that decision written as a tree of operators; rows flow from the leaves (scans) up to the root.
Reading plans is the core skill of SQL performance work because it replaces guessing with evidence: a slow query is almost always one or two operators doing far more work than necessary, and the plan names them.
How the optimizer enumerates and costs alternatives is covered in [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md); this note is about using the result.

```mermaid
flowchart TD
    Q[Slow query] --> E[Run EXPLAIN ANALYZE]
    E --> C{Estimated rows close to actual?}
    C -->|no, off by 10x or more| S[Fix estimates: ANALYZE, extended statistics, rewrite opaque predicates]
    C -->|yes| O{Which operator has most time or rows?}
    O -->|scan reads far more rows than it returns| P[Make the predicate sargable, add index, sort or partition]
    O -->|join explodes rows| J[Check join keys and fan-out]
    O -->|sort or hash spills to disk| M[Reduce input earlier or raise memory]
    S --> E
    P --> E
    J --> E
    M --> E
```

### EXPLAIN versus EXPLAIN ANALYZE

| Command | Runs the query | Shows |
| :--- | :--- | :--- |
| `EXPLAIN` | no | plan shape, estimated rows, estimated cost (PostgreSQL) |
| `EXPLAIN ANALYZE` | yes | the above plus actual rows, loops and time per operator |

`EXPLAIN ANALYZE` executes the statement, including `INSERT`, `UPDATE` and `DELETE`; wrap data-changing statements in a transaction and roll it back.
In PostgreSQL 18, `EXPLAIN ANALYZE` includes buffer counts by default, reports `Index Searches` per index scan, and prints fractional row counts such as `rows=5760.00`.
PostgreSQL costs are in arbitrary planner units, not milliseconds; compare them between plans for the same query, never across queries.
DuckDB prints a box-drawn operator tree; `EXPLAIN ANALYZE` adds per-operator rows and time and, for table scans, how many row groups were actually read.

How to read a PostgreSQL node:

```text
Index Scan using orders_ordered_at_idx on orders o  (cost=0.43..90.78 rows=22 width=12) (actual rows=20.00 loops=1)
```

- `cost=startup..total` is the estimated cost before the first row and for all rows.
- `rows=22` is the estimated output per loop, `actual rows=20.00` the measured one, and `loops` how many times the node ran; total rows are actual rows times loops.
- `width` is the estimated average row size in bytes.

### Join algorithms

| Algorithm | How it works | Cost | Chosen when |
| :--- | :--- | :--- | :--- |
| Nested loop | for each outer row, probe the inner side | $O(n \cdot m)$, or $O(n \log m)$ with an index on the inner key | few outer rows and an index on the inner join key; also the only option for arbitrary non-equi conditions |
| Hash join | build a hash table on the smaller input, stream the larger one through it | $O(n + m)$ time, memory proportional to the build side | large equi-joins on unsorted data; spills to disk when the build side exceeds memory |
| Merge join | walk two inputs sorted on the join key in step | $O(n + m)$ if already sorted, plus sort cost otherwise | equi-joins where both inputs arrive sorted, for example from indexes |

The choice depends on estimated row counts, which is why a wrong estimate picks the wrong algorithm.
The classic failure is an outer estimate of 10 rows that turns out to be a million: the planner chose a nested loop that now performs a million index probes.
Analytical engines add specialised algorithms for range conditions; DuckDB, for example, plans an `IEJoin` for two-inequality band joins and a `Piecewise Merge Join` for a single inequality, falling back to a nested loop only for conditions such as `<>`.
Distributed engines add a second decision, broadcast versus shuffle, covered in [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) and [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md).

### Sargability

A predicate is sargable (from "search argument able") when the engine can evaluate it against an access structure instead of against every row.
In a row store the structure is a B-tree index, which can answer `col >= a AND col < b` by descending to `a` and scanning forward; see [Indexing Strategies](13-Indexing-Strategies.md).
In a column store it is the zone map, the min and max per row group or file, which lets the scan skip every block whose range cannot match; see [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md).
Both only work on the raw column value.

| Not sargable | Sargable rewrite |
| :--- | :--- |
| `date_trunc('day', ts) = '2026-03-10'` | `ts >= '2026-03-10' AND ts < '2026-03-11'` |
| `ts + INTERVAL 1 HOUR >= X` | `ts >= X - INTERVAL 1 HOUR` |
| `YEAR(order_date) = 2026` | `order_date >= '2026-01-01' AND order_date < '2027-01-01'` |
| `UPPER(email) = 'A@X.IO'` | an expression index on `UPPER(email)`, or store a normalized column |
| `amount * 1.2 > 100` | `amount > 100 / 1.2` |
| `CAST(id AS VARCHAR) = '42'` | `id = 42` |
| `col LIKE '%abc'` | a trigram index, or a reversed-string column for suffix search |

Optimizers rewrite some of these themselves, and the set differs by engine: Example 3 shows DuckDB turning `date_trunc` and `CAST(... AS DATE)` equalities into ranges while leaving arithmetic and `strftime` alone, and Example 4 shows PostgreSQL leaving `date_trunc` alone.
Write the range form and you do not depend on the rewrite.

### Statistics and cardinality estimation

The optimizer estimates how many rows each operator produces from statistics gathered by `ANALYZE` (PostgreSQL), automatically on load (DuckDB maintains min and max statistics per row group), or from file metadata (Parquet footers, table-format manifests).
PostgreSQL keeps per-column statistics: null fraction, number of distinct values, most common values with frequencies, and a histogram.
The estimate for a conjunction multiplies the selectivities of its parts, which assumes the columns are independent.

Three ways estimates go wrong:

- **Stale statistics.**
  A table loaded after the last `ANALYZE` looks empty or small to the planner; run `ANALYZE` after bulk loads in pipelines, because autovacuum's analyze may not have run yet.
- **Correlated columns.**
  `country = 'FR' AND city = 'Paris'` is estimated as $P(\text{country}) \cdot P(\text{city})$, which underestimates when one implies the other; PostgreSQL's `CREATE STATISTICS ... (dependencies)` records the dependency (Example 6).
- **Opaque expressions.**
  For `f(col) = value` the planner has no statistics on `f(col)` and falls back to a fixed default selectivity, as Example 4 shows.

Errors compound through joins: a factor of 10 off at each of three joins is a factor of 1,000 at the top, which is why Leis et al. found cardinality estimation, rather than the cost model, to be the main source of bad plans.

### What to change, in order

1. Refresh statistics and add extended statistics for correlated filters.
2. Rewrite predicates to be sargable and filter as early as the semantics allow.
3. Change the physical layout: an index for selective lookups in a row store, sorting or clustering on the filter column in a column store, partitioning for large time-based tables; see [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md).
4. Reduce data volume: select only needed columns (column stores read only those), pre-aggregate before joining.
5. Use hints or planner settings (`SET enable_nestloop = off` in PostgreSQL, join hints in Spark) only as a diagnosis or last resort, because they freeze a plan that was right for yesterday's data.

## Worked examples

DuckDB examples run in the `duckdb` CLI v2.0.1 on the tables below; PostgreSQL examples run on PostgreSQL 18.7 on the same data, with indexes on `orders(ordered_at)` and `orders(customer_id)`, primary keys on both tables, `VACUUM ANALYZE` after loading and `max_parallel_workers_per_gather = 0` to keep plans readable.
Times in `EXPLAIN ANALYZE` output change from run to run; row counts and plan shapes do not.

```sql
CREATE TABLE customers AS
SELECT i AS customer_id,
       CASE i % 4 WHEN 0 THEN 'north' WHEN 1 THEN 'south' WHEN 2 THEN 'east' ELSE 'west' END AS region
FROM range(1, 100001) t(i);

CREATE TABLE orders AS
SELECT i AS order_id,
       1 + (i * 7919) % 100000 AS customer_id,
       TIMESTAMP '2026-01-01' + INTERVAL (i % 525600) MINUTE AS ordered_at,
       (i % 500) + 1 AS amount
FROM range(1, 2000001) t(i);
```

### Example 1: estimate versus actual in DuckDB

```sql
EXPLAIN ANALYZE
SELECT c.region, SUM(o.amount) AS revenue
FROM orders o JOIN customers c ON o.customer_id = c.customer_id
WHERE o.ordered_at >= TIMESTAMP '2026-06-01'
GROUP BY c.region;
```

```text
╭─ Hash Group By ────────┴───────────────────────╮
│ Groups: #0                                     │
│ Aggregates: sum(#1)                            │
│ 4 rows                                  20.0ms │
╰────────────────────────┒┎──────────────────────╯
            (two Projection nodes trimmed)
╭─ Hash Join ────────────┚┖──────────────────────╮
│ Join Type: INNER                               │
│ Conditions: customer_id = customer_id          │
│ 1,130,241 rows                          10.0ms │
╰────────────────────────┰┰──────────────────────╯
                         ┃┠─────────────────────────────────────────╮
╭─ Table Scan ───────────┚┖──────────────────────╮  ╭─ Table Scan ──┴──────────────╮
│ Table: memory.main.orders                      │  │ Table: memory.main.customers │
│ Type: Sequential Scan                          │  │ Type: Sequential Scan        │
│ Projections: customer_id, amount               │  │ Projections: customer_id,    │
│ Filters:                                       │  │              region          │
│ ordered_at >= '2026-06-01 00:00:00'::TIMESTAMP │  │ Row Groups Scanned: 1 / 1    │
│ Dynamic Filters:                               │  │ 100,000 rows             0µs │
│ optional: customer_id IN PRF(customer_id)      │  ╰──────────────────────────────╯
│ Row Groups Scanned: 13 / 17                    │
│ 1,130,241 rows                             0µs │
╰────────────────────────────────────────────────╯
```

The output is trimmed: the summary line and two projection nodes above the join are omitted.
Plain `EXPLAIN` on the same query estimated `~400,000 rows` for the filtered scan and `~393,054` for the join; the actual count is 1,130,241, almost three times more.
DuckDB estimated that 20 percent of the 2,000,000 rows pass, and it gave the same 400,000 estimate for every range filter in this note, whatever the bound: the guess ignores where the constant falls between the column's min and max.
Here the error is harmless, because the build side of the hash join (the right child, `customers`) is still the smaller input, but the same mistake inside a larger join tree is how a planner picks a bad join order.
The filter is pushed into the scan, which read 13 of 17 row groups: zone maps excluded four whose `ordered_at` range lay entirely before June.

### Example 2: the scan skips blocks only on the raw column

On a copy of `orders` sorted by `ordered_at`, the same December filter written three ways:

```sql
CREATE TABLE orders_sorted AS SELECT * FROM orders ORDER BY ordered_at, order_id;

EXPLAIN ANALYZE SELECT COUNT(*) FROM orders_sorted
WHERE ordered_at >= TIMESTAMP '2026-12-01' AND ordered_at < TIMESTAMP '2027-01-01';

EXPLAIN ANALYZE SELECT COUNT(*) FROM orders_sorted
WHERE strftime(ordered_at, '%Y-%m') = '2026-12';

EXPLAIN ANALYZE SELECT COUNT(*) FROM orders_sorted
WHERE ordered_at + INTERVAL 1 HOUR >= TIMESTAMP '2026-12-01 01:00';
```

| Predicate | Filter shown in the scan | Row groups scanned | Rows |
| :--- | :--- | ---: | ---: |
| range on `ordered_at` | `ordered_at >= '2026-12-01 00:00:00'::TIMESTAMP` | 2 / 17 | 133,920 |
| `strftime(ordered_at, '%Y-%m') = '2026-12'` | `strftime(ordered_at, '%Y-%m') = '2026-12'` | 17 / 17 | 133,920 |
| `ordered_at + INTERVAL 1 HOUR >= ...` | `(ordered_at + '01:00:00'::INTERVAL) >= '2026-12-01 01:00:00'::TIMESTAMP` | 17 / 17 | 133,920 |

All three return the same rows, but only the raw-column range skipped 15 of 17 row groups.
In the first plan the upper bound `< 2027-01-01` disappeared from the filter: column statistics prove no value reaches it, so the optimizer dropped it.
Sorting the table on the filter column is what makes zone maps effective; on the unsorted `orders` table the same December range would overlap almost every row group's min and max.

### Example 3: which rewrites DuckDB does for you

```sql
EXPLAIN SELECT COUNT(*) FROM orders_sorted
WHERE date_trunc('month', ordered_at) = TIMESTAMP '2026-06-01';

EXPLAIN SELECT COUNT(*) FROM orders_sorted
WHERE CAST(ordered_at AS DATE) = DATE '2026-06-15';
```

The `Filters` entries of the two scans, read with `EXPLAIN (FORMAT json)`:

```text
((ordered_at >= '2026-06-01 00:00:00'::TIMESTAMP) AND (ordered_at < '2026-07-01 00:00:00'::TIMESTAMP))
((ordered_at >= '2026-06-15 00:00:00'::TIMESTAMP) AND (ordered_at < '2026-06-16 00:00:00'::TIMESTAMP))
```

DuckDB v2.0.1 recognises truncation and date casts compared to a constant and rewrites them into sargable ranges.
It did not rewrite `strftime` or arithmetic on the column in Example 2, and other engines make different choices, so the range form remains the portable habit.

### Example 4: an index the planner cannot use (PostgreSQL)

```sql
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF)
SELECT COUNT(*) FROM orders
WHERE ordered_at >= TIMESTAMP '2026-03-10' AND ordered_at < TIMESTAMP '2026-03-11';
```

```text
 Aggregate  (cost=199.82..199.83 rows=1 width=8) (actual rows=1.00 loops=1)
   Buffers: shared hit=1 read=11
   ->  Index Only Scan using orders_ordered_at_idx on orders  (cost=0.43..184.29 rows=6213 width=0) (actual rows=5760.00 loops=1)
         Index Cond: ((ordered_at >= '2026-03-10 00:00:00'::timestamp without time zone) AND (ordered_at < '2026-03-11 00:00:00'::timestamp without time zone))
         Heap Fetches: 0
         Index Searches: 1
         Buffers: shared hit=1 read=11
```

```sql
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF)
SELECT COUNT(*) FROM orders
WHERE date_trunc('day', ordered_at) = TIMESTAMP '2026-03-10';
```

```text
 Aggregate  (cost=44745.00..44745.01 rows=1 width=8) (actual rows=1.00 loops=1)
   Buffers: shared hit=2962 read=11758
   ->  Seq Scan on orders  (cost=0.00..44720.00 rows=10000 width=0) (actual rows=5760.00 loops=1)
         Filter: (date_trunc('day'::text, ordered_at) = '2026-03-10 00:00:00'::timestamp without time zone)
         Rows Removed by Filter: 1994240
```

The planning-buffer lines are trimmed.
The range touches 12 pages through the index; the `date_trunc` form reads all 14,720 pages of the table and discards 1,994,240 rows.
The second estimate is also worse: with no statistics on `date_trunc('day', ordered_at)` the planner assumed 10,000 rows, 0.5 percent of the table, while the histogram on the raw column gave 6,213 against an actual 5,760.

### Example 5: the three join algorithms (PostgreSQL)

The full join of `orders` to `customers` for revenue by region, with costs omitted:

```text
 HashAggregate
   Group Key: c.region
   ->  Hash Join
         Hash Cond: (o.customer_id = c.customer_id)
         ->  Seq Scan on orders o
         ->  Hash
               ->  Seq Scan on customers c
```

Both inputs are read once; the 100,000 customers form the hash table and the 2,000,000 orders probe it.

A selective version, the orders of a five-minute window with their region:

```sql
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT o.order_id, c.region FROM orders o JOIN customers c ON o.customer_id = c.customer_id
WHERE o.ordered_at >= TIMESTAMP '2026-03-10 09:00' AND o.ordered_at < TIMESTAMP '2026-03-10 09:05';
```

```text
 Nested Loop  (cost=0.72..273.60 rows=22 width=9) (actual rows=20.00 loops=1)
   ->  Index Scan using orders_ordered_at_idx on orders o  (cost=0.43..90.78 rows=22 width=12) (actual rows=20.00 loops=1)
         Index Cond: ((ordered_at >= '2026-03-10 09:00:00'::timestamp without time zone) AND (ordered_at < '2026-03-10 09:05:00'::timestamp without time zone))
         Index Searches: 1
   ->  Index Scan using customers_pkey on customers c  (cost=0.29..8.31 rows=1 width=9) (actual rows=1.00 loops=20)
         Index Cond: (customer_id = o.customer_id)
         Index Searches: 20
```

Twenty outer rows make 20 primary-key probes cheaper than hashing 100,000 customers; note `loops=20` on the inner node.

With `SET enable_hashjoin = off`, the full join becomes a merge join over two index scans that already deliver rows in `customer_id` order:

```text
 HashAggregate
   Group Key: c.region
   ->  Merge Join
         Merge Cond: (o.customer_id = c.customer_id)
         ->  Index Scan using orders_customer_id_idx on orders o
         ->  Index Scan using customers_pkey on customers c
```

The planner rejected this plan by cost when it was free to choose; disabling a node type is a diagnostic tool, not a fix.

### Example 6: correlated columns and extended statistics (PostgreSQL)

```sql
CREATE TABLE events AS
SELECT i AS event_id,
       'country_' || (i % 100) AS country,
       'city_' || (i % 1000) AS city
FROM generate_series(1, 1000000) AS i;
ANALYZE events;

EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT * FROM events WHERE country = 'country_7' AND city = 'city_7';
```

```text
 Seq Scan on events  (cost=0.00..21400.00 rows=10 width=22) (actual rows=1000.00 loops=1)
   Filter: ((country = 'country_7'::text) AND (city = 'city_7'::text))
   Rows Removed by Filter: 999000
```

Every `city_7` row is also a `country_7` row, but the planner multiplied the selectivities: $10^6 \times \frac{1}{100} \times \frac{1}{1000} = 10$, a hundredfold underestimate.

```sql
CREATE STATISTICS events_country_city (dependencies) ON country, city FROM events;
ANALYZE events;
```

```text
 Seq Scan on events  (cost=0.00..21400.00 rows=996 width=22) (actual rows=1000.00 loops=1)
```

The scan is the same, but the estimate that feeds every operator above it is now right; in a join, the 10-row estimate is exactly what would have triggered a nested loop over 1,000 rows of real input.

## Pitfalls

- Reading only `EXPLAIN` and trusting the estimates; the actual-versus-estimated gap in `EXPLAIN ANALYZE` is where most problems show.
- Running `EXPLAIN ANALYZE` on an `UPDATE` or `DELETE` outside a rolled-back transaction, which performs the change.
- Comparing PostgreSQL cost numbers across different queries, or reading them as milliseconds.
- Forgetting to multiply actual rows by `loops` on the inner side of a nested loop.
- Wrapping a filtered column in `date_trunc`, `CAST`, `UPPER`, `COALESCE` or arithmetic and losing the index or zone-map skip.
- Loading a staging table and querying it before `ANALYZE` runs, so the planner plans for an empty table.
- Filtering on correlated columns without extended statistics, which makes the planner choose nested loops for large inputs.
- Fixing a plan with `enable_*` settings or hints instead of fixing the estimate, which freezes a plan that breaks when data grows.
- Assuming an index helps a column store; in DuckDB, Snowflake or BigQuery, sort or cluster order and file pruning matter far more than indexes.
- Judging a query by one run with a cold or warm cache; buffer hits and reads differ between runs, so compare the work done (pages, rows) as well as time.

## Interview questions

> [!question]- sql-plan-explain-vs-analyze | What is the difference between EXPLAIN and EXPLAIN ANALYZE?
> `EXPLAIN` shows the chosen plan and its estimates without running the query.
> `EXPLAIN ANALYZE` runs it and adds actual rows and time per operator, so you can compare estimates with reality; it also executes any data changes.

> [!question]- sql-plan-first-thing | What is the first thing you look for in an EXPLAIN ANALYZE output?
> The operator where estimated rows and actual rows diverge by an order of magnitude or more.
> Every choice above that node, including join order and algorithm, was based on the wrong number.

> [!question]- sql-plan-join-algorithms | When does an optimizer choose a nested loop, a hash join or a merge join?
> Nested loop when the outer side is small and the inner side has an index on the join key, or when the condition is not an equality.
> Hash join for large unsorted equi-joins, building on the smaller side.
> Merge join when both inputs already arrive sorted on the join key.

> [!question]- sql-plan-nested-loop-disaster | Why does a nested loop join suddenly make a query 1,000 times slower after a data load?
> The planner estimated a few outer rows, typically from stale statistics, and the real outer input is now huge.
> Each outer row triggers an inner probe, so cost grows with the true row count; `ANALYZE` the table so it picks a hash join.

> [!question]- sql-plan-sargable | What makes a predicate sargable, and how do you fix WHERE date_trunc('day', ts) = '2026-03-10'?
> A predicate is sargable when it compares the raw column with a constant range, so an index or zone map can skip non-matching data.
> Rewrite it as `ts >= '2026-03-10' AND ts < '2026-03-11'`.

> [!question]- sql-plan-correlated-columns | Why does the planner underestimate WHERE country = 'FR' AND city = 'Paris'?
> It multiplies the two selectivities, assuming the columns are independent, while city almost determines country.
> In PostgreSQL, `CREATE STATISTICS ... (dependencies)` on the two columns fixes the estimate.

> [!question]- sql-plan-hash-join-memory | What is the main cost risk of a hash join and how do you reduce it?
> The build side must fit in memory, otherwise the join spills partitions to disk and slows down sharply.
> Build on the smaller input, filter and project before the join, and raise the work memory only if the input is inherently large.

> [!question]- sql-plan-column-store-index | Why is adding an index often the wrong fix for a slow filter in DuckDB, Snowflake or BigQuery?
> Those engines skip data through zone maps or file and partition pruning on min and max values, which only works when the data is sorted or clustered on the filter column.
> Sorting, clustering or partitioning on that column, plus a sargable predicate, usually helps far more than an index.

> [!question]- sql-plan-loops | An inner node shows actual rows=1 loops=50000. How many rows did it produce?
> 50,000.
> Actual rows are reported per loop, so multiply by `loops` to get the total.

> [!question]- sql-plan-hints | Why are optimizer hints a last resort in pipelines?
> A hint freezes one plan regardless of data volume and distribution, so it can turn into the bad plan as the data grows.
> Fixing statistics and predicates lets the optimizer keep adapting.

## Further reading

- PostgreSQL documentation, [Using EXPLAIN](https://www.postgresql.org/docs/current/using-explain.html) and [Statistics Used by the Planner](https://www.postgresql.org/docs/current/planner-stats.html) - the reference for reading plans and estimates.
- DuckDB documentation, [Profiling](https://duckdb.org/docs/stable/dev/profiling) - `EXPLAIN ANALYZE` and the JSON profiler.
- Viktor Leis et al., "How Good Are Query Optimizers, Really?", PVLDB 9(3), 2015 - the Join Order Benchmark study showing cardinality estimation dominates plan quality.
- [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md) - how the optimizer searches plan space and costs alternatives.
- Practice drills: the archived [Improving Query Performance in SQL Server](../90-Archive/DataCamp-SQL/Improving-Query-Performance-in-SQL-Server) course.

## Related in the library

- [Window functions and query optimisation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/08-window-function-query-optimisation.md) - MySQL scan types and general tuning tips.
- [SQL and SQLAlchemy interview prep](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/06-SQL-and-SQLAlchemy.md) - EXPLAIN questions from the application-developer side.
- [PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md) - how PostgreSQL's planner statistics fit its overall architecture.
