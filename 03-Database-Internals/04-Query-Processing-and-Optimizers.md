---
type: concept
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [query-plans-and-optimization]
est_hours: 3
aliases: [Query optimizer, Cost-based optimization, CBO, Volcano model, Vectorized execution, Runtime filters]
sources: [Selinger et al. - Access Path Selection in a Relational Database Management System (SIGMOD 1979), Graefe - Volcano an Extensible and Parallel Query Evaluation System (IEEE TKDE 1994), Boncz Zukowski and Nes - MonetDB/X100 Hyper-Pipelining Query Execution (CIDR 2005), Neumann - Efficiently Compiling Efficient Query Plans for Modern Hardware (PVLDB 2011), Leis et al. - How Good Are Query Optimizers Really (PVLDB 2015), PostgreSQL 18 documentation - Planner Method Configuration and Extended Statistics https://www.postgresql.org/docs/18/planner-stats.html, Spark 4.3 documentation - Performance Tuning and Configuration https://spark.apache.org/docs/latest/sql-performance-tuning.html, Trino 484 documentation - Dynamic filtering https://trino.io/docs/current/admin/dynamic-filtering.html, DuckDB 2.0 documentation - Vectors https://duckdb.org/docs/2.0/internals/vector.html, DuckDB 2.0 documentation - Join Operations https://duckdb.org/docs/2.0/guides/performance/join_operations, Examples executed on PostgreSQL 18.7 and DuckDB v2.0.1]
---

# Query Processing and Optimizers

## TL;DR

- An optimizer applies rule-based rewrites (predicate pushdown, projection pruning, subquery decorrelation) that are always beneficial, then a cost-based search over join orders and physical operators that depends on cardinality estimates.
- Execution engines run plans in one of three styles: Volcano (one row per `next()` call), vectorized (batches of about a thousand values per call) or compiled (the plan fused into tight generated loops); analytical engines use the last two.
- Join ordering is the hardest choice: the number of orders grows factorially, so engines use dynamic programming up to a limit and heuristics beyond it (PostgreSQL switches to its genetic optimizer at 12 relations by default).
- Cardinality estimation multiplies selectivities as if predicates were independent; correlated columns make estimates wrong by orders of magnitude, and the error compounds up the join tree.
- Adaptive query execution and runtime filters fix plans with facts learned during execution: Spark re-plans at shuffle boundaries, and Spark, Trino and DuckDB push join-key filters from the build side into the probe-side scan.
- Measured here: a forced bad join order took 7.4 s instead of 0.3 s on PostgreSQL 18.7, and a correlated predicate was underestimated 100-fold until `CREATE STATISTICS` fixed it.

## Learning objectives

- Explain the Volcano iterator model, vectorized execution and code generation, and why analytical engines moved away from Volcano.
- Describe cost-based optimization, join ordering and cardinality estimation, including where estimates fail.
- Explain predicate pushdown, projection pruning and other rule-based rewrites.
- Explain adaptive query execution and runtime filters and identify them in a plan.

## Core concepts

### The pipeline from SQL to a running plan

[How a Database Works](01-How-a-Database-Works.md) traced a query through parser, analyzer, rewriter, planner and executor.
This note opens the last two boxes.
Reading `EXPLAIN` output, the three join algorithms and writing sargable predicates are covered in [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md); here the focus is on why the optimizer picks what it picks and how the executor runs it.

```mermaid
flowchart LR
    A[Bound logical plan] --> B[Rule-based rewrites]
    B --> C[Cost-based search: join order, access paths, algorithms]
    S[(Statistics: row counts, NDV, histograms, MCVs)] --> C
    C --> D[Physical plan]
    D --> E[Executor: Volcano, vectorized or compiled]
    E -->|runtime statistics| F[Adaptive re-planning and runtime filters]
    F --> E
```

### Rule-based rewrites

Some transformations are improvements regardless of data, so optimizers apply them unconditionally, usually as a fixed-point loop over rewrite rules (Spark's Catalyst and Apache Calcite are both built this way):

- **Predicate pushdown** moves filters as close to the scan as possible: below joins, into subqueries and views, and into the storage layer, where a Parquet reader or warehouse can skip row groups or micro-partitions using min/max statistics.
- **Projection pruning** (column pruning) drops columns no operator needs, which in a columnar format means those columns are never read from storage.
- **Constant folding and predicate simplification**: `WHERE 1 = 1 AND x > 2 + 3` becomes `x > 5`, and contradictory predicates make a branch empty.
- **Subquery decorrelation**: `WHERE x IN (SELECT ...)` and correlated `EXISTS` become semi-joins and anti-joins so the join machinery, and join ordering, can handle them.
- **Outer-join simplification**: a `LEFT JOIN` whose right side is then filtered with a null-rejecting predicate becomes an inner join, which gives the join orderer more freedom.
- **Transitive predicates**: from `a.id = b.id AND a.id = 7` the optimizer infers `b.id = 7` and pushes it into `b`'s scan.

Pushdown is limited by semantics, not by effort.
A filter cannot move below an outer join on the null-supplying side, below a window function unless it is on the partition key, or into a source whose connector cannot evaluate it, which is why connector capabilities matter so much in federated engines such as Trino.

### Cost-based optimization

Rewrites leave many equivalent plans that differ in cost by orders of magnitude.
Selinger's System R optimizer (1979) set the template every engine still follows:

1. Estimate the cardinality (row count) of every intermediate result from table statistics and predicate selectivities.
2. Estimate the cost of each physical operator from those cardinalities with a cost model of I/O and CPU.
3. Search the space of plans for the lowest total cost, keeping "interesting orders" (a sorted output that a later merge join or `ORDER BY` can reuse) as separate candidates.

PostgreSQL's cost model is expressed in units of one sequential page read (`seq_page_cost = 1`, `random_page_cost = 4` by default), plus per-tuple CPU costs.
Distributed engines add network cost: Spark's and Trino's choices between broadcast and shuffle joins are cost decisions about bytes moved; see [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md).

### Join ordering

Joins are commutative and associative, so the order of $n$ joins is a free choice, and the search space explodes:

| Relations | Left-deep orders ($n!$) | Bushy trees ($\frac{(2n-2)!}{(n-1)!}$) | DP subsets ($3^n$ bound) |
| ---: | ---: | ---: | ---: |
| 3 | 6 | 12 | 27 |
| 5 | 120 | 1,680 | 243 |
| 8 | 40,320 | 17,297,280 | 6,561 |
| 10 | 3,628,800 | 17,643,225,600 | 59,049 |
| 12 | 479,001,600 | 28,158,588,057,600 | 531,441 |

Dynamic programming makes the search tractable: the best plan for a set of relations is built from the best plans of its subsets, so the work grows roughly as $3^n$ instead of factorially.
Even that becomes too slow somewhere past a dozen relations, so engines cap it:

- PostgreSQL uses exhaustive dynamic programming and switches to the genetic query optimizer (GEQO) when a query has `geqo_threshold` (default 12) or more relations.
  It also stops reordering explicit `JOIN` syntax beyond `join_collapse_limit` (default 8) items and subqueries beyond `from_collapse_limit` (default 8).
- Spark SQL's cost-based join reordering is off by default (`spark.sql.cbo.enabled` and `spark.sql.cbo.joinReorder.enabled` are `false` in Spark 4.3), so Spark mostly joins in the written order and relies on adaptive execution to fix join strategies at runtime.
- DuckDB orders joins exactly with dynamic programming and switches to a greedy approximation when a join has `approximate_join_order_threshold` (default 12 in v2.0.1) or more tables, or when exact enumeration exceeds its budget.

The practical lesson for pipeline authors: in an engine without join reordering, the order you write is the plan, so join the most selective tables first.

### Cardinality estimation and why it fails

Estimates start from per-column statistics collected by `ANALYZE`: number of distinct values, most common values with frequencies, a histogram, null fraction and physical correlation.
Combining predicates uses three textbook assumptions:

- **Uniformity**: values not in the MCV list are equally frequent.
- **Independence**: $sel(p_1 \wedge p_2) = sel(p_1) \cdot sel(p_2)$.
- **Inclusion**: join keys on the smaller side all find a match on the larger side.

Real data violates all three.
City and zip code, product and category, `country = 'DE'` and `currency = 'EUR'` are correlated, so independence underestimates their conjunction.
Leis et al. ("How Good Are Query Optimizers, Really?", 2015) showed on the Join Order Benchmark that estimation errors grow exponentially with the number of joins and that they, not the cost model, cause most bad plans.
An underestimate is the dangerous direction: it makes nested-loop joins and in-memory hash tables look safe for inputs that turn out to be huge.

Remedies, roughly in order of preference:

1. Keep statistics fresh; run `ANALYZE` after bulk loads, because autovacuum's analyze trigger may lag behind a large batch.
2. Tell the engine about correlations: PostgreSQL's `CREATE STATISTICS` supports `dependencies`, `ndistinct` and `mcv` kinds on column groups.
3. Raise the statistics target for skewed columns (`ALTER TABLE ... ALTER COLUMN ... SET STATISTICS`).
4. Let the engine observe actual sizes at runtime, which is what adaptive execution does.
5. Only then, hints or forced join order, which freeze a plan that will be wrong when data changes.

### Execution models

Once a plan is chosen, the executor's design decides how much CPU each row costs.

| Model | Unit per call | Where | Strength | Weakness |
| :--- | :--- | :--- | :--- | :--- |
| Volcano iterator | One tuple | PostgreSQL, MySQL, SQLite, Oracle row engine | Simple, composable, low latency per row, little memory | A virtual call and interpretation per tuple per operator; poor CPU cache use |
| Vectorized | A batch of values per column (DuckDB: 2,048) | DuckDB, ClickHouse, Velox, DataFusion, Databricks Photon, Snowflake | Amortizes interpretation over the batch; tight loops that compilers turn into SIMD | Materializes batches between operators |
| Compiled (codegen) | Whole pipelines fused into one loop | HyPer and Umbra, Spark whole-stage codegen, PostgreSQL JIT for expressions | Values stay in CPU registers across operators | Compilation latency; harder to debug and profile |

Graefe's Volcano model (1994) gives every operator `open()`, `next()` and `close()`; a parent pulls one tuple at a time from its children.
For OLTP queries that touch a few rows, the per-tuple overhead is irrelevant next to I/O.
For an analytical query that aggregates a billion rows in memory, the overhead dominates: each tuple pays function calls, branch mispredictions and type dispatch in every operator.
MonetDB/X100 (Boncz et al., 2005) answered with vectorization: operators exchange vectors of values, the interpretation cost is paid once per vector, and the inner loops are simple enough for SIMD.
HyPer (Neumann, 2011) answered with compilation: the plan is split into pipelines at materialization points (hash-table builds, sorts) and each pipeline becomes one generated loop.
Both approaches reach similar performance on analytical workloads; most new engines choose vectorization because it is easier to build, debug and make adaptive.
PostgreSQL stays Volcano but JIT-compiles expression evaluation and tuple deforming with LLVM when a plan's cost exceeds `jit_above_cost` (default 100,000).
The CPU-level reasons (caches, SIMD, branch prediction) are in [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md), and the storage side of the same story is in [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md).

### Adaptive query execution

Static plans are committed before any data is read, so every estimation error is locked in.
Adaptive execution re-optimizes at points where the engine has materialized an intermediate result and therefore knows its true size.
Spark's AQE, enabled by default since Spark 3.2.0, re-plans at shuffle boundaries using map-output statistics to:

- coalesce many small post-shuffle partitions into fewer tasks;
- convert a sort-merge join into a broadcast hash join (or shuffled hash join) when one side turned out small;
- split skewed partitions of a sort-merge join into several tasks.

The details and configuration keys are in [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md).
Other engines adapt inside operators instead: a hash join that spills to disk when its build side exceeds memory, or an aggregation that switches strategy when it sees few duplicates.

### Runtime filters

A selective join usually has a small build side (dimension rows that pass a filter) and a huge probe side (the fact table).
A runtime filter, also called a dynamic filter or sideways information passing, is built from the build side's join keys while the hash table is constructed and pushed into the probe side's scan before most of it is read.
The filter can be a min/max range, an `IN` list or a Bloom filter, and storage that keeps min/max statistics per row group or partition can skip whole files with it.

- Trino enables dynamic filtering by default (`enable-dynamic-filtering`), and with the Hive connector it prunes partitions and ORC or Parquet row groups.
- Spark has dynamic partition pruning (`spark.sql.optimizer.dynamicPartitionPruning.enabled`, default `true` since 3.0.0) and runtime Bloom-filter joins (`spark.sql.optimizer.runtime.bloomFilter.enabled`, default `true` in Spark 4.3).
- DuckDB shows the pushed filter as `Dynamic Filters` on the probe-side scan, as the worked example demonstrates.

Runtime filters matter most for star-schema queries on lakehouse tables, where the fact table is partitioned or clustered by the dimension key; see [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md).

## Worked examples

### Example 1: pushdown, pruning and a runtime filter in one DuckDB plan

DuckDB v2.0.1, 4 threads, a 5,000,000-row `orders` Parquet file (100,000-row row groups, not sorted by date) and a 100,000-row in-memory `customers` table where 10% of customers are in `DE`:

```sql
CREATE TABLE customers AS
SELECT i AS customer_id, CASE WHEN i % 10 = 0 THEN 'DE' ELSE 'US' END AS country, 'name_' || i AS name
FROM range(1, 100001) t(i);
CREATE TABLE orders AS
SELECT i AS order_id, (i * 7919) % 100000 + 1 AS customer_id, ((i * 31) % 10000) / 100.0 AS amount,
       DATE '2026-01-01' + CAST(i % 365 AS INTEGER) AS order_date, repeat('x', 50) AS notes
FROM range(1, 5000001) t(i);
COPY orders TO 'orders.parquet' (FORMAT parquet, ROW_GROUP_SIZE 100000);

EXPLAIN ANALYZE
SELECT c.country, sum(o.amount) AS revenue
FROM read_parquet('orders.parquet') o JOIN customers c USING (customer_id)
WHERE o.order_date >= DATE '2026-12-01' AND c.country = 'DE'
GROUP BY c.country;
```

The two scan nodes of the plan, trimmed to the relevant lines:

```text
Table Scan  Function: READ_PARQUET            Table Scan  Table: memory.main.customers
Projections: customer_id, amount              Projections: customer_id, country
Filters: order_date >= '2026-12-01'::DATE     Filters: country = 'DE'
Dynamic Filters:                              10,000 rows
  optional: customer_id IN PRF(customer_id)
Row Groups Scanned: 50 / 50
41,094 rows
```

The summary reported `Total Time: 0.180s` and `Data Read: 35.9 MB`.
Three optimizations are visible:

- **Predicate pushdown**: both `WHERE` predicates moved into their scans, below the join.
- **Projection pruning**: the Parquet scan projects only `customer_id` and `amount`; `order_date` is evaluated inside the scan and the 50-character `notes` column is never read.
- **Runtime filter**: the hash join built its table from the 10,000 German customers and pushed a filter on `customer_id` into the Parquet scan, so non-matching orders are discarded inside the reader.

The join order is also cost-based: the filtered `customers` side (10,000 rows) is the hash-join build side, and the large Parquet side is the probe.

`Row Groups Scanned: 50 / 50` shows that min/max pruning could not help, because order dates are spread through every row group.
Rewriting the same file sorted by `order_date` changes that:

```sql
COPY (SELECT * FROM orders ORDER BY order_date, order_id)
  TO 'orders_sorted.parquet' (FORMAT parquet, ROW_GROUP_SIZE 100000);
EXPLAIN ANALYZE SELECT sum(amount) FROM read_parquet('orders_sorted.parquet')
WHERE order_date >= DATE '2026-12-01';
```

| File | Row groups scanned | Rows passing | Data read | Total time |
| :--- | ---: | ---: | ---: | ---: |
| `orders_sorted.parquet` | 5 / 50 | 424,638 | 590.2 kB | 0.0053 s |

Pushdown is only as good as the physical layout under it; this is why clustering and sort order are pipeline decisions, covered in [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md).

### Example 2: correlated predicates break the independence assumption

PostgreSQL 18.7, a 1,000,000-row table where `city` and `zip` are perfectly correlated (each has 100 values and `zip = city`):

```sql
CREATE TABLE addr (id int, city int, zip int);
INSERT INTO addr SELECT g, g % 100, g % 100 FROM generate_series(1, 1000000) g;
ANALYZE addr;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF) SELECT * FROM addr WHERE city = 7 AND zip = 7;

CREATE STATISTICS addr_city_zip (dependencies) ON city, zip FROM addr;
ANALYZE addr;
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF) SELECT * FROM addr WHERE city = 7 AND zip = 7;
```

| Statistics | Estimated rows | Actual rows |
| :--- | ---: | ---: |
| Per-column only | 101 | 10000 |
| With `CREATE STATISTICS ... (dependencies)` | 10000 | 10000 |

Without extended statistics the planner multiplies $\frac{1}{100} \times \frac{1}{100}$ and expects about 100 rows; the true answer is $\frac{1}{100}$ of the table.
The estimate varies slightly between `ANALYZE` runs (97 and 98 in other runs) because statistics come from a sample.

The error propagates.
Joining the filtered rows to a 3,000,000-row `visits` table (three visits per address, indexed on `addr_id`) with per-column statistics only:

```text
Nested Loop  (cost=0.43..20847.71 rows=288 width=0) (actual rows=30000.00 loops=1)
  ->  Seq Scan on addr a  (cost=0.00..20406.00 rows=97 width=4) (actual rows=10000.00 loops=1)
  ->  Index Only Scan using visits_addr_idx on visits v  (... rows=3 ...) (actual rows=3.00 loops=10000)
```

A 100-fold underestimate at the leaf became a 104-fold underestimate of the join (288 versus 30,000).
Here the nested loop happened to be a reasonable plan anyway, but in a deeper query the next operator would be costed for 288 rows, and that is how a dashboard query ends up running a nested loop over millions of rows.
With the dependency statistics in place the same join was estimated at 29,366 rows.

### Example 3: what join ordering is worth

PostgreSQL 18.7, parallelism disabled, joining `visits` (3,000,000 rows), `addr` (1,000,000) and a 100-row `cities` table filtered to one city:

```sql
SELECT count(*)
FROM visits v
JOIN addr a   ON v.addr_id = a.id
JOIN cities c ON a.city = c.city_id
WHERE c.name = 'city_7';
```

With the optimizer free to reorder, it starts from the selective side: `cities` (1 row) hash-joined to `addr` (10,000 rows survive), then an index nested loop into `visits`.
With `SET join_collapse_limit = 1`, PostgreSQL must join in the written order, so it hash-joins all of `visits` to all of `addr` first:

```text
Hash Join (actual rows=30000.00 loops=1)
  ->  Hash Join (actual rows=3000000.00 loops=1)
        ->  Seq Scan on visits v (actual rows=3000000.00 loops=1)
        ->  Hash (actual rows=1000000.00 loops=1)
              Buckets: 262144  Batches: 8  Memory Usage: 6935kB
  ->  Hash (actual rows=1.00 loops=1)
Buffers: shared hit=9949 read=26386, temp read=10687 written=10687
```

| Join order | Largest intermediate result | Spilled to temp | Execution time, run 1 | Execution time, run 2 |
| :--- | ---: | :--- | ---: | ---: |
| Chosen by optimizer | 10,000 rows | no | 594.930 ms | 321.396 ms |
| Written order forced | 3,000,000 rows | yes, 8 batches | 7853.887 ms | 7430.035 ms |

Same query, same data, same machine: the written order is 13 to 23 times slower across the two runs because it builds a million-row hash table that spills to disk and produces a three-million-row intermediate result that the last join throws away.
This is exactly the plan an engine without join reordering, such as Spark with CBO off, would run for this query as written.

## Pitfalls

- Writing joins in a "natural" order in engines that do not reorder (Spark with CBO off, some federated connectors) and assuming the optimizer will fix it.
- Loading a large batch and querying it before statistics are refreshed; the planner still thinks the table is small.
- Ignoring correlated predicates in dashboards and dbt models, then adding hints instead of extended statistics.
- Expecting predicate pushdown to skip data in files that are not sorted or clustered on the filtered column; min/max statistics then overlap in every row group.
- Wrapping a filter column in a function or casting it, which blocks pushdown into indexes and into file statistics.
- Raising `join_collapse_limit` or `geqo_threshold` far beyond their defaults for 20-table queries; planning time grows exponentially and can exceed execution time.
- Assuming AQE fixes everything; it can change join strategies and partition counts at shuffle boundaries, but it cannot reorder joins that have already executed.
- Comparing engines on one query and attributing the gap to "vectorization" when the real difference is pushdown or layout.

## Interview questions

> [!question]- dbi-qp-volcano-vs-vector | Why did analytical engines move from the Volcano iterator model to vectorized execution?
> Volcano pays a function call and interpretation overhead per tuple per operator, which dominates when data is in memory and queries touch billions of rows.
> Vectorized operators process a batch of values per call, amortizing that overhead and producing tight loops the compiler can turn into SIMD.

> [!question]- dbi-qp-codegen | What is the difference between vectorized execution and query compilation?
> Vectorization keeps generic operators but feeds them batches; compilation fuses a pipeline of operators into one generated loop so values stay in registers.
> Both reach similar analytical performance; compilation adds compile latency and is harder to debug and to make adaptive.

> [!question]- dbi-qp-pushdown-limits | Name two situations in which the optimizer cannot push a filter below an operator.
> A filter on the null-supplying side of an outer join cannot move below it without changing results.
> A filter on a window function's output, or on a non-partition column below a window, cannot move below the window.

> [!question]- dbi-qp-join-order-search | How do optimizers search join orders when the space is factorial, and what does PostgreSQL do for large queries?
> They use dynamic programming over subsets, roughly 3 to the n work, reusing the best plan for each subset.
> PostgreSQL switches to its genetic optimizer at `geqo_threshold` (12) relations and stops reordering explicit joins beyond `join_collapse_limit` (8).

> [!question]- dbi-qp-independence | Why do correlated predicates cause underestimates, and how do you fix it in PostgreSQL?
> The planner multiplies selectivities as if predicates were independent, so two correlated 1% predicates are estimated at 0.01% instead of 1%.
> `CREATE STATISTICS ... (dependencies)` or `(mcv)` on the column group lets the planner use their joint distribution.

> [!question]- dbi-qp-underestimate-danger | Why is underestimating cardinality more dangerous than overestimating it?
> Underestimates make nested-loop joins and in-memory hash tables look cheap, and those plans degrade catastrophically when inputs are large.
> Overestimates usually pick hash or merge joins that are merely suboptimal for small inputs.

> [!question]- dbi-qp-error-compounding | A single-table estimate is off by 100x. What happens to estimates higher in the plan?
> The error propagates and usually compounds, because each join's estimate is built from its inputs' estimates.
> Leis et al. showed estimation errors grow roughly exponentially with the number of joins.

> [!question]- dbi-qp-aqe | What can Spark's adaptive query execution change at runtime, and what can it not?
> At shuffle boundaries it can coalesce partitions, switch a sort-merge join to a broadcast or shuffled hash join, and split skewed partitions.
> It cannot undo work already done, so it does not reorder joins that have executed or fix a bad scan.

> [!question]- dbi-qp-runtime-filter | What is a runtime (dynamic) filter and when does it pay off?
> A filter built from the build side's join keys during execution and pushed into the probe side's scan.
> It pays off for selective star joins where the fact table is partitioned or clustered on the join key, so whole files or row groups are skipped.

> [!question]- dbi-qp-written-order | In which engines does the order in which you write joins matter, and why?
> Engines without cost-based join reordering, such as Spark SQL with `spark.sql.cbo.joinReorder.enabled` false (the default), or PostgreSQL beyond `join_collapse_limit`.
> They execute joins in roughly the written order, so joining a large fact table before a selective dimension creates huge intermediate results.

## Further reading

- P. Griffiths Selinger et al., "Access Path Selection in a Relational Database Management System", SIGMOD 1979 - the original cost-based optimizer.
- Goetz Graefe, "Volcano - An Extensible and Parallel Query Evaluation System", IEEE TKDE 6(1), 1994 - the iterator model.
- Peter Boncz, Marcin Zukowski and Niels Nes, "MonetDB/X100: Hyper-Pipelining Query Execution", CIDR 2005 - vectorized execution.
- Thomas Neumann, "Efficiently Compiling Efficient Query Plans for Modern Hardware", PVLDB 4(9), 2011 - data-centric code generation.
- Viktor Leis et al., "How Good Are Query Optimizers, Really?", PVLDB 9(3), 2015 - cardinality estimation errors on the Join Order Benchmark.
- PostgreSQL documentation, [Statistics Used by the Planner](https://www.postgresql.org/docs/18/planner-stats.html) - extended statistics.
- Trino documentation, [Dynamic filtering](https://trino.io/docs/current/admin/dynamic-filtering.html).

## Related in the library

- [Window functions, query optimisation and stored procedures](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/08-window-function-query-optimisation.md) - introductory MySQL scan types and query-tuning guidelines.
- [DBMS complete reference](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/dbms_complete_reference.md) - relational algebra and query-processing vocabulary.
