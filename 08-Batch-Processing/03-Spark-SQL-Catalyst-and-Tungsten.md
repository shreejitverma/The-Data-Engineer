---
type: concept
track: [pipelines, platform, ml]
tier: advanced
status: solid
prereqs: [spark-rdds-dataframes-and-datasets, query-processing-and-optimizers]
est_hours: 2.5
aliases: [Catalyst, Tungsten, Whole-stage codegen, Spark explain, Spark AQE]
sources: [Armbrust et al. - Spark SQL Relational Data Processing in Spark SIGMOD 2015, Neumann - Efficiently Compiling Efficient Query Plans for Modern Hardware PVLDB 2011, Apache Spark 4.3.0 docs - Performance Tuning https://spark.apache.org/docs/latest/sql-performance-tuning.html, Apache Spark 4.3.0 docs - ANSI Compliance https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html, Apache Spark 4.3.0 docs - SQL Migration Guide https://spark.apache.org/docs/latest/sql-migration-guide.html, Apache Spark 4.3.0 docs - EXPLAIN https://spark.apache.org/docs/latest/sql-ref-syntax-qry-explain.html, Examples and configuration defaults executed on PySpark 4.3.0 local mode]
---

# Spark SQL, Catalyst and Tungsten

## TL;DR

- Every DataFrame, Dataset and SQL query becomes a tree that Catalyst moves through four phases: analysis against the catalog, rule-based logical optimization, physical planning, and code generation.
- Most of Spark's speed comes from a few logical rules (column pruning, predicate pushdown into the scan, inferred `isnotnull` filters, partial aggregation) and from physical choices such as broadcast joins.
- Tungsten executes the plan over compact binary rows in Spark-managed memory and fuses chains of operators into one generated Java method; `*(n)` in `explain()` marks those fused stages.
- Adaptive query execution (on by default) re-plans at every shuffle boundary using real sizes: it coalesces partitions, demotes sort-merge joins to broadcast joins and splits skewed partitions.
- Since Spark 4.0 ANSI mode is on by default, so bad casts, overflow and division by zero raise errors instead of silently producing `NULL` or wrapped numbers.
- Read plans bottom up and look for four things: what the scan pushed down, where the `Exchange` nodes are, which join was chosen, and where codegen stages break.

## Learning objectives

- Trace a query through Catalyst analysis, logical optimization, physical planning and code generation.
- Explain Tungsten's binary row format, managed memory and whole-stage code generation.
- Use adaptive query execution and runtime filtering features, and know what each one changes.
- Read physical plans from `explain()` output and connect each node to a cost.

## Core concepts

### Recap and scope

Catalyst and Tungsten are introduced at overview depth in The-Distinguished-Engineer's [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) note, and the general theory of optimizers, Volcano iterators, vectorization and compiled execution lives in [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md).
This note is the practitioner's view: what each phase does to a real query, how to see it in `explain()`, and which knobs change the outcome.

### The pipeline

```mermaid
flowchart LR
    Q[SQL or DataFrame code] --> U[Unresolved logical plan]
    U -->|catalog, functions, types| A[Analyzed logical plan]
    A -->|rule batches to fixed point| O[Optimized logical plan]
    O -->|strategies, statistics| P[Physical plan]
    P -->|whole-stage codegen| C[Generated Java, compiled by Janino]
    C --> R[RDD of InternalRow, run as stages]
    R -->|shuffle or broadcast stage finishes| AQE[AQE: re-optimize with runtime stats]
    AQE --> P
```

1. **Analysis.**
   The parser yields an unresolved plan with names such as `'amount` that mean nothing yet.
   The analyzer resolves them against the catalog and the input schemas, assigns each attribute a unique id (`amount#11`), resolves functions and inserts casts.
   Misspelled columns, ambiguous references and type mismatches fail here, before any job runs, which is why a DataFrame typo raises an error on the line that writes it.
2. **Logical optimization.**
   Batches of rewrite rules run until the plan stops changing.
   The rules that matter most day to day are predicate pushdown (move filters below projections and joins and into the data source), column pruning (read only referenced columns), constant folding (`10 * 5` becomes `50.0`), null-filter inference (an inner equi-join cannot match `NULL` keys, so `isnotnull(k)` is added on both sides), and combining or removing redundant projections and filters.
3. **Physical planning.**
   Strategies turn each logical operator into one or more physical candidates and choose by rules plus size estimates: a join becomes a broadcast hash join if one side's estimated size is below `spark.sql.autoBroadcastJoinThreshold` (10 MB), otherwise usually a sort-merge join; an aggregate becomes a hash aggregate split into partial and final halves around an `Exchange`.
   The cost-based optimizer (`spark.sql.cbo.enabled`) is off by default in Spark 4.3.0; with it on, column statistics from `ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS` refine cardinality estimates and enable join reordering.
4. **Code generation.**
   Chains of operators that support it are fused into a single Java function per stage, compiled at runtime.
5. **Adaptive re-optimization.**
   With AQE, the plan is cut into query stages at each shuffle and broadcast.
   After a stage finishes, Spark re-runs optimization on the remaining plan with the measured output sizes.

### What the scan tells you

The `FileScan` node is where most avoidable cost hides, and it reports four separate things.

| Field | Meaning | What you want |
| :--- | :--- | :--- |
| `ReadSchema` | Columns actually read | Only the columns the query uses |
| `PartitionFilters` | Predicates on directory partition columns, applied before listing files | Your date or region filter appears here |
| `PushedFilters` | Predicates handed to the Parquet or ORC reader for row-group skipping | Selective predicates appear here |
| `DataFilters` | Predicates Spark still evaluates on rows after reading | Expected; pushed filters are hints, not guarantees |

Pushed filters let the reader skip row groups using min and max statistics (see [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md)), and partition filters avoid touching files at all (see [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md)).
Anything opaque to Catalyst breaks this chain: a Python UDF in a filter produces `PushedFilters: []` and a full read of the column (Example 4).
Casting the column side of a predicate, for example filtering `CAST(event_date AS STRING) = '2026-01-01'`, can have the same effect.

### Runtime filters

Two optimizations push filters discovered at runtime from one side of a join into the scan of the other.

- **Dynamic partition pruning** (`spark.sql.optimizer.dynamicPartitionPruning.enabled`, default `true`) applies when the large side is partitioned on the join key: the filtered small side's keys become a `dynamicpruningexpression` in the large side's `PartitionFilters`, so whole directories are skipped (Example 5).
- **Runtime bloom filters** (`spark.sql.optimizer.runtime.bloomFilter.enabled`, added in 3.3 and default `true` since 3.4) insert a bloom filter built from the selective side into the other side of a shuffle join, to cut shuffle volume when the key is not a partition column.

Both exist because star-schema queries usually filter the dimension (`WHERE dow = 'Sunday'`) and not the fact table, so static pushdown alone reads every fact partition.

### Tungsten: memory and row format

Tungsten is the execution layer under Catalyst's physical plan, and it attacks the costs of running on the JVM.

- **Binary rows.**
  Rows travel as `UnsafeRow`: a null bitmap, fixed 8-byte slots for fixed-width values and an offset-and-length pointer into a variable-length region for strings and nested data.
  Equality and hashing work on raw bytes, sorting compares a cached key prefix before touching the full row, and a row is one contiguous block instead of a graph of Java objects for the garbage collector to trace.
- **Managed memory.**
  Operators allocate pages through Spark's task memory manager, on heap or off heap, and report usage to the unified memory model, so a sort or hash aggregate can spill to disk when it runs out instead of throwing `OutOfMemoryError` (see [Spark Memory and Performance Tuning](06-Spark-Memory-and-Performance-Tuning.md)).
- **Columnar input.**
  The vectorized Parquet and ORC readers produce column batches (`Batched: true`); `ColumnarToRow` converts them into rows at the boundary where row-based operators start.
- **Whole-stage code generation.**
  Instead of each operator calling `next()` on its child for every row, as in the Volcano model, Spark generates one function that loops over the input and inlines the filter, projection, join probe and partial aggregate in the loop body.
  Values stay in local variables and CPU registers, and virtual calls disappear; the idea comes from Neumann's data-centric compilation.

In `explain()`, operators prefixed `*(n)` belong to codegen stage `n`.
Codegen stages break at `Exchange`, at broadcast boundaries, at Python evaluation (`ArrowEvalPython`, `BatchEvalPython`) and at operators that do not support codegen.
Very wide plans can disable it: whole-stage codegen is deactivated for a subtree with more than `spark.sql.codegen.maxFields` fields (default 100, nested fields included) or whose generated method exceeds `spark.sql.codegen.hugeMethodLimit` bytes of bytecode (default 65535, the Java method limit).

### Adaptive query execution in one table

AQE is enabled by default (`spark.sql.adaptive.enabled=true`).
Its features, all verified against the Spark 4.3.0 performance tuning guide:

| Feature | Trigger | Visible in the final plan as | Owned by |
| :--- | :--- | :--- | :--- |
| Coalesce shuffle partitions | Many small post-shuffle partitions | `AQEShuffleRead coalesced` | [Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md) |
| Sort-merge join to broadcast hash join | One side's measured size below `spark.sql.adaptive.autoBroadcastJoinThreshold` | `BroadcastHashJoin` replacing `SortMergeJoin`, `AQEShuffleRead local` | [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md) |
| Sort-merge join to shuffled hash join | Partitions small enough to hash in memory | `ShuffledHashJoin` | [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md) |
| Skew join | A partition above 5x the median and above 256 MB | `SortMergeJoin(skew=true)`, `AQEShuffleRead skewed` | [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md) |

AQE only acts at stage boundaries, so a plan with no shuffle gains nothing, and an `explain()` before execution always shows `isFinalPlan=false`: the plan that ran is visible only after an action, in the Spark UI's SQL tab or in `explain()` on the executed DataFrame.

### ANSI mode: semantics changed in Spark 4

Since Spark 4.0, `spark.sql.ansi.enabled` is `true` by default.
Under ANSI mode, `CAST('a' AS INT)` raises `CAST_INVALID_INPUT`, integer overflow raises `ARITHMETIC_OVERFLOW` and division by zero raises `DIVIDE_BY_ZERO`; with ANSI off, the first two silently returned `NULL` and a wrapped value.
This is a correctness improvement and an upgrade hazard: pipelines that relied on silent `NULL`s fail after moving from Spark 3.5.
Use `try_cast`, `try_add`, `try_divide` and friends where tolerating bad input is intended, and treat the error as a data-quality signal everywhere else.
ANSI checks reach generated code too: the codegen in Example 6 computes `id * 2` with `MathUtils.multiplyExact`, which throws on overflow instead of wrapping.

### How to read a physical plan

1. Read bottom up; leaves are scans, the root is the result.
2. At each scan, check `ReadSchema`, `PartitionFilters` and `PushedFilters`.
3. Count `Exchange` nodes: each is a shuffle, a stage boundary and usually the dominant cost.
4. Check every join's strategy and build side.
5. Look for `ArrowEvalPython` or `BatchEvalPython` (Python execution), `CartesianProduct` and `BroadcastNestedLoopJoin` (quadratic joins), and `Sort` nodes you did not ask for.
6. After execution, compare the initial and final plans to see what AQE changed.

`explain()` takes a mode: `simple` (physical plan), `extended` (all four plans), `formatted` (an operator outline followed by per-node details), `cost` (logical plan with statistics) and `codegen` (the generated Java).

## Worked examples

All examples ran on PySpark 4.3.0 in local mode.
`orders` is one million rows with columns `order_id`, `customer_id`, `amount`, `region` and `note`; `customers` is 1,000 rows with `customer_id` and `tier`; both are Parquet.

```python
q = (orders.join(customers, "customer_id")
     .where((F.col("tier") == "gold") & (F.col("amount") > 10 * 5))
     .groupBy("region").agg(F.sum("amount").alias("revenue")))
```

### Example 1: four plans with explain("extended")

```text
== Parsed Logical Plan ==
'Aggregate ['region], ['region, 'sum('amount) AS revenue#18]
+- Filter ((tier#15 = gold) AND (amount#11 > cast(50 as double)))
   +- Project [customer_id#10L, order_id#9L, amount#11, region#12, note#13, tier#15]
      +- Join Inner, (customer_id#10L = customer_id#14L)
         :- Relation [order_id#9L,customer_id#10L,amount#11,region#12,note#13] parquet
         +- Relation [customer_id#14L,tier#15] parquet

== Analyzed Logical Plan ==
region: string, revenue: double
Aggregate [region#12], [region#12, sum(amount#11) AS revenue#18]
+- Filter ((tier#15 = gold) AND (amount#11 > cast(50 as double)))
   +- Project [customer_id#10L, order_id#9L, amount#11, region#12, note#13, tier#15]
      +- Join Inner, (customer_id#10L = customer_id#14L)
         :- Relation [order_id#9L,customer_id#10L,amount#11,region#12,note#13] parquet
         +- Relation [customer_id#14L,tier#15] parquet

== Optimized Logical Plan ==
Aggregate [region#12], [region#12, sum(amount#11) AS revenue#18]
+- Project [amount#11, region#12]
   +- Join Inner, (customer_id#10L = customer_id#14L)
      :- Project [customer_id#10L, amount#11, region#12]
      :  +- Filter ((isnotnull(amount#11) AND (amount#11 > 50.0)) AND isnotnull(customer_id#10L))
      :     +- Relation [order_id#9L,customer_id#10L,amount#11,region#12,note#13] parquet
      +- Project [customer_id#14L]
         +- Filter ((isnotnull(tier#15) AND (tier#15 = gold)) AND isnotnull(customer_id#14L))
            +- Relation [customer_id#14L,tier#15] parquet

== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[region#12], functions=[sum(amount#11)], output=[region#12, revenue#18])
   +- Exchange hashpartitioning(region#12, 200), ENSURE_REQUIREMENTS, [plan_id=76]
      +- HashAggregate(keys=[region#12], functions=[partial_sum(amount#11)], output=[region#12, sum#27])
         +- Project [amount#11, region#12]
            +- BroadcastHashJoin [customer_id#10L], [customer_id#14L], Inner, BuildRight, false, false
               :- Filter ((isnotnull(amount#11) AND (amount#11 > 50.0)) AND isnotnull(customer_id#10L))
               :  +- FileScan parquet [customer_id#10L,amount#11,region#12] Batched: true, DataFilters: [isnotnull(amount#11), (amount#11 > 50.0), isnotnull(customer_id#10L)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/batch_orders.parquet], PartitionFilters: [], PushedFilters: [IsNotNull(amount), GreaterThan(amount,50.0), IsNotNull(customer_id)], ReadSchema: struct<customer_id:bigint,amount:double,region:string>
               +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, bigint, true]),false), [plan_id=71]
                  +- Project [customer_id#14L]
                     +- Filter ((isnotnull(tier#15) AND (tier#15 = gold)) AND isnotnull(customer_id#14L))
                        +- FileScan parquet [customer_id#14L,tier#15] Batched: true, DataFilters: [isnotnull(tier#15), (tier#15 = gold), isnotnull(customer_id#14L)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/batch_customers.parquet], PartitionFilters: [], PushedFilters: [IsNotNull(tier), EqualTo(tier,gold), IsNotNull(customer_id)], ReadSchema: struct<customer_id:bigint,tier:string>
```

Each phase is visible in the diff between plans.

- Parsed to analyzed: `'region` and `'amount` (unresolved, with a quote) became `region#12` and `amount#11`, and the output schema `region: string, revenue: double` appeared.
- Analyzed to optimized: the single `Filter` above the join was split and pushed below it to each side; `cast(50 as double)` was folded to `50.0`; `isnotnull` predicates were inferred on both join keys; `order_id`, `note` and `tier` were pruned by inserted `Project` nodes.
- Optimized to physical: the join became a `BroadcastHashJoin` with `BuildRight` because `customers` is far below 10 MB, the aggregate was split into `partial_sum` and `sum` around an `Exchange`, and the filters reached both Parquet readers as `PushedFilters`.

### Example 2: explain("formatted")

```text
== Physical Plan ==
AdaptiveSparkPlan (12)
+- HashAggregate (11)
   +- Exchange (10)
      +- HashAggregate (9)
         +- Project (8)
            +- BroadcastHashJoin Inner BuildRight (7)
               :- Filter (2)
               :  +- Scan parquet  (1)
               +- BroadcastExchange (6)
                  +- Project (5)
                     +- Filter (4)
                        +- Scan parquet  (3)

(1) Scan parquet
Output [3]: [customer_id#10L, amount#11, region#12]
Batched: true
Location: InMemoryFileIndex [file:/tmp/batch_orders.parquet]
PushedFilters: [IsNotNull(amount), GreaterThan(amount,50.0), IsNotNull(customer_id)]
ReadSchema: struct<customer_id:bigint,amount:double,region:string>
...
(10) Exchange
Input [2]: [region#12, sum#27]
Arguments: hashpartitioning(region#12, 200), ENSURE_REQUIREMENTS, [plan_id=76]
```

The formatted mode is easier to review in a pull request or an incident ticket: the tree fits on screen and each node's details are numbered.
Note what the `Exchange` carries: `region` and the partial `sum`, not one row per order, which is why the partial aggregate matters.

### Example 3: the final plan after AQE

After `q.collect()`, `q.explain()` shows what actually ran:

```text
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage 2
   +- *(3) HashAggregate(keys=[region#12], functions=[sum(amount#11)])
      +- AQEShuffleRead coalesced
         +- ShuffleQueryStage 1
            +- Exchange hashpartitioning(region#12, 200), ENSURE_REQUIREMENTS, [plan_id=168]
               +- *(2) HashAggregate(keys=[region#12], functions=[partial_sum(amount#11)])
                  +- *(2) Project [amount#11, region#12]
                     +- *(2) BroadcastHashJoin [customer_id#10L], [customer_id#14L], Inner, BuildRight, false, false
                        :- *(2) Filter ((isnotnull(amount#11) AND (amount#11 > 50.0)) AND isnotnull(customer_id#10L))
                        :  +- *(2) ColumnarToRow
                        :     +- FileScan parquet [customer_id#10L,amount#11,region#12] ...
                        +- BroadcastQueryStage 0
                           +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, bigint, true]),false), [plan_id=106]
                              +- *(1) Project [customer_id#14L]
                                 +- *(1) Filter ((isnotnull(tier#15) AND (tier#15 = gold)) AND isnotnull(customer_id#14L))
                                    +- *(1) ColumnarToRow
                                       +- FileScan parquet [customer_id#14L,tier#15] ...
```

Three query stages ran: the broadcast (0), the scan-join-partial-aggregate (1) and the final aggregate (2).
`AQEShuffleRead coalesced` means AQE merged the 200 planned shuffle partitions, most of them empty because `region` has two values, into a handful.
Codegen stage `*(2)` fuses the column-to-row conversion, filter, broadcast-join probe, projection and partial aggregate into one generated loop.

### Example 4: a Python UDF blocks pushdown

```python
is_big = udf(lambda a: a > 50, "boolean")
orders.where(is_big("amount")).select("order_id").explain()
orders.where(F.col("amount") > 50).select("order_id").explain()
```

```text
== Physical Plan ==
*(1) Project [order_id#9L]
+- *(1) Filter pythonUDF0#32: boolean
   +- ArrowEvalPython [<lambda>(amount#11)#31], [pythonUDF0#32], 101
      +- FileScan parquet [order_id#9L,amount#11] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/batch_orders.parquet], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<order_id:bigint,amount:double>

== Physical Plan ==
*(1) Project [order_id#9L]
+- *(1) Filter (isnotnull(amount#11) AND (amount#11 > 50.0))
   +- *(1) ColumnarToRow
      +- FileScan parquet [order_id#9L,amount#11] Batched: true, DataFilters: [isnotnull(amount#11), (amount#11 > 50.0)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/batch_orders.parquet], PartitionFilters: [], PushedFilters: [IsNotNull(amount), GreaterThan(amount,50.0)], ReadSchema: struct<order_id:bigint,amount:double>
```

With the UDF, `PushedFilters` is empty, every row is shipped to Python in Arrow batches (`ArrowEvalPython`) and the filter runs on the way back.
With the column expression, the reader can skip row groups whose `amount` maximum is at most 50.

### Example 5: dynamic partition pruning

`sales` is partitioned on disk by `day_id` (30 directories); `calendar` maps each `day_id` to a day of week.

```python
q = sales.join(calendar.where("dow = 'Sunday'"), "day_id").agg(F.sum("amount"))
```

```text
+- BroadcastHashJoin [cast(day_id#8 as bigint)], [day_id#9L], Inner, BuildRight, false, false
   :- FileScan parquet [amount#7L,day_id#8] ... PartitionFilters: [isnotnull(day_id#8), dynamicpruningexpression(cast(day_id#8 as bigint) IN dynamicpruning#19)], PushedFilters: [], ReadSchema: struct<amount:bigint>
   :     +- SubqueryAdaptiveBroadcast dynamicpruning#19, [0], true, Project [day_id#9L], [day_id#9L]
```

The filter is on `calendar`, yet `sales` receives a partition filter fed by the broadcast of the filtered calendar keys, so only the Sunday directories are listed and read.
The `cast(day_id#8 as bigint)` is a side lesson: partition discovery inferred `day_id` as `int` while the calendar column is `bigint`, so Spark inserted a cast; declare matching types to keep plans clean.

### Example 6: ANSI errors and generated code

```python
spark.sql("SELECT CAST('a' AS INT)").collect()
spark.sql("SELECT try_cast('a' AS INT) AS x, try_divide(1, 0) AS y").collect()
spark.sql("SELECT 2147483647 + 1").collect()
spark.sql("SELECT 1/0").collect()
```

```text
NumberFormatException [CAST_INVALID_INPUT] The value 'a' of the type "STRING" cannot be cast to "INT" because it is malformed. ...
[Row(x=None, y=None)]
ArithmeticException [ARITHMETIC_OVERFLOW] overflow. Use 'try_add' to tolerate overflow and return NULL instead. If necessary set "spark.sql.ansi.enabled" to "false" to bypass this error. SQLSTATE: 22003
ArithmeticException [DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead. If necessary set "spark.sql.ansi.enabled" to "false" to bypass this error. SQLSTATE: 22012
```

`spark.range(10).selectExpr("id * 2 AS x").where("x > 4").explain("codegen")` prints one codegen subtree; the core of its loop is:

```java
/* 093 */  for (int range_localIdx_0 = 0; range_localIdx_0 < range_localEnd_0; range_localIdx_0++) {
/* 094 */    long range_value_0 = ((long)range_localIdx_0 * 1L) + range_nextIndex_0;
/* 096 */    do {
/* 097 */      long filter_value_1 = -1L;
/* 099 */      filter_value_1 = org.apache.spark.sql.catalyst.util.MathUtils.multiplyExact(range_value_0, 2L, ...
/* 101 */      boolean filter_value_0 = false;
/* 102 */      filter_value_0 = filter_value_1 > 4L;
```

`Range`, `Filter` and `Project` became one `for` loop over primitive `long`s with no per-row virtual calls, and the multiplication is overflow-checked because ANSI mode is on.

## Pitfalls

- Reading `explain()` before an action and treating it as the plan that ran; with AQE, only the final plan after execution is authoritative.
- Filtering through a Python UDF or a cast on the column side, which empties `PushedFilters` and reads every row group.
- Expecting the cost-based optimizer to reorder joins without enabling `spark.sql.cbo.enabled` and computing column statistics.
- Creating DataFrames whose size Spark cannot estimate (for example from a Python list via an RDD), so they are never auto-broadcast; [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md) shows the resulting `CartesianProduct`.
- Building plans of hundreds of columns or deeply nested expressions until codegen falls back to interpreted execution, which shows up as a sudden slowdown rather than an error.
- Upgrading from Spark 3.5 to 4.x without auditing casts and arithmetic for ANSI errors, or turning ANSI off globally instead of fixing the few places that need `try_*` functions.
- Mismatched join key types (int against bigint, string against date) that add casts and can defeat partition pruning.

## Interview questions

> [!question]- batch-catalyst-phases | What are Catalyst's phases, and which one catches a misspelled column?
> Analysis, logical optimization, physical planning and code generation, with AQE re-optimizing at stage boundaries.
> Analysis resolves names against the catalog and schemas, so a misspelled column fails there, before any job runs.

> [!question]- batch-catalyst-pushed-vs-data-filters | In a FileScan node, what is the difference between PartitionFilters, PushedFilters and DataFilters?
> `PartitionFilters` prune directories before files are listed.
> `PushedFilters` go to the Parquet or ORC reader to skip row groups by statistics.
> `DataFilters` are still evaluated on the rows read, because pushed filters only skip coarse blocks.

> [!question]- batch-catalyst-isnotnull | Why does Spark add isnotnull(customer_id) filters to both sides of an inner join you never wrote?
> An inner equi-join can never match `NULL` keys, so the optimizer infers the filter.
> Pushing it into the scans drops those rows before the shuffle or broadcast.

> [!question]- batch-catalyst-wscg | What does *(2) mean in a physical plan, and why does it matter?
> The operator belongs to whole-stage codegen stage 2, fused with its neighbours into one generated Java loop.
> Fusion removes per-row virtual calls and keeps values in registers.
> Boundaries at `Exchange`, broadcasts and Python evaluation show where row handoffs happen.

> [!question]- batch-catalyst-tungsten-rows | What problem does Tungsten's UnsafeRow format solve?
> JVM objects are large, scattered and expensive to garbage-collect.
> `UnsafeRow` stores a row as one contiguous binary block in Spark-managed memory, so hashing, comparison and spilling work on bytes, and memory usage is accounted for so operators can spill instead of failing.

> [!question]- batch-catalyst-dpp | A query filters a small calendar dimension and joins it to a fact table partitioned by date. How can Spark avoid reading every fact partition?
> Dynamic partition pruning turns the filtered dimension keys into a runtime partition filter on the fact scan.
> It appears as `dynamicpruningexpression` in the fact table's `PartitionFilters`.

> [!question]- batch-catalyst-aqe-final-plan | Why can explain() before an action differ from the plan that actually ran?
> With AQE, Spark re-optimizes after each shuffle or broadcast stage using measured sizes.
> It may coalesce partitions, switch join strategies or split skewed partitions.
> Only the plan shown after execution, with `isFinalPlan=true`, reflects what ran.

> [!question]- batch-catalyst-ansi | A job that ran on Spark 3.5 fails on Spark 4 with CAST_INVALID_INPUT. What changed and how do you fix it properly?
> Spark 4.0 turned `spark.sql.ansi.enabled` on by default, so invalid casts raise instead of returning `NULL`.
> Fix the specific expressions with `try_cast` where bad input is expected, and treat the rest as data-quality bugs rather than disabling ANSI globally.

> [!question]- batch-catalyst-cbo | Is Spark's optimizer cost-based?
> Mostly rule-based with size-based physical choices; the cost-based optimizer is off by default.
> Enabling `spark.sql.cbo.enabled` and computing column statistics improves cardinality estimates and enables join reordering, while AQE supplies runtime sizes instead of estimates.

## Further reading

- Michael Armbrust et al., "Spark SQL: Relational Data Processing in Spark", SIGMOD 2015 - Catalyst's design and extensibility.
- Thomas Neumann, "Efficiently Compiling Efficient Query Plans for Modern Hardware", PVLDB 4(9), 2011 - the data-centric code generation that whole-stage codegen follows.
- Apache Spark documentation, [Performance Tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html) - AQE, hints and partition tuning.
- Apache Spark documentation, [EXPLAIN](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-explain.html) and [ANSI Compliance](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html).
- Apache Spark documentation, [SQL Migration Guide](https://spark.apache.org/docs/latest/sql-migration-guide.html) - behavior changes per release, including ANSI by default in 4.0.
- [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md) - reading plans in single-node engines.

## Related in the library

- [The-Distinguished-Engineer: Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - overview of Catalyst's rule-based optimization and Tungsten's binary layout, with a pure-Python simulation.
