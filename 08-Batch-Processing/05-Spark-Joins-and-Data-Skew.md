---
type: concept
track: [pipelines, platform, ml]
tier: advanced
status: solid
prereqs: [spark-shuffles-and-partitioning, joins-deep-dive]
est_hours: 3
aliases: [Broadcast join, Sort-merge join, Shuffled hash join, Data skew, Salting, AQE skew join, Bucketing]
sources: [Apache Spark 4.3.0 docs - Performance Tuning https://spark.apache.org/docs/latest/sql-performance-tuning.html, Apache Spark 4.3.0 docs - Join Hints https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html, Apache Spark 4.3.0 docs - SQL Migration Guide https://spark.apache.org/docs/latest/sql-migration-guide.html, Apache Spark 4.3.0 docs - Bucketing in DataFrameWriter.bucketBy https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameWriter.bucketBy.html, Examples executed on PySpark 4.3.0 local mode]
---

# Spark Joins and Data Skew

## TL;DR

- Spark has five join strategies: broadcast hash join and broadcast nested loop join avoid shuffling the large side; shuffled hash join and sort-merge join shuffle both sides; cartesian product is the last resort for non-equi joins with no broadcastable side.
- For equi-joins the planner broadcasts any side whose estimated size is under `spark.sql.autoBroadcastJoinThreshold` (10 MB) and otherwise picks sort-merge join; AQE revises that choice with measured sizes after each shuffle.
- Skew means a few keys hold a large share of rows, so the tasks owning them run far longer than the median; detect it from the max-versus-median spread of shuffle read and task time, not from total runtime.
- AQE's skew join splits partitions bigger than both 5 times the median and 256 MB and replicates the matching partition of the other side; salting and splitting out hot keys are the manual fallbacks when AQE cannot apply.
- Bucketing (and storage-partitioned joins on table formats) removes the shuffle from repeated joins on the same key by paying for the partitioning once at write time.

## Learning objectives

- Explain broadcast hash, shuffled hash, sort-merge, broadcast nested loop and cartesian join strategies and when Spark picks each.
- Detect skew from task metrics and the Spark UI.
- Fix skew with AQE skew join, salting and isolating hot keys, and state what each costs.
- Use join hints and bucketing appropriately, and know when Spark ignores them.

## Core concepts

### Recap and scope

Join semantics (inner, outer, semi, anti, null handling) belong to [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md), and the mechanics of the shuffle that most joins need belong to [Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md).
The-Distinguished-Engineer's [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) note describes skew as a failure mode and works through the broadcast-threshold arithmetic.
This note covers strategy selection, AQE's runtime changes, and the full toolbox for skew.

### The five strategies

| Strategy | Join condition | Shuffle | Memory risk | Typical use |
| :--- | :--- | :--- | :--- | :--- |
| Broadcast hash join (BHJ) | Equi | None for the large side; small side sent to every executor | Small side's hash table on the driver and in every executor | Fact to dimension |
| Shuffled hash join (SHJ) | Equi | Both sides | Hash table of one side per partition | Large to medium, partitions small enough to hash |
| Sort-merge join (SMJ) | Equi, sortable keys | Both sides, then sort | Low; sorts spill | Large to large, the default |
| Broadcast nested loop join (BNLJ) | Any, including non-equi | None for the large side | Broadcast side, plus $O(n \cdot m)$ comparisons | Range or band joins with a small side |
| Cartesian product | Any, inner | Both sides, every pair of partitions | $O(n \cdot m)$ output | Last resort; usually a bug |

How the planner chooses, in order:

1. Hints, if the hinted strategy supports the join type: `BROADCAST` beats `MERGE`, which beats `SHUFFLE_HASH`, which beats `SHUFFLE_REPLICATE_NL`.
2. For equi-joins: BHJ if a side that can be the build side is under the broadcast threshold; SHJ if `spark.sql.join.preferSortMergeJoin` is `false` (default `true`) and one side is small enough per partition; otherwise SMJ.
3. For non-equi joins: BNLJ if a side can be broadcast, otherwise a cartesian product for inner joins.

The build side is constrained by the join type.
For a left outer join only the right side can be broadcast, because every left row must be emitted even when nothing matches, and a broadcast copy of the left side on every executor would emit each unmatched row once per executor.
That is why a `broadcast` hint on the preserved side is silently ignored (Example 3).

### Broadcast joins: cheap until they are not

A broadcast hash join collects the small side to the driver, builds a hash relation, and ships it to every executor, so the large side is joined in place with no shuffle.
Its costs are all memory: the driver must hold the collected rows and the built table, every executor holds a copy, and building it is bounded by `spark.sql.broadcastTimeout` (300 seconds).
Raising `spark.sql.autoBroadcastJoinThreshold` to hundreds of megabytes on many concurrent joins is a common cause of driver out-of-memory errors.

The threshold is compared with an estimate, and estimates are often wrong.

- File sources estimate from file size, which for compressed Parquet understates the in-memory size, sometimes by an order of magnitude.
- Filters do not reduce the estimate unless the cost-based optimizer has column statistics, so a heavily filtered large table still looks large.
- DataFrames built from Python lists or RDDs have no size information; Spark reports `sizeInBytes = 9223372036854775807` (Long.MaxValue) for them, so they are never auto-broadcast (Example 1).

AQE fixes the second problem at runtime: when a shuffle stage finishes and its measured output is under `spark.sql.adaptive.autoBroadcastJoinThreshold` (defaulting to the static threshold), it replans the join as BHJ and reads the already-shuffled other side with a local shuffle reader (Example 2).
In Spark 4.3 the adaptive rule that also demotes broadcasts was renamed `DemoteBroadcastHashJoin`, and conversion of sort-merge join to shuffled hash join moved to a physical rule gated by `spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.enabled` (default `true`).

### Sort-merge versus shuffled hash join

Both shuffle both sides by the join key.
Sort-merge join then sorts each partition and merges two sorted streams; sorting is $O(n \log n)$ but spills gracefully, so it is the safe default for two large inputs.
Shuffled hash join builds a hash table from one side of each partition and probes it with the other; it skips the sort but needs the build partition to fit in memory.
AQE chooses SHJ when every post-shuffle partition of the build side is below `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` (default 0, meaning off unless you set it).
Spark 4.3 moved the conversion into the separate rule described above but kept this threshold, so at default settings AQE still never converts a sort-merge join to a shuffled hash join: the final plan stays `SortMergeJoin` rather than `ShuffledHashJoin` until you raise the threshold, for example to `64MB`.

### What skew looks like

Skew is a distribution problem: the join or grouping key has a few values that hold a large fraction of rows (a null or `'unknown'` key, a default customer id, one celebrity account).
Hash partitioning sends every row with the same key to one partition, so one task does a large share of the work while the rest finish and wait.

```mermaid
flowchart LR
    A[Stage slow] --> B{Task time max far above median?}
    B -->|no| C[Not skew: tune partitions, memory, IO]
    B -->|yes| D{Shuffle read max far above median?}
    D -->|no| E[Straggler node or expensive rows: check executor, speculation, UDF cost]
    D -->|yes| F[Data skew: find hot keys with a count by key]
    F --> G{Join or aggregation?}
    G -->|aggregation| H[Partial aggregation usually absorbs it; else two-phase salted aggregation]
    G -->|join| I{AQE skew join applied?}
    I -->|yes| J[Done; tune thresholds if needed]
    I -->|no| K[Salt the join, or split hot keys into a broadcast join]
```

Signals in the Spark UI stage page: the task summary row for Max is several times the 75th percentile for duration and for shuffle read size; one or two tasks are still running long after the rest; spill is concentrated in those tasks.
Then confirm with data: `df.groupBy(key).count().orderBy(desc("count")).limit(20)`.

Aggregations are less fragile than joins.
A `groupBy(k).sum()` computes a partial aggregate on the map side, so a hot key becomes one row per map task before the shuffle; skew hurts aggregations mainly when the aggregate cannot be partially combined, such as `collect_list` or exact `countDistinct`.
Joins have no such map-side reduction: every row for the hot key crosses the shuffle and is processed by one task.

### AQE skew join

With `spark.sql.adaptive.skewJoin.enabled=true` (default), after the shuffle Spark marks a partition as skewed when its size exceeds both `skewedPartitionFactor` (5.0) times the median partition size and `skewedPartitionThresholdInBytes` (256 MB).
It splits the skewed partition into chunks near the advisory size (64 MB) by grouping map outputs, and duplicates the corresponding partition of the other side for each chunk.
The plan shows `SortMergeJoin(skew=true)` and `AQEShuffleRead skewed` (Example 4).

Limitations worth knowing:

- Splitting is allowed only on a side whose rows may be split safely: either side of an inner join, the preserved side of a left or right outer join, and the left side of semi and anti joins; not a full outer join.
- A key that is itself bigger than the advisory size cannot be split below one map output's contribution per chunk, so one gigantic key still produces large tasks.
- If splitting would require an extra shuffle downstream, AQE skips it unless `spark.sql.adaptive.forceOptimizeSkewedJoin` is `true` (default `false`).
- On small data, the 256 MB floor means nothing is ever "skewed"; Example 4 lowers it to make the effect visible.

### Salting

Salting spreads a hot key across $S$ partitions by adding a random component to the key on the large side and replicating the small side $S$ times.

```python
S = 8
facts_s = facts.withColumn("salt", (F.rand(42) * S).cast("int"))
dim_s = dim.crossJoin(spark.range(S).select(F.col("id").cast("int").alias("salt")))
joined = facts_s.join(dim_s, ["k", "salt"])
```

Every fact row still meets exactly one copy of its dimension row, so results are unchanged (Example 5 checks the totals).
The cost is the replicated side: it grows by $S$, so salt only the hot keys when the dimension is large, for example with `F.when(F.col("k").isin(hot_keys), salt).otherwise(0)` and replicating only the hot dimension rows.
For aggregations, the equivalent is a two-phase aggregation: aggregate by `(k, salt)`, then by `k`; it only works for functions that combine (`sum`, `count`, `max`, approximate distinct counts).

### Isolating hot keys

When a handful of keys are known and stable, split the join in two:

1. Join rows with hot keys using a broadcast of the (small) matching dimension rows; no shuffle, no skew.
2. Join the remaining rows with a normal sort-merge join.
3. `unionByName` the results.

This is often simpler to reason about than salting and costs one extra scan of the large side.
Null keys deserve special handling: rows with a null join key never match in an inner join, so filtering them out before the shuffle removes the most common source of skew outright, and for outer joins they can be routed straight to the output.

### Bucketing and storage-partitioned joins

Bucketing writes a table already hash-partitioned and optionally sorted by a key: `df.write.bucketBy(16, "k").sortBy("k").saveAsTable(...)`.
When two tables are bucketed on the join key with the same bucket count, Spark joins them bucket by bucket with no `Exchange` (Example 6).
That pays off for tables joined or aggregated on the same key many times; it costs write-time shuffles, a fixed bucket count that is hard to change, a dependency on a metastore table, and a bucketing scheme that Hive and Trino do not read as Spark wrote it.
Open table formats generalize the idea: Spark's storage-partitioned join (`spark.sql.sources.v2.bucketing.enabled`, default `true`) skips the shuffle when Iceberg or other V2 sources report compatible partitioning, such as `bucket(16, k)` on both sides (see [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md)).

## Worked examples

All examples ran on PySpark 4.3.0 in `local[4]` mode.
`facts` is four million rows with `k` set to 0 for every even `id` (half the table on one key) and `id % 200000` otherwise; `dim` is 200,000 rows with `k` and a `name` string, 1.8 MB as Parquet.

### Example 1: a Python-built DataFrame is never broadcast

```python
bands = spark.createDataFrame([(0, 10, "low"), (10, 50, "mid"), (50, 100, "high")],
                              "lo int, hi int, band string")
facts.join(bands, (facts.amt >= bands.lo) & (facts.amt < bands.hi)).explain()
```

```text
== Physical Plan ==
CartesianProduct ((amt#11L >= cast(lo#16 as bigint)) AND (amt#11L < cast(hi#17 as bigint)))
:- *(1) Filter isnotnull(amt#11L)
:  +- *(1) ColumnarToRow
:     +- FileScan parquet [id#9L,k#10L,amt#11L] ...
+- *(2) Filter (isnotnull(lo#16) AND isnotnull(hi#17))
   +- *(2) Scan ExistingRDD[lo#16,hi#17,band#18]
```

A three-row table produced a cartesian product, because its statistics are unknown:

```text
python list df stats: 9223372036854775807
```

`F.broadcast(bands)` turns this into a `BroadcastNestedLoopJoin` that streams the facts once; for real band joins, consider rewriting the range into an equi-join on a bucket column.

### Example 2: AQE replaces a planned sort-merge join with a broadcast

With the threshold lowered to 1 MB so the 1.8 MB `dim` is not statically broadcastable, joining aggregated facts to a selectively filtered `dim`:

```python
d = dim.where(F.col("name").contains("-77"))
q = facts.groupBy("k").agg(F.sum("amt").alias("amt")).join(d, "k")
q.collect(); q.explain()
```

```text
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage 3
   +- *(3) Project [k#1L, amt#6L, name#4]
      +- *(3) BroadcastHashJoin [k#1L], [k#3L], Inner, BuildRight, false, false
         :- *(3) HashAggregate(keys=[k#1L], functions=[sum(amt#2L)])
         :  +- AQEShuffleRead coalesced
         :     +- ShuffleQueryStage 0
         ...
         +- BroadcastQueryStage 2
            +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, bigint, false]),false), [plan_id=115]
               +- AQEShuffleRead local
                  +- ShuffleQueryStage 1
                     +- Exchange hashpartitioning(k#3L, 200), ENSURE_REQUIREMENTS, [plan_id=87]
                        +- *(2) Filter ((isnotnull(name#4) AND Contains(name#4, -77)) AND isnotnull(k#3L))
+- == Initial Plan ==
   Project [k#1L, amt#6L, name#4]
   +- SortMergeJoin [k#1L], [k#3L], Inner
```

The initial plan is a sort-merge join because the filter did not shrink the static estimate.
After the filtered `dim` shuffle stage finished and measured tiny, AQE rebuilt the join as a broadcast and read that stage's output locally (`AQEShuffleRead local`) instead of fetching it across the network.

### Example 3: hints, and a hint Spark ignores

With the automatic broadcast threshold disabled (AQE off for the first three, on for the last):

```text
facts.join(dim, "k")                       -> SortMergeJoin [k#10L], [k#12L], Inner
facts.join(dim.hint("shuffle_hash"), "k")  -> ShuffledHashJoin [k#10L], [k#12L], Inner, BuildRight
facts.join(dim.hint("broadcast"), "k")     -> BroadcastHashJoin [k#10L], [k#12L], Inner, BuildRight, false, false
facts.hint("broadcast").join(dim, "k", "left")
                                           -> SortMergeJoin [k#1L], [k#3L], LeftOuter
```

The first three show hints overriding the size rules.
The last one shows a hint that cannot apply: the preserved side of a left outer join cannot be the build side, so Spark falls back to sort-merge join without an error.

### Example 4: AQE skew join on half the rows sharing one key

The join `facts.join(dim, "k").groupBy("name").agg(F.sum("amt"))` with broadcast disabled, 16 shuffle partitions, AQE coalescing off, and the skew thresholds lowered to suit a laptop dataset (`skewedPartitionFactor=2`, `skewedPartitionThresholdInBytes=1MB`, `advisoryPartitionSizeInBytes=512KB`).
Task statistics come from the REST API's `taskSummary` endpoint for the join stage.

```text
skewJoin.enabled=false: wall 18.3s
  join stage: tasks=16 runTime s [median,max]=[1.28, 5.78] shuffleRead MB [median,max]=[1.2, 3.6]
skewJoin.enabled=true: wall 5.1s
  join stage: tasks=19 runTime s [median,max]=[0.35, 1.51] shuffleRead MB [median,max]=[1.2, 1.2]
```

```text
+- *(5) SortMergeJoin(skew=true) [k#1L], [k#3L], Inner
   :- *(3) Sort [k#1L ASC NULLS FIRST], false, 0
   :  +- AQEShuffleRead skewed
   :     +- ShuffleQueryStage 0
   :        +- Exchange hashpartitioning(k#1L, 16), ENSURE_REQUIREMENTS, [plan_id=259]
   +- *(4) Sort [k#3L ASC NULLS FIRST], false, 0
      +- AQEShuffleRead
         +- ShuffleQueryStage 1
```

Without skew handling, the partition holding `k = 0` read three times the median and its task ran 4.5 times longer.
With it, AQE split that partition, the stage ran 19 tasks instead of 16, the maximum shuffle read fell to the median and wall time dropped from 18.3 s to 5.1 s.
Timings are local and indicative; the task counts and the plan are exact.

### Example 5: salting by hand

The same skewed join with AQE skew handling off and a salt of 8.
Partition sizes after hashing 16 ways:

```text
by k only, top-3 partition sizes and #non-empty: ([2125840, 127520, 126300], 16)
by (k, salt), top-3 and #non-empty: ([624894, 623142, 376385], 16)
```

```text
salted join wall 21.3s
  join stage: tasks=16 runTime s [median,max]=[2.07, 4.64] shuffleRead MB [median,max]=[2.6, 6.1]
unsalted vs salted totals: [Row(count(1)=4000000, sum(amt)=198000000)] [Row(count(1)=4000000, sum(amt)=198000000)]
```

The largest partition fell from 2.1 million rows to 625,000, and the slowest join task from 7.3 s (the unsalted run in the same session) to 4.6 s, with identical totals.
Wall time did not improve on four local cores because every key now costs eight dimension copies; salting all keys of a large dimension trades skew for volume, which is why production code salts only the hot keys.

### Example 6: bucketed tables join without a shuffle

```python
facts.write.bucketBy(16, "k").sortBy("k").saveAsTable("facts_b")
dim.write.bucketBy(16, "k").sortBy("k").saveAsTable("dim_b")
spark.table("facts_b").join(spark.table("dim_b"), "k").explain()
```

```text
+- SortMergeJoin [k#6L], [k#8L], Inner
   :- Sort [k#6L ASC NULLS FIRST], false, 0
   :  +- Filter isnotnull(k#6L)
   :     +- FileScan parquet spark_catalog.default.facts_b[id#5L,k#6L,amt#7L] Batched: true, Bucketed: true, ...
   +- Sort [k#8L ASC NULLS FIRST], false, 0
      +- Filter isnotnull(k#8L)
         +- FileScan parquet spark_catalog.default.dim_b[k#8L,name#9] Batched: true, Bucketed: true, ...
```

There is no `Exchange`: both scans report `Bucketed: true` and each task reads matching buckets.
Joining to a copy of `dim` bucketed 8 ways instead reshuffles that side to 16 partitions (`Exchange hashpartitioning(k#12L, 16)`, `Bucketed: false (disabled by query planner)`), so bucket counts must match, or be multiples with `spark.sql.bucketing.coalesceBucketsInJoin.enabled` (default `false`).

### Example 7: a two-phase salted aggregation

```python
two = (facts.withColumn("salt", (F.rand(1) * 8).cast("int"))
            .groupBy("k", "salt").agg(F.sum("amt").alias("p"))
            .groupBy("k").agg(F.sum("p").alias("s")))
```

```text
same result: True
*(3) HashAggregate(keys=[k#1L], functions=[sum(p#22L)])
+- Exchange hashpartitioning(k#1L, 200), ENSURE_REQUIREMENTS, [plan_id=603]
   +- *(2) HashAggregate(keys=[k#1L], functions=[partial_sum(p#22L)])
      +- *(2) HashAggregate(keys=[k#1L, salt#21], functions=[sum(amt#2L)])
         +- Exchange hashpartitioning(k#1L, salt#21, 200), ENSURE_REQUIREMENTS, [plan_id=598]
```

The plan has two exchanges: the first spreads the hot key across eight partitions, the second combines at most eight partial rows per key.
For `sum` this is usually unnecessary because Spark's own partial aggregation already collapses the hot key before the first shuffle; use the pattern for aggregates that do not combine on the map side.

## Pitfalls

- Raising the broadcast threshold globally to "make joins faster" and running the driver out of memory on a join whose small side was larger than its file size suggested.
- Broadcasting a table that grows over time; a dimension that was 5 MB at launch is 5 GB two years later and the broadcast silently becomes the bottleneck, so hints deserve a size check.
- Joining on keys with many nulls or a placeholder value, then blaming Spark for skew.
- Reading total stage time instead of the max-versus-median task distribution, and adding executors to a job bounded by one task.
- Salting every key of a large dimension, multiplying its size by the salt factor for no benefit on cold keys.
- Assuming AQE skew handling applies to full outer joins or to keys larger than the split size.
- Writing a non-equi join (ranges, `LIKE`, inequality) between two large tables and getting a cartesian product.
- Bucketing tables with different bucket counts or on a different key from the join, and paying the bucketing cost with no shuffle saved.

## Interview questions

> [!question]- batch-joins-strategy-choice | How does Spark choose a join strategy for an equi-join between a 100 GB fact table and a 5 MB dimension, and for one between two 100 GB tables?
> The 5 MB side is under the 10 MB broadcast threshold, so Spark uses a broadcast hash join and does not shuffle the fact table.
> Two 100 GB tables get a sort-merge join: both sides are shuffled by key and sorted, which spills safely.

> [!question]- batch-joins-left-outer-broadcast | Why can Spark not broadcast the left side of a left outer join?
> Every left row must appear once, matched or not.
> With the left side broadcast to every executor, each executor would emit the unmatched left rows, duplicating them, so only the right side can be the build side.

> [!question]- batch-joins-estimate-wrong | A 200 MB table filtered down to 1,000 rows is still joined with a sort-merge join. Why, and what fixes it?
> Without column statistics, filters do not reduce the static size estimate, so the planner still sees 200 MB.
> AQE converts the join to a broadcast after the filtered side's shuffle stage measures small, or you can hint `broadcast` explicitly.

> [!question]- batch-joins-detect-skew | How do you tell data skew from a generally slow stage?
> Compare the max with the median in the stage's task summary for duration and shuffle read size.
> Skew shows a few tasks reading and running several times longer than the rest; a uniformly slow stage does not.
> Confirm by counting rows per key.

> [!question]- batch-joins-aqe-skew-criteria | When does AQE treat a shuffle partition as skewed, and what does it do?
> When it is larger than both 5 times the median partition size and 256 MB (the defaults).
> It splits that partition into chunks near the advisory size and duplicates the matching partition of the other side for each chunk, shown as `SortMergeJoin(skew=true)`.

> [!question]- batch-joins-salting-cost | What does salting cost, and how do you limit that cost?
> The other side must be replicated once per salt value, so its size grows by the salt factor.
> Salt only the known hot keys and replicate only their dimension rows.

> [!question]- batch-joins-aggregation-skew | Why is skew usually less harmful to a groupBy sum than to a join?
> Spark computes a partial aggregate on the map side, so a hot key is reduced to one row per map task before the shuffle.
> Joins have no map-side reduction, so every row of the hot key crosses the shuffle to one task.

> [!question]- batch-joins-hot-key-split | Describe the hot-key isolation pattern for a skewed join.
> Split the large side into rows with known hot keys and the rest.
> Join the hot rows with a broadcast of the matching dimension rows, join the rest normally, and union the results.

> [!question]- batch-joins-bucketing | When is bucketing worth it, and what makes it fail to remove the shuffle?
> When the same large tables are joined or aggregated on the same key repeatedly, so the write-time shuffle is amortized.
> It fails when bucket counts or keys differ between tables or the reader is not Spark with the metastore table definition.

> [!question]- batch-joins-null-keys | Why do null join keys often cause skew, and what is the cheap fix?
> All nulls hash to the same partition, so a column with many nulls creates one huge task.
> Nulls never match in an inner join, so filter them before the join, and route them directly to the output for outer joins.

## Further reading

- Apache Spark documentation, [Performance Tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html) - join hints, AQE join conversion and skew join settings.
- Apache Spark documentation, [Hints](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html) - join and partitioning hint syntax.
- Apache Spark documentation, [SQL Migration Guide](https://spark.apache.org/docs/latest/sql-migration-guide.html) - Spark 4.3 adaptive join rule changes.
- [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) - join semantics and algorithms in single-node engines.
- [Window Functions](../02-SQL/07-Window-Functions.md) - windows shuffle by their partition key and suffer the same skew.

## Related in the library

- [The-Distinguished-Engineer: Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - skew in joins and groupings as a failure mode, and broadcast hash join threshold math.
