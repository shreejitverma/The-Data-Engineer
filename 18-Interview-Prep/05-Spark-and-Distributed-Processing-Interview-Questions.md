---
type: problem-set
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [spark-joins-and-data-skew]
est_hours: 3
aliases: [Spark interview questions, PySpark interview questions]
sources: [Apache Spark 4.3.0 documentation - Configuration https://spark.apache.org/docs/latest/configuration.html, Apache Spark 4.3.0 documentation - Performance Tuning and Adaptive Query Execution https://spark.apache.org/docs/latest/sql-performance-tuning.html, Apache Spark documentation - ANSI compliance https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html, Apache Spark documentation - RDD Programming Guide (persistence) https://spark.apache.org/docs/latest/rdd-programming-guide.html, Zaharia et al. - Resilient Distributed Datasets - NSDI 2012, Armbrust et al. - Spark SQL - SIGMOD 2015, Examples executed on PySpark 4.3.0 local mode with OpenJDK 25]
---

# Spark and Distributed Processing Interview Questions

## TL;DR

- Most Spark interview questions reduce to one idea: a shuffle is the expensive boundary, so know what creates one, how big it is, and how its partitions are sized and balanced.
- Read physical plans fluently: `Exchange` is a shuffle, `BroadcastExchange` is a broadcast, `*(n)` marks whole-stage code generation, and `AdaptiveSparkPlan isFinalPlan` tells you whether AQE has re-planned.
- Spark 4 defaults matter in answers: adaptive query execution and its partition coalescing and skew-join handling are on, ANSI SQL mode is on, and `spark.sql.shuffle.partitions` is still 200.
- Skew is diagnosed in the stage's task-time distribution and fixed by broadcast, AQE skew joins, salting or isolating hot keys, in that order of preference.
- Debugging answers follow one path: find the slow stage, compare median and max task metrics, read spill and shuffle sizes, then change data layout before tuning memory.

## Learning objectives

- Answer conceptual Spark questions precisely, including execution model, joins, AQE and caching.
- Debug performance scenarios such as stragglers, executor out-of-memory errors, slow joins and too many output files.
- Explain distributed processing trade-offs in terms of shuffles, partitioning and data layout.
- Write PySpark solutions to common data-engineering tasks and justify their plans.

## Core concepts

The mechanics live in their home notes: [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md), [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md), [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md), [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) and [Spark Memory and Performance Tuning](../08-Batch-Processing/06-Spark-Memory-and-Performance-Tuning.md).
This note turns them into interview answers.

### The execution model in one picture

```mermaid
flowchart LR
    A[DataFrame code] --> B[Logical plan]
    B --> C[Catalyst optimizer]
    C --> D[Physical plan]
    D --> E[Job per action]
    E --> F[Stages split at shuffles]
    F --> G[Tasks, one per partition]
    G --> H[Executors run tasks in parallel]
```

Transformations only build the plan; an action (`count`, `collect`, `write`) triggers a job.
The scheduler cuts the job into stages at every shuffle boundary, and each stage runs one task per partition.
So the number of partitions sets the parallelism, and the size of the largest partition sets the stage's wall-clock time.

### How interviewers grade Spark answers

| Level | What a good answer contains |
| :--- | :--- |
| Core | Correct definitions: narrow versus wide, stages and tasks, lazy evaluation, join types. |
| Advanced | Reads a plan, names the config that controls a behaviour and its default, quantifies partition sizes. |
| Senior | Diagnoses from the Spark UI, prefers layout fixes (partitioning, file sizes, broadcast) over memory knobs, and explains the cost of each fix. |

### Environment for the examples

All outputs below were produced on PySpark 4.3.0 in local mode (`local[4]`) on OpenJDK 25, run with `uv run --no-project --with pyspark python script.py`.
Configuration defaults quoted in answers were read from that session with `SET -v` and `spark.conf.get`, and cross-checked against the Spark 4.3.0 configuration page.
Local mode has one executor, so plans and partition counts are faithful but timings are not meaningful and are not shown.

## Worked examples

### Question 1 (core): what is the difference between a narrow and a wide transformation?

A narrow transformation computes each output partition from one input partition (`select`, `filter`, `withColumn`), so it pipelines inside one stage.
A wide transformation needs rows from many input partitions (`groupBy`, `join` without broadcast, `distinct`, `orderBy`, `repartition`), so Spark shuffles data across the network and starts a new stage.

```python
orders.groupBy("category").agg(F.sum("amount").alias("revenue")).explain()
```

```text
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[category#2], functions=[sum(amount#3)])
   +- Exchange hashpartitioning(category#2, 200), ENSURE_REQUIREMENTS, [plan_id=15]
      +- HashAggregate(keys=[category#2], functions=[partial_sum(amount#3)])
         +- Project [category#2, amount#3]
            +- Scan ExistingRDD[order_id#0,customer_id#1,category#2,amount#3]
```

The plan shows the aggregation split around the shuffle: `partial_sum` runs before the `Exchange` on each input partition (a map-side combine), so only one row per category per partition crosses the network.
The `200` is `spark.sql.shuffle.partitions`, the default number of shuffle partitions.

### Question 2 (core): what does lazy evaluation buy you, and what is its trap?

Spark records transformations and optimizes the whole plan only when an action runs, so Catalyst can push filters into scans, prune columns and reorder operations across your code.
The trap is that every action recomputes the plan from the source unless something is cached, so calling `count()` for logging and then `write` reads the input twice.
A second trap is that errors surface at the action, far from the line that caused them, which is why a failed `write` may be caused by a bad cast written fifty lines earlier.

### Question 3 (advanced): how does Spark choose a join strategy?

```python
orders.join(customers, "customer_id").explain()   # in-memory DataFrames, no size statistics
```

```text
+- SortMergeJoin [customer_id#1], [customer_id#12], Inner
   :- Sort [customer_id#1 ASC NULLS FIRST], false, 0
   :  +- Exchange hashpartitioning(customer_id#1, 200), ENSURE_REQUIREMENTS, [plan_id=44]
   ...
   +- Sort [customer_id#12 ASC NULLS FIRST], false, 0
      +- Exchange hashpartitioning(customer_id#12, 200), ENSURE_REQUIREMENTS, [plan_id=45]
```

The same join read from Parquet, where the 1,000-row customers file has size statistics below the 10 MB `spark.sql.autoBroadcastJoinThreshold`:

```text
+- BroadcastHashJoin [customer_id#7], [customer_id#8], Inner, BuildRight, false, false
   :- Filter isnotnull(customer_id#7)
   :  +- FileScan parquet [order_id#6L,customer_id#7] ...
   +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=62]
```

Spark prefers a broadcast hash join when one side's estimated size is under the threshold (or carries a `broadcast` hint), because the large side then needs no shuffle at all.
Otherwise it uses a sort-merge join, which shuffles and sorts both sides by the key, and it can choose a shuffled hash join when one side is much smaller per partition.
DataFrames built from local Python data have no useful size estimate, which is why the first plan is a sort-merge join; `F.broadcast(customers)` forced a `BroadcastHashJoin` in the same session.
The interview point: the planner is only as good as its statistics, so stale or missing table statistics are a common cause of slow joins.

### Question 4 (advanced): what does adaptive query execution change at runtime?

```python
df = spark.range(0, 10_000).withColumn("k", F.col("id") % 5).groupBy("k").count()
df.collect()
df.explain()
```

```text
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage 1
   +- *(2) HashAggregate(keys=[k#177L], functions=[count(1)])
      +- AQEShuffleRead coalesced
         +- ShuffleQueryStage 0
            +- Exchange hashpartitioning(k#177L, 200), ENSURE_REQUIREMENTS, [plan_id=701]
```

AQE (on by default since Spark 3.2) re-optimizes after each shuffle stage using the real sizes of its output.
It does three things: coalesces many small shuffle partitions into fewer (the `AQEShuffleRead coalesced` above turned 200 nearly empty partitions into a few), converts sort-merge joins to broadcast joins when a side turns out small, and splits skewed partitions in sort-merge joins.
Two defaults worth quoting in Spark 4.3: a partition is skewed when it is larger than 5 times the median and larger than 256 MB (`skewedPartitionFactor` and `skewedPartitionThresholdInBytes`), and `spark.sql.adaptive.coalescePartitions.parallelismFirst` is `true`, which makes AQE ignore the 64 MB advisory size to keep parallelism high.
The Spark documentation itself recommends setting `parallelismFirst` to `false` on a busy shared cluster, so coalescing aims for the advisory size and does not create many small tasks.

### Question 5 (core): repartition or coalesce?

```python
big = spark.range(0, 1_000_000, numPartitions=8)
big.coalesce(2).rdd.getNumPartitions()      # 2
big.repartition(16).rdd.getNumPartitions()  # 16
big.coalesce(16).rdd.getNumPartitions()     # 8
big.coalesce(2).explain()
big.repartition(16).explain()
```

```text
== Physical Plan ==
Coalesce 2
+- *(1) Range (0, 1000000, step=1, splits=8)
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Exchange RoundRobinPartitioning(16), REPARTITION_BY_NUM, [plan_id=50]
   +- Range (0, 1000000, step=1, splits=8)
```

`coalesce(n)` merges existing partitions without a shuffle, so it can only reduce the count (asking for 16 left 8) and it can leave partitions uneven.
`repartition(n)` shuffles into `n` balanced partitions, and `repartition(n, col)` hash-partitions by a column.
Use `coalesce` to reduce the number of output files cheaply after a filter; use `repartition` to increase parallelism or fix imbalance.
The trap: `coalesce(1)` before a write collapses the whole upstream stage into one task, because coalescing is narrow and Spark pipelines it with the work before it.

### Question 6 (core): cache or persist, and which storage level?

```python
c = spark.range(10).cache(); c.count()
print(c.storageLevel)
```

```text
Disk Memory Deserialized 1x Replicated
```

`DataFrame.cache()` is `persist()` with the default level shown: memory, spilling to disk, deserialized, one replica.
Cache when a DataFrame is reused by several actions and is expensive to recompute, and call `unpersist()` when done, because cached blocks take storage memory from execution.
Do not cache data read once, or a source whose read is cheaper than the memory it takes; for long lineages that must survive executor loss, `checkpoint` writes to reliable storage and truncates the lineage.

### Question 7 (advanced): how do you fix a skewed aggregation or join?

The data: 100,000 rows where 90,000 share the key `hot`.

```python
skewed = spark.range(0, 100_000).select(
    F.when(F.col("id") < 90_000, F.lit("hot")).otherwise((F.col("id") % 10).cast("string")).alias("k"))

def rows_per_partition(df):
    return sorted(r["count"] for r in df.groupBy(F.spark_partition_id().alias("p")).count().collect())

for n, salts in [(8, 1), (8, 32)]:
    df = skewed.withColumn("salt", (F.rand(seed=7) * salts).cast("int"))
    print(f"partitions={n} salts={salts}:", rows_per_partition(df.repartition(n, "k", "salt")))
```

```text
partitions=8 salts=1: [1000, 1000, 1000, 2000, 2000, 3000, 90000]
partitions=8 salts=32: [6495, 6624, 7084, 10055, 12572, 12770, 15262, 29138]
```

Hashing on the key sends all 90,000 hot rows to one partition, so one task does 90% of the work (and one of the 8 partitions is empty).
Adding a random salt from 0 to 31 spreads the hot key over many partitions; the largest partition fell from 90,000 to 29,138 rows, still uneven because 32 salts hash into only 8 partitions.
For an aggregation, salt, aggregate by `(key, salt)`, then aggregate again by `key`; the run above returned the correct 90,000 for `hot` after the second stage.
For a join, salt the large side randomly and replicate the small side once per salt value, which multiplies the small side by the salt count, so salt only the hot keys.
Prefer cheaper fixes first: broadcast the small side, let AQE split skewed partitions, or filter out junk keys such as `NULL` or `-1` that often cause the skew.

### Question 8 (advanced): a job writes 100 files per partition. Why, and how do you fix it?

```python
data = spark.range(0, 100_000, numPartitions=20).withColumn("day", (F.col("id") % 5).cast("string"))
data.write.partitionBy("day").parquet(out + "/naive")
data.repartition("day").write.partitionBy("day").parquet(out + "/clustered")
```

```text
naive 100
clustered 5
```

Each of the 20 tasks holds rows for all 5 days, and each task writes its own file into every directory it touches, so the naive write produced $20 \times 5 = 100$ files.
Repartitioning by the partition column first routes each day to one task, producing one file per day.
The cost of that fix is a shuffle, and a large or skewed day becomes one huge file and one slow task; `repartition(n, "day", salt)` or `spark.sql.files.maxRecordsPerFile` (default 0, meaning unlimited) bounds the file size.
Small files hurt every later reader, as [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) explains, so fix them at write time when possible.

### Question 9 (core): what changed with ANSI mode in Spark 4?

```python
spark.sql("SELECT CAST('abc' AS INT) AS x").show()   # raises
spark.sql("SELECT try_cast('abc' AS INT) AS x").show()
spark.sql("SELECT 1/0 AS x").show()                   # raises
spark.sql("SELECT try_divide(1, 0) AS x").show()
```

```text
NumberFormatException [CAST_INVALID_INPUT] The value 'abc' of the type "STRING" cannot be cast to "INT" because it is malformed. ...
+----+
|   x|
+----+
|NULL|
+----+
ArithmeticException [DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead. ...
+----+
|   x|
+----+
|NULL|
+----+
```

`spark.sql.ansi.enabled` is `true` by default from Spark 4.0, so invalid casts, division by zero and integer overflow raise errors instead of silently returning `NULL` or wrapping around.
Migrating Spark 3 jobs therefore surfaces latent data-quality bugs as job failures; the `try_` functions restore `NULL` semantics where that is genuinely wanted.
The data-engineering view is that the new default is the safer one, because silent `NULL`s propagate into tables and dashboards unnoticed.

### Question 10 (core): deduplicate to the latest record per key in PySpark

```python
w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc(), F.col("lsn").desc())
(changes.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
 .orderBy("customer_id").show(truncate=False))
```

```text
+-----------+------+-------------------+---+
|customer_id|tier  |updated_at         |lsn|
+-----------+------+-------------------+---+
|1          |bronze|2026-03-02 09:00:00|103|
|2          |gold  |2026-03-01 08:00:00|104|
+-----------+------+-------------------+---+
```

Customer 1 has two changes at the same timestamp, and the `lsn` tiebreaker makes the winner deterministic.
The window shuffles by `customer_id`, so a key with millions of versions becomes a straggler; when only the latest row is needed, `groupBy(key).agg(F.max_by(...))` or a struct-max aggregation uses a partial aggregate before the shuffle and moves far less data.
`dropDuplicates(["customer_id"])` is not a substitute: it keeps an arbitrary row per key.

### Question 11 (core): top-N per group with ties

```python
w2 = Window.partitionBy("category").orderBy(F.desc("revenue"))
sales.withColumn("rnk", F.dense_rank().over(w2)).filter("rnk <= 2").orderBy("category", "rnk", "product").show()
```

```text
+--------+-------+-------+---+
|category|product|revenue|rnk|
+--------+-------+-------+---+
|   books|  novel|    120|  1|
|   books|  atlas|     40|  2|
|    toys|   ball|     80|  1|
|    toys|   kite|     80|  1|
|    toys|  yo-yo|     50|  2|
+--------+-------+-------+---+
```

`dense_rank` keeps both tied toys at rank 1 and still returns the next revenue level; the tie policy discussion is the same as in [SQL Interview Problems](02-SQL-Interview-Problems.md).
A window with no `partitionBy` would move every row to one partition, which Spark warns about in its logs.

### Question 12 (advanced): sessionize events with a 30-minute gap

```python
wu = Window.partitionBy("user_id").orderBy("ts")
gap = F.col("ts").cast("long") - F.lag(F.col("ts").cast("long")).over(wu)
sess = (ev.withColumn("new", F.when(gap.isNull() | (gap > 1800), 1).otherwise(0))
          .withColumn("session_no", F.sum("new").over(wu.rowsBetween(Window.unboundedPreceding, 0))))
(sess.groupBy("user_id", "session_no")
     .agg(F.min("ts").alias("start"), F.max("ts").alias("end"), F.count("*").alias("events"))
     .orderBy("user_id", "session_no").show(truncate=False))
```

```text
+-------+----------+-------------------+-------------------+------+
|user_id|session_no|start              |end                |events|
+-------+----------+-------------------+-------------------+------+
|1      |1         |2026-04-01 09:00:00|2026-04-01 09:10:00|2     |
|1      |2         |2026-04-01 09:45:00|2026-04-01 09:45:00|1     |
|1      |3         |2026-04-01 11:00:00|2026-04-01 11:00:00|1     |
|2      |1         |2026-04-01 09:00:00|2026-04-01 09:00:00|1     |
+-------+----------+-------------------+-------------------+------+
```

Casting timestamps to `long` gives seconds, so the gap test is `> 1800`; the first event per user has a `NULL` gap and starts a session.
Bots with millions of events make one user partition huge, so filter or cap them before the window.
In Structured Streaming, the same logic is `session_window`, covered in [Spark Structured Streaming](../09-Stream-Processing/09-Spark-Structured-Streaming.md).

### Question 13 (core): parse and explode nested JSON without losing bad records

```python
schema = "order_id INT, items ARRAY<STRUCT<sku: STRING, qty: INT>>"
parsed = raw.select(F.from_json("value", schema).alias("o"))
parsed.select("o.order_id", F.explode_outer("o.items").alias("item")) \
      .select("order_id", "item.sku", "item.qty").orderBy("order_id", "sku").show()
```

```text
+--------+----+----+
|order_id| sku| qty|
+--------+----+----+
|    NULL|NULL|NULL|
|       1|   a|   2|
|       1|   b|   1|
|       2|NULL|NULL|
+--------+----+----+
```

`explode` would drop order 2, whose item list is empty; `explode_outer` keeps it with `NULL` items.
The malformed line `not json` parsed to a `NULL` struct, which shows up as the all-`NULL` row; route those rows to a quarantine table rather than letting them flow on.
Supplying the schema explicitly avoids a full extra pass for schema inference and fails predictably when the contract changes.

### Question 14 (senior): one task in a stage runs for 40 minutes while the other 199 finish in 30 seconds

1. In the Spark UI stage page, compare median and max for duration, shuffle read size and records; a max far above the median on records means data skew, while similar records but longer time means a slow node or heavy rows.
2. Identify the key: sample the shuffle key's frequencies (`groupBy(key).count().orderBy(desc)`); `NULL`, empty string and sentinel values are the usual culprits.
3. Fix in order of cost: filter junk keys; broadcast the small side; confirm AQE skew join is enabled and the partition crosses both thresholds (5 times the median and 256 MB); salt or split out the hot keys.
4. If records are even but one executor is slow, look at its GC time and host; speculative execution (`spark.speculation`, default `false`) can relaunch slow tasks, but only for idempotent outputs.

The senior signal is to measure before tuning and to fix the data distribution rather than raise memory.

### Question 15 (senior): executors die with "Container killed for exceeding memory limits" or OutOfMemoryError

Distinguish the two failure modes first.
A container kill by YARN or Kubernetes means off-heap use (Python workers, Arrow buffers, native memory) exceeded `spark.executor.memoryOverhead`, which defaults to 10% of executor memory with a 384 MB minimum; raise the overhead, not the heap.
A JVM `OutOfMemoryError` means the heap ran out: execution and storage share `spark.memory.fraction` (0.6 of the heap minus 300 MB reserved) and spill to disk when they can, so an OOM usually means one task holds a structure that cannot spill, such as a giant partition, a huge broadcast, a skewed key in a window or `collect()` on the driver.
Fixes, cheapest first: more and smaller partitions, remove the skew, avoid oversized broadcasts, replace Python UDFs with built-in functions, and only then add memory.

### Question 16 (advanced): how many shuffle partitions should a job use?

Target partitions of roughly 100 to 200 MB of shuffle data each.
For a stage that shuffles 500 GiB, $500 \times 1024 / 128 = 4000$ partitions at 128 MiB each, far above the default 200, which would give 2.5 GiB partitions and spill.
With AQE on, set a generous initial number (`spark.sql.adaptive.coalescePartitions.initialPartitionNum` or `spark.sql.shuffle.partitions`) and let coalescing merge small ones; AQE can merge partitions but splits oversized ones only for skew joins and `REBALANCE` hints, so an undersized initial count still hurts.
Also make the count a multiple of total executor cores so the last wave of tasks is not mostly idle.

### Question 17 (advanced): what are dynamic partition pruning and dynamic partition overwrite?

Dynamic partition pruning (`spark.sql.optimizer.dynamicPartitionPruning.enabled`, default `true`) uses the filtered result of a dimension table at runtime to skip partitions of a fact table partitioned on the join key, such as reading only the date partitions that match `WHERE d.is_holiday`.
Dynamic partition overwrite is a write mode: `spark.sql.sources.partitionOverwriteMode` defaults to `STATIC`, where an overwrite deletes every partition matching the static specification before writing, so overwriting a partitioned table with one day of data can delete all other days.
Setting it to `DYNAMIC` overwrites only the partitions present in the output, which is what idempotent daily backfills need; table formats such as Delta and Iceberg offer explicit `replaceWhere` or overwrite-by-filter instead, as [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) describes.

### Question 18 (senior): MapReduce versus Spark, and when is Spark the wrong tool?

Spark keeps intermediate data in memory between stages within a job and plans the whole DAG, where MapReduce writes every stage's output to the distributed file system; both still write shuffle files to local disk.
Spark is the wrong tool when the data fits on one machine (DuckDB or Polars are simpler and faster there, see [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md)), for low-latency point lookups, and for interactive BI on a warehouse that already serves the data.
The interviewer is checking that you choose engines by data size and latency, not by habit.

## Pitfalls

- Using `coalesce(1)` to get one output file, which runs the entire upstream stage in one task.
- Calling actions (`count`, `show`) for debugging inside a pipeline, which recomputes the lineage each time.
- Caching everything, which evicts useful blocks and squeezes execution memory.
- Relying on `dropDuplicates` to pick the latest row.
- Using Python UDFs where built-in functions exist, adding serialization to Python workers and blocking Catalyst optimizations.
- Leaving `spark.sql.shuffle.partitions` at 200 for terabyte shuffles, or at 200 for tiny jobs with AQE disabled.
- Overwriting a partitioned table with the default static overwrite mode and deleting partitions you did not mean to touch.
- Raising executor memory to fix skew, which only moves the failure to a larger key.
- Writing with `partitionBy` on a high-cardinality column such as user id, producing millions of tiny files.

## Interview questions

> [!question]- int-spark-narrow-wide | What makes a transformation wide, and why does it matter?
> Its output partitions need rows from many input partitions, so Spark shuffles data across the network.
> Each shuffle ends a stage, writes shuffle files and is usually the dominant cost of a job.

> [!question]- int-spark-stage-boundary | How does Spark divide a job into stages and tasks?
> It cuts the DAG into stages at shuffle boundaries.
> Each stage runs one task per partition, so partition count sets parallelism and the largest partition sets the stage time.

> [!question]- int-spark-lazy | What is lazy evaluation in Spark and what is its main practical trap?
> Transformations only build a plan that is optimized and executed when an action runs.
> Without caching, every action recomputes the lineage from the source.

> [!question]- int-spark-broadcast | When does Spark use a broadcast hash join?
> When one side's estimated size is below `spark.sql.autoBroadcastJoinThreshold` (10 MB by default) or it has a broadcast hint.
> The large side is then joined locally without being shuffled.

> [!question]- int-spark-smj | Why does a sort-merge join scale to two large tables?
> It shuffles both sides by key and sorts them, then merges partition by partition with bounded memory.
> It spills sorted runs to disk instead of needing either side in memory.

> [!question]- int-spark-aqe | Name three things adaptive query execution does at runtime.
> It coalesces small shuffle partitions, converts sort-merge joins to broadcast joins when a side turns out small, and splits skewed join partitions.
> It works because it re-plans after each shuffle stage using real output sizes.

> [!question]- int-spark-parallelism-first | Why might you set spark.sql.adaptive.coalescePartitions.parallelismFirst to false?
> When true (the default), AQE ignores the 64 MB advisory size to maximize parallelism, creating many small tasks.
> On a busy shared cluster, false coalesces toward the advisory size and uses resources more efficiently.

> [!question]- int-spark-coalesce-repartition | When do you use coalesce instead of repartition?
> To reduce the partition count cheaply without a shuffle, for example before writing fewer files.
> Use repartition to increase partitions, balance them or partition by a column.

> [!question]- int-spark-coalesce-one | Why is coalesce(1) before a write often slow?
> Coalesce is a narrow dependency, so Spark pipelines it with the upstream stage.
> The whole upstream computation then runs in a single task.

> [!question]- int-spark-cache-level | What storage level does DataFrame.cache() use, and when should you cache?
> Memory and disk, deserialized, one replica.
> Cache only data reused by several actions that is expensive to recompute, and unpersist it afterwards.

> [!question]- int-spark-salting | How does salting fix a skewed aggregation?
> Add a random salt to the key, aggregate by key and salt, then aggregate again by key.
> The hot key's rows spread over many tasks in the first stage, and the second stage is small.

> [!question]- int-spark-skew-order | What fixes do you try for a skewed join, in order?
> Remove junk keys such as NULLs, broadcast the small side, rely on AQE skew-join splitting, then salt or isolate the hot keys.
> Each step is cheaper and less invasive than the next.

> [!question]- int-spark-output-files | Why does partitionBy on write create so many files, and how do you control it?
> Every task writes a file into every partition directory it holds rows for, so files are tasks times partition values.
> Repartition by the partition column first, and bound file size with salting or maxRecordsPerFile.

> [!question]- int-spark-ansi | What does ANSI mode, on by default in Spark 4, change for pipelines?
> Invalid casts, division by zero and overflow raise errors instead of returning NULL or wrapping.
> Use `try_cast` and `try_divide` where NULL is genuinely intended.

> [!question]- int-spark-overhead-vs-heap | An executor container is killed for exceeding memory limits without a Java OOM; what do you change?
> Raise `spark.executor.memoryOverhead`, because the off-heap part (Python workers, native and Arrow buffers) exceeded it.
> Its default is 10% of executor memory with a 384 MB minimum, and adding heap does not help.

> [!question]- int-spark-shuffle-partitions | How do you size shuffle partitions for a 500 GiB shuffle?
> Aim for about 128 MiB per partition, so roughly 4000 partitions.
> The default 200 would produce 2.5 GiB partitions that spill and straggle.

> [!question]- int-spark-static-overwrite | Why can overwriting one day of a partitioned table delete other days?
> The default `partitionOverwriteMode` is STATIC, which deletes all partitions matching the static specification before writing.
> Use DYNAMIC mode or the table format's overwrite-by-filter for idempotent partition rewrites.

> [!question]- int-spark-dropduplicates | Why is dropDuplicates(["id"]) not a correct "keep latest" dedupe?
> It keeps an arbitrary row per key with no ordering guarantee.
> Use a window with `row_number` ordered by timestamp and a tiebreaker, or a max-by aggregation.

> [!question]- int-spark-straggler | How do you diagnose a single straggler task?
> Compare max and median task duration, shuffle read and records in the stage's summary metrics.
> Skewed records point to a hot key, while equal records with longer time point to the executor or host.

## Further reading

- Apache Spark documentation: [Configuration](https://spark.apache.org/docs/latest/configuration.html), [Performance Tuning and AQE](https://spark.apache.org/docs/latest/sql-performance-tuning.html) and [ANSI compliance](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html).
- Matei Zaharia et al., "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing", NSDI 2012.
- Michael Armbrust et al., "Spark SQL: Relational Data Processing in Spark", SIGMOD 2015.
- [PySpark in Practice](../08-Batch-Processing/07-PySpark-in-Practice.md) and [Spark Deployment and Operations](../08-Batch-Processing/08-Spark-Deployment-and-Operations.md) - the code and operations side.
- [Spark Cheat Sheet](../19-Resources/05-Spark-Cheat-Sheet.md) - APIs and configuration keys for quick recall.

## Related in the library

- [The-Distinguished-Engineer: Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - Spark architecture from a system-design view with Staff+ interview questions.
- [The-Distinguished-Engineer: MapReduce Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/MapReduce-Architecture.md) - the MapReduce model and its interview questions.
