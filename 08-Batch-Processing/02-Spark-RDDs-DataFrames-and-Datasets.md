---
type: concept
track: [pipelines, platform, ml]
tier: core
status: solid
prereqs: [algorithms-and-data-structures-for-data-engineering]
est_hours: 2
aliases: [RDD, Resilient Distributed Dataset, Spark DataFrame, Spark Dataset, Spark persistence]
sources: [Zaharia et al. - Resilient Distributed Datasets NSDI 2012, Armbrust et al. - Spark SQL Relational Data Processing in Spark SIGMOD 2015, Apache Spark 4.3.0 docs - RDD Programming Guide https://spark.apache.org/docs/latest/rdd-programming-guide.html, Apache Spark 4.3.0 docs - Spark SQL and DataFrames Guide https://spark.apache.org/docs/latest/sql-programming-guide.html, Apache Spark 4.3.0 docs - Spark Connect Overview https://spark.apache.org/docs/latest/spark-connect-overview.html, Damji et al. - Learning Spark 2nd ed. ch. 3, Examples executed on PySpark 4.3.0 local mode with OpenJDK 25 and Python 3.12]
---

# Spark RDDs, DataFrames and Datasets

## TL;DR

- An RDD is a partitioned collection plus the lineage that rebuilds it; its transformations are opaque functions, so Spark can schedule them but cannot optimize them.
- A DataFrame is a Dataset of untyped rows with a schema, built from column expressions that Catalyst can rewrite and Tungsten can execute on binary rows; it is the default API in every language.
- A Dataset adds compile-time types through encoders in Scala and Java only; typed lambdas on it are as opaque as RDD lambdas, so prefer column expressions even there.
- `cache()` is lazy, keyed by the logical plan, and defaults differ: `MEMORY_ONLY` for RDDs, `MEMORY_AND_DISK` for DataFrames; checkpointing, not caching, truncates lineage.
- RDDs are now a low-level escape hatch; Spark Connect, the client-server mode behind most managed and serverless Spark, does not support them at all.

## Learning objectives

- Compare RDDs, DataFrames and Datasets by what the engine can see, optimize and serialize.
- Explain lineage, persistence, storage levels and checkpointing, and when each pays off.
- Write DataFrame transformations idiomatically with column expressions and composable functions.
- Explain the narrow set of cases where RDDs are still the right tool, and what they cost you.

## Core concepts

### Recap: the runtime underneath all three APIs

A Spark application is a driver that builds a DAG of stages and a set of executors that run one task per partition; wide dependencies (a shuffle) cut the DAG into stages, and lost partitions are rebuilt from lineage.
That runtime, the original RDD paper and the narrow-versus-wide dependency model are covered in The-Distinguished-Engineer's [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) note, and this note assumes it.
What follows is the data-engineering question that note leaves open: which API to write against, what each one lets the engine do for you, and how to manage materialized data with persistence and checkpoints.

### Three APIs, one engine

```mermaid
flowchart TD
    SQL[Spark SQL text] --> LP[Unresolved logical plan]
    DF[DataFrame API: Python, Scala, Java, R] --> LP
    DS[Dataset API: Scala and Java, typed] --> LP
    LP --> CAT[Catalyst: analyze, optimize, plan]
    CAT --> TUN[Tungsten: binary rows, whole-stage codegen]
    TUN --> RDDX[RDD of InternalRow]
    RDD[RDD API: user functions over objects] --> RDDX
    RDDX --> SCHED[DAG scheduler, tasks on executors]
```

Everything ends as an RDD, because the RDD is the unit the scheduler understands.
The difference is what happens before that point.
SQL, DataFrame and Dataset programs become a logical plan that [Catalyst](03-Spark-SQL-Catalyst-and-Tungsten.md) can rewrite, then a physical plan that runs over compact binary rows.
An RDD program skips the optimizer entirely: Spark receives closures it cannot inspect and objects it can only serialize.

| Property | RDD | DataFrame | Dataset (Scala and Java) |
| :--- | :--- | :--- | :--- |
| Element type | Any JVM or Python object | `Row` with a runtime schema | A typed class via an `Encoder` |
| Type errors caught | Compile time in Scala, runtime in Python | Analysis time (when the plan is resolved) | Compile time for typed operations |
| Optimizer | None; your code runs as written | Catalyst rewrites, pushdown, join selection, AQE | Catalyst for column expressions; typed lambdas are opaque |
| In-memory format | Java objects or pickled Python objects | Tungsten binary rows and columnar batches | Tungsten binary rows; objects only inside typed lambdas |
| Python execution | Every function runs in a Python worker | Built-in expressions run in the JVM | Not available in Python |
| Spark Connect | Not supported | Supported | Supported in Scala since 3.5 |

In Scala, `DataFrame` is literally a type alias for `Dataset[Row]`, so the "DataFrame versus Dataset" choice is really "untyped columns versus typed objects".
Python and R have no Dataset API because they have no compile-time types for the encoder to check.

### Why the DataFrame is faster: what the engine can see

Consider `rdd.map(lambda r: (r.k, r.v)).reduceByKey(add)` against `df.groupBy("k").agg(sum("v"))`.
Both compute the same result, but only the second tells Spark the intent.
With the DataFrame, Spark knows it needs two columns, so it reads only those from Parquet; it knows the aggregate is `sum`, so it can run a partial aggregate before the shuffle; and the whole pipeline compiles into one tight loop over binary rows.
With the PySpark RDD, every row is converted to a Python object, pickled, sent to a Python worker process, run through an interpreted lambda, pickled back and handed to the JVM shuffle.
Example 2 measures the gap on one laptop: 0.46 s for the DataFrame against 12.37 s for the RDD on five million rows.

Datasets share part of this penalty.
`ds.filter(_.amount > 10)` in Scala passes a compiled lambda that Catalyst cannot see into, so Spark must deserialize every row into an object to call it and cannot push the predicate into the Parquet reader; `ds.filter($"amount" > 10)` is a column expression and gets the full optimizer.
Typed Datasets are worth it for domain logic that genuinely needs objects and compile-time checking, not as a default.

### Lazy evaluation, lineage and recomputation

Transformations build a plan; actions (`count`, `collect`, `write`, `foreach`) run it.
Nothing is stored between actions unless you ask, so two actions on the same DataFrame normally compute it twice from source.
Lineage is what makes that safe: any lost partition can be recomputed from its parents, so no intermediate result needs to be replicated for fault tolerance.
The cost is that long lineages make recovery and planning expensive, and iterative jobs that grow a plan in a loop eventually spend more time in the planner than in execution.

> [!NOTE]
> Spark SQL also reuses shuffle output within a DataFrame object: re-running an action on the same DataFrame can skip stages whose shuffle files still exist.
> Example 4 shows this effect, which makes naive "cache versus no cache" timings misleading.

### Persistence and storage levels

`persist(level)` marks a dataset to be kept after the first action that computes it; `cache()` is `persist()` with the default level.
The levels trade memory, CPU and recomputation risk.

| Level | Where | Serialized | Notes |
| :--- | :--- | :--- | :--- |
| `MEMORY_ONLY` | Heap | No (JVM) | RDD default; partitions that do not fit are recomputed on demand |
| `MEMORY_AND_DISK` | Heap, spill to local disk | No (JVM) | DataFrame default; partitions that do not fit are read back from disk |
| `MEMORY_ONLY_SER`, `MEMORY_AND_DISK_SER` | Heap | Yes | Java and Scala only; smaller, more CPU to read |
| `DISK_ONLY`, `DISK_ONLY_2`, `DISK_ONLY_3` | Local disk | Yes | Useful when recomputation is very expensive and memory is tight |
| `*_2` variants | Two executors | As base | Replicated for faster recovery, double the footprint |
| `OFF_HEAP` | Off-heap memory | Yes | Experimental; requires `spark.memory.offHeap.enabled` |

Three details matter in practice.

- In Python, RDD elements are always pickled, so PySpark's `MEMORY_ONLY` is reported as "Memory Serialized" (Example 3).
- A cached DataFrame is not stored as rows of objects: Spark SQL builds an in-memory columnar, compressed representation (`InMemoryRelation`), which is why a cached DataFrame of three million rows can occupy roughly what its Parquet files do on disk (see [Spark Memory and Performance Tuning](06-Spark-Memory-and-Performance-Tuning.md)).
- The cache is keyed by the analyzed logical plan, not by the Python variable.
  Any later DataFrame whose plan contains the cached plan reads from the cache, and calling `persist(DISK_ONLY)` on a plan that is already cached silently keeps the existing level.

Cached blocks are evicted in least-recently-used order when execution needs the memory, and `unpersist()` releases them explicitly; it is non-blocking unless you pass `blocking=True`.

### When caching pays and when it hurts

```mermaid
flowchart TD
    A[Dataset reused by two or more actions?] -->|no| N[Do not cache]
    A -->|yes| B[Is recomputation expensive: wide shuffles, heavy UDFs, remote reads?]
    B -->|no| N
    B -->|yes| C[Does it fit in storage memory across executors?]
    C -->|yes| M[cache: MEMORY_AND_DISK for DataFrames]
    C -->|no| D[Write it to Parquet or a table and read it back]
    M --> U[unpersist when the last consumer is done]
```

Caching is a bet that a later action will reuse the data.
It costs a full materialization (4.4 s in Example 4, more than one uncached run), storage memory taken from the same pool that joins and sorts use, and a correctness hazard when the source changes underneath a long-lived cache.
When the reuse crosses jobs or applications, writing an intermediate table is usually better: it survives executor loss, is visible to other jobs and does not compete for executor memory.

### Checkpointing: cutting lineage

`checkpoint()` writes the data to reliable storage (the directory from `SparkContext.setCheckpointDir`, or `spark.checkpoint.dir` since Spark 4.0) and replaces the plan with a scan of the written data.
`localCheckpoint()` writes to executor storage instead: faster, but the data is lost with the executor.
Use checkpoints for iterative algorithms (graph processing, repeated joins in a loop) where the plan would otherwise grow every iteration, and for very long pipelines where recovery from source would be prohibitive.
Do not confuse it with caching: a cached dataset still carries its full lineage, and a streaming checkpoint is a different mechanism entirely (see [Spark Structured Streaming](../09-Stream-Processing/09-Spark-Structured-Streaming.md)).

### Idiomatic DataFrame code

- Express logic as column expressions from `pyspark.sql.functions`; reach for a UDF only when no built-in exists (see [PySpark in Practice](07-PySpark-in-Practice.md)).
- Add many columns with one `select` or `withColumns(dict)` rather than a loop of `withColumn` calls, each of which adds a projection the analyzer must resolve.
- Package each step as a function `DataFrame -> DataFrame` and chain them with `df.transform(step)`, which keeps steps unit-testable.
- Keep data on the cluster: `collect()` and `toPandas()` are for small results, and `limit(n).collect()` or `take(n)` for inspection.
- Declare schemas when reading CSV and JSON instead of inferring them, so a drifting file fails loudly and the read does not scan the data twice.

### When RDDs are still needed

- Data that is not tabular and does not become tabular cheaply, such as custom binary records parsed with a library that wants raw bytes.
- Precise control of physical partitioning with a custom `Partitioner`, for example co-partitioning two pair RDDs for repeated joins in an iterative algorithm.
- Legacy libraries and code written against RDDs, including parts of MLlib's older API and GraphX.

Each of these has a cost beyond speed: RDD code cannot run on Spark Connect, which raises `[NOT_IMPLEMENTED] rdd is not implemented` (shown in [Spark Deployment and Operations](08-Spark-Deployment-and-Operations.md)), so it blocks a move to client-server or serverless Spark.
In PySpark, `mapInPandas` and `mapInArrow` cover most "I need arbitrary per-partition code" cases while staying in the DataFrame API.

## Worked examples

All examples ran on PySpark 4.3.0 in `local[4]` mode on a laptop (OpenJDK 25, Python 3.12).
Timings are single-machine and indicative only; the plans and counts are exact.

### Example 1: an RDD's lineage

```python
lines = sc.parallelize(["a b a", "b c", "a c c"], 2)
counts = (lines.flatMap(lambda l: l.split())
               .map(lambda w: (w, 1))
               .reduceByKey(lambda a, b: a + b))
print(counts.toDebugString().decode())
print(sorted(counts.collect()))
```

```text
(2) PythonRDD[5] at RDD at PythonRDD.scala:59 []
 |  MapPartitionsRDD[4] at mapPartitions at PythonRDD.scala:197 []
 |  ShuffledRDD[3] at partitionBy at DirectMethodHandleAccessor.java:104 []
 +-(2) PairwiseRDD[2] at reduceByKey at .../ex02.py:9 []
    |  PythonRDD[1] at reduceByKey at .../ex02.py:9 []
    |  ParallelCollectionRDD[0] at readRDDFromFile at PythonRDD.scala:326 []
[('a', 3), ('b', 2), ('c', 3)]
```

The indentation step at `+-(2)` is the shuffle boundary introduced by `reduceByKey`: everything below it is stage one, everything above is stage two.
The `flatMap` and `map` were fused into one `PythonRDD`, because PySpark pipelines consecutive narrow Python functions into a single Python worker pass.

### Example 2: the same aggregation as an RDD and as a DataFrame

Five million rows with `k = id % 100` and `v = id % 7`, written to Parquet and read back.

```python
p = spark.read.parquet("/tmp/batch_ex02.parquet")
p.groupBy("k").agg(F.sum("v")).collect()                                       # DataFrame
p.rdd.map(lambda row: (row.k, row.v)).reduceByKey(lambda a, b: a + b).collect()  # RDD
```

```text
DataFrame groupBy best of 3: 0.46s
RDD reduceByKey best of 3:   12.37s
```

The DataFrame plan explains the gap:

```text
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[k#10L], functions=[sum(v#11L)])
   +- Exchange hashpartitioning(k#10L, 200), ENSURE_REQUIREMENTS, [plan_id=211]
      +- HashAggregate(keys=[k#10L], functions=[partial_sum(v#11L)])
         +- FileScan parquet [k#10L,v#11L] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/batch_ex02.parquet], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<k:bigint,v:bigint>
```

The scan is vectorized (`Batched: true`), the partial aggregate shrinks five million rows to at most 100 per task before the `Exchange`, and no row ever leaves the JVM.
The RDD version materializes every row as a Python `Row`, pickles it across the JVM-Python boundary and shuffles a Python tuple per row.
The same order-of-magnitude gap appears on a cluster; the exact ratio depends on row width and the Python function.

### Example 3: default storage levels

```python
r = sc.parallelize(range(10)); r.cache()
a = spark.range(10); a.cache()
b = spark.range(20).persist(StorageLevel.DISK_ONLY)
c = spark.range(10).persist(StorageLevel.DISK_ONLY)   # same plan as a
for x in (r.getStorageLevel(), a.storageLevel, b.storageLevel, c.storageLevel):
    print(x)
```

```text
RDD.cache(): Memory Serialized 1x Replicated
DataFrame.cache(): Disk Memory Deserialized 1x Replicated
persist(DISK_ONLY): Disk Serialized 1x Replicated
same plan as a, persist(DISK_ONLY): Disk Memory Deserialized 1x Replicated
```

The PySpark RDD default is `MEMORY_ONLY`, displayed as serialized because Python objects are always pickled.
The DataFrame default is `MEMORY_AND_DISK`.
The last line is the plan-keyed cache at work: `c` has the same plan as `a`, so it reports `a`'s level and the `DISK_ONLY` request is ignored.

### Example 4: measuring a cache honestly

A two-shuffle aggregation (`sum` plus `countDistinct`) over the same five million rows, three runs each.

```python
def make():
    return p.groupBy("k").agg(F.sum("v").alias("s"), F.countDistinct("v").alias("d"))

same = make()
[same.collect() for _ in range(3)]          # same DataFrame object
[make().collect() for _ in range(3)]        # fresh DataFrame each time
cached = make().cache(); cached.count()     # materialize
[cached.select("k", "s").collect() for _ in range(3)]
```

```text
re-running the SAME DataFrame object (shuffle reuse): ['11.485', '0.337', '0.152']
fresh DataFrame each time, no cache:                  ['1.662', '1.419', '0.925']
materialize: 4.430
cached:                                               ['0.956', '0.699', '0.775']
```

The first run includes JVM warm-up, and later runs of the same object reuse its shuffle files, so they look faster than the cache.
Against fresh DataFrames, the cache saves a few hundred milliseconds per run after paying 4.4 s to build, so it breaks even only after many reuses.
The cached plan reads from `InMemoryTableScan` over an `InMemoryRelation` with `StorageLevel(disk, memory, deserialized, 1 replicas)`, and Spark used it for `cached.select(...)` because that plan contains the cached one.
The lesson generalizes: measure cache benefit against fresh plans, and cache only expensive results with several consumers.

### Example 5: checkpoint replaces the plan

```python
sc.setCheckpointDir("/tmp/batch_ckpt")
x = spark.range(5)
for i in range(3):
    x = x.withColumn(f"c{i}", F.col("id") + i)
x.checkpoint().explain()
```

```text
== Physical Plan ==
*(1) Scan ExistingRDD[id#200L,c0#201L,c1#202L,c2#203L]
```

After `checkpoint()` the plan is a scan of the saved data; the three projections and the `Range` are gone from lineage.
`checkpoint()` is eager by default and runs a job to write the data.

## Pitfalls

- Writing PySpark RDD code (`df.rdd.map(...)`) for logic that built-in functions can express, and paying the Python serialization cost on every row.
- Using typed Dataset lambdas (`filter(_.x > 1)`) where a column expression works, which disables predicate pushdown and forces object deserialization.
- Calling `cache()` and expecting it to run; it is lazy, so the first action pays for materialization, and a `cache()` followed by `count()` is a deliberate warm-up.
- Caching everything "to be safe", which steals memory from joins and sorts and can make a job slower or spill more.
- Forgetting to `unpersist()` in long-running applications and notebooks, so storage memory fills with stale data.
- Assuming `persist(level)` on an already-cached plan changes its level; it does not.
- Building a plan in a loop (iterative joins, repeated `withColumn`) without checkpointing, until planning time dominates or the driver runs out of memory.
- Writing new code against RDDs on a platform that is moving to Spark Connect or serverless compute, where it will not run.

## Interview questions

> [!question]- batch-rdd-why-dataframe-faster | Why is a DataFrame aggregation usually much faster than the equivalent RDD code, especially in PySpark?
> The DataFrame exposes intent (columns, predicates, aggregate functions) to Catalyst, which prunes columns, pushes filters into the scan and adds a partial aggregate before the shuffle.
> Execution runs in the JVM over binary rows with generated code.
> RDD functions are opaque closures, and in PySpark each row is pickled to a Python worker and back.

> [!question]- batch-rdd-dataset-typed-lambda | In Scala, what do you lose by writing ds.filter(_.amount > 10) instead of ds.filter($"amount" > 10)?
> The typed lambda is opaque to Catalyst.
> Spark must deserialize each row into an object to call it and cannot push the predicate into the Parquet reader or reorder it.
> The column expression gets full optimization.

> [!question]- batch-rdd-cache-defaults | What storage level do RDD.cache() and DataFrame.cache() use?
> `RDD.cache()` uses `MEMORY_ONLY`, so partitions that do not fit are recomputed.
> `DataFrame.cache()` uses `MEMORY_AND_DISK`, stored in a compressed in-memory columnar format, so partitions that do not fit spill to local disk.

> [!question]- batch-rdd-cache-lazy-plan | A colleague calls df.cache() and then persist(DISK_ONLY) on an identical query and sees no change. Why?
> The cache is keyed by the logical plan, not the variable.
> The second query has the same plan, so Spark reuses the existing cache entry and its level.
> Unpersist first if you need a different level.

> [!question]- batch-rdd-cache-vs-checkpoint | What is the difference between cache() and checkpoint()?
> `cache()` keeps computed partitions in executor memory or disk but keeps the full lineage, and lost blocks are recomputed.
> `checkpoint()` writes the data to reliable storage and replaces the plan with a scan of it, which truncates lineage.
> Use checkpoints to stop plans growing in iterative jobs, and caching for cheap reuse within one application.

> [!question]- batch-rdd-when-cache | When should you not cache a DataFrame that is used twice?
> When recomputing it is cheap compared with materializing it, when it does not fit in storage memory, or when the reuse crosses jobs.
> Caching takes memory from execution and costs a full materialization.
> For cross-job reuse, write an intermediate table instead.

> [!question]- batch-rdd-still-needed | When is the RDD API still the right choice, and what does it cost you?
> For non-tabular data, custom partitioners and legacy RDD-based libraries.
> It costs Catalyst optimization and Tungsten execution, and RDD code cannot run on Spark Connect, which blocks moving to client-server or serverless Spark.

> [!question]- batch-rdd-lineage-fault-tolerance | How do RDDs achieve fault tolerance without replicating intermediate data?
> Each RDD records the deterministic transformations that derive it from its parents.
> A lost partition is recomputed from lineage, back to the last shuffle output or source that still exists.

> [!question]- batch-rdd-benchmark-trap | Why can re-running an action on the same DataFrame look faster than reading it from cache?
> Spark reuses shuffle files that already exist for that DataFrame's physical plan, so later actions skip the map stages.
> Compare the cache against freshly built DataFrames to measure its real benefit.

## Further reading

- Matei Zaharia et al., "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing", NSDI 2012 - the RDD model and lineage-based recovery.
- Michael Armbrust et al., "Spark SQL: Relational Data Processing in Spark", SIGMOD 2015 - why DataFrames and Catalyst were added on top of RDDs.
- Apache Spark documentation, [RDD Programming Guide](https://spark.apache.org/docs/latest/rdd-programming-guide.html) - persistence levels, shuffle operations, accumulators.
- Apache Spark documentation, [Spark SQL, DataFrames and Datasets Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html).
- Jules Damji et al., Learning Spark, 2nd edition, chapter 3 - the structured APIs in depth.
- Next: [Spark SQL, Catalyst and Tungsten](03-Spark-SQL-Catalyst-and-Tungsten.md) for what happens to a DataFrame plan, and [Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md) for the stage boundaries.

## Related in the library

- [The-Distinguished-Engineer: Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - driver, executors, RDD lineage DAGs and narrow versus wide dependencies.
- [The-Data-Scientist archive: Spark notebooks](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/Spark) - optional practice with RDD, pair-RDD and early DataFrame API snippets.
