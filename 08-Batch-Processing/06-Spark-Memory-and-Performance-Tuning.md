---
type: concept
track: [pipelines, platform, ml]
tier: advanced
status: solid
prereqs: [spark-shuffles-and-partitioning]
est_hours: 3
aliases: [Spark OOM, Unified memory model, memoryOverhead, Executor sizing, Spark tuning]
sources: [Apache Spark 4.3.0 docs - Tuning Spark https://spark.apache.org/docs/latest/tuning.html, Apache Spark 4.3.0 docs - Configuration https://spark.apache.org/docs/latest/configuration.html, Apache Spark 4.3.0 docs - Performance Tuning https://spark.apache.org/docs/latest/sql-performance-tuning.html, Apache Spark 4.3.0 docs - Monitoring and Instrumentation https://spark.apache.org/docs/latest/monitoring.html, Apache Spark 4.3.0 docs - Running on Kubernetes https://spark.apache.org/docs/latest/running-on-kubernetes.html, Examples executed on PySpark 4.3.0 local mode]
---

# Spark Memory and Performance Tuning

## TL;DR

- An executor container holds the JVM heap (`spark.executor.memory`) plus overhead (`spark.executor.memoryOverhead`, default 10% of the heap with a 384 MB floor, 40% for non-JVM jobs on Kubernetes), and Python workers, Netty buffers and Arrow batches live in that overhead, not in the heap.
- Inside the heap, 300 MB is reserved and 60% of the rest (`spark.memory.fraction`) is one unified pool shared by execution (joins, sorts, aggregations) and storage (cache, broadcasts); execution can evict cached blocks down to half the pool, storage can never evict execution.
- Three different failures are all called "OOM": a driver out of memory (collecting or broadcasting too much), an executor heap `OutOfMemoryError` (a task's objects outgrow user memory or one skewed task outgrows its share), and a container killed for exceeding its limit (off-heap usage outgrows overhead).
- Most Spark performance problems are partitioning and data-layout problems first: fix scan pruning, shuffle partition sizes and skew before touching memory settings.
- Tune with evidence from the Spark UI and change one setting at a time; caching, Kryo and executor size are tools, not defaults.

## Learning objectives

- Explain the unified memory model and the full executor memory layout, including overhead and Python workers.
- Diagnose driver and executor out-of-memory errors from their messages and metrics.
- Size executors (memory, cores, count), parallelism and serialization from workload evidence.
- Use caching deliberately and measure its effect.

## Core concepts

### Recap and scope

The-Distinguished-Engineer's [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) note describes executor OOM as a failure mode and gives an executor sizing rule of thumb.
This note goes underneath that: the exact memory regions and their defaults in Spark 4.3.0, how each OOM message maps to a region, and a measurement-driven tuning workflow.

### The executor container, region by region

```mermaid
flowchart TB
    subgraph Container[Executor container requested from YARN or Kubernetes]
        subgraph Heap[JVM heap: spark.executor.memory]
            RES[Reserved: 300 MiB]
            USER[User memory: 40 percent of heap minus 300 MiB - UDF objects, Spark metadata, safety margin]
            subgraph M[Unified pool M: spark.memory.fraction 0.6 of heap minus 300 MiB]
                ST[Storage: cached blocks, broadcasts - protected up to R = storageFraction 0.5 of M]
                EX[Execution: shuffle buffers, sort, hash aggregate, join build sides]
            end
        end
        OH[Overhead: spark.executor.memoryOverhead - JVM internals, Netty buffers, thread stacks, Python workers]
        PY[Optional: spark.executor.pyspark.memory for Python workers]
        OFF[Optional: spark.memory.offHeap.size when off-heap is enabled]
    end
```

The defaults that define it, from the Spark 4.3.0 configuration and tuning guides:

| Setting | Default | Meaning |
| :--- | :--- | :--- |
| `spark.executor.memory` | 1g (minimum 450m) | JVM heap per executor |
| `spark.executor.memoryOverhead` | heap x `memoryOverheadFactor`, at least `spark.executor.minMemoryOverhead` | Non-heap memory the container must also hold |
| `spark.executor.memoryOverheadFactor` | 0.10, or 0.40 for non-JVM jobs on Kubernetes | Overhead as a fraction of heap |
| `spark.executor.minMemoryOverhead` | 384m (configurable since 4.0) | Overhead floor |
| `spark.memory.fraction` | 0.6 | Share of (heap - 300 MiB) for the unified pool |
| `spark.memory.storageFraction` | 0.5 | Share of the pool where cached blocks are immune to eviction |
| `spark.memory.offHeap.enabled` | false | Tungsten pages off heap; size counts toward the container |
| `spark.executor.pyspark.memory` | not set | Separate limit for Python workers; unset means they share overhead |
| `spark.driver.memory`, `spark.driver.maxResultSize` | 1g, 1g | Driver heap and the cap on results collected to it |

The unified pool works as follows.
When nothing is cached, execution may use all of it; when nothing executes, cached data may use all of it.
Execution can force cached blocks out, but only until storage falls back to `R`; cached blocks beyond `R` are evicted least-recently-used.
Storage can never evict execution memory, because spilling an in-flight sort is far more expensive than dropping a cached block that can be recomputed.
Within execution memory, the task memory manager lets each of $N$ concurrently running tasks hold between $\frac{1}{2N}$ and $\frac{1}{N}$ of the execution pool, so a task blocks or spills rather than starving its neighbours.

### Worked sizing: an 8 GB executor with 4 cores

$$\text{usable} = 8192 - 300 = 7892 \text{ MiB}, \qquad M = 0.6 \times 7892 = 4735.2 \text{ MiB}$$

| Region | Size (MiB) |
| :--- | ---: |
| Reserved | 300 |
| User memory, $0.4 \times 7892$ | 3156.8 |
| Unified pool $M$ | 4735.2 |
| of which storage protected, $R = 0.5 M$ | 2367.6 |
| Overhead, $\max(0.10 \times 8192, 384)$ | 819.2 |
| Container request | 9011.2 (8.80 GiB) |

With four cores and no cache, each running task gets between $4735.2 / 8 = 591.9$ and $4735.2 / 4 = 1183.8$ MiB of execution memory.
That is the number to compare with a shuffle partition's in-memory size: a 2 GB partition will spill no matter how the other settings look.
The same executor running PySpark on Kubernetes requests $8192 + 0.40 \times 8192 = 11468.8$ MiB, because the default overhead factor for non-JVM jobs there is 0.40 to leave room for Python processes.

### Three kinds of OOM

| Symptom | Where | Usual causes | Fixes |
| :--- | :--- | :--- | :--- |
| `Total size of serialized results ... is bigger than spark.driver.maxResultSize`, or the driver JVM dies | Driver | `collect`, `toPandas`, a large broadcast being built, millions of tasks or files tracked by the driver | Write results instead of collecting, aggregate first, reduce broadcast size, fewer and larger input splits; raise `spark.driver.memory` last |
| `java.lang.OutOfMemoryError: Java heap space` or `GC overhead limit exceeded` in a task | Executor heap | Objects in UDFs or RDD code in user memory, `collect_list` or `explode` on a hot key, one skewed task, huge single rows | Remove skew, more partitions, built-in functions instead of object-heavy UDFs, fewer cores per executor |
| `Container killed ... for exceeding memory limits`, Kubernetes `OOMKilled`, exit code 137 | Container, outside the heap | Python workers, pandas UDF batches, Netty shuffle buffers, native libraries | Raise `memoryOverhead` or set `spark.executor.pyspark.memory`, smaller Arrow batches, fewer cores per executor |

The third row is the one people misdiagnose: raising `spark.executor.memory` makes it worse, because it grows the heap while the process dies from non-heap usage.
Exit code 137 means the operating system or the container runtime killed the process, which a heap setting cannot prevent.

Spill is the healthy alternative to OOM: Tungsten operators allocate pages through the memory manager and write sorted runs to disk when denied, which is why sort-merge joins and aggregations rarely OOM on their own, while user code that builds large objects does.
[Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md) shows spill disappearing when partitions shrink.

### Sizing executors

There are two pulls.
Fewer, larger executors share broadcast variables and cached data across more tasks and waste less memory on per-JVM overhead.
Smaller executors give shorter garbage-collection pauses, finer-grained scheduling and less blast radius when one dies.
The working compromise most teams land on is a few cores per executor (often 4 or 5) and enough heap for each task's partition, then as many executors as the cluster and budget allow; treat that as a starting point to measure from, not a law.

Practical rules that follow from the memory model:

- Memory per task, roughly $M / \text{cores}$, must exceed the in-memory size of one partition, or it spills.
- Cores per executor multiply off-heap usage: each concurrent PySpark task has its own Python worker in the overhead region.
- Parallelism of two to three tasks per core (Spark's tuning guide) smooths out stragglers; with AQE, start shuffle partitions high and let it coalesce.
- `spark.executor.cores` defaults to 1 on YARN and to all cores on a standalone worker, so the same job behaves very differently across cluster managers unless you set it.

### Serialization

The serializer (`spark.serializer`, default `JavaSerializer`) matters for RDD shuffles, serialized RDD caching and some broadcast and task data.
The tuning guide recommends Kryo, which is often up to 10 times faster and more compact, with class registration for the best results.
DataFrame and SQL workloads move Tungsten binary rows, which do not use this serializer, so switching to Kryo rarely changes a DataFrame-only job; measure before calling it a win.

### Garbage collection

Since Spark 4.0 runs on JDK 17 or newer, G1 is the default collector.
The tuning guide's advice holds: the cost of garbage collection is proportional to the number of objects, so the cheapest fix is fewer objects (built-in functions, DataFrames instead of RDDs of objects, serialized caching), and with very large heaps you may need a larger `-XX:G1HeapRegionSize`.
Check the "GC Time" column per task in the Spark UI; more than roughly a tenth of task time in GC is a signal to look at object churn, not to add memory blindly.

### Caching deliberately

Cache only when a result is expensive to recompute and reused by several actions, verify the hit in the plan (`InMemoryTableScan`), check the size in the Storage tab, and `unpersist()` when done.
The cache competes with execution for the same unified pool, so caching a large table can turn a job with no spill into one that spills.
[Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md) shows how to time a cache honestly.

### A tuning workflow

```mermaid
flowchart TD
    S[Slow or failing job] --> UI[Open the Spark UI or history server: slowest stage]
    UI --> Q1{Input much larger than needed?}
    Q1 -->|yes| F1[Fix pruning: partition filters, pushed filters, column selection]
    Q1 -->|no| Q2{Max task far above median?}
    Q2 -->|yes| F2[Skew: AQE skew join, salting, hot-key split]
    Q2 -->|no| Q3{Large spill or GC time?}
    Q3 -->|yes| F3[More partitions, fewer cores per executor, then more memory]
    Q3 -->|no| Q4{Containers killed or exit 137?}
    Q4 -->|yes| F4[Raise memoryOverhead or pyspark memory, shrink Arrow batches]
    Q4 -->|no| Q5{Few tasks relative to cores?}
    Q5 -->|yes| F5[Raise parallelism or split input]
    Q5 -->|no| F6[CPU bound: remove UDFs, check codegen, scale out]
```

Read the stage that dominates wall time, not the whole job, and record before and after numbers for each change.
Data layout fixes (pruning, file sizes, partition sizes) usually dwarf configuration changes, and they keep paying off on every run.

## Worked examples

All examples ran on PySpark 4.3.0 in local mode, where the driver JVM is also the only executor.

### Example 1: the unified pool size matches the formula

Started with `spark.driver.memory=1g`, the status REST API's `/executors` endpoint reports the unified pool as `maxMemory`:

```python
ex = json.load(urllib.request.urlopen(api + "/executors"))[0]
rt = sc._jvm.java.lang.Runtime.getRuntime()
print(round(ex["maxMemory"] / 2**20, 1), round(rt.maxMemory() / 2**20, 1),
      round((rt.maxMemory() / 2**20 - 300) * 0.6, 1))
```

```text
maxMemory MiB (unified region M): 434.4
JVM maxMemory MiB: 1024.0
expected (heap - 300MiB) * 0.6 MiB: 434.4
```

Of a 1 GiB heap, only 434.4 MiB is available to execution and storage combined.
That is why "1g" executors spill and fail far sooner than their nominal size suggests.

### Example 2: a cached DataFrame's footprint

Three million rows with `id`, `k` and a 36-character `uuid` string, cached and counted, then read from `/storage/rdd`:

```text
level: Disk Memory Deserialized 1x Replicated | cached partitions: 4 / 4 | memory MiB: 120.4 | disk MiB: 0.0
parquet on disk MiB: 115.2
```

The compressed in-memory columnar cache is about the size of the Parquet files here, because random UUIDs compress poorly in both.
With low-cardinality columns Parquet's dictionary and run-length encoding usually make the files much smaller than the cache, so check the Storage tab before assuming a table "fits".

### Example 3: the driver's result-size guard

With `spark.driver.maxResultSize=16m`, collecting the same three million rows:

```text
ERROR TaskSetManager: Total size of serialized results of 1 tasks (32.3 MiB) is bigger than spark.driver.maxResultSize (16.0 MiB)
Py4JJavaError Total size of serialized results of 1 tasks (32.3 MiB) is bigger than spark.driver.maxResultSize (16.0 MiB)
```

The job is aborted before the driver runs out of heap, which is the purpose of the limit (default 1g).
Raising it treats the symptom; the fix is not to move a large result through the driver.

### Example 4: confirming the serializer

```python
SparkSession.builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
print(sc.getConf().get("spark.serializer"))
```

```text
org.apache.spark.serializer.KryoSerializer
```

Read effective configuration from the running session (or the Environment tab of the UI) rather than trusting a submit script, because settings can be overridden by cluster defaults, `spark-defaults.conf` and the platform.

### Example 5: diagnosing a failing job (reasoned scenario)

A nightly job on YARN uses `spark.executor.memory=16g`, `spark.executor.cores=8`, the default 200 shuffle partitions and a pandas UDF; a stage shuffling 600 GB fails with `Container killed by YARN for exceeding memory limits`.

1. Partition size: $600{,}000 / 200 = 3{,}000$ MB per task, far above the execution memory a task can get.
2. Execution memory per task with 8 cores: $M = 0.6 \times (16384 - 300) = 9650.4$ MiB, so between 603 and 1206 MiB per task; three-gigabyte partitions spill heavily, and the pandas UDF materializes Arrow batches in the Python workers.
3. Overhead: $\max(0.10 \times 16384, 384) = 1638.4$ MiB must hold eight Python workers plus Netty buffers, which is what the container limit is enforcing.
4. Changes, one at a time: raise shuffle partitions to about $600{,}000 / 150 = 4{,}000$; drop to 4 or 5 cores per executor; set `spark.executor.memoryOverhead` explicitly (or `spark.executor.pyspark.memory`) to cover the Python workers; lower `spark.sql.execution.arrow.maxRecordsPerBatch` (default 10,000) if UDF batches are wide.
5. Verify in the UI: spill near zero, no killed containers, and the max task duration within a small multiple of the median.

Raising the heap to 32 GB, the first instinct, would have left the off-heap problem untouched while making each container harder to schedule.

## Pitfalls

- Raising `spark.executor.memory` to fix containers killed for exceeding memory limits; the excess is outside the heap, so raise overhead instead.
- Running PySpark with many cores per executor and default overhead, so concurrent Python workers exceed the container.
- Assuming a cached table fits because its Parquet files are small; dictionary-encoded files can expand several-fold in memory.
- Collecting or calling `toPandas()` on large results and then raising driver memory and `maxResultSize` until something else breaks.
- Treating spill as an error to eliminate at any cost by adding memory, when more partitions fix it more cheaply.
- Setting Kryo, off-heap memory and many GC flags "for performance" without measuring; DataFrame jobs often see no change.
- Tuning the job's slowest symptom (memory) when the cause is skew, a missing partition filter or the default 200 partitions.
- Copying executor settings between YARN and Kubernetes without accounting for different overhead defaults and `spark.executor.cores` defaults.

## Interview questions

> [!question]- batch-memory-unified-pool | How large is the unified execution and storage pool in an executor with an 8 GB heap at default settings?
> $0.6 \times (8192 - 300) = 4735.2$ MiB.
> 300 MiB is reserved and `spark.memory.fraction` is 0.6 of the remainder; the other 40% is user memory.

> [!question]- batch-memory-eviction-rules | Can execution memory evict cached blocks, and can cached blocks evict execution memory?
> Execution can evict cached blocks, but only until storage falls back to `R` (`storageFraction` 0.5 of the pool).
> Storage can never evict execution, because spilling in-flight work is more expensive than recomputing a cached block.

> [!question]- batch-memory-container-killed | An executor is killed for exceeding container memory limits. Why does raising spark.executor.memory not help?
> The container limit is heap plus overhead, and the excess is non-heap memory: Python workers, Arrow batches, Netty buffers.
> Raising the heap leaves that usage unchanged and can make it worse; raise `memoryOverhead` or `spark.executor.pyspark.memory`, or run fewer concurrent tasks per executor.

> [!question]- batch-memory-overhead-k8s | Why does a PySpark job request more memory per executor on Kubernetes than on YARN with the same settings?
> On Kubernetes the default overhead factor for non-JVM jobs is 0.40 instead of 0.10, to leave room for Python processes.

> [!question]- batch-memory-driver-oom | What are the common causes of driver out-of-memory errors?
> Collecting or converting large results to pandas, building large broadcast tables, and tracking huge numbers of tasks, partitions or files.
> `spark.driver.maxResultSize` aborts oversized collects before they crash the driver.

> [!question]- batch-memory-cores-per-executor | What is the trade-off in choosing cores per executor?
> More cores share broadcasts and cache across more tasks and reduce per-JVM overhead, but give each task less execution memory, more concurrent Python workers in the overhead and longer GC pauses.
> Fewer cores give each task more memory and isolate failures, at the cost of more JVMs.

> [!question]- batch-memory-kryo | Will switching to Kryo speed up a pure DataFrame job?
> Usually not much.
> DataFrames shuffle and cache Tungsten binary rows, which do not use `spark.serializer`; Kryo helps RDD shuffles, serialized RDD caching and object-heavy code.

> [!question]- batch-memory-spill-vs-oom | Why do sort-merge joins usually spill instead of throwing OutOfMemoryError, while UDF-heavy code OOMs?
> Tungsten operators request memory pages from the memory manager and spill sorted runs when denied.
> User code allocates ordinary Java or Python objects outside that accounting, so nothing can make it spill.

> [!question]- batch-memory-per-task | How much execution memory can each task use when N tasks run on an executor?
> Between $\frac{1}{2N}$ and $\frac{1}{N}$ of the execution pool.
> Compare that with one partition's in-memory size to predict spill.

## Further reading

- Apache Spark documentation, [Tuning Spark](https://spark.apache.org/docs/latest/tuning.html) - memory management, serialization, GC and parallelism.
- Apache Spark documentation, [Configuration](https://spark.apache.org/docs/latest/configuration.html) - memory, overhead and serializer settings with defaults.
- Apache Spark documentation, [Monitoring and Instrumentation](https://spark.apache.org/docs/latest/monitoring.html) - the UI, history server and REST API used to measure.
- [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md) and [Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md) - the partitioning fixes that usually come before memory tuning.
- [PySpark in Practice](07-PySpark-in-Practice.md) - Python worker memory and Arrow batch sizing.

## Related in the library

- [The-Distinguished-Engineer: Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - executor OOM as a failure mode and an executor sizing rule of thumb.
- [The-Data-Scientist archive: Spark notebooks](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/Spark) - optional practice with caching, checkpointing, broadcast variables and accumulators.
