---
type: concept
track: [pipelines, platform, ml]
tier: advanced
status: solid
prereqs: [spark-rdds-dataframes-and-datasets]
est_hours: 2.5
aliases: [Spark shuffle, shuffle partitions, repartition vs coalesce, shuffle spill, FetchFailedException]
sources: [Apache Spark 4.3.0 docs - Performance Tuning https://spark.apache.org/docs/latest/sql-performance-tuning.html, Apache Spark 4.3.0 docs - Configuration https://spark.apache.org/docs/latest/configuration.html, Apache Spark 4.3.0 docs - RDD Programming Guide shuffle operations https://spark.apache.org/docs/latest/rdd-programming-guide.html, Apache Spark 4.3.0 docs - Monitoring and REST API https://spark.apache.org/docs/latest/monitoring.html, Apache Spark 4.3.0 docs - SQL Migration Guide https://spark.apache.org/docs/latest/sql-migration-guide.html, Shen et al. - Magnet Push-based Shuffle Service for Large-scale Data Processing PVLDB 2020, Examples executed on PySpark 4.3.0 local mode]
---

# Spark Shuffles and Partitioning

## TL;DR

- A shuffle redistributes rows so that all rows with the same key land in the same partition; it is a stage boundary and usually the most expensive thing a Spark job does, because it serializes, writes to local disk, moves data over the network and reads it back.
- Map tasks write one sorted data file plus an index per task; reduce tasks fetch their slice from every map output, so a shuffle with $M$ map and $R$ reduce partitions moves $M \times R$ blocks.
- Size partitions by bytes, not by habit: aim for roughly 100 to 200 MB of shuffle data per task, and let AQE coalesce from a deliberately high starting count.
- `repartition(n)` and `repartition(col)` shuffle, `coalesce(n)` merges partitions without a shuffle, and the writer's `partitionBy(col)` creates directories, not Spark partitions; combining them wrongly is the main source of small files.
- Spill (sort or aggregation buffers overflowing to disk) and fetch failures (shuffle files that cannot be read) are the two shuffle failure signatures; more and smaller partitions fix the first, and durable shuffle storage fixes the second.

## Learning objectives

- Explain the shuffle write and read path and where it touches memory, disk and network.
- Choose shuffle partition counts and target partition sizes from data volume.
- Use `repartition`, `coalesce`, `repartitionByRange`, the `REBALANCE` hint and the writer's `partitionBy` correctly.
- Diagnose shuffle spill and fetch failures from stage metrics and fix them.

## Core concepts

### Recap and scope

The map-shuffle-reduce model, partitioners and the basic spill mechanism are covered in The-Distinguished-Engineer's [MapReduce Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/MapReduce-Architecture.md), and its [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) note introduces the external shuffle service and the shuffle-spill disk exhaustion failure mode.
This note covers what a data engineer controls: partition counts and sizes, the repartitioning APIs, file layout on write, and reading shuffle metrics to fix a slow or failing job.

### What triggers a shuffle

A shuffle is needed whenever rows must be co-located by a key they are not already partitioned by.

| Operation | Partitioning in the plan |
| :--- | :--- |
| `groupBy().agg()`, `distinct`, `dropDuplicates` | `hashpartitioning(keys, n)` |
| Sort-merge or shuffled hash join | `hashpartitioning(join keys, n)` on both sides |
| Window with `PARTITION BY` | `hashpartitioning(partition keys, n)` |
| Global `orderBy` | `rangepartitioning(sort keys, n)`, using sampled boundaries |
| `repartition(n)` | `RoundRobinPartitioning(n)` |
| `repartition(col)` | `hashpartitioning(col, spark.sql.shuffle.partitions)` |
| Aggregate or window with no keys | `SinglePartition` |

Each shuffle appears as an `Exchange` node in the physical plan, and a broadcast join avoids the shuffle of its large side by sending the small side to every executor instead (see [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md)).
Spark avoids redundant shuffles when the child is already partitioned compatibly, for example a `groupBy(k)` directly after a join on `k`.

### The write path and the read path

```mermaid
flowchart LR
    subgraph Map stage
        M1[Map task 1] -->|partition id per row, sort by id, spill if needed| F1[data file plus index]
        M2[Map task 2] --> F2[data file plus index]
    end
    F1 -->|block for reducer 1| R1[Reduce task 1]
    F2 -->|block for reducer 1| R1
    F1 -->|block for reducer 2| R2[Reduce task 2]
    F2 -->|block for reducer 2| R2
    subgraph Serving
        ESS[Executor block manager or external shuffle service]
    end
    F1 -.served by.- ESS
    F2 -.served by.- ESS
```

**Write.**
Each map task computes a target partition for every output row: a Murmur3 hash of the key modulo $n$ for hash partitioning, or a binary search over sampled boundaries for range partitioning.
Spark's sort-based shuffle buffers serialized records in memory, sorts them by partition id, spills sorted runs to local disk when the buffer fills, and merges the runs into one data file per map task plus an index file of partition offsets.
When there is no map-side aggregation and at most `spark.shuffle.sort.bypassMergeThreshold` (200) reduce partitions, a bypass writer writes one file per reducer and concatenates them, skipping the sort.
Shuffle output is compressed by default (`spark.shuffle.compress=true`) and written to `spark.local.dir`, which is node-local disk, not HDFS or object storage.

**Read.**
Each reduce task asks the driver's map output tracker where its blocks are, then fetches its slice from every map task's file, up to `spark.reducer.maxSizeInFlight` (48 MB) in flight at once.
With $M$ map tasks and $R$ reducers there are $M \times R$ blocks: 2,000 map tasks into 2,000 reducers is four million fetches, each small, which is why very high partition counts on both sides hurt even when each task is fast.

**Serving.**
By default an executor serves its own shuffle files, so losing the executor loses its map output.
The external shuffle service (`spark.shuffle.service.enabled`, default `false`) is a long-running per-node process, for example a YARN NodeManager auxiliary service, that serves the files after the executor exits; it is what lets dynamic allocation remove executors safely on YARN and standalone clusters.
On Kubernetes, dynamic allocation instead relies on shuffle tracking (`spark.dynamicAllocation.shuffleTracking.enabled`, added in 3.0 and default `true` since 3.4), which keeps executors holding live shuffle data alive (see [Spark Deployment and Operations](08-Spark-Deployment-and-Operations.md)).
Push-based shuffle (`spark.shuffle.push.enabled`, from LinkedIn's Magnet design) merges small blocks into per-reducer files on the shuffle service, but in Spark 4.3.0 it is supported only on YARN with the external shuffle service.
Remote shuffle services such as Apache Celeborn move shuffle data off executors entirely, which matters on Kubernetes and spot capacity.

### Partitions are sized in bytes

The number of partitions sets the unit of parallelism, the size of each task's working set, and the number of output files.
Three stages of a job have separate controls.

| Where | Control | Spark 4.3.0 default |
| :--- | :--- | :--- |
| File scan | `spark.sql.files.maxPartitionBytes` | 128 MB per input split |
| File scan | `spark.sql.files.openCostInBytes` | 4 MB charged per file, so many small files pack together |
| After a shuffle | `spark.sql.shuffle.partitions` | 200 |
| After a shuffle, with AQE | `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64 MB coalescing target |
| After a shuffle, with AQE | `spark.sql.adaptive.coalescePartitions.initialPartitionNum` | unset, falls back to `spark.sql.shuffle.partitions` |

A useful rule: start from the shuffle bytes of the stage (the "Shuffle Write" column in the Spark UI) and divide by a target of 100 to 200 MB per task.

$$n = \left\lceil \frac{\text{shuffle bytes}}{\text{target bytes per partition}} \right\rceil$$

A stage writing 500 GB of shuffle data at a 200 MB target needs $\lceil 500{,}000 / 200 \rceil = 2{,}500$ partitions; the default 200 would give 2.5 GB per task, which spills heavily or fails.
The opposite mistake is as common: 200 partitions for a 50 MB shuffle creates 200 tiny tasks and, if written out, 200 tiny files.
Spark's tuning guide recommends two to three tasks per CPU core so that stragglers do not idle the cluster.

**AQE coalescing changes the strategy.**
With AQE on, set the initial partition count high enough for the largest input you expect and let AQE merge adjacent small partitions after it sees the real sizes.
One subtlety: `spark.sql.adaptive.coalescePartitions.parallelismFirst` defaults to `true`, which makes AQE ignore the 64 MB advisory size and target the cluster's default parallelism instead, producing smaller partitions; the Spark documentation recommends setting it to `false` on a busy shared cluster so the advisory size is respected.

### Repartitioning APIs

| API | Shuffle | Result | Use for |
| :--- | :--- | :--- | :--- |
| `repartition(n)` | Yes, round robin | Exactly $n$ evenly sized partitions | Raising parallelism before heavy work, evening out skewed input splits |
| `repartition(col)` or `repartition(n, col)` | Yes, hash | Rows with equal `col` together | Co-locating by key before a write or repeated keyed work |
| `repartitionByRange(n, col)` | Yes, range | Sorted, contiguous key ranges | Writing files with tight min and max statistics for pruning |
| `coalesce(n)` | No | Merges existing partitions down to $n$ | Reducing the file count at the end of a job |
| `REBALANCE` hint, `REBALANCE_BY_SIZE` | Yes, with AQE splitting | Partitions near the advisory size, skew split | Output files of controlled size from SQL |
| `DataFrameWriter.partitionBy(col)` | No | One directory per value inside each task | Physical layout for partition pruning by readers |

`coalesce` avoids a shuffle by merging partitions on the same executor, but it also lowers the parallelism of everything upstream in the same stage: `df.filter(...).coalesce(1).write` runs the filter in one task.
When upstream work is heavy, `repartition(n)` costs a shuffle but keeps the earlier stage parallel.

### Writes: partitionBy and the small-file multiplier

`df.write.partitionBy("region")` makes each task write one file per distinct `region` value it holds.
The number of files is therefore up to tasks times distinct values: 1,000 tasks writing 365 dates can produce 365,000 files.
The fix is to shuffle by the directory key first so each value lives in few tasks, with a secondary spread key when one value is too large for one file, and `spark.sql.files.maxRecordsPerFile` as a cap (default 0, unlimited).
The layout trade-offs are owned by [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) and the cleanup by [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).

### Spill and fetch failures

**Spill** happens when a sort, hash aggregate or join build side outgrows its share of execution memory, so Spark writes sorted runs to local disk and merges them later.
Stage metrics report it twice: "Spill (Memory)" is the deserialized in-memory size of what was spilled, and "Spill (Disk)" is its serialized size on disk.
Some spill is normal; spill several times the shuffle read size means partitions are too large for the memory each task gets.
Fixes, in order: more partitions (smaller tasks), fewer cores per executor (more memory per task), more executor memory, and removing skew if only a few tasks spill.

**Fetch failures** (`FetchFailedException`, `MetadataFetchFailedException`) mean a reducer could not read a map output, almost always because the executor or node that held it died, often from memory overhead kills or spot preemption.
Spark retries the fetch (`spark.shuffle.io.maxRetries=3`, `spark.shuffle.io.retryWait=5s`) and then marks the map output lost and re-runs the parent stage.
Repeated fetch failures point to the cause of executor loss, not to the network; fix the memory or preemption problem, or keep shuffle files on an external or remote shuffle service.
Since Spark 4.2, order-independent shuffle checksums are on by default (`spark.sql.shuffle.orderIndependentChecksum.enabled`), so when a re-run of a nondeterministic map stage produces different data, Spark rolls back and re-executes the dependent stages instead of silently mixing outputs.

**Disk exhaustion** ("No space left on device") comes from shuffle and spill files filling `spark.local.dir`; shuffle files live until the DataFrames that produced them are garbage-collected, so long-running applications accumulate them.

## Worked examples

All examples ran on PySpark 4.3.0 in `local[4]` mode.
`base` is two million rows in eight input partitions with `region_id = id % 3`, `customer_id = id % 50000` and a 36-character random `payload`.

### Example 1: what AQE does to the default 200 partitions

```python
spark.conf.set("spark.sql.adaptive.enabled", "false")
base.groupBy("customer_id").count().rdd.getNumPartitions()     # 200
spark.conf.set("spark.sql.adaptive.enabled", "true")
g = base.groupBy("customer_id").count(); g.collect()
g.rdd.getNumPartitions()                                       # 2
```

```text
AQE off, groupBy partitions: 200
AQE on, groupBy partitions after coalescing: 2
```

The aggregated output is 50,000 small rows, so AQE merged 200 near-empty partitions into two.
Without AQE, the same job would run 200 reduce tasks and, if written, create up to 200 files.

### Example 2: four repartitioning plans

```text
base.repartition(16):
+- Exchange RoundRobinPartitioning(16), REPARTITION_BY_NUM, [plan_id=91]

base.coalesce(2):
Coalesce 2
+- *(1) Project [...]
   +- *(1) Range (0, 2000000, step=1, splits=8)

base.repartition("region_id"):
+- Exchange hashpartitioning(region_id#1L, 200), REPARTITION_BY_COL, [plan_id=116]

base.repartitionByRange(4, "id"):
+- Exchange rangepartitioning(id#0L ASC NULLS FIRST, 4), REPARTITION_BY_NUM, [plan_id=128]
```

Only `coalesce` has no `Exchange`, and its `Project` and `Range` share codegen stage `*(1)` with it, so they run in two tasks instead of eight.
`repartition("region_id")` uses the session's `spark.sql.shuffle.partitions` (200) as the hash modulus.

### Example 3: hash partitioning a low-cardinality key

With AQE coalescing turned off so the raw layout is visible, the two million rows of `base` hashed by `region_id` into 200 partitions:

```python
rows = (base.repartition("region_id")
        .groupBy(F.spark_partition_id().alias("pid")).count()
        .where("count > 0").collect())
```

```text
non-empty partitions: 3 [Row(pid=5, count=666667), Row(pid=69, count=666667), Row(pid=128, count=666666)]
```

A key with three values can occupy at most three partitions, whatever the partition count, so 197 tasks are empty and three do all the work.
Hash partitioning spreads distinct keys, not rows; for a key with few values or one hot value, see salting and AQE skew handling in [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md).

### Example 4: partitionBy file counts

```python
base.write.partitionBy("region_id").parquet(p1)
base.repartition("region_id").write.partitionBy("region_id").parquet(p2)
base.repartition(4, "region_id", (F.rand(7) * 4).cast("int")).write.partitionBy("region_id").parquet(p3)
```

```text
8 input partitions x 3 regions, no repartition: 24
repartition('region_id') first: 3
repartition by region_id plus 4-way random spread: 7
```

Without a shuffle, each of eight tasks held all three regions and wrote three files: $8 \times 3 = 24$.
Hashing by `region_id` first gives one file per directory.
Hashing by `(region_id, spread)` into four partitions places twelve key combinations into four buckets, producing seven distinct (task, region) pairs and therefore seven files; it bounds file size for a large region at the price of a few more files.

### Example 5: spill and the partition count

Sorting a six-million-row version of `base` (about 255 MB of shuffle data) on a 512 MB driver in local mode, AQE coalescing off, metrics read from the Spark status REST API (`/api/v1/applications/<id>/stages`):

```text
sort-8  stage 1 tasks 8  shuffleWrite MB 258.7 shuffleRead MB 0.0   memSpill MB 0.0   diskSpill MB 0.0   secs 20.8
sort-8  stage 3 tasks 8  shuffleWrite MB 0.0   shuffleRead MB 258.7 memSpill MB 385.9 diskSpill MB 244.5 secs 69.7
sort-64 stage 5 tasks 8  shuffleWrite MB 255.1 shuffleRead MB 0.0   memSpill MB 0.0   diskSpill MB 0.0   secs 32.0
sort-64 stage 7 tasks 64 shuffleWrite MB 0.0   shuffleRead MB 255.1 memSpill MB 0.0   diskSpill MB 0.0   secs 50.3
```

With eight reduce partitions of about 32 MB each, the sort buffers overflowed: 386 MB spilled from memory, written as 245 MB on disk, nearly the whole shuffle.
With 64 partitions of about 4 MB each, nothing spilled and the reduce stage's summed task time fell from 69.7 s to 50.3 s.
`secs` is total executor run time across tasks, not wall-clock time.

With AQE coalescing on, the 64-partition run was coalesced back to five tasks and spilled 392 MB again, because coalescing in local mode targeted the default parallelism rather than memory per task.
That is the trade-off behind `parallelismFirst`: coalescing optimizes task count, and you must still check spill after it.

### Example 6: the stage metrics to read first

The REST API fields used above map to Spark UI columns, and they are the first thing to read for any slow stage:

| REST field | UI column | What it tells you |
| :--- | :--- | :--- |
| `shuffleWriteBytes` | Shuffle Write | Data leaving the map stage; size the next stage's partitions from it |
| `shuffleReadBytes` | Shuffle Read | Data entering the reduce stage; compare max and median per task for skew |
| `memoryBytesSpilled`, `diskBytesSpilled` | Spill (Memory), Spill (Disk) | Partitions too big for execution memory |
| `executorRunTime` | Total Time Across All Tasks (stage detail page) | Summed task time; compare with the stage's Duration column, which is wall-clock time, to see parallelism |

The same per-task distribution is available from `/stages/<id>/<attempt>/taskSummary?quantiles=0.5,1.0`, which [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md) uses to show a skewed task.

## Pitfalls

- Leaving `spark.sql.shuffle.partitions` at 200 for every job, so terabyte stages spill and megabyte stages create hundreds of empty tasks and files.
- Calling `coalesce(1)` before a write and making the whole upstream stage single-threaded.
- Writing with `partitionBy` without a preceding `repartition` on the same column, multiplying files by the number of tasks.
- Hash partitioning on a low-cardinality or skewed key and expecting more partitions to help.
- Using `repartition(n)` (round robin) when a later operation needs data grouped by a key, causing a second shuffle.
- Treating `FetchFailedException` as a network problem when executors are being killed for exceeding memory overhead or preempted.
- Disabling AQE coalescing globally to fix one job instead of setting `parallelismFirst=false` or a sensible advisory size.
- Running long-lived applications or notebooks on small local disks, until shuffle and spill files fill `spark.local.dir`.

## Interview questions

> [!question]- batch-shuffle-why-expensive | Why is a shuffle expensive?
> Every row is serialized, partitioned, sorted and written to local disk by the map side, then fetched over the network and deserialized by the reduce side.
> It is also a stage boundary, so the reduce stage waits for the slowest map task.

> [!question]- batch-shuffle-block-count | How many shuffle blocks does a shuffle with 2,000 map tasks and 2,000 reduce partitions create, and why does it matter?
> $2{,}000 \times 2{,}000 = 4$ million blocks.
> Each reducer fetches a small block from every map output, so per-block overhead and random disk reads dominate; coalesce or lower one side.

> [!question]- batch-shuffle-partition-count | How do you choose spark.sql.shuffle.partitions for a stage that shuffles 500 GB?
> Divide shuffle bytes by a target of about 100 to 200 MB per task, giving roughly 2,500 to 5,000 partitions.
> With AQE, start high and let it coalesce, then confirm there is little spill.

> [!question]- batch-shuffle-repartition-coalesce | What is the difference between repartition(n) and coalesce(n)?
> `repartition` performs a full shuffle and produces evenly sized partitions.
> `coalesce` merges existing partitions without a shuffle, which is cheap but can leave uneven sizes and reduces the parallelism of the whole upstream stage.

> [!question]- batch-shuffle-partitionby-files | A job writes with partitionBy("date") and creates hundreds of thousands of tiny files. Why, and how do you fix it?
> Each task writes one file per date it holds, so files approach tasks times dates.
> Repartition by `date` first, adding a spread key or `maxRecordsPerFile` for large dates, so each directory gets a few well-sized files.

> [!question]- batch-shuffle-spill-diagnosis | Stage metrics show Spill (Disk) close to the shuffle read size. What does it mean and what do you change first?
> Partitions are too large for the execution memory each task gets, so sorts and aggregations overflow to disk.
> Increase the partition count first; then consider fewer cores per executor or more memory, and check whether only a few skewed tasks spill.

> [!question]- batch-shuffle-fetch-failed | What usually causes FetchFailedException, and what fixes it?
> The executor or node holding the map output died, often from memory overhead kills or preemption, so its shuffle files are gone.
> Fix the cause of executor loss, or serve shuffle files from an external or remote shuffle service so they outlive executors.

> [!question]- batch-shuffle-ess | Why do YARN clusters run an external shuffle service for dynamic allocation, and what does Kubernetes use instead?
> The service serves shuffle files after an executor exits, so idle executors can be removed without losing map output.
> On Kubernetes, shuffle tracking keeps executors that hold live shuffle data until it is no longer needed.

> [!question]- batch-shuffle-low-cardinality | You hash-partition 2 million rows on a key with three values into 200 partitions. How many partitions get data?
> At most three.
> Hash partitioning distributes distinct keys, not rows, so adding partitions does not help a low-cardinality or skewed key.

## Further reading

- Apache Spark documentation, [Performance Tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html) - partition sizing, AQE coalescing and partitioning hints.
- Apache Spark documentation, [Configuration: Shuffle Behavior](https://spark.apache.org/docs/latest/configuration.html) - every `spark.shuffle.*` setting, including push-based shuffle.
- Apache Spark documentation, [Monitoring and Instrumentation](https://spark.apache.org/docs/latest/monitoring.html) - the REST API used in the examples.
- Min Shen et al., "Magnet: Push-based Shuffle Service for Large-scale Data Processing", PVLDB 13(12), 2020.
- [Spark Memory and Performance Tuning](06-Spark-Memory-and-Performance-Tuning.md) - the execution memory that spill competes for.

## Related in the library

- [The-Distinguished-Engineer: MapReduce Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/MapReduce-Architecture.md) - the map, shuffle, sort and reduce model and spill fundamentals.
- [The-Distinguished-Engineer: Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - shuffle service, memory layout and the shuffle-spill disk exhaustion failure mode.
