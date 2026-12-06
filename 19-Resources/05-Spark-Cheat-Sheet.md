---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [pyspark-in-practice]
est_hours: 0.5
aliases: [PySpark cheat sheet, Spark configuration reference]
sources: [Apache Spark 4.3.0 documentation - Configuration https://spark.apache.org/docs/latest/configuration.html, Apache Spark 4.3.0 documentation - Performance Tuning https://spark.apache.org/docs/latest/sql-performance-tuning.html, Apache Spark 4.3.0 documentation - PySpark API reference https://spark.apache.org/docs/latest/api/python/reference/index.html, spark-submit --help output from PySpark 4.3.0, Every snippet executed on PySpark 4.3.0 local mode with OpenJDK 25]
---

# Spark Cheat Sheet

## TL;DR

- Every snippet and configuration default on this page was executed or read on PySpark 4.3.0 (`uv run --with pyspark`, local mode, OpenJDK 25) and cross-checked against the Spark 4.3.0 documentation.
- Import as `from pyspark.sql import functions as F, Window`; prefer built-in functions over Python UDFs so Catalyst can optimize them.
- The defaults that matter most: `spark.sql.shuffle.partitions` 200, `spark.sql.autoBroadcastJoinThreshold` 10 MB, AQE on, ANSI mode on, `partitionOverwriteMode` STATIC.
- Read plans with `df.explain(mode="formatted")`: `Exchange` is a shuffle, `BroadcastExchange` a broadcast, `*(n)` whole-stage code generation.
- For concepts and trade-offs, see [PySpark in Practice](../08-Batch-Processing/07-PySpark-in-Practice.md) and [Spark and Distributed Processing Interview Questions](../18-Interview-Prep/05-Spark-and-Distributed-Processing-Interview-Questions.md).

## Session and I/O

```python
from pyspark.sql import SparkSession, functions as F, Window

spark = (SparkSession.builder.master("local[2]").appName("job")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())

schema = "id INT, name STRING, amount DOUBLE, ts TIMESTAMP, tags STRING"
df = (spark.read.option("header", True).schema(schema)
      .option("mode", "PERMISSIVE").csv("in.csv"))       # also DROPMALFORMED, FAILFAST
p = spark.read.parquet("path/")
j = spark.read.json("path/")

df.write.mode("overwrite").parquet("out/")              # modes: append, overwrite, ignore, error (default)
df.write.mode("overwrite").partitionBy("name").parquet("out_by_name/")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")  # overwrite only partitions present in df
```

| Task | Call |
| :--- | :--- |
| Explicit schema (DDL string) | `.schema("id INT, name STRING")` |
| Inspect schema | `df.printSchema()`, `df.schema.simpleString()`, `df.columns`, `df.dtypes` |
| Sample | `df.sample(fraction=0.5, seed=1)` |
| Temp view for SQL | `df.createOrReplaceTempView("t")` then `spark.sql("SELECT ...")` |

## DataFrame operations

| Task | Call |
| :--- | :--- |
| Select and rename | `df.select("id", F.col("amount").alias("amt"))`, `df.selectExpr("amount * 2 AS a2")` |
| Filter | `df.filter(F.col("amt").isNotNull() & (F.col("amt") > 5))`, `df.where("id > 0")` |
| Add columns | `df.withColumn("x", expr)`, `df.withColumns({"a": F.lit(1), "b": F.upper("name")})` |
| Rename or drop | `df.withColumnRenamed("old", "new")`, `df.drop("col")` |
| Sort and limit | `df.orderBy(F.desc("amt"), "id").limit(10)` |
| Distinct | `df.distinct()`, `df.dropDuplicates(["name"])` (keeps an arbitrary row per key) |
| Nulls | `df.fillna({"amount": 0.0})`, `df.na.drop(subset=["amount"])` |
| Union | `df.unionByName(other)`, `df.unionByName(other, allowMissingColumns=True)` |
| Set operations | `df.exceptAll(other)`, `df.intersect(other)` |

## Aggregation

```python
df.groupBy("name").agg(
    F.count("*").alias("n"), F.sum("amount"), F.avg("amount"),
    F.countDistinct("id"), F.approx_count_distinct("id"),
    F.collect_list("id"), F.max_by("id", "ts"), F.min_by("id", "ts"))
df.groupBy("name").pivot("name", ["ana", "bo"]).agg(F.sum("amount"))   # list the values to avoid an extra pass
df.cube("name").count(); df.rollup("name").count()
```

`max_by(value, ordering)` returns the value from the row with the largest ordering column, which is a shuffle-light way to keep the latest value per key.

## Column functions

| Family | Functions |
| :--- | :--- |
| Conditional | `F.when(cond, a).otherwise(b)`, `F.coalesce(c1, c2)` |
| Dates and times | `F.to_date`, `F.date_trunc("month", ts)`, `F.date_format(ts, "yyyy-MM")`, `F.datediff(end, start)`, `F.date_add(d, 7)`, `F.year`, `F.unix_timestamp`, `F.from_utc_timestamp(ts, "Europe/London")`, `F.current_date()` |
| Strings | `F.split(s, r"\|")`, `F.concat_ws("-", a, b)`, `F.regexp_extract(s, pattern, 1)`, `F.regexp_replace`, `F.lower`, `F.upper`, `F.trim`, `F.substring(s, 1, 2)`, `F.length` |
| Hashing | `F.sha2(s, 256)`, `F.md5`, `F.xxhash64` |
| Safe casts | `F.expr("try_cast(name AS INT)")`, SQL `try_divide(a, b)` |
| Complex types | `F.struct`, `F.array`, `F.create_map`, `F.size`, `F.explode`, `F.explode_outer`, `F.posexplode` |
| JSON | `F.from_json(col, "a INT, b ARRAY<INT>")`, `F.to_json`, `F.get_json_object(col, "$.a")`, `F.schema_of_json(F.lit(sample))` |

`explode` drops rows whose array is empty or `NULL`; `explode_outer` keeps them with a `NULL` element.

## Window functions

```python
w = Window.partitionBy("name").orderBy("ts")
df.select("*",
    F.row_number().over(w), F.rank().over(w), F.dense_rank().over(w),
    F.lag("amount", 1).over(w), F.lead("amount").over(w),
    F.sum("amount").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)),
    F.avg("amount").over(w.rowsBetween(-2, 0)),
    F.first("amount", ignorenulls=True).over(w), F.ntile(2).over(w), F.percent_rank().over(w))

# time-based frame: order by epoch seconds and use rangeBetween
df.select("*", F.sum("amount").over(Window.orderBy(F.col("ts").cast("long")).rangeBetween(-86400, 0)))
```

A window without `partitionBy` moves all rows into one partition; the semantics of frames are in [Window Functions](../02-SQL/07-Window-Functions.md).

## Joins

| Call | Meaning |
| :--- | :--- |
| `a.join(b, "key")` | Inner join on a shared column name (one output key column). |
| `a.join(b, "key", how)` | `how` in `inner`, `left`, `right`, `full`, `left_semi`, `left_anti`. |
| `a.crossJoin(b)` | Cartesian product. |
| `a.join(F.broadcast(b), "key")` | Force a broadcast hash join. |
| `a.alias("a").join(b.alias("b"), F.col("a.k") == F.col("b.k"), "left").select("a.*", "b.tier")` | Disambiguate same-named columns. |

`left_semi` returns left rows with a match and `left_anti` left rows without one, each without duplicating left rows; [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) covers strategy selection.

## Partitions, caching and plans

| Task | Call |
| :--- | :--- |
| Partition count | `df.rdd.getNumPartitions()` |
| Shuffle into n partitions, optionally by key | `df.repartition(4, "name")` |
| Merge partitions without a shuffle | `df.coalesce(1)` |
| Cache | `df.cache()` (memory and disk, deserialized) or `df.persist(StorageLevel.MEMORY_AND_DISK)`, then `df.unpersist()` |
| Plans | `df.explain()`, `df.explain(mode="formatted")`, `df.explain("cost")` |
| Partition id per row | `F.spark_partition_id()` |

## Spark SQL snippets

```sql
SELECT name, SUM(amount) AS s FROM t GROUP BY name ORDER BY name;
SELECT * FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY name ORDER BY ts DESC) = 1;  -- accepted by Spark 4.3.0
SELECT try_cast('abc' AS INT), try_divide(1, 0);
```

## Configuration defaults (Spark 4.3.0)

What each knob does to shuffles and memory is explained in [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md), [Spark Memory and Performance Tuning](../08-Batch-Processing/06-Spark-Memory-and-Performance-Tuning.md) and [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md).

| Key | Default | What it controls |
| :--- | :--- | :--- |
| `spark.sql.shuffle.partitions` | 200 | Shuffle partitions for joins and aggregations. |
| `spark.sql.autoBroadcastJoinThreshold` | 10MB | Maximum estimated size for automatic broadcast; `-1` disables. |
| `spark.sql.broadcastTimeout` | 300 (seconds) | Timeout for building a broadcast. |
| `spark.sql.adaptive.enabled` | true | Adaptive query execution. |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | Merge small shuffle partitions at runtime. |
| `spark.sql.adaptive.coalescePartitions.parallelismFirst` | true | Ignore the advisory size to maximize parallelism; docs recommend false on busy clusters. |
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | 1MB | Smallest partition after coalescing. |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64MB | Target size for coalescing and skew splitting. |
| `spark.sql.adaptive.skewJoin.enabled` | true | Split skewed partitions in sort-merge joins. |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5.0 | Skewed if larger than this times the median... |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256MB | ...and larger than this. |
| `spark.sql.adaptive.localShuffleReader.enabled` | true | Read shuffle output locally after a runtime broadcast conversion. |
| `spark.sql.ansi.enabled` | true | ANSI SQL errors for invalid casts, overflow and division by zero. |
| `spark.sql.files.maxPartitionBytes` | 128MB | Maximum bytes per input split when reading files. |
| `spark.sql.files.openCostInBytes` | 4MB | Estimated cost of opening a file, used to pack small files into splits. |
| `spark.sql.files.maxRecordsPerFile` | 0 (unlimited) | Cap on rows per output file. |
| `spark.sql.sources.partitionOverwriteMode` | STATIC | STATIC deletes matching partitions before overwrite; DYNAMIC replaces only partitions written. |
| `spark.sql.optimizer.dynamicPartitionPruning.enabled` | true | Prune fact partitions using runtime dimension filters. |
| `spark.sql.parquet.compression.codec` | snappy | Parquet write codec. |
| `spark.sql.sources.default` | parquet | Format for `load` and `save` without a format. |
| `spark.sql.session.timeZone` | JVM local time zone | Session time zone; set it to `UTC` explicitly in pipelines. |
| `spark.executor.memoryOverhead` | executorMemory times 0.10, minimum 384m | Off-heap memory per executor container. |
| `spark.memory.fraction` | 0.6 | Share of (heap minus 300 MB) for execution and storage. |
| `spark.memory.storageFraction` | 0.5 | Part of that share protected for cached data. |
| `spark.dynamicAllocation.enabled` | false | Scale executors with load. |
| `spark.dynamicAllocation.shuffleTracking.enabled` | true | Keep executors holding live shuffle data. |
| `spark.dynamicAllocation.executorIdleTimeout` | 60s | Idle time before an executor is released. |
| `spark.speculation` | false | Relaunch slow tasks speculatively. |
| `spark.task.maxFailures` | 4 | Task attempts before the job fails. |
| `spark.network.timeout` | 120s | Default network timeout. |
| `spark.serializer` | `org.apache.spark.serializer.JavaSerializer` | RDD serializer; DataFrames use Tungsten encoders instead. |

## spark-submit flags

Cluster managers, deploy modes and sizing are covered in [Spark Deployment and Operations](../08-Batch-Processing/08-Spark-Deployment-and-Operations.md).

| Flag | Purpose |
| :--- | :--- |
| `--master` | `local[n]`, `spark://host:port`, `yarn`, `k8s://https://host:port`. |
| `--deploy-mode` | `client` (driver on the submitting machine) or `cluster`. |
| `--name` | Application name. |
| `--conf, -c PROP=VALUE` | Any configuration property. |
| `--properties-file` | Load properties from a file. |
| `--driver-memory` | Driver memory (default 1024M). |
| `--executor-memory` | Memory per executor (default 1G). |
| `--executor-cores` | Cores per executor (default 1 on YARN). |
| `--num-executors` | Executors to launch on YARN (default 2). |
| `--total-executor-cores` | Total cores for all executors (standalone). |
| `--py-files` | `.zip`, `.egg` or `.py` files on the Python path. |
| `--files`, `--archives` | Files copied to, or archives extracted into, each executor's working directory. |
| `--jars`, `--packages` | Extra jars, or Maven coordinates resolved at submit time. |
| `--class` | Main class for Java and Scala applications. |
| `--queue` | YARN queue. |
| `--remote` | Spark Connect server URL. |

```sh
spark-submit --master yarn --deploy-mode cluster \
  --executor-memory 8G --executor-cores 4 --num-executors 20 \
  --conf spark.sql.shuffle.partitions=800 \
  --conf spark.sql.adaptive.coalescePartitions.parallelismFirst=false \
  --py-files deps.zip job.py
```

## Reading the Spark UI

| Symptom in the UI | Likely cause | First fix |
| :--- | :--- | :--- |
| One task far longer than the median in a stage | Skewed key | Broadcast, AQE skew join, salt the hot key. |
| Large "Spill (Disk)" on many tasks | Partitions too big for execution memory | More shuffle partitions. |
| Thousands of tasks of a few milliseconds | Too many small partitions or files | Coalesce, compact input files, let AQE coalesce. |
| Long GC time on executors | Heap pressure or large cached objects | Fewer cached DataFrames, smaller partitions. |
| Stage retried after "FetchFailed" | Lost executor or shuffle service | Check executor loss and memory overhead. |
| Huge "Shuffle Write" before a join | Missing broadcast | Fresh table statistics or a broadcast hint. |

## Related in the library

- [The-Data-Scientist: Scaling Beyond Memory with Dask and PySpark](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/09-Scaling-Beyond-Memory-Dask-and-PySpark.md) - when and how a data scientist reaches for PySpark; this cheat sheet stays on the engineering APIs.
