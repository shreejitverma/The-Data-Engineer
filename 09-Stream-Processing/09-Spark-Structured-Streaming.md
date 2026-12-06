---
type: concept
track: [streaming, platform, pipelines]
tier: advanced
status: solid
prereqs: [spark-rdds-dataframes-and-datasets, windows-watermarks-and-late-data]
est_hours: 2.5
aliases: [Structured Streaming, Spark Streaming, Micro-batch, transformWithState, Real-time Mode, AvailableNow trigger]
sources: [Apache Spark 4.3.0 documentation - Structured Streaming APIs on DataFrames and Datasets https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html, Apache Spark 4.3.0 documentation - Real-time Mode https://spark.apache.org/docs/latest/streaming/real-time-mode.html, Apache Spark 4.3.0 documentation - transformWithState https://spark.apache.org/docs/latest/streaming/structured-streaming-transform-with-state.html, Apache Spark downloads page (4.3.0 on 2026-10-30) https://spark.apache.org/downloads.html, Armbrust et al. - Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark (SIGMOD 2018), Example executed locally with PySpark 4.3.0 on OpenJDK 25]
---

# Spark Structured Streaming

Structured Streaming is Spark's streaming engine: you write a DataFrame query as if over a static table, and Spark runs it incrementally as new data arrives.
Its design choices (micro-batches, a write-ahead offset log, versioned state stores) make it the natural choice when a team already runs Spark for batch and wants one API, one cluster and the same lakehouse sinks for both.
Spark's batch internals are in [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md) and the generic windowing rules in [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md); TDE's [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) note has only a short Structured Streaming subsection.
This note covers the execution model, triggers including the Real-time Mode added in Spark 4.1, output modes, watermarks and state, `transformWithState`, checkpoints and exactly-once sinks, and how it compares with Flink, on Spark 4.3.0 (October 2026).

## TL;DR

- A streaming query is an incremental query over an unbounded input table: each trigger plans and runs a small batch job over new offsets, writes the offsets to a write-ahead log first, and commits when the batch's output is done.
- Triggers decide when batches run: as fast as possible (default), on a fixed processing-time interval, `availableNow` (process everything available in several batches and stop), or the Real-time Mode trigger (long-running tasks, millisecond latency, update mode only); the one-time trigger is deprecated and continuous processing is legacy.
- Output modes decide what each batch emits: append (only final rows, needs a watermark for aggregations), update (changed rows) and complete (the whole result table).
- `withWatermark` bounds state and lateness; state lives in a versioned state store (HDFS-backed in memory by default, RocksDB for large state), and since Spark 4.0 `transformWithState` is the recommended API for custom stateful logic.
- Processing is exactly-once; delivery depends on the sink: the file sink is exactly-once, the Kafka sink at-least-once, and `foreachBatch` is at-least-once unless you deduplicate on the batch id.

## Learning objectives

- Explain the micro-batch model and the incremental query model, and where Real-time Mode departs from them.
- Use watermarks, stateful operations and output modes correctly.
- Configure triggers, checkpoints and sinks for exactly-once results.
- Compare Structured Streaming with Flink and choose between them.

## Core concepts

### The incremental query model

```mermaid
flowchart LR
    subgraph Trigger n
        O[Offset log: write planned offsets for batch n] --> P[Plan incremental query over new data]
        P --> S[Read state version n-1, run stateful operators, write state version n]
        S --> K[Write output to sink]
        K --> C[Commit log: mark batch n done]
    end
    C --> N[Trigger n+1]
    CP[(Checkpoint location: offsets, commits, state, metadata)] -.- O
    CP -.- S
    CP -.- C
```

The programming model treats the stream as an append-only input table and the query as a function over it; Spark's planner turns that function into an incremental plan that only processes new rows plus whatever state the query needs.
The execution model is micro-batch by default:

1. At each trigger the driver determines the new offsets for every source and writes them to the offset log in the checkpoint location before processing.
2. It plans and runs a normal Spark job over that range, with stateful operators reading state version n-1 and writing version n.
3. The sink writes the batch's output.
4. The driver records the batch in the commit log.

After a failure, Spark finds the last batch in the offset log without a matching commit and re-runs it with exactly the same offsets, which is why sources must be replayable and why sinks see the same batch id twice.
The per-batch planning and task scheduling put a floor of roughly 100 ms on end-to-end latency, according to the Spark 4.3 documentation.

### Triggers

| Trigger | PySpark | Behavior | Use for |
| :--- | :--- | :--- | :--- |
| Default | no `trigger(...)` | next micro-batch as soon as the previous one finishes | continuous pipelines with seconds of latency |
| Processing time | `trigger(processingTime="1 minute")` | one micro-batch per interval, skipped if no new data | controlling cost and file sizes |
| Available now | `trigger(availableNow=True)` | processes everything available at start, in several batches respecting rate limits, then stops | scheduled incremental jobs: run every hour from an orchestrator |
| Once (deprecated) | `trigger(once=True)` | one batch with everything available | migrate to available now |
| Real-time Mode (Spark 4.1+) | `trigger(realTime="5 minutes")` | long-running tasks per input partition process records continuously; the duration is a checkpoint interval | operational low-latency pipelines: alerting, fraud features |
| Continuous (experimental) | `trigger(continuous="1 second")` | at-least-once, map-like queries only | legacy; the documentation says to use Real-time Mode instead |

`availableNow` deserves attention because it turns a streaming query into a better batch job: the checkpoint tracks exactly which files or offsets were processed, so an hourly run needs no partition bookkeeping, and the same code can later run continuously by changing one line.
It is the pattern behind most "incremental ingestion" jobs on lakehouses ([Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md)).

### Real-time Mode

Real-time Mode, introduced in Spark 4.1.0, removes the per-batch overhead by launching long-running tasks (one per input partition) that stay alive for a long batch and process records as they arrive; the documentation describes latency dropping from the ~100 ms micro-batch floor to roughly the time to process and ship one record.
The trigger duration (default 5 minutes, minimum 5 seconds) is mainly a checkpoint interval, not a latency target.
Constraints in Spark 4.3:

- Output mode must be update, and a checkpoint location is required.
- Supported: stateless map-like operations, unions of distinct sources, broadcast stream-static joins, and, since 4.3.0, streaming deduplication, streaming aggregations and the Scala and Java `transformWithState`, which run over a pipelined shuffle.
- Not yet supported: stream-stream joins, `flatMapGroupsWithState`, session-window aggregation, the PySpark `transformWithState` APIs and range partitioning.
- Processing is exactly-once, but the built-in Kafka sink is at-least-once and offsets are committed at the end of each (long) batch, so a failure re-emits everything since the last batch boundary; sinks must tolerate duplicates.

### Output modes

| Mode | Emits per batch | Aggregation requirement | Typical sink |
| :--- | :--- | :--- | :--- |
| Append (default) | only rows that will never change | with aggregations, a watermark so Spark knows when a window is final | files, lakehouse tables, Kafka |
| Update | rows whose value changed in this batch | none; with a watermark, state is still cleaned | upsert sinks via `foreachBatch` and `MERGE` |
| Complete | the entire result table | only aggregations; state is never cleaned | small dashboards, the memory and console sinks |

Append mode with a windowed aggregation emits each window once, after the watermark passes its end, so its latency is the window size plus the watermark delay.
Update mode emits early and often, which suits upserts into a table keyed by window and group.

### Watermarks and state

`withWatermark("ts", "10 minutes")` sets the watermark to the maximum event time seen minus 10 minutes, recomputed at each trigger.
The guarantee is one-sided: data less than the delay behind the maximum is always aggregated, while later data may or may not be; state is purged only when the output mode is append or update, the watermark is on the aggregation's event-time column, and `withWatermark` is applied before the aggregation.
With several inputs, the global watermark is the minimum of the input watermarks by default (`spark.sql.streaming.multipleWatermarkPolicy=min`), so one stalled stream holds back every window.

State lives in a state store, one per stateful operator and shuffle partition, versioned per micro-batch inside the checkpoint location:

| Provider | Where state lives | When to use |
| :--- | :--- | :--- |
| HDFS-backed (default) | in-memory map on the executor, with deltas and snapshots written to the checkpoint location | small state |
| RocksDB (`spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider`) | RocksDB on executor local disk, uploaded to the checkpoint location | large state or many keys; pair with `spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true` (default false) to upload changelogs instead of full snapshots |

Because the number of shuffle partitions fixes how state is partitioned, `spark.sql.shuffle.partitions` cannot be changed for a stateful query after its first run without a new checkpoint.
More generally, the documentation states that changes to the stateful operations of a query (grouping keys, aggregates, join types) are not allowed between restarts, a stricter regime than Flink's savepoints ([Stateful Stream Processing](03-Stateful-Stream-Processing.md)).
The state data source (experimental, read-only as of Spark 4.0) lets a batch query read the state stored in a checkpoint, which is the main debugging tool for "why did this key emit that".

Stateful operators:

| Operator | Notes |
| :--- | :--- |
| Windowed `groupBy` aggregations | tumbling and sliding with `window`, sessions with `session_window` (append or complete mode only) |
| `dropDuplicates` and `dropDuplicatesWithinWatermark` | the watermark bounds how long ids are remembered |
| Stream-stream joins | inner joins need watermarks plus a time-range condition to bound state; outer joins require them ([Stream-Table Duality and Streaming Joins](11-Stream-Table-Duality-and-Streaming-Joins.md)) |
| `transformWithState` (Spark 4.0+) | object-oriented `StatefulProcessor` with typed state variables, TTL-based eviction, event-time and processing-time timers, and value-side state schema evolution; Scala, Java and Python |
| `mapGroupsWithState` and `flatMapGroupsWithState` | the older arbitrary-state API; the documentation encourages `transformWithState` since 4.0 |

Chaining several stateful operators in one query (an aggregation feeding another aggregation or a join) is supported only in append mode; the documented workaround otherwise is to split the pipeline into several queries connected by a durable table or topic.

### Checkpoints and exactly-once

The checkpoint location (`checkpointLocation` option) holds the offset log, commit log, state and query metadata, and it is the query's identity: deleting it means reprocessing from the source's starting offsets.

| Sink | Delivery guarantee (Spark 4.3 docs) | How to get exactly-once results |
| :--- | :--- | :--- |
| File sink (Parquet, ORC, JSON) | exactly-once | built in, via the sink's metadata log of committed files |
| Kafka sink | at-least-once | consumers deduplicate, or write through a transactional path elsewhere |
| `foreachBatch` | at-least-once | make the write idempotent: `MERGE` by key, or record the last committed batch id in the target in the same transaction |
| `foreach` | at-least-once | idempotent per-row writes |
| Lakehouse tables (Delta, Iceberg) | depends on the connector | table commits are atomic; use the connector's idempotent-write options keyed by query and batch id |

This is the same split as in [Exactly Once Processing](04-Exactly-Once-Processing.md): Spark's processing (state plus offsets) is exactly-once, and the sink decides whether the output is.

### Structured Streaming versus Flink

| | Spark Structured Streaming | Apache Flink |
| :--- | :--- | :--- |
| Execution | micro-batches (default) or Real-time Mode long-running tasks | long-running record-at-a-time operators |
| Latency | ~100 ms floor in micro-batch; milliseconds in Real-time Mode for supported queries | milliseconds |
| Event time and lateness | one watermark delay per input; no allowed lateness or late side output | watermarks plus allowed lateness, side outputs, idleness and alignment |
| State | per-partition state stores, versioned per batch; stateful query changes generally need a new checkpoint | keyed state with savepoints, state evolution, State Processor API |
| Exactly-once sinks | file sink, idempotent `foreachBatch`; Kafka sink at-least-once | two-phase-commit sinks including Kafka |
| Batch and stream | one engine, one API, same cluster; `availableNow` bridges both | unified runtime, but most teams run Spark or a warehouse for batch |
| Best fit | lakehouse ingestion and ETL with seconds-to-minutes latency, teams already on Spark | complex event-time logic, large state, low latency, transactional Kafka output |

Choose Structured Streaming when latency of seconds is enough and the platform is Spark-centric (Databricks or a Spark-on-Kubernetes lakehouse), because one engine and one skill set is worth a lot.
Choose Flink when you need sub-second latency with complex state, fine-grained lateness handling or exactly-once Kafka output.

## Worked examples

### Example 1: watermarks, update versus append, and late rows (executed)

Five JSON files arrive one per micro-batch (`maxFilesPerTrigger=1`, `availableNow` trigger), counting words in 10-minute windows with a 5-minute watermark.
The run used PySpark 4.3.0 locally (`local[2]`, 2 shuffle partitions, session time zone UTC) and was repeated with identical output.

| file | events (time, word) |
| ---: | :--- |
| 0 | 12:02 cat, 12:03 dog, 12:07 dog |
| 1 | 12:11 owl, 12:13 dog |
| 2 | 12:04 cat, 12:16 cat |
| 3 | 12:05 dog, 12:22 owl |
| 4 | 12:06 cat, 12:23 dog |

```python
events = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(src)
counts = (events.withWatermark("ts", "5 minutes")
          .groupBy(F.window("ts", "10 minutes"), "word").count())
q = (counts.writeStream.outputMode(mode).foreachBatch(sink)
     .option("checkpointLocation", ckpt).trigger(availableNow=True).start())
```

Update mode output, and the watermark Spark reported in each batch's progress:

| batch | window | word | count |
| ---: | :--- | :--- | ---: |
| 0 | [12:00, 12:10) | cat | 1 |
| 0 | [12:00, 12:10) | dog | 2 |
| 1 | [12:10, 12:20) | dog | 1 |
| 1 | [12:10, 12:20) | owl | 1 |
| 2 | [12:00, 12:10) | cat | 2 |
| 2 | [12:10, 12:20) | cat | 1 |
| 3 | [12:00, 12:10) | dog | 3 |
| 3 | [12:20, 12:30) | owl | 1 |
| 4 | [12:20, 12:30) | dog | 1 |

| batch | watermark reported for the batch |
| ---: | :--- |
| 0 | 1970-01-01T00:00:00.000Z |
| 1 | 2026-12-01T12:02:00.000Z |
| 2 | 2026-12-01T12:08:00.000Z |
| 3 | 2026-12-01T12:11:00.000Z |
| 4 | 2026-12-01T12:17:00.000Z |
| 5 | 2026-12-01T12:18:00.000Z |

Append mode output for the same input:

| batch | window | word | count |
| ---: | :--- | :--- | ---: |
| 3 | [12:00, 12:10) | cat | 2 |
| 3 | [12:00, 12:10) | dog | 3 |

What the run shows:

- The watermark used in a batch comes from the maximum event time of earlier batches (batch 3 reports 12:11, from the 12:16 seen in batch 2), so it lags the data by one batch.
- The late 12:04 cat in batch 2 updates `[12:00, 12:10)` because the watermark was 12:08.
- The 12:05 dog in batch 3 is also counted (dog becomes 3) even though batch 3's watermark of 12:11 is past the window end; it arrived in the same batch that finalised the window, which is the one-sided guarantee in action: later-than-watermark data "may or may not" be aggregated.
- The 12:06 cat in batch 4 is dropped: no output row changes for `[12:00, 12:10)`, because that window was finalised and evicted in batch 3.
- Append mode emits `[12:00, 12:10)` exactly once, in batch 3, with its final counts; windows `[12:10, 12:20)` and later never reach a watermark past their end in this input, so append mode has not emitted them, while update mode already showed their partial values.
- Batch 5 is a no-data batch: it processed no file and exists to advance the watermark and evict state.

### Example 2: an hourly incremental ingestion job with availableNow

```python
# PySpark 4.x, illustrative: run hourly from an orchestrator; not executed here.
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "orders")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 5_000_000)        # bounds each micro-batch
       .load())

# from pyspark.sql.avro.functions import from_avro; payload written without a registry header
orders = (raw.select(from_avro("value", orders_schema_json).alias("o")).select("o.*"))

def upsert(batch_df, batch_id):
    latest = (batch_df
              .withColumn("rn", F.row_number().over(
                  Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())))
              .filter("rn = 1").drop("rn"))                 # one row per key within the batch
    latest.createOrReplaceTempView("updates")
    latest.sparkSession.sql("""
        MERGE INTO lake.orders t
        USING updates s
        ON t.order_id = s.order_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

(orders.writeStream.foreachBatch(upsert)
   .option("checkpointLocation", "s3://checkpoints/orders-ingest")
   .trigger(availableNow=True)
   .start()
   .awaitTermination())
```

- The checkpoint remembers the Kafka offsets, so each hourly run processes exactly the new records, in as many 5-million-record batches as needed, and stops.
- `foreachBatch` is at-least-once, so the write is a `MERGE` that is idempotent for a replayed batch: deduplicating within the batch and only updating when the incoming row is newer gives the same table after a re-run.
- The source note for `MERGE` semantics is [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md); with `from_avro` and a registry-framed payload you must strip the 5-byte Confluent header or use a registry-aware decoder ([Schema Registry and Stream Serialization](07-Schema-Registry-and-Stream-Serialization.md)).

### Example 3: turning on RocksDB state for a large deduplication

```python
# Illustrative configuration for a dedup over ~500 million event ids per day.
spark.conf.set("spark.sql.streaming.stateStore.providerClass",
               "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
spark.conf.set("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "64")     # fixed for the life of the checkpoint

deduped = (events.withWatermark("event_time", "2 hours")
           .dropDuplicatesWithinWatermark(["event_id"]))
```

- The HDFS-backed default would hold every id from the last 2 hours in executor heap; RocksDB keeps it on local disk with bounded memory.
- Changelog checkpointing uploads only the changes per batch instead of full snapshots, cutting batch commit time.
- The 64 shuffle partitions become the state partitioning; choose them for the expected peak, because changing them requires a new checkpoint and a reprocess.

## Pitfalls

- Deleting or sharing a checkpoint location between two queries; it is the query's identity and its exactly-once state.
- Changing grouping keys, aggregates or `spark.sql.shuffle.partitions` of a stateful query and restarting on the old checkpoint.
- Using complete mode for a growing aggregation, which keeps all state forever.
- Applying `withWatermark` after the aggregation or on a different column, so state is never purged.
- Expecting `foreachBatch` or the Kafka sink to be exactly-once without making the write idempotent.
- Using the deprecated once trigger instead of `availableNow`, losing rate limiting and gradual watermark advancement.
- Choosing Real-time Mode for a stream-stream join or a session window, which it does not yet support.
- Letting one quiet source hold back the global watermark under the default `min` policy.

## Interview questions

> [!question]- stream-sss-microbatch-recovery | How does Structured Streaming recover a micro-batch after a driver failure?
> Before processing, the driver writes the batch's offsets to the offset log; after the sink write it records the batch in the commit log.
> On restart it re-runs the last batch that has offsets but no commit, with exactly the same offsets, so sinks may see that batch id twice.

> [!question]- stream-sss-availablenow | Why is the availableNow trigger often better than a scheduled batch job?
> The checkpoint tracks exactly which offsets or files were processed, so each run handles only new data with no partition bookkeeping.
> It processes the backlog in several rate-limited batches and stops, and the same code can later run continuously.

> [!question]- stream-sss-output-modes | When does append mode emit a windowed aggregate, and what does that cost?
> Once, after the watermark passes the window end, so latency is window size plus watermark delay.
> Update mode emits changing values earlier but requires an upsert sink.

> [!question]- stream-sss-foreachbatch | How do you make a foreachBatch write exactly-once?
> Make it idempotent: `MERGE` by a business key with deterministic conflict rules, or store the last committed batch id in the target in the same transaction and skip batches already applied.
> `foreachBatch` itself is at-least-once because a failed batch is re-run with the same batch id.

> [!question]- stream-sss-realtime-mode | What does Real-time Mode change, and what does it not support yet?
> It runs long-running tasks per partition that process records continuously, giving millisecond latency, with the trigger duration acting as a checkpoint interval.
> It requires update mode and, as of Spark 4.3, does not support stream-stream joins, session windows, `flatMapGroupsWithState` or the PySpark `transformWithState`.

> [!question]- stream-sss-state-change | You need to add a grouping key to a running stateful streaming query. What happens if you restart it on the old checkpoint?
> It is not allowed: Spark assumes the state schema is unchanged, and changes to stateful operations between restarts are unsupported.
> Start a new checkpoint and backfill, or run the new query alongside and switch over.

> [!question]- stream-sss-rocksdb | When should a Structured Streaming job use the RocksDB state store?
> When state is large or has many keys, so holding it in executor heap with the default HDFS-backed provider causes memory pressure or GC pauses.
> Enable changelog checkpointing with it to upload per-batch changes instead of full snapshots.

> [!question]- stream-sss-vs-flink | When would you choose Flink over Spark Structured Streaming?
> When you need sub-second latency with complex state, allowed lateness and side outputs for late data, savepoint-based state evolution, or exactly-once Kafka output.
> Spark wins when seconds of latency suffice and the platform and team are already Spark-centric.

> [!question]- stream-sss-global-watermark | A query joins two streams and results stop appearing when one stream goes quiet. Why?
> The global watermark is the minimum of the input watermarks by default, so the quiet stream holds it back and no state is finalised.
> Fix the quiet source, or set `spark.sql.streaming.multipleWatermarkPolicy=max` and accept dropping data from the slower stream.

## Further reading

- Apache Spark documentation, [Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html).
- Apache Spark documentation, [Real-time Mode](https://spark.apache.org/docs/latest/streaming/real-time-mode.html) and [transformWithState](https://spark.apache.org/docs/latest/streaming/structured-streaming-transform-with-state.html).
- Michael Armbrust et al., "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark", SIGMOD 2018.
- Bill Chambers and Matei Zaharia, *Spark: The Definitive Guide*, O'Reilly 2018, part V (predates Spark 4 features).
- [Spark Cheat Sheet](../19-Resources/05-Spark-Cheat-Sheet.md) and [Spark and Distributed Processing Interview Questions](../18-Interview-Prep/05-Spark-and-Distributed-Processing-Interview-Questions.md).

## Related in the library

- [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - Spark's driver and executor runtime, Catalyst and Tungsten, with a short Structured Streaming overview.
- [The-Data-Scientist archive: Spark notebooks](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/Spark) - optional practice; covers the legacy DStream API and `updateStateByKey`, not Structured Streaming.
