---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [partitioning-bucketing-and-clustering]
est_hours: 1.5
aliases: [Small files problem, Compaction, Bin-packing, OPTIMIZE]
sources: [Apache Iceberg Spark procedures - rewrite_data_files https://iceberg.apache.org/docs/latest/spark-procedures/, Apache Iceberg configuration - write properties https://iceberg.apache.org/docs/latest/configuration/, Apache Iceberg Spark writes - distribution modes https://iceberg.apache.org/docs/latest/spark-writes/, Delta Lake docs - optimizations (optimized writes and auto compaction) https://docs.delta.io/latest/optimizations-oss.html, Apache Hudi configurations https://hudi.apache.org/docs/configurations, Apache Spark configuration reference (Spark 4.3) https://spark.apache.org/docs/latest/configuration.html, Examples executed on DuckDB v2.0.1 and pyarrow 26.0.1 and deltalake 1.7.0 with TPC-H SF1 lineitem]
---

# Small Files and Compaction

## TL;DR

- A small file is one far below the size engines and object stores work best with (roughly 128 MB to 1 GB for analytic Parquet); a table of millions of 5 MB files is slow and expensive even though its bytes are modest.
- Small files cost per-file work everywhere: object-store requests and listings, footer and metadata reads, planner and manifest entries, scheduler tasks, worse compression and coarser statistics.
- They come from parallelism times partitioning times frequency: tasks write one file per partition they touch, on every micro-batch or append.
- Prevent them at write time (shuffle by partition before writing, coarser triggers, optimized writes, write-side file-size targets) and repair them with compaction: bin-packing merges files cheaply, sort or curve compaction also clusters rows for data skipping.
- Compaction is a table-format commit like any other: schedule it on closed partitions, make it conflict-aware, and expire the replaced files afterwards, or storage grows instead of shrinking.

## Learning objectives

- Explain why small files hurt object stores and query engines.
- Design compaction jobs and schedules.
- Use bin-packing and sort-based rewrite strategies.
- Prevent small files at write time in batch and streaming jobs.

## Core concepts

### Why small files hurt

```mermaid
flowchart LR
    SF[Many small files] --> R1[More LIST and GET requests: cost and latency on object storage]
    SF --> R2[More footers and manifest entries to read during planning]
    SF --> R3[More tasks: scheduling overhead dominates useful work]
    SF --> R4[Worse compression: dictionaries and codecs restart per file]
    SF --> R5[Bigger metadata: manifests, Delta logs, Hudi file listings grow]
    SF --> R6[Less effective statistics: each file covers a random slice of values]
```

- **Requests.**
  On S3 each file costs at least one footer read and one or more ranged `GET`s per column read, at tens of milliseconds each; [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md) computes a table whose small-file layout makes request charges exceed storage charges and adds minutes of request latency per query.
- **Planning and metadata.**
  Every file is a manifest entry (Iceberg), an `add` action in the log and checkpoint (Delta) or a file-listing record (Hudi), so planning, checkpointing and commit conflict checks all scale with file count.
- **Scheduling.**
  Spark packs small files into read splits up to `spark.sql.files.maxPartitionBytes` (128 MB by default), but each file still needs opening and a footer read; at the extreme, task overhead exceeds the work of reading a few kilobytes.
- **Encoding and compression.**
  Every file restarts its dictionaries and compression context and carries its own footer, schema and statistics; [Partitioning Bucketing and Clustering](07-Partitioning-Bucketing-and-Clustering.md) measured a daily-partitioned copy of the same data 11% larger than a monthly one, purely from per-file overhead.
- **HDFS NameNode memory.**
  On HDFS every file and block is an object in NameNode memory, which TDE's [Hadoop and HDFS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Hadoop-and-HDFS.md) covers as the "small files catastrophe"; object stores remove that limit but replace it with per-request cost.

### Where small files come from

The number of files a write produces is roughly

$$\text{files} = \text{writer tasks} \times \text{partitions each task touches} \times \text{writes per period}$$

- **Streaming micro-batches.**
  A Spark Structured Streaming job with a 1-minute trigger and 64 tasks writes up to 64 files per partition per minute, 92,160 a day for one partition.
- **Unshuffled partitioned writes.**
  If 200 tasks each hold rows for all 30 daily partitions of a backfill, the job writes $200 \times 30 = 6{,}000$ files instead of 30 to 60.
- **Over-partitioning.**
  Fine-grained partitions (hour, customer, country) divide each write further.
- **Row-level changes.**
  Merge-on-read deletes and updates add delete files and small data files on every commit; copy-on-write `MERGE` rewrites files, which can split them unevenly.
- **Many small appends.**
  CDC applied every few seconds, or one file per API page, multiplies commits and files.

### Preventing small files at write time

| Lever | How | Notes |
| :--- | :--- | :--- |
| Shuffle by partition before writing | `df.repartition(*partition_cols)` in Spark, or Iceberg `write.distribution-mode = hash` | Iceberg requests a hash distribution by partition by default since 1.2.0, so each partition is written by few tasks |
| Let AQE size the shuffle | `spark.sql.adaptive.enabled` (default `true`) coalesces shuffle partitions toward `spark.sql.adaptive.advisoryPartitionSizeInBytes` (64 MB by default) | with `spark.sql.adaptive.coalescePartitions.parallelismFirst = true` (the default) Spark favors parallelism over the advisory size; set it to `false` for write-heavy jobs that should produce larger files |
| Write-side size targets | Iceberg `write.target-file-size-bytes` (512 MB default); Spark `spark.sql.files.maxRecordsPerFile` (0, unlimited) | targets cap file size; they cannot merge data that arrives in small batches |
| Delta optimized writes | `delta.autoOptimize.optimizeWrite` table property or `spark.databricks.delta.optimizeWrite.enabled` (Delta 3.1 and later, disabled by default) | adds a shuffle so each partition is written by fewer tasks |
| Delta auto compaction | `delta.autoOptimize.autoCompact` (Delta 3.1 and later) | runs a small compaction after a write; 128 MB target by default |
| Hudi small-file handling | inserts routed into base files below `hoodie.parquet.small.file.limit` (100 MB) until `hoodie.parquet.max.file.size` (120 MB) | prevention built into the writer |
| Fewer, larger commits in streaming | longer trigger intervals; Flink commits to Iceberg on checkpoints | freshness versus file count is a business decision, not a default |

### Compaction strategies

```mermaid
flowchart TD
    P[Pick candidate partitions: closed, many files, small average size, many delete files] --> G[Group files into bins up to the target size]
    G --> S{Strategy}
    S -->|bin-pack| B[Concatenate rows as they are: cheap, no shuffle]
    S -->|sort| O[Sort rows by a sort order: better min and max skipping]
    S -->|z-order or hilbert| Z[Order rows on a space-filling curve over several columns]
    B --> C[Commit: remove old files, add new ones, dataChange false]
    O --> C
    Z --> C
    C --> E[Later: expire snapshots or VACUUM to delete the replaced files]
```

- **Bin-packing** groups small files into bins near the target size and rewrites each bin as one file; it reads and writes each byte once with no global sort, and preserves whatever order rows had.
- **Sort compaction** additionally sorts each rewritten group by a sort order (or a Z-order or Hilbert curve) so that statistics become selective; it costs a sort, and it is how clustering is maintained as new unsorted data arrives.
- **Delete-file compaction** applies accumulated merge-on-read deletes by rewriting data files (or merging position deletes into deletion vectors), which matters as much as file size for read speed.

In each format:

| Format | Command | Defaults worth knowing |
| :--- | :--- | :--- |
| Iceberg | `CALL cat.system.rewrite_data_files(table => ..., strategy => 'binpack' or 'sort', sort_order => ..., where => ...)` | `binpack` by default; target 512 MB; groups with at least `min-input-files` = 5 files rewritten; `partial-progress.enabled` commits groups as they finish |
| Delta | `OPTIMIZE t [WHERE ...] [ZORDER BY (...)]`, or `OPTIMIZE t` on liquid-clustered tables | bin-packing commits with `dataChange = false` so streams do not reprocess it |
| Hudi | clustering table service (`hoodie.clustering.inline` default `false`), compaction for MOR logs | layout strategy `LINEAR`, `ZORDER` or `HILBERT` |

The format-specific mechanics are in [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md), [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md) and [Apache Hudi Deep Dive](12-Apache-Hudi-Deep-Dive.md).

### Designing a compaction job

- **Compact closed partitions.**
  Rewriting the partition that streaming writers are appending to conflicts with them (Delta) or must be retried (Iceberg); compact `ts < current_hour` instead.
- **Select by need, not by schedule.**
  Query file counts and average sizes from metadata (Iceberg `files` metadata table, Delta `DESCRIBE DETAIL`, `parquet_metadata` or object listings for plain files) and rewrite only partitions below a threshold, for example average file size under a quarter of the target.
- **Bound the work.**
  Limit partitions per run, use partial progress so a failure does not discard hours of rewriting, and cap concurrency so compaction does not starve production jobs.
- **Expect conflicts.**
  Compaction replaces files that concurrent deletes or updates may also touch; Iceberg validates and fails the conflicting side, Delta raises a concurrent modification error; retry the compaction, never the business write blindly.
- **Clean up afterwards.**
  Replaced files stay on storage for time travel until snapshot expiry or `VACUUM`; a compaction that is never followed by expiry roughly doubles storage for the rewritten data.
- **Watch the metrics.**
  Track file count, average and p10 file size, delete-file count and planning time per table, and alert on trends, as [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) describes.

## Worked examples

All examples ran on the Apple M3 Pro machine used throughout this section, against TPC-H scale factor 1 `lineitem` (6,001,215 rows).

### Example 1: the same data in 1 to 16,384 files

The table was written with pyarrow 26.0.1 as zstd Parquet split evenly into N files, then scanned with DuckDB v2.0.1.
Timings are single-threaded CPU time (user plus system, median of 3 warm-cache runs) because the machine was shared with heavy jobs; files were on a local SSD, so there is no network latency in these numbers, which makes them a lower bound for object storage.

| files | rows per file | total MB | average file KB | footers MB | `count(*)` CPU s | `sum(l_extendedprice)` CPU s | 4-aggregate `GROUP BY` CPU s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 6001215 | 162.3 | 162303.5 | 0.01 | 0.000 | 0.118 | 0.271 |
| 16 | 375076 | 170.9 | 10680.6 | 0.06 | 0.008 | 0.133 | 0.273 |
| 256 | 23443 | 203.9 | 796.4 | 0.92 | 0.069 | 0.232 | 0.418 |
| 4096 | 1466 | 247.3 | 60.4 | 14.54 | 1.314 | 2.107 | 2.355 |
| 16384 | 367 | 322.6 | 19.7 | 57.77 | 5.094 | 5.871 | 6.329 |

The queries were `SELECT count(*)`, `SELECT sum(l_extendedprice)` and `SELECT l_returnflag, l_linestatus, sum(l_quantity), avg(l_extendedprice), count(*) ... GROUP BY ALL` over `read_parquet('nN/*.parquet')`; footer sizes come from `parquet_file_metadata`.

- The same 6,001,215 rows grew from 162.3 MB to 322.6 MB, almost double, purely from per-file overhead: footers alone reached 57.8 MB at 16,384 files, and every file restarted its dictionaries and compression.
- `count(*)`, which only reads footers, went from effectively zero to 5.1 s of CPU; the one-column sum went from 0.118 s to 5.871 s, a factor of 50 for identical data.
- At 16 files the overhead is noise; it becomes visible at 256 files of 800 KB and dominates by 4,096 files of 60 KB.
- On S3 add at least one or two requests per file at tens of milliseconds each, which is the latency [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md) estimates.

### Example 2: how many files a streaming job writes

A Spark Structured Streaming job with 64 shuffle partitions writes to a table partitioned by `event_date`, with a 1-minute trigger, and late events touch 3 date partitions per batch on average:

$$64 \times 3 \times 1{,}440 = 276{,}480 \text{ files per day}$$

At 0.5 TB per day that is an average file of $0.5 \times 1024^2 / 276{,}480 \approx 1.9$ MB.
Changing the trigger to 15 minutes and repartitioning by `event_date` before the write (one writer per partition) gives $1 \times 3 \times 96 = 288$ writes per day of about 1.8 GB each, which a 512 MB target size splits into $288 \times \lceil 1{,}820 / 512 \rceil = 1{,}152$ files; compaction then has almost nothing to do.

### Example 3: bin-pack compaction with DuckDB (plain Parquet)

Plain Parquet has no commit protocol, so this only shows what the rewrite does to the files; in a table format the same rewrite is committed atomically by `rewrite_data_files`, `OPTIMIZE` or clustering.
Input: the 4,096-file copy from Example 1; DuckDB v2.0.1.

```sql
-- bin-pack: rewrite the same rows into files of about 64 MB, no sort
COPY (SELECT * FROM read_parquet('n4096/*.parquet'))
  TO 'binpacked' (FORMAT parquet, COMPRESSION zstd, FILE_SIZE_BYTES '64MB');
-- sort compaction: same, ordered by the most common filter column
COPY (SELECT * FROM read_parquet('n4096/*.parquet') ORDER BY l_shipdate, l_orderkey, l_linenumber)
  TO 'sorted' (FORMAT parquet, COMPRESSION zstd, FILE_SIZE_BYTES '64MB');
```

| stage | files | total_mb | avg_file_mb |
| :--- | ---: | ---: | ---: |
| before | 4096 | 247.3 | 0.06 |
| bin-packed | 3 | 149.0 | 49.683 |
| sorted | 3 | 144.1 | 48.041 |

All three versions held 6,001,215 rows.
Counting, with `parquet_metadata`, the row groups whose `l_shipdate` range overlaps June 1995:

| layout | row_groups | rg_overlapping_june_1995 |
| :--- | ---: | ---: |
| binpacked | 49 | 49 |
| sorted | 49 | 1 |

Bin-packing removed 99.9% of the files and 40% of the bytes (all of it per-file overhead) but left the rows in their original order, so a date filter still touches every row group.
Sort compaction cost a full sort and gave the same file count, 3% fewer bytes and 1 row group to read instead of 49 for a one-month filter.
`FILE_SIZE_BYTES` is a threshold checked as data is written, so a file is closed only after it crosses 64 MB: the bin-packed files were 67.2, 67.2 and 14.6 MB and the sorted ones 65.1, 64.8 and 14.2 MB, and the average of about 50 MB in the table hides that remainder file.
Table-format compaction behaves the same way around its target size.

### Example 4: Delta OPTIMIZE

The [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md) ran ten single-row appends and then `optimize.z_order` with deltalake 1.7.0: 13 files became 3 (one per partition) in a single commit, version 13 to 14, and the 13 replaced files stayed on disk until `VACUUM` with the default 7-day retention.

## Pitfalls

- Writing partitioned tables without shuffling by the partition columns, so every task writes a file into every partition.
- Tuning `maxRecordsPerFile` or target sizes and expecting them to merge data that arrives in tiny batches.
- Compacting the partition streaming writers are still appending to, and fighting endless commit conflicts.
- Running compaction but never snapshot expiry or `VACUUM`, so storage doubles.
- Bin-packing a table whose queries depend on clustering; use sort or curve compaction for those.
- Compacting everything on a fixed schedule instead of selecting partitions by measured file counts and sizes.
- Forgetting delete files: a merge-on-read table with large data files and thousands of delete files is just as slow.
- Over-compacting into multi-gigabyte files, which limits parallelism and makes every future rewrite expensive.

## Interview questions

> [!question]- stor-smallfiles-why | Why do small files slow down a data lake even when total data is small?
> Every file costs fixed work: storage requests and listings, a footer read, a metadata entry, a scheduler task and its own compression context.
> With millions of small files that fixed overhead dominates the time spent reading data.

> [!question]- stor-smallfiles-causes | A batch backfill wrote 6,000 files into 30 date partitions. What happened and how do you fix it?
> About 200 tasks each held rows for all 30 partitions and each wrote one file per partition.
> Repartition by the partition column (or use a hash distribution mode) so each partition is written by one or a few tasks.

> [!question]- stor-smallfiles-binpack-vs-sort | When do you choose sort compaction over bin-packing?
> When queries filter on columns that the table should be clustered by, so rewritten files get narrow min and max statistics.
> Bin-packing is cheaper and enough when only the file count is the problem.

> [!question]- stor-smallfiles-streaming | How do you prevent small files in a streaming sink?
> Commit less often (longer triggers or checkpoint intervals), shuffle so each partition has few writers, and use writer-side features such as Delta optimized writes or Hudi small-file handling.
> Then compact closed partitions as a backstop.

> [!question]- stor-smallfiles-after-compaction | Storage went up after a compaction job. Why?
> The replaced small files are still referenced by older snapshots for time travel.
> They are deleted only when snapshot expiry or VACUUM removes those snapshots.

> [!question]- stor-smallfiles-conflicts | How do you keep compaction from conflicting with production writes?
> Compact only closed partitions, use partial progress so groups commit independently, and retry compaction on conflict rather than the business write.
> Schedule it after the partition's writers are done, for example the previous hour.

> [!question]- stor-smallfiles-target | What target file size would you choose for a Parquet table on S3, and why?
> Usually 256 MB to 1 GB, with Iceberg's 512 MB default as a reasonable start.
> Larger files reduce requests and metadata, while smaller ones keep parallelism and rewrite cost manageable.

## Further reading

- Iceberg, [`rewrite_data_files`](https://iceberg.apache.org/docs/latest/spark-procedures/) and [write distribution modes](https://iceberg.apache.org/docs/latest/spark-writes/).
- Delta Lake, [optimized writes and auto compaction](https://docs.delta.io/latest/optimizations-oss.html).
- Hudi, [file sizing and clustering configuration](https://hudi.apache.org/docs/configurations).
- [Spark Memory and Performance Tuning](../08-Batch-Processing/06-Spark-Memory-and-Performance-Tuning.md) for AQE and shuffle sizing.

## Related in the library

- [Hadoop and HDFS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Hadoop-and-HDFS.md) - the small-files catastrophe as a NameNode memory failure mode.
