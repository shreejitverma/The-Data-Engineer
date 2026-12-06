---
type: concept
track: [pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [open-table-formats]
est_hours: 2
aliases: [Hudi, Apache Hudi, Hadoop Upserts Deletes and Incrementals]
sources: [Apache Hudi docs - Timeline https://hudi.apache.org/docs/timeline, Apache Hudi docs - Indexes https://hudi.apache.org/docs/indexes, Apache Hudi docs - Concurrency Control https://hudi.apache.org/docs/concurrency_control, Apache Hudi docs - SQL Queries https://hudi.apache.org/docs/sql_queries, Apache Hudi docs - All Configurations https://hudi.apache.org/docs/configurations, Apache Hudi 1.0 announcement 2024-12-16 https://hudi.apache.org/blog/2024/12/16/announcing-hudi-1-0-0, Apache Hudi 1.1 release notes https://hudi.apache.org/releases/release-1.1, Apache Hudi 1.2 release notes https://hudi.apache.org/releases/release-1.2, Apache Hudi blog - Virtual keys 2021-08-18 https://hudi.apache.org/blog/2021/08/18/virtual-keys, Examples executed with Hudi 1.2.1 (hudi-spark4.0-bundle_2.13) on PySpark 4.0.1 and Temurin JDK 21]
---

# Apache Hudi Deep Dive

## TL;DR

- Hudi (Hadoop Upserts Deletes and Incrementals) was built at Uber in 2016 for one job: apply a high-volume stream of upserts and deletes to a lake table keyed by a record key, and let downstream jobs read only what changed.
- Records are grouped into file groups; an index maps each record key to its file group, so an upsert touches only the file groups that hold those keys.
- Copy-on-write tables rewrite the base Parquet file on update; merge-on-read tables append changes to row-based log files and merge them at read time or during compaction.
- The timeline under `.hoodie/timeline/` records every action as requested, inflight and completed instants; since 1.0, completed instants carry both a requested and a completion time, old instants move into an LSM-tree history, and incremental queries use completion time.
- Table services (compaction, clustering, cleaning, indexing) are part of the format, and non-blocking concurrency control (1.0) lets several writers update the same MOR file groups without conflicting.
- Pick Hudi when record-keyed, update-heavy ingestion with incremental consumption is the core workload; pick Iceberg or Delta when engine breadth or catalog ecosystem matters more.

## Learning objectives

- Explain the Hudi timeline and copy-on-write versus merge-on-read tables.
- Explain Hudi record-level indexing and the other index types used for upserts.
- Use incremental and change-data queries for downstream pipelines.
- Decide when Hudi fits better than Iceberg or Delta.

## Core concepts

### The problem Hudi solves

A CDC feed from an OLTP database delivers updates scattered across months of history.
On a plain Parquet lake, applying them means rewriting whole partitions; with an append-only table format it means a `MERGE` that must first find which files hold each key.
Hudi makes the record key a first-class table property and maintains an index from key to file group, so finding the target of an upsert is a lookup rather than a join against the whole table, and it records every change on a timeline that downstream jobs can consume incrementally.
[Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) and [Case Study: CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md) show where this fits in a pipeline.

### Storage layout: file groups and file slices

```mermaid
flowchart TD
    T[Table base path] --> H[.hoodie: hoodie.properties, timeline, metadata table]
    T --> P1[Partition 2026-01-01]
    P1 --> FG[File group 07e22c81-...: all versions of a fixed set of record keys]
    FG --> FS1[File slice at instant t1: base file ...-0_1-88-138_t1.parquet]
    FG --> FS2[File slice at instant t2: same base file plus log file .07e22c81-..._t2.log.1]
    FS2 --> C[Compaction at t3 writes new base file, starting slice t3]
```

- **Record key and partition path** identify a record (`hoodie.datasource.write.recordkey.field`, `hoodie.datasource.write.partitionpath.field`).
- **Ordering field** (formerly called the precombine field) decides which version wins when two records share a key; the default merge mode in 1.x is `EVENT_TIME_ORDERING`, so the larger ordering value wins even if it arrives later.
- **File group**: a file id that owns a set of keys within a partition for its whole life.
- **File slice**: one version of a file group, a base file plus zero or more log files written after it.
- Every row carries meta columns `_hoodie_commit_time`, `_hoodie_commit_seqno`, `_hoodie_record_key`, `_hoodie_partition_path` and `_hoodie_file_name`, which power incremental reads and debugging at the cost of extra storage.

### Copy-on-write versus merge-on-read

| | Copy-on-write (COW) | Merge-on-read (MOR) |
| :--- | :--- | :--- |
| An update writes | a new version of the whole base Parquet file | a row-based log block appended to the file slice |
| Timeline action | `commit` | `deltacommit` |
| Write amplification | high (rewrite file per update batch) | low |
| Query types | snapshot, incremental, time travel | snapshot (base merged with logs), read-optimized (base only), incremental, time travel |
| Needs compaction | no | yes, to fold logs into new base files |
| Fits | read-heavy tables with batch updates | streaming upserts and CDC with freshness targets |

`hoodie.datasource.write.table.type` defaults to `COPY_ON_WRITE`, and `hoodie.datasource.write.operation` defaults to `upsert`, which is why a naive append job pays for an index lookup it does not need; use `insert` or `bulk_insert` for pure appends.
MOR's read-optimized query returns only base files, which is fast but stale until compaction runs (Example 2 shows the stale value).

### The timeline

The timeline is Hudi's source of truth for table state.
Each action (`commit`, `deltacommit`, `replacecommit` for clustering and overwrites, `compaction`, `logcompaction`, `clean`, `rollback`, `savepoint`, `restore`, `indexing`) moves through `REQUESTED`, `INFLIGHT` and `COMPLETED`, each state a file under `.hoodie/timeline/`.
In 1.x a pending instant is `<requested time>.<action>.<state>` and a completed one is `<requested time>_<completion time>.<action>`, as Example 1 shows.
Readers ignore anything not completed, so a crashed writer's files are invisible and later rolled back.

Hudi 1.0 (December 2024) made two structural changes:

- **Completion time.**
  Every action records when it finished, not only when it started, and file slicing and incremental queries use completion time, which gives a correct serialization order when long-running and short-running writers overlap.
- **LSM timeline.**
  Archived instants move to `.hoodie/timeline/history/` as Parquet files organized like a log-structured merge tree, so a table can keep years of action history without slowing down reads of the active timeline.
  Archival is driven by `hoodie.keep.min.commits` and `hoodie.keep.max.commits` (defaults 20 and 30 on Spark).

### Indexes

The writer-side index answers "which file group holds this key?" so an upsert only touches those groups.

| Index (`hoodie.index.type`) | Scope | How it finds the file group | Fits |
| :--- | :--- | :--- | :--- |
| `SIMPLE` (Spark default) | partition | joins incoming keys with keys read from existing files | partition-scoped keys, moderate size |
| `BLOOM` | partition | Bloom filter and key ranges stored in each base file's footer, then verifies candidates | time-ordered keys where ranges prune well |
| `GLOBAL_SIMPLE`, `GLOBAL_BLOOM` | table | as above across all partitions | keys unique across partitions |
| `BUCKET` (`SIMPLE` or `CONSISTENT_HASHING` engine) | partition | hash of the key picks the bucket, no lookup | very high write rates; required by non-blocking concurrency control |
| `RECORD_LEVEL_INDEX`, `GLOBAL_RECORD_LEVEL_INDEX` (1.1 and later) | partition or table | exact key-to-location map in the metadata table's record index | huge tables with random updates |
| `HBASE` | table | external HBase table | legacy deployments |
| `FLINK_STATE` (Flink default) | table | Flink keyed state | Flink streaming writers |

The metadata table (`.hoodie/metadata/`, a MOR Hudi table itself, enabled by default with `hoodie.metadata.enable = true`) stores the file listing and, when enabled, column statistics, partition statistics, Bloom filters, record index, secondary indexes and expression indexes (the last two added in 1.0).
The file listing partition removes the need to list storage prefixes, the same benefit Iceberg gets from manifests.

### Concurrency control

| Mode | Setting | Behavior |
| :--- | :--- | :--- |
| Single writer (default) | `hoodie.write.concurrency.mode = SINGLE_WRITER` | one writer; table services run inline or asynchronously in the same process without locks |
| Optimistic concurrency | `optimistic_concurrency_control` plus a lock provider | writers lock only to commit; overlapping file groups make the later commit fail |
| Non-blocking concurrency control (1.0) | `non_blocking_concurrency_control` | MOR tables with a bucket index; writers append log files to the same file groups without conflicting, and readers and compaction merge by completion time |

Lock providers include the storage-based provider (conditional writes on a lock file under `.hoodie/`, S3 and GCS in 1.1, Azure added in 1.2), ZooKeeper, Hive Metastore and DynamoDB; multi-writer setups also need `hoodie.cleaner.policy.failed.writes = LAZY`.

### Table services

- **Compaction** (MOR): merges log files into new base files; `hoodie.compact.inline` is `false` by default, and inline compaction triggers every `hoodie.compact.inline.max.delta.commits` = 5 delta commits when enabled.
- **Clustering**: rewrites file groups to change sort order or merge small files, committed as `replacecommit`.
- **Cleaning**: deletes old file slices; default policy `KEEP_LATEST_COMMITS` retaining 10 commits (`hoodie.clean.commits.retained`), which bounds how far incremental and time-travel queries can reach back.
- **Small-file handling**: inserts are routed into existing base files below `hoodie.parquet.small.file.limit` (100 MB) until they reach `hoodie.parquet.max.file.size` (120 MB), so Hudi resists small files at write time rather than only compacting later.

### Incremental and change-data queries

An incremental query returns records whose latest change completed after a given instant, with their current values; a CDC query (`hoodie.table.cdc.enabled = true`) returns before and after images and the operation for every change.
Since 1.0 both use completion time, so a commit that started before your checkpoint but finished after it is not lost.
The `hudi_table_changes(table, mode, start[, end])` table-valued function exposes both in Spark SQL.
This is Hudi's distinctive strength: a downstream job keeps the last completion time it processed and asks for everything after it.

### Release line and interoperability

| Release | Date | Notable |
| :--- | :--- | :--- |
| 1.0.0 | December 2024 | LSM timeline, completion time, non-blocking concurrency control, secondary and expression indexes, partial updates, merge modes |
| 1.1.0 | November 2025 | pluggable table formats, partitioned record-level index, partition-level bucket index, native HFile writer, storage-based lock provider, Spark 4.0 |
| 1.2.0 and 1.2.1 | May and September 2026 | table version 9 unchanged from 1.1.1; Spark 4.1 bundle; VECTOR, VARIANT and BLOB types; Lance base files (Spark); Flink record-level index; Azure storage-based locks |

Apache XTable (incubating since February 2024) translates metadata between Hudi, Iceberg and Delta, and Delta's UniForm can emit Hudi metadata in preview; both make Hudi data readable by other engines without making the formats interchangeable for writes.

## Worked examples

Examples 1 to 3 ran on Hudi 1.2.1 (`org.apache.hudi:hudi-spark4.0-bundle_2.13:1.2.1`) with PySpark 4.0.1 in `local[2]` mode on Temurin JDK 21, on the Apple M3 Pro machine used throughout this section.
JDK 25 failed at start-up with `UnsupportedOperationException: getSubject is not supported` from Hadoop's `UserGroupInformation`, so run Spark 4.0 with JDK 17 or 21.
Each table received an `insert` of orders 1 to 3 and then an `upsert` of order 2 (amount 12.5 to 15.0) and new order 4, with `order_id` as record key, `ts` as ordering field and `day` as partition path.

```python
opts = {
    "hoodie.table.name": "orders_merge_on_read",
    "hoodie.datasource.write.table.type": "MERGE_ON_READ",
    "hoodie.datasource.write.recordkey.field": "order_id",
    "hoodie.datasource.write.precombine.field": "ts",
    "hoodie.datasource.write.partitionpath.field": "day",
}
df1.write.format("hudi").options(**opts).option("hoodie.datasource.write.operation", "insert").mode("overwrite").save(path)
df2.write.format("hudi").options(**opts).option("hoodie.datasource.write.operation", "upsert").mode("append").save(path)
```

### Example 1: the timeline on disk

Copy-on-write table:

```text
.hoodie/timeline/20261206034421632.commit.requested                    0
.hoodie/timeline/20261206034421632.inflight                         3496
.hoodie/timeline/20261206034421632_20261206034540800.commit         4220
.hoodie/timeline/20261206034543212.commit.requested                    0
.hoodie/timeline/20261206034543212.inflight                         3600
.hoodie/timeline/20261206034543212_20261206034558378.commit         4392
2026-01-01/ddeaf417-...-0_1-21-23_20261206034421632.parquet       435741
2026-01-01/ddeaf417-...-0_0-45-72_20261206034543212.parquet       435621
2026-01-02/c9deb222-...-0_0-21-22_20261206034421632.parquet       435519
2026-01-02/c9deb222-...-0_1-45-73_20261206034543212.parquet       435626
```

Each write left three instant files, requested, inflight and completed, and the completed file name carries both times (`20261206034421632_20261206034540800`).
The upsert produced a new version of each touched file group (same file id `ddeaf417-...`, new instant suffix): copy-on-write rewrote the base file to change one row, and also absorbed the new order 4 into the existing `2026-01-02` file group, the small-file handling described above.
The merge-on-read table's timeline used `deltacommit` instead of `commit`, and its `2026-01-01` partition held:

```text
07e22c81-...-0_1-88-138_20261206034625358.parquet           435747
.07e22c81-..._20261206034637961.log.1_0-112-187               1081
```

The update of order 2 became a 1,081-byte log file in the same file group, not a rewritten base file.

### Example 2: snapshot versus read-optimized on MOR

| query | order 1 | order 2 | order 3 | order 4 |
| :--- | ---: | ---: | ---: | ---: |
| snapshot | 30.0 | 15.0 | 99.0 | 45.0 |
| read_optimized | 30.0 | 12.5 | 99.0 | 45.0 |

The snapshot query merged the log file and shows the updated amount; the read-optimized query read base files only and returned the pre-update 12.5.
Order 4 appears in both because Hudi routed the insert into a new base file version of the existing `2026-01-02` file group (small-file handling), not into a log file.
Until compaction runs, read-optimized readers see stale updates, which is acceptable only for consumers that explicitly trade freshness for speed.

### Example 3: why tiny Hudi files are 435 KB

`parquet_kv_metadata` in DuckDB v2.0.1 on one two-row COW base file:

| key | value_bytes |
| :--- | ---: |
| hoodie_bloom_filter_type_code | 10 |
| hoodie_max_record_key | 1 |
| hoodie_min_record_key | 1 |
| org.apache.hudi.bloomfilter | 431380 |
| parquet.avro.schema | 791 |
| writer.model.name | 4 |

Nearly all of the file is a 431 KB Bloom filter of record keys in the footer, plus min and max record keys used by the `BLOOM` index to prune candidate files; the data pages themselves are tens of bytes, compressed with `GZIP`, the default `hoodie.parquet.compression.codec`.
At realistic file sizes (100 MB and up) that overhead is under half a percent, but it is another reason Hudi fights small files.
`hoodie.properties` for the same table records `hoodie.table.version=9`, `hoodie.timeline.layout.version=2`, `hoodie.record.merge.mode=EVENT_TIME_ORDERING` and metadata-table partitions `column_stats,files,partition_stats` enabled by default.

### Example 4: incremental reads use completion time

The copy-on-write table's first commit was requested at `20261206034421632` and completed at `20261206034540800`; the second was requested at `20261206034543212`.

```python
spark.read.format("hudi") \
    .option("hoodie.datasource.query.type", "incremental") \
    .option("hoodie.datasource.read.begin.instanttime", begin) \
    .load(path)
```

| begin value | rows returned (`_hoodie_commit_time`, order_id, amount) |
| :--- | :--- |
| `20261206034421632` (first commit's requested time) | 4 rows: orders 1 and 3 from the first commit, orders 2 and 4 from the second |
| `20261206034540800` (first commit's completion time) | 2 rows: (`20261206034543212`, 2, 15.0) and (`20261206034543212`, 4, 45.0) |
| `20261206034540801` | the same 2 rows |

Starting from the first commit's requested time still returned that commit, because it completed after that point; starting from its completion time returned only the second commit.
`SELECT ... FROM hudi_table_changes('<path>', 'latest_state', '20261206034540801')` returned the same two rows.
A consumer that checkpoints requested times, as was common before 1.0, reprocesses (or, with the opposite mistake, skips) commits that overlap the checkpoint; checkpoint the completion time.

## Pitfalls

- Using the default `upsert` operation for append-only data, which pays for an index lookup on every batch; use `insert` or `bulk_insert`.
- Choosing a non-global index when keys can move between partitions, which leaves the old copy behind as a duplicate.
- Running MOR without scheduled compaction, so snapshot queries merge ever-growing log files and read-optimized queries go stale.
- Setting cleaner retention shorter than the slowest incremental consumer's lag, so the commits it needs are cleaned and it must re-bootstrap.
- Using requested instant times as incremental checkpoints on 1.x; checkpoint the completion time.
- Enabling multiple writers without a lock provider (or with the file-system lock provider on object storage).
- Treating the `_hoodie_*` meta columns as free; with `hoodie.populate.meta.fields=true` they add storage for every row, and disabling them disables incremental queries.
- Running Spark 4.0 with an unsupported JDK and blaming Hudi for the start-up failure.

## Interview questions

> [!question]- stor-hudi-why | What workload was Hudi designed for, and what design choice follows from it?
> High-volume upserts and deletes keyed by a record key, with downstream jobs reading only changes.
> So the record key, an index from key to file group, and a timeline of changes are part of the table format.

> [!question]- stor-hudi-cow-mor | Compare Hudi copy-on-write and merge-on-read tables.
> COW rewrites the base Parquet file on update, so writes are expensive and reads are plain.
> MOR appends updates to log files and merges at read time or in compaction, so writes are cheap and reads pay until compaction.

> [!question]- stor-hudi-read-optimized | A MOR table's read-optimized query returns an old value. Is that a bug?
> No.
> Read-optimized queries read only base files and skip log files, so updates are invisible until compaction folds them into a new base file.

> [!question]- stor-hudi-index | Why does Hudi need an index, and when do you choose the record-level index over BLOOM?
> An upsert must find the file group holding each key without scanning the table.
> Choose the record-level index for large tables with random keys, where Bloom filters and key ranges cannot prune well; BLOOM works when keys are time-ordered.

> [!question]- stor-hudi-timeline | What is an instant on the Hudi timeline, and why did 1.0 add completion time?
> An instant is an action (commit, deltacommit, clean, compaction and others) moving through requested, inflight and completed states.
> Completion time gives the true order in which overlapping actions finished, which incremental queries and file slicing need.

> [!question]- stor-hudi-incremental | How does a downstream job consume a Hudi table incrementally?
> It stores the last completion time it processed and runs an incremental or CDC query from there.
> Hudi returns only records whose changes completed after that point, so the job never rescans the table.

> [!question]- stor-hudi-nbcc | What does non-blocking concurrency control allow, and what does it require?
> Several writers can update the same file groups of a MOR table without failing on conflicts.
> It requires a bucket index, and readers and compaction resolve the interleaved changes by completion time and the merge mode.

> [!question]- stor-hudi-vs-iceberg | When would you choose Hudi over Iceberg for a new lakehouse table?
> When the table is a record-keyed mirror of a mutating source with heavy upserts and incremental consumers, and the main engines are Spark or Flink.
> Choose Iceberg when broad engine and catalog support matter more than built-in indexing and incremental reads.

## Further reading

- Hudi docs: [timeline](https://hudi.apache.org/docs/timeline), [indexes](https://hudi.apache.org/docs/indexes), [concurrency control](https://hudi.apache.org/docs/concurrency_control), [SQL queries](https://hudi.apache.org/docs/sql_queries).
- [Announcing Apache Hudi 1.0](https://hudi.apache.org/blog/2024/12/16/announcing-hudi-1-0-0) and the [1.1](https://hudi.apache.org/releases/release-1.1) and [1.2](https://hudi.apache.org/releases/release-1.2) release notes.
- [Open Table Formats](09-Open-Table-Formats.md) for the three-way comparison, and [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md) and [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md) for the alternatives.
