---
type: concept
track: [pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [open-table-formats]
est_hours: 3
aliases: [Delta, Delta Lake, Delta table]
sources: [Delta Transaction Log Protocol (PROTOCOL.md on master) https://github.com/delta-io/delta/blob/master/PROTOCOL.md, Delta Lake documentation https://docs.delta.io/latest/, Delta Lake liquid clustering docs https://docs.delta.io/latest/delta-clustering.html, Delta Lake deletion vectors docs https://docs.delta.io/latest/delta-deletion-vectors.html, Delta Lake UniForm docs https://docs.delta.io/latest/delta-uniform.html, Delta Lake storage configuration https://docs.delta.io/latest/delta-storage.html, Delta Lake GitHub releases 4.0.0 to 4.4.1 https://github.com/delta-io/delta/releases, Armbrust et al. - Delta Lake - High-Performance ACID Table Storage over Cloud Object Stores - PVLDB 13(12) 2020, Examples executed with deltalake (delta-rs) 1.7.0]
---

# Delta Lake Deep Dive

## TL;DR

- A Delta table is Parquet data files plus a `_delta_log/` directory of numbered JSON commits (`00000000000000000000.json`, ...) whose `add` and `remove` actions define which files are in each version.
- A commit succeeds by creating the next log file atomically (put-if-absent); a writer that loses re-reads the winner's actions and retries if they do not conflict, which is optimistic concurrency with serializable isolation by default.
- Checkpoints (Parquet snapshots of the replayed log, every 10 commits by default in Delta Spark) and `_last_checkpoint` bound how much log a reader replays.
- `MERGE` rewrites touched files by default; deletion vectors mark deleted rows in a side bitmap instead, and `OPTIMIZE` with Z-order or liquid clustering rewrites files for data skipping.
- `VACUUM` physically deletes unreferenced files older than the retention (7 days by default), which also ends time travel to versions that needed them.
- Protocol versions and named table features (`deletionVectors`, `columnMapping`, `clustering`, `variantType`, `catalogManaged`, ...) decide which readers and writers may touch a table; enabling a feature can lock out older clients.

## Learning objectives

- Explain the transaction log, checkpoints and optimistic concurrency.
- Use `MERGE`, `OPTIMIZE`, Z-order, liquid clustering and `VACUUM`, and say what each does to files.
- Explain deletion vectors and the change data feed.
- Explain UniForm interoperability with Iceberg and its limits.

## Core concepts

### Why a log

Databricks created Delta Lake (open-sourced in 2019, now a Linux Foundation project) to give Spark tables on object storage atomic commits without a metastore round-trip per file.
The design choice that distinguishes it from [Apache Iceberg](10-Apache-Iceberg-Deep-Dive.md): table state is an ordered log of actions stored next to the data, so the table is self-describing and the only storage primitive needed is "create this file only if it does not exist".
The cost is that readers must replay the log (from the last checkpoint) to build the file list, and that the put-if-absent requirement is harder on some object stores than a catalog compare-and-swap.

### Anatomy of the log

```mermaid
flowchart LR
    subgraph log[_delta_log]
      C0[000...000.json: protocol, metaData, add x2] --> C1[000...001.json: add]
      C1 --> C2[000...002.json: remove, add, cdc]
      C2 --> CK[000...009.checkpoint.parquet: all live actions as of v9]
      CK --> C10[000...010.json] --> LC[_last_checkpoint: points at v9]
    end
    R[Reader] --> LC
    LC --> CK
    CK --> C10
    R --> S[Snapshot: protocol, metadata, set of live files]
```

Each commit file is newline-delimited JSON, one action per line:

| Action | Meaning |
| :--- | :--- |
| `protocol` | `minReaderVersion`, `minWriterVersion` and, at reader 3 and writer 7, the `readerFeatures` and `writerFeatures` lists |
| `metaData` | schema, partition columns, table id and `configuration` (table properties) |
| `add` | a data file joins the table, with `partitionValues`, size, `dataChange`, JSON `stats` (row count, min, max, null counts) and an optional deletion vector descriptor |
| `remove` | a data file leaves the table; kept as a tombstone until `VACUUM` may delete it |
| `cdc` | a change-data file written for the change data feed |
| `txn` | application id and version, used by streaming writers for idempotent retries |
| `commitInfo` | provenance: operation, parameters, timestamp |
| `domainMetadata` | named metadata blocks, for example the clustering columns |

A reader builds version N by starting from the newest checkpoint at or below N (found via `_delta_log/_last_checkpoint`), then applying commits up to N: a file is live if its latest action is `add`.
Delta Spark writes a checkpoint every `delta.checkpointInterval` commits (default 10 in `DeltaConfig.scala`); the protocol also defines V2 checkpoints with sidecar files for very large tables and log compaction files (`<x>.<y>.compacted.json`) that aggregate a commit range.
Commit files expire after `delta.logRetentionDuration` (default 30 days), which caps how far back time travel can reach even if data files remain.

### Optimistic concurrency

1. Read the latest snapshot, say version 41.
2. Write new data files, which nobody can see yet.
3. Try to create `00000000000000000042.json` with put-if-absent.
4. If version 42 already exists, read the winner's actions and check for conflicts, for example whether it removed a file this transaction read or rewrote, or added files matching this transaction's read predicate; if none, try 43.

Blind appends never conflict; two `MERGE`s that rewrite the same file do, and the second fails with a `ConcurrentModificationException` subtype.
Partitioning or clustering the table so concurrent jobs touch disjoint files, and putting explicit partition predicates in the `MERGE` condition, is the standard fix.
Put-if-absent is a storage requirement: on HDFS, Azure and GCS it is native, while the Delta Spark documentation still says S3 writes must come from a single Spark driver unless you configure the experimental `io.delta.storage.S3DynamoDBLogStore`, which uses DynamoDB for mutual exclusion.
Since Delta 4.0 (preview, renamed `catalogManaged` in 4.0.1 in January 2026), catalog-managed tables move the commit decision to a catalog such as Unity Catalog, which also removes the object-store requirement; filesystem-based writers are blocked from such tables.

### Protocol versions and table features

Before table features, each capability bumped a protocol version: writer 2 enforced append-only and invariants, 3 check constraints, 4 change data feed and generated columns, 5 column mapping, 6 identity columns.
Since writer version 7 and reader version 3, a table lists named features instead, so a client must implement exactly the features the table uses.

| Feature name | Readers or writers | What it enables |
| :--- | :--- | :--- |
| `deletionVectors` | readers and writers | soft deletes in side bitmaps |
| `columnMapping` | readers and writers | rename and drop columns by mapping names to physical ids |
| `timestampNtz` | readers and writers | timestamp without time zone |
| `v2Checkpoint` | readers and writers | checkpoints with sidecar files |
| `typeWidening` | readers and writers | widen types such as `int` to `long` without rewrite |
| `variantType`, `variantShredding` | readers and writers | semi-structured `VARIANT` columns and their shredded storage |
| `catalogManaged` | readers and writers | catalog decides commits |
| `rowTracking` | writers | stable row ids and row commit versions |
| `clustering` | writers | liquid clustering columns stored in domain metadata |
| `icebergCompatV1`, `icebergCompatV2` | writers | constraints that let UniForm emit Iceberg metadata |
| `inCommitTimestamp` | writers | monotonic commit timestamps inside the commit, for reliable timestamp time travel |
| `changeDataFeed`, `generatedColumns`, `identityColumns`, `checkConstraints`, `appendOnly` | writers | the legacy capabilities as features |

A feature can be supported (listed) without being active (its property set), and enabling a reader feature makes the table unreadable to clients without it.
Delta 4.0 can drop a feature without truncating history (`ALTER TABLE ... DROP FEATURE`), which matters when an external reader turns out not to support it.

### MERGE, copy-on-write and deletion vectors

By default `UPDATE`, `DELETE` and `MERGE` rewrite every file containing a matched row: the commit holds `remove` for the old file and `add` for the rewritten one.
Deleting one row from a 1 GB file therefore rewrites 1 GB.
Deletion vectors (DVs) avoid that: the commit re-adds the same data file with a descriptor pointing to a RoaringBitmap of deleted row indexes, stored inline or in a small file, and updated rows are written to a new file.
Readers filter out the marked rows; `OPTIMIZE` or `REORG TABLE t APPLY (PURGE)` later rewrites files to drop them physically.
Support arrived in stages, per the Delta docs: scans in 2.3.0, `DELETE` in 2.4.0, `UPDATE` in 3.0.0 (default on from 3.1.0) and `MERGE` in 3.1.0; enable with `delta.enableDeletionVectors = true`.
The trade is the same as Iceberg merge-on-read: cheap writes, extra read work until compaction.

### Change data feed

With `delta.enableChangeDataFeed = true` (default `false`), commits that update or delete also write `cdc` files under `_change_data/` holding `update_preimage`, `update_postimage` and `delete` rows; inserts and appends are read straight from `add` files.
Consumers read changes between versions with `table_changes('t', 2, 5)` in SQL or `readChangeFeed` in Spark, which feeds incremental [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) pipelines into silver tables without diffing snapshots.

### OPTIMIZE, Z-order and liquid clustering

`OPTIMIZE` bin-packs small files into larger ones (removes many, adds few) in a commit marked `dataChange = false`, so streaming readers do not reprocess it.
`OPTIMIZE ... ZORDER BY (a, b)` also sorts rows along a Z-order curve so per-file min and max on both columns become narrow; it rewrites the whole selected data every run and must be repeated with the same columns.
Liquid clustering (`CLUSTER BY`, available from Delta 3.1 with a preview flag and without it from 3.2, up to 4 columns) replaces both Hive partitioning and Z-order: `OPTIMIZE` clusters incrementally, only rewriting unclustered files, clustering keys can change with `ALTER TABLE ... CLUSTER BY`, and `OPTIMIZE ... FULL` (3.3 and later) reclusters everything.
Liquid clustering is not compatible with partitioning or `ZORDER` on the same table.
[Partitioning Bucketing and Clustering](07-Partitioning-Bucketing-and-Clustering.md) compares the curves and when each layout pays off.

### VACUUM and retention

Removed files stay on storage so older versions remain readable.
`VACUUM` deletes files that are not referenced by any version newer than the retention cut-off, default `delta.deletedFileRetentionDuration = interval 1 week`.
Delta refuses a shorter retention unless you disable the safety check, because a concurrent reader or a long-running writer may still be using an older snapshot.
`VACUUM` never touches the log; log cleanup happens at checkpoint time according to `delta.logRetentionDuration`.

### UniForm

UniForm writes Iceberg (and, in preview, Hudi) metadata for a Delta table after each Delta commit, reusing the same Parquet files, so Iceberg readers can query it.
Enable it with `delta.enableIcebergCompatV2 = true` and `delta.universalFormat.enabledFormats = 'iceberg'`; it needs column mapping, and Delta 3.1 or later to write (3.3 to enable on an existing table).
Limits from the Delta docs: Iceberg and Hudi clients may only read, UniForm does not work with deletion vectors enabled, and the Iceberg side lags because metadata generation runs asynchronously after the commit and may batch several commits.
Delta 4.3.0 (June 2026) moved Iceberg metadata generation to happen atomically with the Delta commit.
UniForm is interoperability for readers, not a second writable table format.

### Release line in 2026

| Release | Date | Notable for this note |
| :--- | :--- | :--- |
| 4.0.0 | June 2025 | Spark 4.0; variant GA, shredded variants and catalog-managed commits in preview; type widening out of preview; `DROP FEATURE` without history truncation |
| 4.0.1 | January 2026 | `catalogOwned-preview` renamed `catalogManaged`; Unity Catalog integration fixes |
| 4.1.0 | February 2026 | Spark 4.1 support; type widening defaults to `always`; DVs and column mapping enabled on existing tables without conflicting with concurrent writers |
| 4.2.0 | April 2026 | catalog-managed tables gain REPLACE TABLE and dynamic partition overwrite |
| 4.3.0 | June 2026 | Unity Catalog Delta REST API integration; UniForm writes Iceberg metadata atomically with the commit |
| 4.4.0 and 4.4.1 | August and October 2026 | Spark 4.2 support; identity column syntax; maintenance blocked on catalog-managed tables where unsafe |

## Worked examples

All examples ran with the `deltalake` Python package 1.7.0 (delta-rs) and pyarrow 26.0.1 on the Apple M3 Pro machine used throughout this section; file names contain random UUIDs and differ on every run.

### Example 1: what the first commit contains

```python
write_deltalake(P, orders_3_rows, partition_by=["day"],
                configuration={"delta.enableChangeDataFeed": "true", "delta.checkpointInterval": "5"})
write_deltalake(P, orders_1_row, mode="append")
```

Actions in `_delta_log/00000000000000000000.json`, one JSON object per line (abridged):

```text
commitInfo {'timestamp': 1796545883495, 'operation': 'WRITE', 'operationParameters': {'mode': 'ErrorIfExists', 'partitionBy': '["day"]'}}
protocol {'minReaderVersion': 1, 'minWriterVersion': 4}
metaData partitionColumns= ['day'] configuration= {'delta.enableChangeDataFeed': 'true', 'delta.checkpointInterval': '5'}
add day=2026-01-01/part-00000-cb3e529a-...-c000.snappy.parquet partitionValues= {'day': '2026-01-01'} stats= {"numRecords":2,"minValues":{"amount":12.5,"order_id":1,"customer":"ana"},"maxValues":{"customer":"bo","amount":30.0,"order_id":2},"nullCount":{"customer":0,"order_id":0,"amount":0}}
add day=2026-01-02/part-00000-db8db162-...-c000.snappy.parquet partitionValues= {'day': '2026-01-02'} stats= {"numRecords":1,...}
```

Enabling the change data feed raised the writer version to 4, the legacy version that covers CDF, while readers stay at 1.
The per-file `stats` are what data skipping uses; by default Delta collects them for the first 32 columns (`delta.dataSkippingNumIndexedCols`).

### Example 2: MERGE and DELETE are file rewrites

```python
dt.merge(src, predicate="t.order_id = s.order_id", source_alias="s", target_alias="t") \
  .when_matched_update_all().when_not_matched_insert_all().execute()
DeltaTable(P).delete("order_id = 3")
```

```text
MERGE  {'num_target_rows_updated': 1, 'num_target_rows_inserted': 1, 'num_target_files_added': 4, 'num_target_files_removed': 1}
DELETE {'num_deleted_rows': 1, 'num_added_files': 1, 'num_removed_files': 1}
```

The update of order 2 removed the `2026-01-01` file and added a rewritten copy; the insert of order 5 added a file in `2026-01-03`; the other two added files are the change-data files under `_change_data/`.
`history()` then showed:

```text
3 DELETE {'predicate': 'order_id = 3'}
2 MERGE  {'mergePredicate': 't.order_id = s.order_id', 'predicate': 'order_id >= 2 AND order_id <= 5', ...}
1 WRITE  {'mode': 'Append', ...}
0 WRITE  {'mode': 'ErrorIfExists', ...}
```

delta-rs also recorded a target predicate, `order_id >= 2 AND order_id <= 5`, derived from the source's key range; narrowing the target side like this is what keeps a MERGE from scanning, and conflicting on, the whole table.

### Example 3: the change data feed

```python
pa.table(dt.load_cdf(starting_version=2).read_all())
```

| order_id | amount | _change_type | _commit_version |
| ---: | ---: | :--- | ---: |
| 2 | 15.0 | update_postimage | 2 |
| 2 | 12.5 | update_preimage | 2 |
| 5 | 45.0 | insert | 2 |
| 3 | 99.0 | delete | 3 |

A downstream job applies exactly these four changes instead of re-reading the table.

### Example 4: small files, OPTIMIZE and checkpoints

Ten single-row appends followed by `dt.optimize.z_order(["order_id", "customer"])`:

```text
files before: 13 version 13
{'numFilesAdded': 3, 'numFilesRemoved': 13, 'totalConsideredFiles': 13}
files after: 3 version 14
```

```text
00000000000000000004.checkpoint.parquet
00000000000000000009.checkpoint.parquet
00000000000000000014.checkpoint.parquet
_last_checkpoint: {"version":14,"size":20,"sizeInBytes":16791,"numOfAddFiles":3}
```

Thirteen files became three, one per partition, in a single commit.
With `delta.checkpointInterval = 5`, delta-rs wrote checkpoints at versions 4, 9 and 14, so a reader of version 14 reads one Parquet checkpoint and zero JSON commits.

### Example 5: VACUUM refuses to break time travel

```text
default retention would delete: 0
ERR DeltaError Generic error: Invalid retention period, minimum retention for vacuum is configured to be greater than 168 hours, got 0 hours
retention 0 with enforce off: 15
parquet files on disk: 24
```

All 15 superseded files are younger than 7 days, so the default `VACUUM` deletes nothing.
Forcing zero retention would delete them and make versions 0 to 13 unreadable.

### Example 6: liquid clustering and deletion vectors in Spark SQL (illustrative, not run)

Delta Lake 4.x on Spark 4.x; shown without output because it needs a Spark session.

```sql
CREATE TABLE sales.orders (order_id BIGINT, customer_id BIGINT, ts TIMESTAMP, amount DECIMAL(12,2))
USING DELTA
CLUSTER BY (customer_id, ts)
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true');

MERGE INTO sales.orders t
USING staged_orders s
ON t.order_id = s.order_id AND t.ts >= current_date() - INTERVAL 3 DAYS
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

OPTIMIZE sales.orders;                                -- incremental clustering
REORG TABLE sales.orders APPLY (PURGE);               -- rewrite files carrying deletion vectors
VACUUM sales.orders RETAIN 168 HOURS;
SELECT * FROM table_changes('sales.orders', 120, 125);
```

## Pitfalls

- Running concurrent writers on S3 from several clusters with the default LogStore, which the Delta docs warn can lose data.
- `MERGE` without a partition or clustering predicate, so every concurrent `MERGE` conflicts with every other and each one scans the whole table.
- A `MERGE` source with duplicate keys, which fails because several source rows match one target row; deduplicate the source first.
- Setting `VACUUM ... RETAIN 0 HOURS` to save storage and breaking running readers, streaming checkpoints and time travel.
- Enabling deletion vectors, column mapping or another reader feature when an external engine or an older Delta client reads the table.
- Expecting time travel beyond `delta.logRetentionDuration` (30 days) or beyond the last `VACUUM`.
- Z-ordering by more than two or three columns, which dilutes clustering on each, or by a high-cardinality key nobody filters on.
- Using UniForm and assuming Iceberg engines can write the table.
- Hand-editing or deleting files under `_delta_log/`, which corrupts the table.

## Interview questions

> [!question]- stor-delta-log-replay | How does a Delta reader find the files of the current version?
> Read `_delta_log/_last_checkpoint` to find the latest checkpoint, load that Parquet snapshot of live actions, then apply the later JSON commits in order.
> A file is in the table if its latest action is `add` rather than `remove`.

> [!question]- stor-delta-commit-atomicity | What storage primitive does a Delta commit need, and why was S3 a problem?
> Atomic put-if-absent of the next numbered log file, so only one writer creates version N.
> S3 historically lacked it, so multi-cluster writers needed the DynamoDB-backed LogStore or a single driver; catalog-managed commits move the decision to a catalog.

> [!question]- stor-delta-conflict | Two jobs run MERGE on the same Delta table at once and one fails. Why, and how do you fix it?
> Both read and rewrote overlapping files, so the second commit's validation found a conflict with the first.
> Partition or cluster the table and add explicit partition predicates to each MERGE condition so concurrent jobs touch disjoint files, or serialize them.

> [!question]- stor-delta-deletion-vectors | What do deletion vectors change about a Delta DELETE?
> Instead of rewriting each file containing a deleted row, the commit attaches a bitmap of deleted row positions to the existing file.
> Writes become cheap, readers filter the marked rows, and `OPTIMIZE` or `REORG ... APPLY (PURGE)` rewrites files later.

> [!question]- stor-delta-vacuum | Why does VACUUM have a 7-day default retention, and what does running it change?
> Readers and writers may still use older snapshots, and time travel needs the files they reference.
> After VACUUM, files removed before the cut-off are gone, so versions that need them can no longer be read.

> [!question]- stor-delta-zorder-vs-liquid | How does liquid clustering differ from OPTIMIZE ZORDER BY?
> Z-order rewrites all selected data on every run and its columns are not table metadata.
> Liquid clustering stores clustering keys in the table, clusters incrementally, lets you change keys without rewriting, and replaces partitioning; it cannot be combined with partitioning or ZORDER.

> [!question]- stor-delta-table-features | A Spark job on an old Delta version suddenly cannot read a table. What likely happened?
> Someone enabled a reader table feature, such as deletion vectors, column mapping or variant, which raised the protocol to reader version 3 with that feature listed.
> Upgrade the client, or drop the feature with `ALTER TABLE ... DROP FEATURE` if the external reader matters more.

> [!question]- stor-delta-cdf | When would you enable the change data feed, and what does it cost?
> When downstream jobs need row-level inserts, updates and deletes between versions, for example to maintain silver tables incrementally.
> It writes extra change files on every update or delete and keeps them until VACUUM.

> [!question]- stor-delta-uniform | What does UniForm give you, and what does it not?
> It writes Iceberg metadata for the same Parquet files so Iceberg readers can query a Delta table.
> It does not let Iceberg engines write the table, and it does not work with deletion vectors enabled.

> [!question]- stor-delta-checkpoint | Why does a Delta table need checkpoints?
> Without them every reader would replay every JSON commit since version 0.
> A checkpoint stores all live actions as Parquet, so a reader replays at most the commits since the last one (10 by default in Delta Spark).

## Further reading

- [Delta Transaction Log Protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md) - the authoritative description of actions, checkpoints and table features.
- Michael Armbrust et al., "Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores", PVLDB 13(12), 2020.
- Delta docs: [liquid clustering](https://docs.delta.io/latest/delta-clustering.html), [deletion vectors](https://docs.delta.io/latest/delta-deletion-vectors.html), [UniForm](https://docs.delta.io/latest/delta-uniform.html), [storage configuration](https://docs.delta.io/latest/delta-storage.html).
- [delta-rs documentation](https://delta-io.github.io/delta-rs/) - the Rust and Python implementation used in the examples.
- [Open Table Formats](09-Open-Table-Formats.md) for the comparison with Iceberg and Hudi, and [Databricks Deep Dive](../12-Cloud-Data-Platforms/05-Databricks-Deep-Dive.md) for the managed platform features layered on Delta.
