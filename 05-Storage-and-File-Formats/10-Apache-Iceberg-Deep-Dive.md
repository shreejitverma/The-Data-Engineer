---
type: concept
track: [pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [open-table-formats]
est_hours: 3
aliases: [Iceberg, Apache Iceberg, Iceberg v3]
sources: [Apache Iceberg Table Spec https://iceberg.apache.org/spec/, Apache Iceberg configuration docs https://iceberg.apache.org/docs/latest/configuration/, Apache Iceberg Spark procedures https://iceberg.apache.org/docs/latest/spark-procedures/, Apache Iceberg maintenance docs https://iceberg.apache.org/docs/latest/maintenance/, Apache Iceberg releases page (1.10.0 to 1.12.0) https://iceberg.apache.org/releases/, Examples executed with pyiceberg 0.12.0 and DuckDB v2.0.1 iceberg extension]
---

# Apache Iceberg Deep Dive

## TL;DR

- An Iceberg table is a tree of immutable files: a table metadata JSON file points at snapshots, each snapshot points at a manifest list, each manifest list points at manifests, and each manifest lists data and delete files with partition values and column statistics.
- A commit writes new files and then atomically swaps the catalog's pointer from the old metadata file to the new one; losers of the race re-validate and retry, which is optimistic concurrency with serializable or snapshot isolation.
- Hidden partitioning stores transforms such as `day(ts)` or `bucket(16, id)` in the table, so queries filter on the source column and the planner derives partition predicates; partition specs evolve without rewriting data.
- Columns are tracked by field id, not name or position, so add, drop, rename and reorder are metadata-only and never resurrect old data.
- Row-level changes are copy-on-write (rewrite files) or merge-on-read (write delete files); format v3 replaces v2 position delete files with one deletion vector per data file and deprecates new equality deletes from v4.
- Operating Iceberg means scheduling snapshot expiry, data-file and manifest rewrites, and orphan-file removal; skipping them grows storage and planning time without bound.

## Learning objectives

- Explain the metadata file, manifest list and manifest hierarchy, and trace how a reader plans a scan through it.
- Use hidden partitioning and partition evolution, and explain why old files keep their old spec.
- Compare copy-on-write and merge-on-read, and position deletes, equality deletes and deletion vectors.
- Maintain tables with snapshot expiry, compaction, manifest rewrites and orphan-file cleanup.

## Core concepts

### The problem Iceberg was built for

Netflix built Iceberg (donated to Apache in 2018) because Hive tables defined "the table" as "every file under these directories".
That definition forces a directory listing on every query plan, makes multi-partition writes non-atomic, and couples the physical layout to every query that filters on a partition column.
[Open Table Formats](09-Open-Table-Formats.md) covers why that breaks on object storage; this note covers how Iceberg's design answers it.
The spec's stated goals are serializable isolation without reader locks, O(1) remote calls to plan a scan rather than O(partitions), client-side planning that does not bottleneck on a metastore, and full schema and partition evolution.

### The metadata tree

```mermaid
flowchart TD
    C[Catalog: table name to current metadata location] --> M[v3.metadata.json: schemas, partition specs, sort orders, snapshots, refs, properties]
    M --> S1[Snapshot 1]
    M --> S2[Snapshot 2, current]
    S2 --> ML[Manifest list snap-....avro: one row per manifest with partition bounds and file counts]
    ML --> MA[Manifest A .avro: data files of an older commit]
    ML --> MB[Manifest B .avro: data files of this commit]
    ML --> MD[Delete manifest: delete files or deletion vectors]
    MA --> F1[data/....parquet with per-column min, max, null counts]
    MB --> F2[data/....parquet]
    MD --> D1[Puffin deletion vector or delete file]
```

- **Table metadata file** (`NNNNN-<uuid>.metadata.json`).
  Holds `format-version`, the list of `schemas` and `current-schema-id`, `partition-specs` and `default-spec-id`, `sort-orders`, `properties`, the list of `snapshots`, `current-snapshot-id`, `refs` (branches and tags), `last-sequence-number`, and logs of previous snapshots and metadata files.
  Every commit writes a new one; nothing is updated in place.
- **Snapshot.**
  The table state at one commit: a snapshot id, a parent id, a sequence number, an operation summary (`append`, `overwrite`, `delete`, `replace`) and the location of its manifest list.
- **Manifest list.**
  One Avro file per snapshot that lists the snapshot's manifests, with each manifest's partition spec id, added and existing file counts, and per-partition-field lower and upper bounds.
  A planner prunes whole manifests from these bounds without opening them.
- **Manifest.**
  An Avro file listing data files or delete files, each with its status (`ADDED`, `EXISTING`, `DELETED`), partition tuple, record count, file size, and per-column value counts, null counts and lower and upper bounds keyed by field id.
  Manifests are reused across snapshots, so an append writes one new manifest and a new manifest list, not a copy of the whole table's file list.
- **Data and delete files.**
  Parquet by default (ORC and Avro are allowed), immutable once written.

The format v4 work in progress (spec on `main`, not adopted as of December 2026) replaces the manifest list with a single root manifest per snapshot and colocates each deletion vector with its data file entry, so readers no longer need two-phase planning.

### Scan planning

A query `WHERE ts >= '2026-01-03'` on a table partitioned by `day(ts)` is planned like this:

1. Ask the catalog for the current metadata location and read that JSON file.
2. Read the current snapshot's manifest list and drop manifests whose `ts_day` bounds cannot overlap the predicate.
3. Read surviving manifests and drop data files by partition value, then by column bounds (the filter is projected to an inclusive partition predicate, `ts_day >= 2026-01-03`).
4. Attach applicable delete files or deletion vectors to each surviving data file.
5. Hand the file list to workers, which read only the needed columns and row groups.

The cost is one metadata file, one manifest list and the surviving manifests, regardless of how many partitions or directories exist.
Worked example 3 shows a 4-file table pruned to 1 file this way.

### Commits and optimistic concurrency

Writers never lock.
A writer reads the current metadata, writes its data files, manifests and a new metadata file, then asks the catalog to swap the pointer from the version it started from to the new one.
The catalog does this atomically: a compare-and-swap on a database row (JDBC or SQLite catalog), a conditional update in Hive Metastore or Glue, or a commit endpoint on a REST catalog that validates requirements such as "current snapshot is still X".
If another writer won, the loser reloads the new metadata, checks whether its change still applies (an append always does; a delete must verify none of the files it rewrote were changed), and retries up to `commit.retry.num-retries` times (default 4).
The isolation level is whatever the writer validates: Spark's `serializable` mode also checks that no concurrently added files match the operation's filter, while `snapshot` mode does not.
This is why [Catalogs and Metastores](13-Catalogs-and-Metastores.md) matter: the catalog is the only component that must provide an atomic operation.

### Sequence numbers

Every commit gets the next data sequence number, inherited by every file it adds.
Delete files apply only to data files with a lower sequence number (equality deletes) or a lower-or-equal number in the same partition (position deletes and deletion vectors), so a delete committed at sequence 7 never removes a row re-inserted at sequence 8.
Inheritance at read time means a retried commit only rewrites its manifest list, not its manifests.

### Hidden partitioning and partition evolution

Hive asks the writer to add a `dt` column and the reader to filter on it; forget the `dt` filter and the query scans everything.
Iceberg stores a partition spec of transforms over source columns: `identity`, `bucket[N]` (32-bit Murmur3 of the value, mod N), `truncate[W]`, `year`, `month`, `day`, `hour` and `void`.
Readers filter on `ts`; the planner applies the transform to derive the partition predicate, so a query cannot silently miss the partition filter and writers cannot put a row in the wrong partition.
Format v3 adds multi-argument transforms for partitioning and sorting.

A partition spec is versioned, not fixed.
Adding `bucket(4, customer)` creates spec 1; existing files keep spec 0 and their manifests say so, new writes use spec 1, and the planner evaluates the filter against each file with that file's spec.
No data is rewritten, which is the big difference from Hive, where changing partitioning means rewriting the table.
Worked example 4 shows a table holding files of both specs.
Rules for v1 tables are stricter (do not drop or reorder partition fields; use `void`), which is one reason to create tables at v2 or later.

### Schema evolution by field id

Every column, including nested struct fields, list elements and map keys and values, has a unique integer field id, and data files store those ids.
Renaming a column changes only metadata; dropping a column and adding a new one with the same name gives it a new id, so old files never surface the dropped column's values under the new name.
Type promotion is limited to safe widenings (`int` to `long`, `float` to `double`, decimal precision increase; v3 adds `date` to `timestamp` or `timestamp_ns`, but not to the zoned types, and `unknown` to any type).
[Schema Evolution and Compatibility](14-Schema-Evolution-and-Compatibility.md) compares these rules with Avro, Protobuf and Delta.

### Row-level changes: copy-on-write versus merge-on-read

| | Copy-on-write | Merge-on-read |
| :--- | :--- | :--- |
| A `DELETE`, `UPDATE` or `MERGE` writes | new copies of every data file that contains a changed row | small delete files (or deletion vectors) plus new rows |
| Write cost | high: rewrites whole files for a few rows | low |
| Read cost | none extra | readers merge deletes into each scan until compaction |
| Best for | batch updates touching many rows per file, read-heavy tables | frequent small updates, CDC upserts, streaming |
| Table property | `write.delete.mode`, `write.update.mode`, `write.merge.mode` = `copy-on-write` (the default) | the same properties = `merge-on-read` (v2 and above) |

Merge-on-read has three delete representations:

- **Position delete files (v2).**
  Rows of `(file_path, pos)`; may be created only in v2 tables per the current spec.
- **Equality delete files (v2 and v3).**
  Rows of column values, for example `id = 5`, which delete every older row with that value; cheap for a streaming writer that does not know where the old row lives (Flink upserts), expensive for readers, which must join every scan against them.
  The v4 draft forbids writing new equality deletes.
- **Deletion vectors (v3).**
  A Roaring bitmap of deleted row positions for exactly one data file, stored as a blob in a Puffin file and referenced from the manifest by offset and length.
  At most one vector per data file means readers load one bitmap instead of merging many position delete files, and the layout matches Delta Lake's deletion vectors, which helps engines that read both formats.

### Format versions

| Version | Adds | Status (December 2026) |
| :--- | :--- | :--- |
| v1 | Analytic tables of immutable Parquet, ORC or Avro files, snapshots, hidden partitioning | complete |
| v2 | Row-level deletes (position and equality delete files), sequence numbers, stricter writer rules | complete; the default `format-version` since Iceberg 1.4.0 |
| v3 | Types `timestamp_ns`, `timestamptz_ns`, `unknown`, `variant`, `geometry`, `geography`; column default values (`initial-default`, `write-default`); multi-argument transforms; row lineage (`_row_id`, `_last_updated_sequence_number`); binary deletion vectors; table encryption keys | complete and adopted; engine support still uneven |
| v4 | Adaptive metadata tree with a root manifest, colocated deletion vectors, relative paths, no new equality deletes, `file` type, constraints | under development, not adopted |

Row lineage gives every row a stable id and the sequence number of its last change, which lets incremental consumers find changed rows without diffing snapshots.
Default values let a writer add a required column with a value for existing rows (`initial-default`) without rewriting files.
Vendor adoption moved through 2026: Snowflake made v3 generally available on 2026-05-07 and Amazon Redshift added v3 read and write on 2026-08-31, but check every engine in a pipeline before upgrading a table, because a v2-only reader cannot read a v3 table.

### Branches and tags

`refs` in the metadata map names to snapshots.
A tag pins a snapshot (for example `eoy-2026`) so expiry keeps it; a branch is a named, independently committable line of snapshots.
Branches enable write-audit-publish: write to an `audit` branch, run checks, then fast-forward `main` (see [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md)).

### Maintenance

Every commit adds files, and nothing is deleted until maintenance runs.

```mermaid
flowchart LR
    W[Streaming and batch commits] --> A[Many snapshots, small files, many manifests, delete files]
    A --> R1[rewrite_data_files: binpack or sort, apply deletes]
    A --> R2[rewrite_manifests: regroup manifests by partition]
    R1 --> E[expire_snapshots: drop old snapshots and files only they reference]
    R2 --> E
    E --> O[remove_orphan_files: delete files no metadata references]
```

| Task | Spark procedure | Default behavior (Iceberg docs, 1.12) |
| :--- | :--- | :--- |
| Expire snapshots | `CALL cat.system.expire_snapshots(...)` | removes snapshots older than 5 days (`history.expire.max-snapshot-age-ms` = 432000000), keeping at least 1 (`history.expire.min-snapshots-to-keep`) |
| Compact data files | `CALL cat.system.rewrite_data_files(...)` | `binpack` strategy; `sort` strategy with a sort order, `zorder(...)`, or `hilbert(...)` (Hilbert added for Spark 4.1 in 1.12.0); target `write.target-file-size-bytes` = 512 MB |
| Rewrite manifests | `CALL cat.system.rewrite_manifests(...)` | regroups manifests so partition bounds become selective again |
| Compact position deletes | `CALL cat.system.rewrite_position_delete_files(...)` | target 64 MB delete files |
| Remove orphan files | `CALL cat.system.remove_orphan_files(...)` | only files older than 3 days, to avoid deleting in-flight writes |
| Old metadata files | table property `write.metadata.delete-after-commit.enabled` | `false` by default; keeps up to `write.metadata.previous-versions-max` = 100 when enabled |

Order matters: compaction creates new snapshots whose replaced files are only deletable after expiry, and orphan removal must use a cut-off older than the longest-running write.
[Small Files and Compaction](08-Small-Files-and-Compaction.md) covers scheduling and sizing across formats.

## Worked examples

Examples 1 to 5 ran with pyiceberg 0.12.0 (`uv run --with 'pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]==0.12.0'`) using a local SQLite `SqlCatalog` and a `file://` warehouse, on the Apple M3 Pro machine used throughout this section; snapshot ids and UUIDs differ on every run.

```python
cat = SqlCatalog("local", uri=f"sqlite:///{WH}/catalog.db", warehouse=f"file://{WH}")
schema = Schema(
    NestedField(1, "order_id", LongType(), required=True),
    NestedField(2, "customer", StringType(), required=False),
    NestedField(3, "amount", DoubleType(), required=False),
    NestedField(4, "ts", TimestampType(), required=False),
    identifier_field_ids=[1],
)
spec = PartitionSpec(PartitionField(source_id=4, field_id=1000, transform=DayTransform(), name="ts_day"))
tbl = cat.create_table("shop.orders", schema=schema, partition_spec=spec, properties={"format-version": "2"})
tbl.append(batch_of_3_rows)   # 2026-01-01 x2, 2026-01-02 x1
tbl.append(batch_of_2_rows)   # 2026-01-02 x1, 2026-01-03 x1
```

### Example 1: what two appends leave on disk

```text
data/ts_day=2026-01-01/00000-0-0e49ebdd-....parquet   1749
data/ts_day=2026-01-02/00000-0-106a39a9-....parquet   1720
data/ts_day=2026-01-02/00000-1-0e49ebdd-....parquet   1715
data/ts_day=2026-01-03/00000-1-106a39a9-....parquet   1720
metadata/00000-3c23f8e2-....metadata.json              934
metadata/00001-a9fff4fa-....metadata.json             1876
metadata/00002-a6537f92-....metadata.json             2762
metadata/0e49ebdd-...-m0.avro                         4972
metadata/106a39a9-...-m0.avro                         4951
metadata/snap-7150188122087999080-0-0e49ebdd-....avro 1835
metadata/snap-7646895371672475042-0-106a39a9-....avro 1920
```

Three metadata files (create, append, append), two manifests (one per append), two manifest lists (one per snapshot) and four data files (one per partition per append).
Each metadata file is larger than the last because it carries the full snapshot history; that is why `write.metadata.delete-after-commit.enabled` and snapshot expiry exist.
Selected keys of the current metadata file:

```text
format-version = 2
last-sequence-number = 2
current-snapshot-id = 7646895371672475042
default-spec-id = 0
partition-specs = [{"spec-id": 0, "fields": [{"source-id": 4, "field-id": 1000, "transform": "day", "name": "ts_day"}]}]
```

### Example 2: manifests carry partition bounds

`tbl.inspect.manifests()` returned one row per manifest in the current manifest list:

| manifest | added_data_files_count | partition lower_bound | partition upper_bound |
| :--- | ---: | :--- | :--- |
| `106a39a9-...-m0.avro` (second append) | 2 | 2026-01-02 | 2026-01-03 |
| `0e49ebdd-...-m0.avro` (first append) | 2 | 2026-01-01 | 2026-01-02 |

These bounds live in the manifest list, so a filter on `ts < '2026-01-02'` skips the first manifest without opening it.

### Example 3: hidden partition pruning

```python
plan = list(tbl.scan(row_filter=GreaterThanOrEqual("ts", "2026-01-03T00:00:00")).plan_files())
```

```text
files planned: 1 of 4
```

The filter is on `ts`, never on `ts_day`; the planner projected it through `day()` and kept only the `ts_day=2026-01-03` file.

### Example 4: partition evolution and a copy-on-write delete

```python
with tbl.update_spec() as u:
    u.add_field("customer", BucketTransform(4), "customer_bucket")
tbl.append(one_row_for_2026_01_03)
with tbl.update_schema() as us:
    us.rename_column("customer", "customer_name")
    us.add_column("channel", StringType())
tbl.delete(EqualTo("order_id", 2))
```

Reading the result with a second engine, DuckDB v2.0.1's `iceberg` extension, through `iceberg_metadata('<current metadata.json>')`:

| manifest_sequence_number | status | file | record_count |
| ---: | :--- | :--- | ---: |
| 2 | ADDED | ts_day=2026-01-02/00000-0-106a39a9-....parquet | 1 |
| 2 | ADDED | ts_day=2026-01-03/00000-1-106a39a9-....parquet | 1 |
| 3 | ADDED | ts_day=2026-01-03/customer_bucket=2/00000-0-f3238bf9-....parquet | 1 |
| 4 | DELETED | ts_day=2026-01-01/00000-0-0e49ebdd-....parquet | 2 |
| 4 | ADDED | ts_day=2026-01-01/customer_bucket=2/00000-0-aab9e471-....parquet | 1 |
| 4 | EXISTING | ts_day=2026-01-02/00000-1-0e49ebdd-....parquet | 1 |

Files written before the spec change stay under spec 0 (`ts_day` only); the append after it lands under spec 1 (`customer_bucket=2`).
pyiceberg 0.12 executed the delete as copy-on-write: the two-row file holding orders 1 and 2 was marked `DELETED` and replaced by a one-row file, which the snapshot summary confirms (`deleted-data-files: 1`, `added-data-files: 1`, `deleted-records: 2`, `added-records: 1`, `total-delete-files: 0`).
The rewritten file was written with the current spec, so copy-on-write also migrates touched data to the new layout.
The rename needed no data change: DuckDB returned the old rows under `customer_name` because the files store field id 2, not a name.

### Example 5: time travel

```text
rows at first snapshot: 3
rows now: 5
snapshot_log: 4 snapshots; metadata files: 00000 through 00006
```

Every snapshot remains readable until expiry removes it, which is also why storage keeps growing until expiry runs.

### Example 6: maintenance in Spark SQL (illustrative, not run)

Iceberg 1.12 with Spark 4.1; shown without output because it needs a Spark cluster.

```sql
-- Compact small files in recent partitions, ordering rows for data skipping
CALL lake.system.rewrite_data_files(
  table => 'shop.orders',
  strategy => 'sort',
  sort_order => 'zorder(customer_id, ts)',
  where => 'ts >= TIMESTAMP ''2026-11-01 00:00:00''',
  options => map('min-input-files', '5', 'partial-progress.enabled', 'true')
);
CALL lake.system.rewrite_manifests(table => 'shop.orders');
CALL lake.system.expire_snapshots(table => 'shop.orders',
  older_than => TIMESTAMP '2026-11-29 00:00:00', retain_last => 50);
CALL lake.system.remove_orphan_files(table => 'shop.orders');
ALTER TABLE lake.shop.orders SET TBLPROPERTIES ('write.merge.mode' = 'merge-on-read');
```

## Pitfalls

- Never running `expire_snapshots`, so every replaced file is kept forever and the metadata JSON grows with every commit.
- Running `remove_orphan_files` with a cut-off shorter than the longest write, which deletes files an in-flight commit is about to reference and corrupts the table.
- Committing every few seconds from a streaming job, which creates thousands of tiny files and manifests; commit every minute or more and compact.
- Enabling merge-on-read for an update-heavy table without scheduled compaction, so every read merges an ever-growing pile of delete files.
- Using Flink equality deletes on a large table without rewriting them, which turns every scan into a join.
- Upgrading a table to format v3 while one engine in the estate only reads v2.
- Treating directory names under `data/` as the partition truth; the manifests are the truth, and evolved tables mix layouts.
- Pointing two catalogs at the same table location, which gives two independent commit pointers and lost updates (see [Catalogs and Metastores](13-Catalogs-and-Metastores.md)).
- Changing partitioning by creating a new table and copying data, when `ALTER TABLE ... ADD PARTITION FIELD` does it without a rewrite.

## Interview questions

> [!question]- stor-iceberg-metadata-tree | Walk through the files an Iceberg reader opens to plan a query.
> The catalog gives the current metadata JSON, which names the current snapshot.
> The snapshot's manifest list gives each manifest with partition bounds, so most manifests are skipped unopened.
> Surviving manifests list data and delete files with partition values and column bounds, which prune files before any data is read.

> [!question]- stor-iceberg-commit | How does Iceberg make a commit atomic on an object store with no rename?
> Writers write all new files first, then ask the catalog to swap the table's metadata pointer from the version they read to their new metadata file.
> The catalog does this as a compare-and-swap, so exactly one concurrent writer wins.
> Losers reload, re-validate that their change still applies, and retry.

> [!question]- stor-iceberg-hidden-partitioning | What does hidden partitioning fix compared with Hive partitioning?
> Partition values are derived from source columns by transforms stored in the table, so writers cannot mis-partition and readers filter on the real column.
> A query on `ts` is pruned by `day(ts)` automatically, and the layout can change without breaking queries.

> [!question]- stor-iceberg-partition-evolution | You change a table from daily to hourly partitioning. What happens to existing data?
> Nothing is rewritten.
> Old files keep the old spec id in their manifests, new files use the new spec, and the planner evaluates each file's filter with its own spec.
> Rewrite old partitions later only if their layout hurts queries.

> [!question]- stor-iceberg-field-ids | Why can Iceberg rename a column safely when Hive-style Parquet tables cannot?
> Iceberg resolves columns by field id stored in the data files, not by name or position.
> A rename changes only the name in metadata, and a dropped-then-re-added name gets a new id, so old values never reappear.

> [!question]- stor-iceberg-cow-mor | When do you choose merge-on-read over copy-on-write for Iceberg updates?
> When updates are frequent and touch few rows per file, such as CDC upserts or streaming merges.
> Merge-on-read writes small delete files and pays at read time until compaction, while copy-on-write rewrites whole files and keeps reads cheap.

> [!question]- stor-iceberg-delete-types | Compare position deletes, equality deletes and deletion vectors.
> Position deletes record file path and row position, so the writer must know where the row is.
> Equality deletes record column values, cheap to write blind but expensive because every older file must be checked.
> Deletion vectors (v3) keep one bitmap per data file in a Puffin blob, so readers load one compact structure per file.

> [!question]- stor-iceberg-sequence-numbers | Why does Iceberg need sequence numbers for deletes?
> A delete must remove only rows that existed before it.
> Delete files apply only to data files with an older (or, for positional deletes, same-commit) data sequence number, so a row re-inserted after the delete survives.

> [!question]- stor-iceberg-maintenance-order | In what order do you run Iceberg maintenance, and why?
> Compact data files and rewrite manifests first, then expire snapshots, then remove orphan files.
> Compaction creates new snapshots, replaced files become deletable only when the snapshots referencing them expire, and orphan removal must run last with a safe age cut-off.

> [!question]- stor-iceberg-v3 | What does Iceberg format v3 add, and what is the main adoption risk?
> New types (variant, geometry, geography, nanosecond timestamps, unknown), default values, row lineage, deletion vectors, multi-argument transforms and encryption keys.
> The risk is a reader in the estate that only supports v2, because a v3 table is unreadable to it.

## Further reading

- [Apache Iceberg Table Spec](https://iceberg.apache.org/spec/) - the authoritative source for metadata, versions, deletes and scan planning.
- [Iceberg maintenance guide](https://iceberg.apache.org/docs/latest/maintenance/) and [Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/).
- [Iceberg table properties](https://iceberg.apache.org/docs/latest/configuration/) - write, commit and expiry defaults.
- Tomer Shiran, Jason Hughes and Alex Merced, "Apache Iceberg: The Definitive Guide", O'Reilly, 2024 - chapters on architecture and maintenance.
- [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md) and [Apache Hudi Deep Dive](12-Apache-Hudi-Deep-Dive.md) for the alternatives, and [Catalogs and Metastores](13-Catalogs-and-Metastores.md) for the REST catalog.
