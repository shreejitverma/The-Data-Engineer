---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [parquet-deep-dive, object-storage-for-data-lakes]
est_hours: 2
aliases: [Table formats, OTF, Lakehouse table formats]
sources: [Apache Iceberg Table Spec https://iceberg.apache.org/spec/, Delta Transaction Log Protocol https://github.com/delta-io/delta/blob/master/PROTOCOL.md, Apache Hudi docs - Timeline https://hudi.apache.org/docs/timeline, Delta Lake UniForm docs https://docs.delta.io/latest/delta-uniform.html, Armbrust et al. - Delta Lake - High-Performance ACID Table Storage over Cloud Object Stores - PVLDB 13(12) 2020, Armbrust et al. - Lakehouse - A New Generation of Open Platforms - CIDR 2021, Examples executed with DuckDB v2.0.1 and pyiceberg 0.12.0 and deltalake 1.7.0 and Hudi 1.2.1]
---

# Open Table Formats

## TL;DR

- A directory of Parquet files is not a table: readers see half-finished writes, retried tasks leave duplicates, deletes mean rewriting partitions, and finding the files means listing prefixes.
- An open table format adds a metadata layer that lists exactly which immutable files make up each version, and a commit protocol that switches versions atomically, which gives snapshot isolation, time travel and row-level changes on object storage.
- Apache Iceberg tracks files in a tree of manifests behind a catalog pointer, Delta Lake in an ordered transaction log beside the data, and Apache Hudi in a timeline plus record-keyed file groups with an index.
- All three support schema evolution, time travel, copy-on-write and merge-on-read updates, and compaction; they differ in how commits are arbitrated, how partitioning is expressed, and what they optimize (multi-engine analytics, Spark-centric lakehouse, record-level upserts and incremental reads).
- The formats are converging: Iceberg v3 deletion vectors share Delta's bitmap design, Delta UniForm emits Iceberg metadata, and the catalog has become the place where commits and permissions are enforced.

## Learning objectives

- Explain why plain files on object storage are not tables.
- Describe snapshot isolation, atomic commits and metadata layers.
- Compare Apache Iceberg, Delta Lake and Apache Hudi at a high level.
- Explain time travel, schema evolution and row-level deletes.

## Core concepts

### Why files are not tables

A Hive-style table is defined as "all files under `s3://lake/orders/`".
That definition has four failure modes on object storage:

- **No atomic multi-file write.**
  A job that overwrites a partition deletes and writes files one at a time, so a concurrent reader can see old files, new files, both or neither (Example 1).
- **No isolation from failed or retried tasks.**
  A speculative or retried Spark task can leave an extra file behind, and any reader that globs the directory counts its rows twice.
- **Expensive discovery.**
  Planning lists every partition prefix; on S3 that is a paginated `LIST` of 1,000 keys per call, so planning time grows with the number of partitions and files (see [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md)).
- **No row-level change.**
  Deleting one customer's rows for a GDPR request means rewriting every file that might contain them, with nothing recording what changed.

The Hive Metastore added names and partition lists but not file-level truth, so it fixes discovery only partly and atomicity not at all (see [Catalogs and Metastores](13-Catalogs-and-Metastores.md)).

### The core idea: immutable files plus a versioned file list

```mermaid
flowchart LR
    subgraph v1[Version 1]
      A1[file A] 
      B1[file B]
    end
    subgraph v2[Version 2: delete rows in B]
      A2[file A]
      B2[file B prime]
    end
    W[Writer] -->|1. write file B prime, invisible| S[(Object storage)]
    W -->|2. atomically publish version 2 listing A and B prime| M[Metadata layer]
    R1[Reader that started at v1] -->|still reads A and B| S
    R2[Reader that starts now] -->|reads A and B prime| S
```

Every table format applies the same three rules:

1. **Data files are immutable.**
   Changes write new files; nothing is modified in place.
2. **A metadata layer lists the files of each version**, with statistics for pruning.
3. **A commit is one atomic step** that makes the next version current: a catalog compare-and-swap of a pointer (Iceberg), an atomic put-if-absent of the next log file (Delta), or completing an instant on a timeline under a lock or conflict check (Hudi).

From these rules follow the properties people buy table formats for:

- **Snapshot isolation**: a reader pins one version and is unaffected by later commits.
- **Atomic, all-or-nothing writes**: files written by a failed job are never listed, so they are invisible (and later cleaned as orphans).
- **Optimistic concurrency**: writers do not lock; the commit step detects conflicting concurrent changes, and the loser retries.
- **Time travel**: older versions stay readable until their files are expired.
- **Cheap planning**: the file list and per-file column statistics come from metadata, not from listing storage.
- **Row-level changes**: a delete can rewrite only affected files (copy-on-write) or record deleted positions or keys in small delete files (merge-on-read).

The cost is that the metadata must itself be maintained: snapshots accumulate, small files accumulate, and old files are deleted only by an explicit expiry or vacuum step.

### Copy-on-write versus merge-on-read

| | Copy-on-write | Merge-on-read |
| :--- | :--- | :--- |
| Update or delete writes | rewritten copies of affected data files | delete markers (positions, keys or bitmaps) and new rows |
| Write latency and amplification | high | low |
| Read cost | none extra | merge markers at read time until compaction |
| Iceberg | default for `DELETE`, `UPDATE`, `MERGE` | delete files; deletion vectors in format v3 |
| Delta | default | deletion vectors |
| Hudi | COW table type | MOR table type with log files |

### Schema evolution and time travel

All three formats store the schema in table metadata, version it with every commit, and allow adding, dropping and renaming columns without rewriting data, by resolving columns through ids rather than names (Iceberg field ids, Delta column mapping) or through a stored schema per file.
Type widening is limited to safe promotions such as `int` to `long`.
Time travel reads an older snapshot or version by id or timestamp; it is bounded by snapshot expiry (Iceberg), `VACUUM` and log retention (Delta) and the cleaner (Hudi).
[Schema Evolution and Compatibility](14-Schema-Evolution-and-Compatibility.md) covers the compatibility rules in detail.

### Iceberg, Delta and Hudi compared

| Dimension | Apache Iceberg | Delta Lake | Apache Hudi |
| :--- | :--- | :--- | :--- |
| Origin and governance | Netflix; Apache top-level project | Databricks; Linux Foundation project | Uber; Apache top-level project |
| Metadata structure | metadata JSON, manifest list and manifests (Avro) | `_delta_log/` JSON commits plus Parquet checkpoints | `.hoodie/` timeline of instants plus a metadata table |
| Commit arbitration | catalog compare-and-swap of the metadata pointer | atomic put-if-absent of the next log file, or a catalog for catalog-managed tables | timeline instants with a lock provider for multiple writers, or non-blocking concurrency control on MOR |
| Partitioning | hidden partitioning by transforms, evolvable without rewrite | Hive-style partition columns, or liquid clustering | Hive-style partition path, plus indexes |
| Row-level changes | copy-on-write, merge-on-read with position or equality deletes (v2) and deletion vectors (v3) | copy-on-write, deletion vectors | COW, MOR log files |
| Record keys and index | identifier fields (no write index) | none in the open protocol | record keys are central; Bloom, simple, bucket and record-level indexes |
| Incremental reads | snapshot diffs, changelog views, v3 row lineage | change data feed | incremental and CDC queries by completion time |
| Current spec or release (December 2026) | format v3 adopted, v4 in development; Java 1.12.0 (September 2026) | Delta 4.4.1 (October 2026), table features protocol | Hudi 1.2.1 (September 2026), table version 9 |
| Strongest fit | multi-engine analytics and vendor-neutral catalogs | Spark and Databricks-centred lakehouses | upsert-heavy CDC ingestion with incremental consumers |

The engine support picture changes quarterly, so verify the exact engine, version and feature (for example "Trino writes to Iceberg v3 deletion vectors") before committing to a format.
[Lakehouse Architecture](../06-Data-Architecture/04-Lakehouse-Architecture.md) covers where the table format sits in the wider platform.

### Convergence and interoperability

- Iceberg v3 deletion vectors (one Roaring bitmap per data file, stored in a Puffin file) were designed to align with Delta's deletion vectors.
- Delta UniForm writes Iceberg metadata (and Hudi in preview) for the same Parquet files, readable but not writable by those engines.
- Apache XTable (incubating) translates metadata between the three formats.
- All three increasingly rely on a catalog to arbitrate commits and vend credentials, and the Iceberg REST protocol is the common API.

None of this makes the formats interchangeable for writers: one format and one catalog own each table's commits.

## Worked examples

All examples ran on the Apple M3 Pro machine used throughout this section.

### Example 1: a directory of files gives readers inconsistent answers

DuckDB v2.0.1, simulating the states a concurrent reader can observe while a job rewrites a two-file partition and a retried task leaves an extra file:

```sql
COPY (SELECT range AS id, 'v1' AS ver FROM range(1000)) TO 'lake/orders/day=2026-01-01/part-0.parquet';
COPY (SELECT range AS id, 'v1' AS ver FROM range(1000, 2000)) TO 'lake/orders/day=2026-01-01/part-1.parquet';
SELECT 'before overwrite' AS moment, count(*) AS rows, count(DISTINCT ver) AS versions
FROM read_parquet('lake/orders/*/*.parquet');
-- the job rewrites part-0, and a reader queries before part-1 is rewritten
COPY (SELECT range AS id, 'v2' AS ver FROM range(1000)) TO 'lake/orders/day=2026-01-01/part-0.parquet';
SELECT 'mid overwrite' AS moment, count(*) AS rows, count(DISTINCT ver) AS versions
FROM read_parquet('lake/orders/*/*.parquet');
-- part-1 is rewritten, and a retried task writes the same rows under another name
COPY (SELECT range AS id, 'v2' AS ver FROM range(1000, 2000)) TO 'lake/orders/day=2026-01-01/part-1.parquet';
COPY (SELECT range AS id, 'v2' AS ver FROM range(1000, 2000)) TO 'lake/orders/day=2026-01-01/part-1-attempt2.parquet';
SELECT 'after retry' AS moment, count(*) AS rows, count(DISTINCT id) AS distinct_ids
FROM read_parquet('lake/orders/*/*.parquet');
```

| moment | rows | versions |
| :--- | ---: | ---: |
| before overwrite | 2000 | 1 |
| mid overwrite | 2000 | 2 |

| moment | rows | distinct_ids |
| :--- | ---: | ---: |
| after retry | 3000 | 2000 |

The mid-overwrite reader got a row count that looks right but mixes two versions of the data, which no check on counts would catch.
After the retry the table silently holds 1,000 duplicate rows.
A table format prevents both: the half-written version is not committed, and the retried task's file is never added to the file list.

### Example 2: the same small history in three formats

Each format received a create plus the same kinds of operations (two appends or an insert and an upsert) in the deep-dive notes; this is what each left in its metadata directory.

| Format | Engine used | Metadata after two writes | What a reader opens first |
| :--- | :--- | :--- | :--- |
| Iceberg v2 | pyiceberg 0.12.0 | 3 `metadata.json` files, 2 manifest lists, 2 manifests | the catalog row, then the current `metadata.json` |
| Delta | deltalake 1.7.0 | `00000000000000000000.json`, `00000000000000000001.json` | `_last_checkpoint` if present, then the JSON commits |
| Hudi COW | Hudi 1.2.1 on Spark 4.0.1 | 6 timeline files: requested, inflight and completed for each of 2 commits | `.hoodie/timeline/`, plus the metadata table for file listing |

The details are in [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md), [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md) and [Apache Hudi Deep Dive](12-Apache-Hudi-Deep-Dive.md).

### Example 3: one engine, two formats

DuckDB v2.0.1 reads both formats through extensions, without any Spark or catalog service, because the metadata is open and self-contained:

```sql
INSTALL delta; LOAD delta;
SELECT count(*) AS rows FROM delta_scan('orders_delta');
INSTALL iceberg; LOAD iceberg;
SELECT order_id, customer_name, amount FROM iceberg_scan('wh/shop/orders/metadata/00006-....metadata.json') ORDER BY order_id;
```

| rows |
| ---: |
| 14 |

| order_id | customer_name | amount |
| ---: | :--- | ---: |
| 1 | ana | 30.0 |
| 3 | cy | 99.0 |
| 4 | ana | 7.0 |
| 5 | dee | 45.0 |
| 6 | eve | 5.0 |

The Delta table is the one built in the Delta note (after its `MERGE`, `DELETE`, ten appends and `OPTIMIZE`); the Iceberg table is the one built in the Iceberg note, read through its latest metadata file, which reflects the rename of `customer` to `customer_name` and the delete of order 2.
Reading an Iceberg metadata file directly bypasses the catalog, which is fine for a local demo and wrong in production, where the catalog decides which metadata file is current.

## Pitfalls

- Adopting a table format but still letting some jobs write files straight into the table directory; those files are invisible to readers and become orphans.
- Pointing two catalogs, or a catalog and a path-based writer, at the same table; each has its own idea of the current version.
- Forgetting maintenance: without snapshot expiry, `VACUUM` or cleaning, storage and metadata grow forever, and without compaction small files and delete markers slow every read.
- Assuming time travel is a backup; it ends when old files are expired, and it does not survive a deleted bucket.
- Enabling a newer format version or table feature (Iceberg v3, Delta deletion vectors) before every reader supports it.
- Choosing a format by benchmark marketing instead of by the engines, catalog and workload (append analytics, upserts, streaming) you actually have.

## Interview questions

> [!question]- stor-otf-why-not-files | Why is a directory of Parquet files on S3 not a table?
> There is no atomic multi-file commit, so readers can see half-written or duplicate data.
> Finding files requires listing prefixes, and there is no record of versions, so no isolation, no time travel and no cheap row-level change.

> [!question]- stor-otf-core-idea | What is the core mechanism shared by Iceberg, Delta and Hudi?
> Immutable data files plus a metadata layer that lists the files of each table version, and an atomic commit step that publishes the next version.
> Readers pin a version, writers commit optimistically, and old versions remain readable until expired.

> [!question]- stor-otf-commit-differences | How do Iceberg, Delta and Hudi each make a commit atomic?
> Iceberg swaps the current metadata pointer in a catalog with compare-and-swap.
> Delta creates the next numbered log file with put-if-absent, or asks a catalog for catalog-managed tables.
> Hudi completes an instant on its timeline, using a lock provider or non-blocking concurrency control when there are several writers.

> [!question]- stor-otf-snapshot-isolation | A long query starts, then a MERGE commits halfway through it. What does the query see?
> The version it started on, unchanged.
> It planned against a pinned snapshot whose files are immutable and not deleted until expiry, so the MERGE's new files are simply not in its file list.

> [!question]- stor-otf-cow-mor | When is merge-on-read worth its read-time cost?
> When updates are frequent and touch few rows per file, as in CDC or streaming upserts, so rewriting whole files would dominate cost.
> Schedule compaction so the accumulated delete markers do not slow every read.

> [!question]- stor-otf-choose | How would you choose between Iceberg, Delta and Hudi for a new platform?
> Start from engines and catalog: Iceberg for broad multi-engine access and vendor-neutral REST catalogs, Delta for a Spark or Databricks-centred platform, Hudi for upsert-heavy CDC with incremental consumers.
> Then verify the specific features you need in the specific engine versions you run.

> [!question]- stor-otf-time-travel-limit | Why can a table format not always time travel to last month?
> Old versions need their data files, and maintenance deletes files no longer referenced by retained snapshots.
> Snapshot expiry, VACUUM or the Hudi cleaner set the real limit, as does Delta's log retention.

> [!question]- stor-otf-uniform | Does Delta UniForm make Delta and Iceberg interchangeable?
> No.
> It adds Iceberg metadata so Iceberg engines can read the table, but writes must still go through Delta, and some Delta features such as deletion vectors must be off.

## Further reading

- Michael Armbrust et al., "Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores", PVLDB 13(12), 2020 - the clearest statement of the problem with files on object stores.
- Michael Armbrust et al., "Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics", CIDR 2021.
- [Apache Iceberg Table Spec](https://iceberg.apache.org/spec/), [Delta Transaction Log Protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md) and [Hudi timeline docs](https://hudi.apache.org/docs/timeline).
- [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md), [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md), [Apache Hudi Deep Dive](12-Apache-Hudi-Deep-Dive.md) and [Catalogs and Metastores](13-Catalogs-and-Metastores.md).
- [Modeling in the Lakehouse](../04-Data-Modeling/10-Modeling-in-the-Lakehouse.md) for how table formats change modeling choices.
