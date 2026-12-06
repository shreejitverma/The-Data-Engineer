---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-lake-architecture, open-table-formats]
est_hours: 2
aliases: [Lakehouse, Data lakehouse, Open lakehouse]
sources: [Armbrust et al. - Lakehouse - A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics (CIDR 2021), Armbrust et al. - Delta Lake - High-Performance ACID Table Storage over Cloud Object Stores (VLDB 2020), Delta Lake transaction protocol https://github.com/delta-io/delta/blob/master/PROTOCOL.md, Snowflake documentation - Apache Iceberg tables https://docs.snowflake.com/en/user-guide/tables-iceberg, Apache Polaris - graduation announcement (2026-02) https://polaris.apache.org/blog/2026/02/19/apache-polaris-graduates-to-top-level-project/, Examples executed with deltalake 1.7.0 and DuckDB 2.0.1 (Python)]
---

# Lakehouse Architecture

## TL;DR

- A lakehouse is a data management system on low-cost, directly accessible object storage that adds warehouse features such as ACID transactions, versioning, indexing, caching and query optimization (Armbrust et al., CIDR 2021).
- The enabling piece is an open table format (Iceberg, Delta Lake, Hudi): a metadata layer that turns a directory of Parquet files into a table with atomic commits, snapshots and schema.
- The catalog is the coordination point: it maps a table name to its current metadata, so every engine agrees on what the table is.
- One copy of data serves SQL, Spark, streaming and Python, which removes the export copies and staleness of the two-tier lake plus warehouse design.
- You pay with operations: compaction, snapshot expiry, file layout and catalog management become your job unless a vendor runs them.
- High-concurrency BI, small teams and transaction-heavy workloads can still be better served by a warehouse, and modern warehouses now read the same open tables.

## Learning objectives

- Explain how table formats bring warehouse features such as transactions, time travel and row-level changes to files on object storage.
- Describe multi-engine access to a single copy of data and the role of the catalog in it.
- Compare lakehouse and warehouse on governance, performance and cost.
- Identify workloads that are still better served by a warehouse.

## Core concepts

### The problem: two tiers, two copies

The [data lake](03-Data-Lake-Architecture.md) gave cheap storage and engine freedom but no transactions; the [warehouse](02-Data-Warehouse-Architecture.md) gave transactions, governance and speed but a proprietary format.
Most companies ran both: land everything in the lake, ETL a subset into the warehouse for BI, and export warehouse tables back out for ML.
The Lakehouse paper lists what this two-tier design costs: reliability problems from keeping two systems consistent, data staleness from the extra ETL hop, limited support for advanced analytics on warehouse data, and total cost of ownership from paying for storage and ETL twice.
The lakehouse proposal is to give the lake the missing warehouse features so the second tier becomes optional.

### Architecture

```mermaid
flowchart TB
    subgraph Engines[Engines: many readers and writers]
        SP[Spark batch and streaming]
        TR[Trino or another SQL engine]
        WH[Cloud warehouse reading open tables]
        PY[Python: DuckDB, Polars, ML frameworks]
    end
    CAT[Catalog: table name to current metadata, access control]
    subgraph Table[Open table format]
        MD[Metadata and transaction log: snapshots, schema, file list, statistics]
    end
    subgraph Store[Object storage]
        F[Parquet data files]
    end
    SP --> CAT
    TR --> CAT
    WH --> CAT
    PY --> CAT
    CAT --> MD
    MD --> F
```

| Layer | Responsibility | Examples |
| :--- | :--- | :--- |
| Storage | Durable, cheap bytes | Amazon S3, Google Cloud Storage, Azure Data Lake Storage |
| File format | Columnar encoding and compression | Parquet, sometimes ORC |
| Table format | Transactions, snapshots, schema, file-level statistics, row-level change semantics | Apache Iceberg, Delta Lake, Apache Hudi |
| Catalog | Name resolution, atomic pointer swaps for commits, access control | Iceberg REST catalogs such as Apache Polaris, Unity Catalog, AWS Glue Data Catalog, Hive Metastore |
| Engines | Query planning and execution | Spark, Trino, Flink, Snowflake, BigQuery, Databricks SQL, DuckDB |
| Governance and serving | Fine-grained security, lineage, semantic layer | Catalog policies, BI semantic layers |

### How table formats add warehouse features

The formats differ in detail (see [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) and the deep dives on [Iceberg](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md), [Delta Lake](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md) and [Hudi](../05-Storage-and-File-Formats/12-Apache-Hudi-Deep-Dive.md)), but the architectural mechanism is shared:

- **Atomic commits.**
  Data files are written first and are invisible until a single metadata commit (a new log entry in Delta, a new metadata file whose pointer the catalog swaps in Iceberg) adds them, so a failed job leaves no partial results.
- **Snapshot isolation.**
  Each commit produces a snapshot; readers pin one snapshot for the whole query, so concurrent writes never produce a mixed view.
- **Optimistic concurrency.**
  Writers do not lock; at commit time a writer checks whether a concurrent commit conflicts with what it read, and retries or fails if so.
- **Time travel.**
  Old snapshots remain readable until they are expired, which supports audits, reproducible ML training and recovery from bad writes.
- **Row-level changes.**
  Updates, deletes and merges are expressed either by rewriting affected files (copy-on-write) or by writing delete files or deletion vectors that readers apply (merge-on-read).
- **Statistics for skipping.**
  Per-file min and max values let engines skip files without opening them, which is the lake's substitute for indexes.
- **Schema enforcement and evolution.**
  The table's schema is part of its metadata, so writes with the wrong schema fail and columns can be added or renamed safely.

The trick is that none of this requires a server holding the data: the table is files plus metadata, and any engine that implements the format's protocol can read it.

### Multi-engine access to one copy

The lakehouse's biggest architectural change is that the engine is no longer where the data lives.
Batch ETL can run in Spark, BI in a warehouse or Trino, streaming ingestion in Flink and feature engineering in Python, all on the same tables.

That freedom needs rules, because the table format guarantees consistency only for writers that follow its protocol through the same catalog:

- **One catalog of record per table.**
  If two catalogs both believe they own a table, commits through one are invisible to the other or, worse, overwrite each other.
- **Few writers, many readers.**
  Most platforms let one engine or pipeline own writes to a table and let everyone read; multi-engine writes are possible but each engine's conflict handling and feature support must be verified.
- **Feature parity varies.**
  Engines adopt new format features (deletion vectors, new types, format versions) at different speeds, so writing a feature one reader does not support can break that reader.
- **Governance lives in the catalog.**
  Access policies enforced inside one engine do not protect files that another engine reads directly from storage, so credentials must be vended by the catalog or storage access locked down.

Warehouses have joined from the other side.
For example, Snowflake Iceberg tables (December 2026) store Parquet data in Iceberg format either with Snowflake as the catalog, which gives full read and write support in Snowflake while third-party engines can only read, or with an external catalog such as an Iceberg REST catalog, which gives more limited Snowflake support.
Apache Polaris, an open-source implementation of the Iceberg REST catalog, graduated to an Apache top-level project in February 2026.

### Lakehouse versus warehouse

| Dimension | Lakehouse | Cloud warehouse |
| :--- | :--- | :--- |
| Storage format | Open (Parquet plus a table format); readable by any compatible engine | Proprietary internal format; some now also manage open tables |
| Engines | Many, chosen per workload | One vendor engine, plus exports or connectors |
| Governance | Assembled around a catalog; fine-grained controls depend on the catalog and engines enforcing them | Built in and uniform across all access |
| Performance | Depends on file sizes, clustering, statistics and maintenance; can match warehouses when tuned | Tuned by the vendor with automatic clustering, caching and statistics |
| Concurrency for BI | Depends on the serving engine | Strong, with elastic multi-cluster scaling |
| Cost model | Object storage plus compute you choose; maintenance compute is yours | Storage plus vendor compute; maintenance included |
| Lock-in | Low for data; catalog and governance can still lock you in | Higher for data in native format |
| Unstructured data and ML | Native: files sit next to tables | Limited; usually exported |
| Operational burden | Compaction, snapshot expiry, orphan file cleanup, catalog operations | Mostly the vendor's |

### Workloads still better served by a warehouse

- **High-concurrency interactive BI** with hundreds of users and sub-second expectations, where a warehouse's caching, elastic concurrency and automatic tuning work without effort.
- **Small teams** with structured data only, where running compaction, catalogs and several engines costs more engineer time than it saves.
- **Transaction-heavy workloads** with many small, frequent updates to the same tables, which create many small files and conflicting commits in a table format.
- **Uniform fine-grained governance** across every access path, which a single warehouse provides by construction.

The choice is less binary every year: many teams keep curated tables in an open format and let the warehouse be one of the engines that reads them, keeping the warehouse's strengths without making it the only copy.

## Worked examples

### Example 1: one Delta table, two engines, four versions

This Python script (run with `uv run --with deltalake --with duckdb --with pyarrow`, deltalake 1.7.0, DuckDB 2.0.1) writes a Delta table with the delta-rs engine, changes it three times, then reads it with DuckDB without copying anything.

```python
import os
import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

path = "orders_delta"
write_deltalake(path, pa.table({"order_id": [1, 2, 3], "status": ["new", "new", "new"],
                                 "amount": [120.5, 80.0, 45.25]}))
write_deltalake(path, pa.table({"order_id": [4], "status": ["new"], "amount": [200.0]}), mode="append")
dt = DeltaTable(path)
dt.update(predicate="order_id = 2", updates={"status": "'shipped'"})
dt.delete("order_id = 3")

print("log files:", sorted(os.listdir(f"{path}/_delta_log")))
print("data files on disk:", len([f for f in os.listdir(path) if f.endswith(".parquet")]))
dt = DeltaTable(path)
print("current version:", dt.version())
print("files in current snapshot:", len(dt.file_uris()))
for h in sorted(dt.history(), key=lambda h: h["version"]):
    print(h["version"], h["operation"])

con = duckdb.connect()
con.sql("INSTALL delta; LOAD delta;")
print(con.sql(f"SELECT order_id, status, amount FROM delta_scan('{path}') ORDER BY order_id"))
v1 = DeltaTable(path, version=1).to_pyarrow_dataset()
print(con.sql("SELECT order_id, status, amount FROM v1 ORDER BY order_id"))
```

Output:

```text
log files: ['00000000000000000000.json', '00000000000000000001.json', '00000000000000000002.json', '00000000000000000003.json']
data files on disk: 4
current version: 3
files in current snapshot: 2
0 WRITE
1 WRITE
2 UPDATE
3 DELETE
```

DuckDB reading the current version through the Delta log:

| order_id | status | amount |
| ---: | :--- | ---: |
| 1 | new | 120.5 |
| 2 | shipped | 80.0 |
| 4 | new | 200.0 |

DuckDB reading version 1, after the append and before the update and delete:

| order_id | status | amount |
| ---: | :--- | ---: |
| 1 | new | 120.5 |
| 2 | new | 80.0 |
| 3 | new | 45.25 |
| 4 | new | 200.0 |

What the output shows about the architecture:

- Every change is one numbered JSON commit in `_delta_log`; the table's state is the replay of those commits, not the contents of the directory.
- The update and the delete were copy-on-write here: each rewrote the file containing the affected rows, so four Parquet files exist on disk but only two belong to the current snapshot.
- The two unreferenced files are what makes time travel to version 1 possible, and also what `VACUUM` eventually deletes; retention is a trade between recoverability and storage cost.
- DuckDB never talked to the Python writer; it read the same log and files from storage, which is the single-copy, multi-engine property in miniature.

Inspecting commit 3 (the delete) shows three actions: a `commitInfo` entry, an `add` for the rewritten file without order 3, and a `remove` for the file it replaced, both with `dataChange=True`.
Because the `add` and `remove` are in one atomic commit file, no reader can ever see the table with both or neither.

### Example 2: deciding whether to move curated data to a lakehouse

A company runs everything in a cloud warehouse: 25 TB, 60 BI users, and an ML team exporting 2 TB of features per week to object storage for training.
A new requirement adds 1 TB per day of raw clickstream for both analytics and ML.

- The export path already creates a second, stale copy of features, which is the two-tier cost in its smallest form.
- Raw clickstream at 1 TB per day is cheaper to keep and reprocess on object storage than inside the warehouse.
- BI concurrency is moderate and the warehouse handles it well, so moving BI off the warehouse buys little.

A reasonable design: land clickstream in object storage, build silver and gold tables as Iceberg or Delta tables owned by Spark pipelines, let ML read them directly, and let the warehouse read the gold tables as external or managed open tables for BI.
The cost to state in the ADR: the team now runs compaction, snapshot expiry and a catalog, and some BI queries on open tables may be slower than on native tables until clustering is tuned.

### Example 3: the maintenance budget a lakehouse adds

A streaming job commits to a table every minute, adding about 20 small files per commit.

- That is $20 \times 60 \times 24 = 28{,}800$ new files per day, so planning cost and query latency grow every day unless files are compacted.
- Each commit also creates a snapshot, so $60 \times 24 = 1{,}440$ snapshots accumulate per day until expired.
- Compaction rewrites small files into larger ones, which creates new snapshots and leaves the old files referenced by history until snapshot expiry; Iceberg `expire_snapshots` itself deletes files no remaining snapshot references, and Delta needs a `VACUUM`.
- Orphan-file cleanup is a separate job for files no snapshot ever referenced, such as the output of failed or abandoned writes.

These jobs are routine, but they are compute you pay for and operations you own; see [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).
Managed services run them automatically, which is a large part of what you pay a vendor for.

## Pitfalls

- Registering the same table in two catalogs that both accept writes, which leads to lost commits or divergent metadata.
- Letting several engines write one table without checking that each supports the same format version and features.
- Granting engines direct storage credentials, so catalog-level row and column policies are bypassed.
- Skipping snapshot expiry and orphan-file cleanup, so storage grows without bound and listings slow down.
- Committing very frequently from streaming jobs without compaction, which produces thousands of small files per day.
- Assuming time travel is a backup; snapshots share files with the live table and disappear when expired.
- Moving high-concurrency BI off a warehouse for ideological reasons, then rebuilding caching and concurrency scaling by hand.
- Treating "open format" as "no lock-in" while governance, lineage and security live in one vendor's catalog.

## Interview questions

> [!question]- arch-lakehouse-definition | Define a lakehouse in one sentence.
> A data management system on low-cost, directly accessible object storage that adds warehouse features such as ACID transactions, versioning, indexing, caching and query optimization.
> It aims to serve BI and ML from one copy of data in an open format.

> [!question]- arch-lakehouse-atomic-commit | How does a table format make a multi-file write atomic on object storage?
> Data files are written first but stay invisible until one metadata commit, a log entry or a catalog pointer swap, adds them all.
> Readers only see files referenced by a committed snapshot, so a failed job leaves nothing visible.

> [!question]- arch-lakehouse-catalog-role | Why is the catalog the critical component in a multi-engine lakehouse?
> It is the single source of truth for which metadata version is current and where commits are made atomically.
> Two catalogs owning one table, or engines bypassing the catalog, break consistency and governance.

> [!question]- arch-lakehouse-two-tier | What does a lakehouse remove from the two-tier lake plus warehouse architecture?
> The second copy of curated data and the ETL hop into the warehouse, with the staleness, reliability risk and cost they bring.
> ML and BI read the same tables.

> [!question]- arch-lakehouse-cow-mor | What is the difference between copy-on-write and merge-on-read for updates?
> Copy-on-write rewrites every file that contains a changed row, so writes are expensive and reads are simple.
> Merge-on-read writes small delete files or deletion vectors that readers apply, so writes are cheap and reads pay until compaction.

> [!question]- arch-lakehouse-warehouse-better | Name workloads still better served by a warehouse.
> High-concurrency interactive BI, small teams with only structured data, and transaction-heavy workloads with many small updates.
> In each case the warehouse's built-in tuning, concurrency and governance cost less than operating a lakehouse.

> [!question]- arch-lakehouse-ops-cost | What operational work does a lakehouse add that a warehouse hides?
> Compaction of small files, snapshot expiry, orphan-file cleanup, file layout and clustering, and running the catalog.
> These cost compute and engineer time unless a managed service does them.

> [!question]- arch-lakehouse-time-travel-backup | Is time travel a substitute for backups?
> No.
> Snapshots share files with the live table, live in the same storage account, and vanish when expired, so they do not protect against expiry, account compromise or storage loss.

## Further reading

- Armbrust, Ghodsi, Xin and Zaharia, "Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics", CIDR 2021.
- Armbrust et al., "Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores", PVLDB 13(12), 2020 - how a log on object storage gives ACID.
- [Delta transaction protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md) and the [Apache Iceberg table spec](https://iceberg.apache.org/spec/).
- Snowflake documentation, [Apache Iceberg tables](https://docs.snowflake.com/en/user-guide/tables-iceberg) - one warehouse's way of joining the lakehouse.
- [Modeling in the Lakehouse](../04-Data-Modeling/10-Modeling-in-the-Lakehouse.md) and [Medallion Architecture](05-Medallion-Architecture.md) - how to organize the tables.
- [Databricks Deep Dive](../12-Cloud-Data-Platforms/05-Databricks-Deep-Dive.md) - a managed lakehouse platform in detail.
