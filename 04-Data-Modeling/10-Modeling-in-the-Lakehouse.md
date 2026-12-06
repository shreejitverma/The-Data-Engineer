---
type: concept
track: [analytics, pipelines, ml]
tier: advanced
status: solid
prereqs: [dimensional-modeling, open-table-formats]
est_hours: 2
aliases: [Lakehouse modeling, Append-only history, Merge-on-read, Copy-on-write]
sources: [Apache Iceberg - Table spec (format versions 2 and 3) https://iceberg.apache.org/spec/, Delta Lake documentation - Deletion vectors https://docs.delta.io/latest/delta-deletion-vectors.html, Databricks documentation - Liquid clustering https://docs.databricks.com/aws/en/delta/clustering, BigQuery documentation - Clustered tables https://docs.cloud.google.com/bigquery/docs/clustered-tables, Armbrust et al. - Lakehouse A New Generation of Open Platforms CIDR 2021, Examples executed on DuckDB v2.0.1]
---

# Modeling in the Lakehouse

## TL;DR

- A lakehouse keeps the logical modeling patterns of a warehouse (stars, SCDs, wide tables) but changes the physical rules: data lives in immutable files, a table format adds transactions on top, and every update or delete rewrites files or writes delete markers.
- Layering assigns modeling decisions: bronze keeps raw, append-only source history; silver deduplicates and conforms to entity grain; gold holds dimensional or wide consumption models.
- Change history is cheapest to keep as an append-only change log; latest state and SCD2 history are then views or derived tables computed with window functions, not in-place updates.
- Partitioning is a coarse, low-cardinality physical choice (usually a date) that prunes whole directories; clustering or sort order handles high-cardinality filter columns; over-partitioning produces thousands of tiny files.
- Map dimensions to merge-friendly tables (small, merge-on-read or deletion vectors acceptable) and facts to append-mostly tables partitioned by event date, so the expensive operations happen on the small side.

## Learning objectives

- Apply bronze, silver and gold layering to modeling decisions.
- Choose partitioning and clustering as part of physical modeling.
- Model change history in append-only storage.
- Map dimensional models onto table formats.

## Core concepts

### What changes when tables are files

In a warehouse, `UPDATE customer SET city = ...` is a cheap, engine-managed operation.
In a lakehouse, the table is a set of immutable Parquet files plus a metadata log (Iceberg, Delta Lake, Hudi), and an update has two physical implementations:

- **Copy-on-write.**
  Rewrite every data file that contains an affected row; reads stay fast, writes are expensive in proportion to the files touched.
- **Merge-on-read.**
  Write small delete files or deletion vectors that mark the old rows, plus new data files; writes are cheap, and reads pay to apply the markers until compaction rewrites the files.

Iceberg format v2 introduced position deletes (file path and row position) and equality deletes (rows matching column values), and format v3 adds binary deletion vectors as the current representation, alongside row lineage and default values.
Delta Lake supports deletion vectors (`delta.enableDeletionVectors`), with `DELETE` support from Delta 2.4.0, `UPDATE` from 3.0.0 and `MERGE` from 3.1.0.
The details of each format are in [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) and its deep dives; the modeling consequence is simple: **design so that frequent updates hit small tables and large tables mostly append.**

### Layering decisions

The bronze, silver and gold layers themselves are defined in [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md); this note covers what each layer means for the data model.

| Layer | Grain and shape | History model | Typical physical layout |
| :--- | :--- | :--- | :--- |
| Bronze | Source records or change events exactly as received, plus ingestion metadata | Append-only; every version and duplicate kept | Partition by ingestion date; schema-on-read columns allowed |
| Silver | One row per entity version or per event, deduplicated, typed, conformed keys | Change log or SCD2 derived from bronze; latest-state views | Partition facts by event date, cluster by entity key |
| Gold | Dimensional stars, aggregates, wide tables for consumers | As was or as is, as the consumer needs | Partition and cluster for the dominant query filters |

```mermaid
flowchart LR
    B[Bronze: append-only CDC and files] --> L[Silver change log: deduplicated events]
    L --> C[Silver current-state view]
    L --> H[Silver history: SCD2 intervals via LEAD]
    C --> D1[Gold Type 1 dimensions]
    H --> D2[Gold Type 2 dimensions]
    L --> F[Gold facts: append by event date]
    D2 --> W[Gold wide tables]
    F --> W
```

The important property is that every gold table can be rebuilt from bronze.
That is what lets the gold layer change its modeling (a new SCD policy, a new grain) without re-ingesting sources, and it plays the auditability role that a Data Vault raw layer plays in a warehouse.

### Change history in append-only storage

The cheapest history model for a table format is the one that never updates: append every change event, and derive state.

- **Change log.**
  Append CDC events (create, update, delete) with a monotonic sequence such as the source log sequence number (LSN).
  Duplicates from at-least-once delivery are removed by event identity; see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) for how such logs are produced.
- **Latest state.**
  `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY lsn DESC) = 1`, dropping keys whose latest event is a delete.
- **Full history.**
  `LEAD(event_ts) OVER (PARTITION BY key ORDER BY lsn)` turns consecutive events into SCD2 validity intervals with no updates at all.
- **Deletes.**
  A delete is an event (a tombstone) in the log; it closes the last interval and removes the key from the current state.
  Physical deletion for privacy is a separate retention process that rewrites files; see [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md).

The trade-off is read cost: computing latest state from a long log on every query is expensive, so the current state is usually materialised incrementally (a `MERGE` of each batch's latest events into a current table) and compacted, while the log remains the source of truth.
Table-format time travel can answer "what did the table look like on Tuesday", but snapshots expire, so it does not replace a modeled history; [Temporal and Bitemporal Modeling](13-Temporal-and-Bitemporal-Modeling.md) explains the difference.

### Physical modeling: partitioning and clustering

Partitioning and clustering are part of the model in a lakehouse, because they decide which files a query must open.

- **Partition** on a low-cardinality column that almost every query filters on and that aligns with how data arrives and is reprocessed, usually event date (or month for small tables).
  Each partition value creates directories and files, so the number of partitions multiplies the number of files.
- **Cluster or sort** on higher-cardinality filter columns (customer, store, product) within partitions, so file-level min and max statistics let the engine skip files.
  Delta's liquid clustering replaces partitioning and `ZORDER` with up to four clustering keys that can be changed without rewriting existing data, and is applied incrementally by `OPTIMIZE`; it cannot be combined with partitioning or `ZORDER` on the same table (Databricks documentation, 2026).
  BigQuery allows up to four clustering columns, and their order matters because the first column dominates the sort.
- **Never partition on a key that the reprocessing logic does not respect.**
  If late data is reloaded per event date, partition by event date so a backfill overwrites whole partitions; partitioning by ingestion date makes event-date reloads touch many partitions.

Mechanics (Hive-style layout, bucketing, Z-order and Hilbert curves, file sizing) are covered in [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) and [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).

### Mapping a dimensional model onto table formats

| Model object | Write pattern | Format and layout choices |
| :--- | :--- | :--- |
| Transaction fact | Append; occasional late data and restatement per date | Partition by event date; cluster by the most selective dimension key; overwrite whole partitions on reprocessing |
| Periodic snapshot | Append one period at a time | Partition by snapshot date; replace a period atomically |
| Accumulating snapshot | Update rows as milestones arrive | Keep it small (open instances only, or partition by start month); merge-on-read or deletion vectors to keep updates cheap; compact often |
| Type 1 dimension | Merge changes | Small; copy-on-write is fine; no partitioning |
| Type 2 dimension | Close current row and insert version | Merge with the two-branch pattern from [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md), or derive from the silver change log; cluster by natural key |
| Wide table | Rebuild or incremental merge | Partition like its fact; expect large rewrites when dimension attributes change |

Two lakehouse-specific rules follow from the file model:

- **Foreign-key enforcement is absent.**
  Table formats do not enforce referential integrity, so orphan checks and unknown members ([Dimension Design Patterns](05-Dimension-Design-Patterns.md)) are pipeline tests, not database constraints.
- **Surrogate key generation is distributed.**
  Many writers, no shared sequence: hash keys or identity columns where the platform provides them; see [Keys: Surrogate, Natural and Hash](14-Keys-Surrogate-Natural-and-Hash.md).

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1).
Examples 1 to 3 share one session; Example 4 writes files and runs separately.

A bronze CDC feed for customers, delivered at least once, so one event arrives twice:

```sql
CREATE TABLE bronze_customer_cdc AS SELECT * FROM (VALUES
  (101, TIMESTAMP '2026-03-01 09:00', 'c', 'C1', 'Pune',   'Silver'),
  (102, TIMESTAMP '2026-03-01 09:05', 'c', 'C2', 'Boston', 'Silver'),
  (103, TIMESTAMP '2026-03-02 10:00', 'u', 'C1', 'Mumbai', 'Silver'),
  (104, TIMESTAMP '2026-03-02 11:00', 'c', 'C3', 'Lyon',   'Bronze'),
  (105, TIMESTAMP '2026-03-03 08:00', 'u', 'C1', 'Mumbai', 'Gold'),
  (106, TIMESTAMP '2026-03-03 12:00', 'd', 'C2', NULL,     NULL),
  (105, TIMESTAMP '2026-03-03 08:00', 'u', 'C1', 'Mumbai', 'Gold')
) t(lsn, source_ts, op, customer_id, city, tier);
```

### Example 1: deduplicated log and latest state

```sql
CREATE VIEW silver_customer_log AS
SELECT DISTINCT * FROM bronze_customer_cdc;

CREATE VIEW silver_customer_current AS
SELECT customer_id, city, tier, source_ts AS updated_at
FROM silver_customer_log
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY lsn DESC) = 1 AND op <> 'd';

SELECT (SELECT COUNT(*) FROM bronze_customer_cdc) AS bronze_rows,
       (SELECT COUNT(*) FROM silver_customer_log) AS distinct_events;
SELECT * FROM silver_customer_current ORDER BY customer_id;
```

| bronze_rows | distinct_events |
| ---: | ---: |
| 7 | 6 |

| customer_id | city | tier | updated_at |
| :--- | :--- | :--- | :--- |
| C1 | Mumbai | Gold | 2026-03-03 08:00:00 |
| C3 | Lyon | Bronze | 2026-03-02 11:00:00 |

The duplicate delivery of LSN 105 is removed, and C2 disappears because its latest event is a delete tombstone.
Ordering by LSN rather than by `source_ts` matters: two changes in the same second, or a source clock adjustment, would make a timestamp order ambiguous.
Here exact duplicates are removed with `DISTINCT`; in production, deduplicate by event identity (LSN or event id) and keep the first ingested copy.

### Example 2: SCD2 history without a single update

```sql
CREATE VIEW silver_customer_history AS
SELECT customer_id, city, tier, source_ts AS valid_from,
       LEAD(source_ts, 1, TIMESTAMP '9999-12-31') OVER (PARTITION BY customer_id ORDER BY lsn) AS valid_to,
       op
FROM silver_customer_log;

SELECT customer_id, city, tier, valid_from, valid_to
FROM silver_customer_history WHERE op <> 'd' ORDER BY customer_id, valid_from;
```

| customer_id | city | tier | valid_from | valid_to |
| :--- | :--- | :--- | :--- | :--- |
| C1 | Pune | Silver | 2026-03-01 09:00:00 | 2026-03-02 10:00:00 |
| C1 | Mumbai | Silver | 2026-03-02 10:00:00 | 2026-03-03 08:00:00 |
| C1 | Mumbai | Gold | 2026-03-03 08:00:00 | 9999-12-31 00:00:00 |
| C2 | Boston | Silver | 2026-03-01 09:05:00 | 2026-03-03 12:00:00 |
| C3 | Lyon | Bronze | 2026-03-02 11:00:00 | 9999-12-31 00:00:00 |

The delete closed C2's last interval at 12:00 on 3 March, and the tombstone row itself is filtered out.
Compared with the MERGE-based load in [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md), this history uses source timestamps rather than load times, never rewrites files, and can be rebuilt at any time; the price is a window function over the log, which a gold table materialises.

### Example 3: as-of queries straight from the log

```sql
SELECT customer_id, city, tier
FROM silver_customer_history
WHERE op <> 'd' AND TIMESTAMP '2026-03-02 12:00' >= valid_from AND TIMESTAMP '2026-03-02 12:00' < valid_to
ORDER BY customer_id;
```

| customer_id | city | tier |
| :--- | :--- | :--- |
| C1 | Mumbai | Silver |
| C2 | Boston | Silver |
| C3 | Lyon | Bronze |

The same predicate a Type 2 dimension uses works on the derived history, so gold facts can be keyed to the version valid at event time.

### Example 4: partition granularity and small files

Two million events over 90 days and 200 stores, written as Hive-partitioned Parquet two ways.
Create the `out/` directory first (`mkdir out`), because DuckDB creates partition directories but not their missing parent:

```sql
CREATE TABLE events AS
SELECT i AS event_id,
       TIMESTAMP '2026-01-01' + INTERVAL (i % (90 * 24 * 60)) MINUTE AS event_ts,
       'store_' || (hash(i) % 200) AS store_id,
       (hash(i + 1) % 10000) / 100.0 AS amount
FROM range(2000000) r(i);

COPY (SELECT *, CAST(event_ts AS DATE) AS event_date FROM events)
  TO 'out/by_day' (FORMAT parquet, PARTITION_BY (event_date));
COPY (SELECT *, CAST(event_ts AS DATE) AS event_date FROM events)
  TO 'out/by_day_store' (FORMAT parquet, PARTITION_BY (event_date, store_id));

SELECT 'event_date' AS partitioning, COUNT(DISTINCT file_name) AS files,
       ROUND(SUM(total_compressed_size) / COUNT(DISTINCT file_name) / 1024.0, 1) AS avg_file_kib,
       ROUND(SUM(total_compressed_size) / 1048576.0, 1) AS total_mib
FROM parquet_metadata('out/by_day/**/*.parquet')
UNION ALL
SELECT 'event_date, store_id', COUNT(DISTINCT file_name),
       ROUND(SUM(total_compressed_size) / COUNT(DISTINCT file_name) / 1024.0, 1),
       ROUND(SUM(total_compressed_size) / 1048576.0, 1)
FROM parquet_metadata('out/by_day_store/**/*.parquet')
ORDER BY files;
```

| partitioning | files | avg_file_kib | total_mib |
| :--- | ---: | ---: | ---: |
| event_date | 90 | 223.6 | 19.7 |
| event_date, store_id | 18000 | 1.9 | 33.1 |

Adding `store_id` to the partition key multiplied the files by 200 and shrank them to about 2 KiB of compressed data each, far below the tens to hundreds of megabytes that object stores and table formats are tuned for.
Total data size grew by two thirds even before counting per-file footers and metadata, because each tiny file restarts its dictionaries and compression.
Store filters belong in clustering or sort order within date partitions, where file statistics prune without creating small files.

## Pitfalls

- Designing large fact tables that are updated in place every day, paying copy-on-write rewrites or unbounded delete files.
- Treating bronze as disposable, which removes the ability to rebuild silver and gold after a modeling change.
- Deriving latest state by timestamp instead of a monotonic sequence, so same-second changes resolve arbitrarily.
- Forgetting tombstones, so deleted source records stay "current" forever.
- Partitioning by a high-cardinality key or by several keys, producing thousands of tiny files.
- Partitioning by ingestion date when reprocessing is by event date, so backfills rewrite many partitions.
- Relying on time travel as the history model, then losing history when snapshots expire.
- Assuming referential integrity because the model has keys; table formats do not enforce foreign keys.
- Never compacting merge-on-read tables, so reads apply ever more delete files.

## Interview questions

> [!question]- model-lake-cow-vs-mor | What is the difference between copy-on-write and merge-on-read updates?
> Copy-on-write rewrites every data file containing an affected row, so writes are expensive and reads stay fast.
> Merge-on-read writes delete markers or deletion vectors plus new rows, so writes are cheap and reads pay until compaction.

> [!question]- model-lake-append-history | How do you keep SCD2 history in a lakehouse without updates?
> Append every change event with a monotonic sequence to a change log, then derive validity intervals with `LEAD` over each key's events.
> Latest state is the last event per key unless it is a delete tombstone.

> [!question]- model-lake-layers | What modeling decisions belong to bronze, silver and gold?
> Bronze keeps raw, append-only source records and change events; silver deduplicates and conforms them to entity or event grain with history; gold builds dimensional or wide consumption models.
> Every gold table should be rebuildable from bronze.

> [!question]- model-lake-partition-choice | How do you choose a partition column for a large fact table?
> A low-cardinality column that nearly every query filters on and that matches how data is reprocessed, usually event date.
> Higher-cardinality filters go into clustering or sort order inside partitions.

> [!question]- model-lake-over-partitioning | What goes wrong when you partition by date and store?
> The file count multiplies by the number of stores, producing tiny files that slow planning and listing and compress worse.
> In the measured example, 200 stores turned 90 files into 18,000 and grew the data by two thirds.

> [!question]- model-lake-map-dims | Which dimensional objects suit frequent merges in a table format, and which should mostly append?
> Small dimensions can absorb merges cheaply, and accumulating snapshots should be kept small because they update.
> Large transaction facts should append by event date and overwrite whole partitions when reprocessed.

> [!question]- model-lake-time-travel | Can table-format time travel replace an SCD2 dimension?
> No.
> Snapshots expire under retention and vacuum, record commit time rather than source change time, and are not designed for as-of joins at scale.

> [!question]- model-lake-tombstone | Why must deletes be modeled as events in an append-only change log?
> Without a tombstone the last version of a deleted entity looks current forever.
> The tombstone closes the final interval and removes the key from the derived current state.

## Further reading

- Apache Iceberg, [Table spec](https://iceberg.apache.org/spec/) - position deletes, equality deletes and v3 deletion vectors.
- Delta Lake documentation, [Deletion vectors](https://docs.delta.io/latest/delta-deletion-vectors.html) - merge-on-read deletes and the versions that support them.
- Databricks documentation, [Liquid clustering](https://docs.databricks.com/aws/en/delta/clustering) - clustering keys that replace partitioning and `ZORDER`.
- Michael Armbrust et al., "Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics", CIDR 2021.
- [Lakehouse Architecture](../06-Data-Architecture/04-Lakehouse-Architecture.md) - the platform view of the same design.
