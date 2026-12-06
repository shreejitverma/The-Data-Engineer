---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [object-storage-for-data-lakes]
est_hours: 1.5
aliases: [Data lake, Schema-on-read, Data swamp, Lake zones]
sources: [James Dixon - Pentaho CTO blog post introducing the data lake (2010-10-14), Martin Fowler - DataLake bliki https://martinfowler.com/bliki/DataLake.html, Armbrust et al. - Lakehouse - A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics (CIDR 2021), AWS What's New - Amazon S3 strong read-after-write consistency (2020-12-01), DuckDB documentation - Reading JSON and hive partitioning https://duckdb.org/docs/stable/data/json/overview, Examples executed on DuckDB v2.0.1]
---

# Data Lake Architecture

## TL;DR

- A data lake stores data of any shape in its native format on cheap, scalable storage, and applies a schema only when the data is read (schema-on-read).
- Its promise was to keep everything, cheaply, without upfront modeling, so any engine and any future question could use it.
- Lakes are organized into zones (raw, staged or cleaned, curated, plus sandboxes) that mark how trustworthy and how processed the data is.
- A lake becomes a swamp when nobody can tell what a dataset is, who owns it, whether it is current or whether it holds PII; catalogs, ownership and lifecycle rules prevent this.
- Plain files lack transactions, so concurrent writes, partial failures and updates are hard; open table formats fixed this and turned lakes into lakehouses.
- Lakes win on storage cost, format flexibility and ML access; warehouses win on governed SQL, performance out of the box and simplicity.

## Learning objectives

- Explain schema-on-read and the original data lake promise, and what schema-on-read moves from writers to readers.
- Describe zones such as raw, staged and curated and the contract of each.
- Explain how lakes become swamps and the controls that prevent it.
- Compare lakes and warehouses on cost, flexibility, governance and performance.

## Core concepts

### The problem the lake solved

By 2010 companies had data their warehouses could not hold economically: web logs, sensor feeds, documents, images, and raw history too large to keep in an appliance whose storage and compute were sold together.
Warehouses also required schema-on-write: data had to be modeled and conformed before it could be loaded, which made every new source a project and discarded whatever the model did not anticipate.
James Dixon, then CTO of Pentaho, coined "data lake" in a 2010 blog post, contrasting a data mart (bottled water, cleansed and packaged) with a lake (a large body of water in a more natural state that many users can sample).
Hadoop's HDFS and, later, cloud object stores made the idea practical: storage that scales to petabytes at a fraction of warehouse cost, readable by many engines.

### Schema-on-read versus schema-on-write

| | Schema-on-write (warehouse) | Schema-on-read (lake) |
| :--- | :--- | :--- |
| When the schema is applied | At load time; bad rows are rejected | At query time; every reader interprets the files |
| Cost of a new source | Modeling work before any data lands | Near zero: copy the files |
| Cost of reading | Low: types and names are already fixed | Every reader repeats parsing, typing and cleaning |
| Schema drift | Load fails loudly | Readers fail or silently see nulls later |
| Data that does not fit the model | Discarded or rejected | Kept for future questions |

Schema-on-read does not remove the work of understanding the data; it moves that work from one writer to every reader, and it moves failures from load time, when the producer is watching, to query time, when a consumer is.
That shift is the root of both the lake's agility and its swamp problem.

### Zones

```mermaid
flowchart LR
    SRC[Sources: databases, APIs, files, event streams] --> RAW[Raw zone: immutable, as delivered]
    RAW --> STG[Staged or cleansed zone: typed, deduplicated, columnar]
    STG --> CUR[Curated zone: modeled, business-ready, governed]
    CUR --> CONS[BI, ML, applications]
    RAW -. exploration .-> SBX[Sandbox zone: per user or team, time-limited]
    STG -. exploration .-> SBX
```

| Zone | Contract | Format | Retention | Access |
| :--- | :--- | :--- | :--- | :--- |
| Raw (landing, bronze) | Byte-for-byte what the source delivered, append-only, partitioned by arrival date | Source format: JSON, CSV, Avro, database dumps | Long, often years, with cold-storage tiering | Pipelines and a few engineers; often contains unmasked PII |
| Staged (cleansed, silver) | Typed, deduplicated, standardized, schema registered | Columnar (Parquet) | Medium | Data engineers, data scientists |
| Curated (trusted, gold) | Modeled for business use, documented, quality-checked, owned | Columnar, often a table format | As long as the business needs | Broad, with row and column security |
| Sandbox | No guarantees; personal or team experiments | Anything | Short, enforced by lifecycle rules | The owner only |

Zones are a governance device, not just folders: each zone has different write permissions, retention rules, quality guarantees and audiences.
The same layering reappears as bronze, silver and gold in the [Medallion Architecture](05-Medallion-Architecture.md).

### How files are organized

Within a zone, datasets are directories of files on [object storage](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md), usually partitioned by a low-cardinality key encoded in the path (`dt=2026-11-02/`), so engines can skip directories that a filter excludes; see [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md).
A metastore or catalog maps a table name to a location, a schema and partitions, so SQL engines such as Hive, Spark, Trino and Athena can query the files as tables; see [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md).
Raw zones should be partitioned by arrival or ingestion date, because that is what you know at write time and what replays need; curated zones are partitioned by the business date most queries filter on.

### Why files are not tables

A directory of Parquet files has no transaction log, so the lake inherits several problems the warehouse never had:

- **No atomic commits.**
  A job that fails halfway leaves some new files visible to readers.
- **No isolation.**
  A reader listing the directory while a writer replaces files can see a mix of old and new.
- **No efficient updates or deletes.**
  Changing one row means rewriting whole files or partitions, which makes GDPR deletes and CDC merges expensive.
- **Expensive metadata.**
  Planning a query means listing directories, which is slow at millions of files.

Amazon S3 has offered strong read-after-write consistency for GET, PUT and LIST since December 2020, which removed one historical failure mode, but consistency of a single object is not atomicity of a multi-file commit.
These gaps are why [open table formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) exist, and why the [Lakehouse Architecture](04-Lakehouse-Architecture.md) is the lake's modern form.

### How lakes become swamps

A swamp is a lake whose contents nobody can use with confidence.
The causes are organizational more than technical:

- **No ownership.**
  Datasets land with no team accountable for their meaning or freshness.
- **No metadata.**
  Schemas, descriptions and lineage live in people's heads, so each consumer reverse-engineers the files.
- **No lifecycle.**
  Temporary extracts and abandoned experiments are never deleted, so storage grows and search results fill with junk.
- **No classification.**
  Nobody knows which datasets contain personal data, so the whole lake becomes a compliance risk.
- **Copies instead of references.**
  Each team copies and re-cleans the same raw data, producing five slightly different "customers" tables.

Prevention is a set of controls applied at write time, so that nothing enters the lake anonymous:

- Register every dataset in a catalog with an owner, schema, description and classification before it can be written to a shared zone; see [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md).
- Enforce zone permissions: only pipelines write to raw and staged, only owners publish to curated.
- Apply lifecycle rules: sandboxes expire, raw data tiers to cold storage, unread datasets are reviewed.
- Track lineage so consumers can see where a curated dataset came from; see [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md).
- Measure the swamp: percentage of bytes without an owner, datasets unread for 180 days, datasets without a registered schema.

### Lakes versus warehouses

| Dimension | Data lake | Data warehouse |
| :--- | :--- | :--- |
| Storage cost | Object storage pricing, with cold tiers for old data | Higher per TB when bundled; close to object storage in separated cloud warehouses, but compute to process raw data is the larger cost |
| Data types | Anything: tables, logs, images, audio, documents | Structured and semi-structured |
| Engines | Many: Spark, Trino, Flink, Python, ML frameworks | Mostly the vendor's SQL engine |
| Schema | On read | On write |
| Transactions and updates | None on plain files; added by table formats | Built in |
| Governance | Must be assembled: catalog, permissions, lineage | Built in, fine-grained |
| Performance out of the box | Depends on file layout, sizes and the engine | Tuned by the vendor: statistics, caching, clustering |
| Team skills | Distributed systems and file layout | SQL |

The 2010s answer was the two-tier architecture: land everything in the lake, then ETL a subset into a warehouse for BI.
The Lakehouse paper (Armbrust et al., CIDR 2021) lists its costs: two copies of curated data, staleness from the extra ETL step, reliability problems from keeping two systems consistent, and a higher total cost of ownership.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1) against local files that stand in for object storage.

### Example 1: schema-on-read and schema drift

Two days of raw app events land as JSON lines.
On the second day the producer added a `device` field and one event sent `user_id` as a number instead of a string.

```text
lake/raw/app_events/dt=2026-11-01/part-0.json
{"event_id": 1, "user_id": "u1", "event": "view", "ts": "2026-11-01T10:00:00Z"}
{"event_id": 2, "user_id": "u2", "event": "click", "ts": "2026-11-01T10:05:00Z"}
lake/raw/app_events/dt=2026-11-02/part-0.json
{"event_id": 3, "user_id": "u1", "event": "click", "ts": "2026-11-02T09:00:00Z", "device": "ios"}
{"event_id": 4, "user_id": 42, "event": "purchase", "ts": "2026-11-02T09:30:00Z", "device": "web"}
```

The reader infers the schema at query time:

```sql
SELECT column_name, column_type, "null"
FROM (DESCRIBE SELECT * FROM read_json_auto('lake/raw/app_events/*/*.json',
                                            hive_partitioning = true, union_by_name = true));
```

| column_name | column_type | null |
| :--- | :--- | :--- |
| event_id | BIGINT | YES |
| user_id | JSON | YES |
| event | VARCHAR | YES |
| ts | TIMESTAMP WITH TIME ZONE | YES |
| device | VARCHAR | YES |
| dt | DATE | YES |

```sql
SELECT dt, event_id, user_id, event, device
FROM read_json_auto('lake/raw/app_events/*/*.json', hive_partitioning = true, union_by_name = true)
ORDER BY event_id;
```

| dt | event_id | user_id | event | device |
| :--- | ---: | :--- | :--- | :--- |
| 2026-11-01 | 1 | "u1" | view | NULL |
| 2026-11-01 | 2 | "u2" | click | NULL |
| 2026-11-02 | 3 | "u1" | click | ios |
| 2026-11-02 | 4 | 42 | purchase | web |

Three things happened that a warehouse load would have caught at write time.
The `dt` column came from the directory name, not the file, which is how hive-style partitioning works.
The new `device` column appears as `NULL` for old partitions, which is correct only because `union_by_name` was set; a reader that scans just the first day sees no such column at all:

```sql
SELECT COUNT(*) AS rows_seen, COUNT(device) AS rows_with_device
FROM read_json_auto('lake/raw/app_events/dt=2026-11-01/*.json');
```

```text
Binder Error: Referenced column "device" not found in FROM clause!
Candidate bindings: "event_id", "event", "dt", "user_id"
```

And the type conflict on `user_id` did not fail; the reader widened the column to `JSON`, so string ids now carry quotes and every consumer must handle both shapes.
Each consumer of the raw zone would repeat this discovery, which is why raw data should be read by pipelines, not by people.

### Example 2: promoting raw to curated with an enforced schema

The staging pipeline applies the schema once and writes partitioned Parquet.
A partitioned `COPY` creates only the last directory level, so create the parent first (`mkdir -p lake/curated`); otherwise it fails with `IO Error: Failed to create directory "lake/curated/app_events"`.

```sql
COPY (
  SELECT event_id, user_id ->> '$' AS user_id, event, ts, device, dt
  FROM read_json_auto('lake/raw/app_events/*/*.json', hive_partitioning = true, union_by_name = true)
) TO 'lake/curated/app_events' (FORMAT parquet, PARTITION_BY (dt), OVERWRITE_OR_IGNORE true);

SELECT dt, event_id, user_id, typeof(user_id) AS user_id_type, event, device
FROM read_parquet('lake/curated/app_events/*/*.parquet', hive_partitioning = true)
ORDER BY event_id;
```

| dt | event_id | user_id | user_id_type | event | device |
| :--- | ---: | :--- | :--- | :--- | :--- |
| 2026-11-01 | 1 | u1 | VARCHAR | view | NULL |
| 2026-11-01 | 2 | u2 | VARCHAR | click | NULL |
| 2026-11-02 | 3 | u1 | VARCHAR | click | ios |
| 2026-11-02 | 4 | 42 | VARCHAR | purchase | web |

The write produced `lake/curated/app_events/dt=2026-11-01/data_0.parquet` and `dt=2026-11-02/data_0.parquet`.
Consumers of the curated zone now see one type per column, documented once.
The rewrite is also the weak point of plain files: if this `COPY` died after writing one partition, readers would see half a dataset, and nothing in the directory would say so.

### Example 3: measuring the swamp

A catalog inventory (here a table; in practice exported from the catalog and storage inventory reports) lets you find swamp candidates with SQL:

```sql
CREATE TABLE inventory AS SELECT * FROM (VALUES
  ('raw/crm_accounts',        'raw',     'sales-eng', DATE '2026-12-01', DATE '2026-12-01', 120,  true,  true),
  ('raw/clickstream',         'raw',     'web-eng',   DATE '2026-12-05', DATE '2026-12-05', 9800, true,  false),
  ('staged/clickstream',      'staged',  'web-eng',   DATE '2026-12-05', DATE '2026-12-04', 4100, true,  false),
  ('curated/sessions',        'curated', 'analytics', DATE '2026-12-05', DATE '2026-12-05', 600,  true,  false),
  ('sandbox/jsmith_tmp_2024', 'sandbox', NULL,        DATE '2024-03-14', DATE '2024-03-20', 2300, false, NULL),
  ('raw/partner_feed_v1',     'raw',     NULL,        DATE '2025-01-30', DATE '2025-02-02', 750,  false, NULL),
  ('curated/customer_360',    'curated', 'analytics', DATE '2026-12-04', DATE '2026-06-01', 310,  true,  true)
) t(dataset, zone, owner, last_written, last_read, size_gb, has_registered_schema, pii_classified);

SELECT dataset, size_gb,
       concat_ws(', ',
         CASE WHEN owner IS NULL THEN 'no owner' END,
         CASE WHEN NOT has_registered_schema THEN 'no schema in catalog' END,
         CASE WHEN pii_classified IS NULL THEN 'PII unknown' END,
         CASE WHEN DATE '2026-12-06' - last_read > 180 THEN 'unread for 180+ days' END) AS findings
FROM inventory
WHERE owner IS NULL OR NOT has_registered_schema OR pii_classified IS NULL
   OR DATE '2026-12-06' - last_read > 180
ORDER BY size_gb DESC, dataset;
```

| dataset | size_gb | findings |
| :--- | ---: | :--- |
| sandbox/jsmith_tmp_2024 | 2300 | no owner, no schema in catalog, PII unknown, unread for 180+ days |
| raw/partner_feed_v1 | 750 | no owner, no schema in catalog, PII unknown, unread for 180+ days |
| curated/customer_360 | 310 | unread for 180+ days |

```sql
SELECT ROUND(100.0 * SUM(size_gb) FILTER (WHERE owner IS NULL) / SUM(size_gb), 1) AS pct_bytes_unowned
FROM inventory;
```

| pct_bytes_unowned |
| ---: |
| 17.0 |

The two anonymous datasets are the classic swamp pattern: no owner to ask, no schema, unknown PII, and nobody reading them.
They are 3,050 of 17,980 GB, so 17% of the bytes, and the unknown PII status means they cannot simply be ignored.
The curated `customer_360` table has an owner and a schema but has not been read for six months, which is a conversation with its owner, not a deletion.
Tracking these numbers weekly turns "the lake is a mess" into a metric that can go down.

## Pitfalls

- Letting analysts query the raw zone directly, so every consumer repeats parsing and makes different choices about drift.
- Partitioning raw data by event date, so late events rewrite old partitions and replays cannot tell what arrived when.
- Writing many small files from streaming ingestion without compaction, which makes every listing and query slow; see [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).
- Rewriting partitions in place with plain files, so readers see partial results when a job fails.
- Deleting raw data after promotion to save storage, which removes the ability to recompute after a bug.
- Treating the catalog as optional documentation instead of a gate that every shared dataset must pass.
- Storing unmasked PII in a broadly readable zone because "it is only raw data".
- Copying raw data into per-team buckets instead of granting read access, which multiplies storage and divergent cleaning logic.

## Interview questions

> [!question]- arch-lake-schema-on-read | What does schema-on-read move, and from whom to whom?
> It moves parsing, typing and validation from the single writer at load time to every reader at query time.
> Ingestion gets cheap and flexible, but failures surface later, in front of consumers, and the same cleaning is repeated by each reader.

> [!question]- arch-lake-zones | What are the contracts of the raw, staged and curated zones?
> Raw is immutable and exactly as delivered, kept for replay and audit.
> Staged is typed, deduplicated and columnar with a registered schema.
> Curated is modeled, documented, quality-checked and owned, and is the only zone most consumers should read.

> [!question]- arch-lake-swamp | What turns a data lake into a swamp, and what prevents it?
> Datasets without owners, metadata, lifecycle rules or classification, so nobody can trust or safely use them.
> Prevent it at write time: catalog registration with an owner and schema, zone permissions, lifecycle expiry and lineage.

> [!question]- arch-lake-files-not-tables | Why is a directory of Parquet files not a table?
> There is no transaction log, so writes are not atomic, readers are not isolated from writers, row-level updates rewrite whole files, and planning requires listing directories.
> Open table formats add a metadata layer that provides these guarantees.

> [!question]- arch-lake-raw-partition-key | How should the raw zone be partitioned, and why?
> By ingestion or arrival date.
> It is known at write time, keeps raw data append-only even when events arrive late, and lets replays select exactly what arrived in a given interval.

> [!question]- arch-lake-vs-warehouse | When is a data lake the better choice than a warehouse?
> When data is large, unstructured or semi-structured, must be read by many engines such as Spark and ML frameworks, or must be retained cheaply for years.
> A warehouse is better when the workload is governed SQL over structured data and the team wants performance without managing file layout.

> [!question]- arch-lake-two-tier-cost | What does the two-tier lake plus warehouse architecture cost you?
> Two copies of curated data, an extra ETL hop that adds staleness and failure points, and reliability problems keeping both consistent.
> It also splits governance across two systems, which is the gap lakehouses aim to close.

## Further reading

- Martin Fowler, [DataLake](https://martinfowler.com/bliki/DataLake.html) - a short history of the term and its original intent.
- Armbrust, Ghodsi, Xin and Zaharia, "Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics", CIDR 2021 - the critique of two-tier architectures.
- DuckDB documentation, [JSON overview](https://duckdb.org/docs/stable/data/json/overview) and [Hive partitioning](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning).
- [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) - the storage layer underneath every lake.
- [File-Based Ingestion](../07-Ingestion-and-Integration/06-File-Based-Ingestion.md) - landing files in the raw zone reliably.
