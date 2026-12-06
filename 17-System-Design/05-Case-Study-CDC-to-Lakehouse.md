---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework, change-data-capture, apache-iceberg-deep-dive]
est_hours: 2.5
aliases: [CDC lakehouse, Database replication to the lake, Operational data lake]
sources: [Debezium 3.7 documentation - PostgreSQL connector https://debezium.io/documentation/reference/stable/connectors/postgresql.html, Apache Iceberg documentation - Configuration https://iceberg.apache.org/docs/latest/configuration/, Apache Iceberg documentation - Flink writes https://iceberg.apache.org/docs/latest/flink-writes/, Apache Iceberg table spec (format v3 deletion vectors) https://iceberg.apache.org/spec, Apache Kafka 4.0 release announcement https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/, Kleppmann - Designing Data-Intensive Applications ch. 11, Examples executed on DuckDB v2.0.1]
---

# Case Study: CDC to Lakehouse

## TL;DR

- Read every source database's transaction log with Debezium into Kafka, then apply the changes to Iceberg tables keyed by primary key; never poll production tables for changes.
- Correctness rests on three rules: apply changes in log order per key (keep the source LSN and only apply newer ones), represent deletes explicitly, and make every apply idempotent so replays converge.
- High-churn tables use merge-on-read (equality or position deletes, deletion vectors in Iceberg v3) plus scheduled compaction; copy-on-write would rewrite hundreds of gigabytes per micro-batch.
- Initial loads use Debezium incremental snapshots, which interleave chunked table reads with live streaming, so a 18 TB fleet can be backfilled without stopping replication or locking tables.
- Trust comes from reconciliation: per-table row counts and bucketed fingerprints against the source, run continuously, not from "the job succeeded".

## Learning objectives

- Replicate many OLTP databases into a lakehouse with CDC.
- Apply changes with upserts and compaction.
- Handle schema evolution and initial snapshots.
- Guarantee correctness with reconciliation.

## Requirements

### Functional

- Replicate 120 PostgreSQL and MySQL databases (about 4,800 tables) into Iceberg tables that mirror current source state.
- Keep an append-only change history (`_changelog` tables) for audit and for SCD-style models downstream.
- Bootstrap new tables and re-bootstrap broken ones without downtime on the source.
- Propagate additive schema changes automatically and stop safely on incompatible ones.
- Propagate deletes, including hard deletes, for compliance.
- Report per-table freshness and reconciliation status.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Freshness | p95 under 10 minutes for the 200 hot tables, under 1 hour for the rest |
| Correctness | Mirror tables match source primary-key sets and row fingerprints at each reconciliation point |
| Source impact | Under 5 percent added CPU on primaries; snapshots read from replicas where possible |
| Durability | No change lost once committed in the source, including during connector restarts |
| Replay | Any table rebuilt from Kafka (7 days) or from a fresh incremental snapshot |
| Cost | Compaction and storage under an agreed budget; no full-table rewrites per micro-batch |

### Out of scope

- Business transformations on top of the mirror (dbt models, marts), which live in [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md) style silver and gold layers.
- Application-level events (outbox pattern), covered with CDC theory in [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).
- Cross-database transactional consistency in the lake; each table is consistent per key, not across tables at one instant.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Databases and tables | 120 and 40 per database |
| Total source rows | 60 billion |
| Average source row | 300 bytes |
| Row changes per second, fleet-wide | 25,000 average, 3x peak |
| Debezium envelope overhead (key, source block, op, timestamps) | 350 bytes |
| Kafka compression, replication, retention | 4x, RF 3, 7 days |
| Source rows to Parquet | 4x smaller |
| Hot tables | 200 tables take 80 percent of changes |
| Hot table size and file size | 500 GB, 256 MB files |
| Snapshot read rate | 50 MB/s per database, 20 databases in parallel |

The script `cdc_estimates.py` computes:

```text
tables                     4,800
source data TB             18.0
lakehouse base TB (Parquet) 4.5
changes/day                2,160,000,000
peak changes/s             75,000
envelope bytes             950
CDC GB/day uncompressed    2,052
peak MB/s uncompressed     71.2
Kafka disk TB (7d RF3 4x)  10.8
snapshot hours (20 dbs at a time, 50 MB/s each) 5.0
commits/table/day          288
commits/day all tables     1,382,400
changes/s per hot table    100
hot table files            1,953
updates per 5-min batch    30,000
files touched (uniform)    1,953
CoW GB rewritten per batch 500
CoW TB rewritten per day   144
MoR new row bytes per batch MB 9
commits/day with 5-min hot and hourly cold tables 168,000
```

What the numbers say:

- The envelope is $2 \times 300 + 350 = 950$ bytes when the before image is full (PostgreSQL `REPLICA IDENTITY FULL`); with the default replica identity the before image holds only the key, so this is an upper bound.
- $25{,}000 \times 86{,}400 = 2.16$ billion changes per day, about 2 TB uncompressed, 10.8 TB of Kafka disk for a 7-day replay window.
- The initial load is $18\ \text{TB} / (50\ \text{MB/s} \times 20) \approx 5$ hours of pure read time, so snapshots are a scheduling problem, not a blocker.
- Copy-on-write is impossible for hot tables: 30,000 updates spread over 1,953 files touch essentially every file, rewriting 500 GB per 5-minute batch and 144 TB per day per table, while merge-on-read writes about 9 MB of new rows plus delete metadata.
- Committing every table every 5 minutes would create 1.38 million snapshots per day; committing hot tables every 5 minutes and cold tables hourly cuts that to 168,000, which keeps catalog and metadata load manageable.

## Design

```mermaid
flowchart LR
    subgraph Sources
      PG[(PostgreSQL primaries and replicas)]
      MY[(MySQL primaries and replicas)]
    end
    PG -->|logical decoding pgoutput| DZ[Debezium connectors on Kafka Connect]
    MY -->|binlog row format| DZ
    DZ --> SR[Schema registry]
    DZ --> K[(Kafka: one topic per table, keyed by primary key)]
    SIG[Signal table or topic] -.->|execute-snapshot| DZ
    K --> FL[Flink apply jobs: dedup per key, upsert to Iceberg]
    FL --> MIR[(Iceberg mirror tables, merge-on-read)]
    K --> CL[(Iceberg changelog tables, append-only)]
    MIR --> CMP[Compaction and snapshot expiry jobs]
    MIR --> REC[Reconciliation service]
    PG -.->|fingerprints from replica| REC
    MY -.->|fingerprints from replica| REC
    REC --> OBS[Freshness and parity dashboards, alerts]
    MIR --> Q[Trino, Spark, warehouse readers]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Capture | Debezium 3.x PostgreSQL and MySQL connectors on Kafka Connect | Log-based capture with ordered per-key events, deletes, transaction metadata and incremental snapshots | AWS DMS, Fivetran or Airbyte CDC connectors, native database replication into a warehouse | [Debezium and Kafka Connect](../07-Ingestion-and-Integration/04-Debezium-and-Kafka-Connect.md) |
| Transport | Kafka 4.x, one topic per table, key = primary key, 7-day retention | Per-key ordering, replay, decoupling slow sinks from source log retention | Kinesis, Pub/Sub, or direct Debezium Server to the sink | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Schemas | Schema registry with backward compatibility on Avro | Additive changes flow, breaking changes stop at the registry | JSON with embedded schemas, which bloats every message | [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) |
| Apply | Flink jobs writing Iceberg with upsert (equality deletes on the primary key) | Continuous, low-latency upserts with exactly-once commits tied to checkpoints | Spark Structured Streaming `MERGE INTO` per micro-batch; Hudi DeltaStreamer; Delta Lake with Databricks | [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) |
| Table format | Apache Iceberg, merge-on-read for hot tables, v3 deletion vectors where all readers support them | Row-level changes without rewriting files, snapshot isolation, multi-engine reads | Delta Lake (deletion vectors, Databricks-centric), Apache Hudi (merge-on-read built for this workload) | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Maintenance | Scheduled Spark compaction (`rewrite_data_files`, `rewrite_position_delete_files`), snapshot expiry, orphan cleanup | Bounds read amplification from delete files and storage from old snapshots | Managed table maintenance in a commercial catalog | [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) |
| Catalog | REST catalog (for example Apache Polaris, Unity Catalog, AWS Glue) | Atomic commits from many writers, access control | Hive Metastore | [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md) |
| Reconciliation | Service comparing counts and bucketed fingerprints with source replicas | Proves parity and localises drift | Row-by-row diff tools for small tables only | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |

### Data model

| Dataset | Key and layout | Notes |
| :--- | :--- | :--- |
| Topic `<server>.<db>.<table>` | Key = primary key | Debezium envelope `before`, `after`, `source`, `op` (`c`, `u`, `d`, `r`), `ts_ms`; tombstone after delete |
| Mirror `bronze.<db>__<table>` | Identifier fields = primary key; partitioned only if large, by a stable column such as `bucket(16, id)` | Columns plus `_src_lsn`, `_src_ts`, `_op`, `_ingested_at` |
| Changelog `bronze.<db>__<table>__changelog` | Partitioned by `days(_src_ts)` | Every change event, append-only, for audit and SCD2 builds |
| `ops.cdc_offsets` | Per connector and table | Last applied LSN or binlog position, last reconciliation result |

Partitioning a mirror table by a date column that rows update is a trap: an update moves a row between partitions, and Flink's Iceberg upsert requires partition source columns to be part of the equality fields.
Key-based bucketing keeps a row in one partition for life.

## Deep dives

### Ordering, idempotency and applying changes

Kafka preserves order per partition, and keying by primary key puts every change for a row in one partition, so a single consumer sees a row's changes in commit order.
That is necessary but not sufficient: connector restarts replay events (Debezium is at-least-once), and a re-snapshot emits `r` reads that may be older than changes already applied.
The apply step therefore keeps the source position (`_src_lsn` for PostgreSQL, binlog file and position or GTID for MySQL) on every row and applies an event only if it is newer.
Within a micro-batch it collapses each key to its latest change before merging.
The DuckDB run below applies one out-of-order batch with a stale replay to a three-row mirror.

```sql
MERGE INTO customers AS t
USING (
  SELECT * FROM batch
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY lsn DESC) = 1
) AS s
ON t.id = s.id
WHEN MATCHED AND s.op = 'd' AND s.lsn > t.src_lsn THEN DELETE
WHEN MATCHED AND s.lsn > t.src_lsn THEN UPDATE SET email = s.email, tier = s.tier, src_lsn = s.lsn
WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT VALUES (s.id, s.email, s.tier, s.lsn);
```

The batch held two updates for id 2 (LSN 205 and 203, out of order), an insert then update for id 4, a delete for id 3, and a replayed update for id 1 with LSN 90, older than the row's 100.

| id | email | tier | src_lsn |
| ---: | :--- | :--- | ---: |
| 1 | a@x.com | free | 100 |
| 2 | b@x.com | enterprise | 205 |
| 4 | d@x.com | pro | 209 |

Id 2 took the newest change, id 3 is gone, id 4 exists in its final state and the stale replay for id 1 was ignored, so running the same batch twice gives the same table.
Flink's Iceberg upsert mode does the equivalent continuously: for each key it writes an equality delete and the new row, committing at each checkpoint so the commit and the Kafka offsets advance together (see [Exactly Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md)).
The general MERGE patterns are in [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md).

### Copy-on-write, merge-on-read and compaction

Iceberg's `write.merge.mode`, `write.update.mode` and `write.delete.mode` default to `copy-on-write`, which rewrites every data file containing a changed row.
The estimate shows that for a 500 GB table with uniformly spread updates, each 5-minute batch touches every file, so copy-on-write is a non-starter for hot tables and acceptable only for cold, append-mostly ones.
Merge-on-read writes the new rows plus delete files: equality deletes ("delete rows where id = 2") from streaming writers that do not know row positions, and position deletes or, in format v3, one deletion vector per data file from engines that do.
Readers must apply those deletes, so read cost grows with the number of delete files until compaction rewrites data files with deletes applied.

```mermaid
stateDiagram-v2
    [*] --> Clean: compaction output
    Clean --> WithDeletes: upsert commits add equality or position deletes
    WithDeletes --> WithDeletes: more commits, read amplification grows
    WithDeletes --> Clean: rewrite_data_files applies deletes
    Clean --> Expired: replaced and older than snapshot retention
    WithDeletes --> Expired: replaced and older than snapshot retention
    Expired --> [*]: expire_snapshots deletes files no snapshot references
```

Compaction policy per table class:

- Hot tables: compact partitions whose delete-file count or delete ratio crosses a threshold, every hour or two, and convert equality deletes to position deletes in between.
- Cold tables: daily or weekly.
- Expire snapshots after the replay window (the default `history.expire.max-snapshot-age-ms` is 5 days) and remove orphan files, or storage silently grows with every rewrite.

Compaction commits race with streaming commits; Iceberg's optimistic concurrency resolves most conflicts, but compaction should target partitions the writer is not hammering, or run with partial-progress commits so a conflict loses little work.

### Initial snapshots and re-bootstrapping

A table must be loaded once and then kept current, with no gap and no double application at the handover.
Debezium's default `snapshot.mode` is `initial`: snapshot the tables, then stream from the log position recorded at snapshot start.
For a fleet that keeps adding tables, incremental snapshots are the better tool: an `execute-snapshot` signal (a row inserted into the table named by `signal.data.collection`, or a message on the signalling topic) makes the connector read the table in primary-key chunks of `incremental.snapshot.chunk.size` rows (default 1024) while streaming continues.
The connector deduplicates each chunk against log events seen during that chunk's window, so a row changed mid-snapshot is emitted with its newer value.

```mermaid
sequenceDiagram
    participant Op as Operator
    participant DB as Source DB
    participant DZ as Debezium
    participant K as Kafka
    participant FL as Flink apply
    Op->>DB: insert execute-snapshot signal for table orders
    loop for each primary-key chunk
        DZ->>DB: write low watermark, SELECT chunk by key range, write high watermark
        DZ->>DZ: drop chunk rows changed by log events between the watermarks
        DZ->>K: emit remaining chunk rows as op r
    end
    DZ->>K: streaming change events continue throughout
    K->>FL: r and c u d events, applied only if newer by source position
```

Because the apply step is "newer wins" by source position, snapshot reads and streaming changes converge regardless of interleaving.
Snapshots read from replicas where the connector supports it, are throttled per database, and are scheduled so that no more than 20 databases snapshot at once, matching the 5-hour estimate.

### Schema evolution

Debezium emits the new schema with the first event after a DDL change, and the registry checks compatibility.
Adding a nullable column is backward compatible and maps to an Iceberg `ADD COLUMN`, which is a metadata-only change.
Renames and type narrowing are not safe to auto-apply; the apply job stops that table (not the fleet), raises an incident, and a human decides between a mapped evolution and a rebuild via incremental snapshot.
Iceberg tracks columns by id, so renames and reorders do not corrupt old files, but downstream SQL that references the old name still breaks, which is why the gate sits in the pipeline; see [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md).

### Reconciliation

Lag metrics prove the pipeline is moving, not that the mirror is right.
Silent divergence comes from missed deletes, a connector restarted at the wrong offset, a bug in type mapping, or a manual fix applied to only one side.
The reconciliation service compares, per table and per key bucket, the row count and an order-independent fingerprint (XOR or sum of a row hash) computed on a source replica and on the mirror as of the same source position.
The DuckDB run below plants one wrong amount and one lost row in a 100,000-row table and compares 16 buckets:

```sql
WITH s AS (SELECT id % 16 AS bucket, count(*) AS n, bit_xor(hash(id, status, amount)) AS fp FROM source_orders GROUP BY ALL),
     l AS (SELECT id % 16 AS bucket, count(*) AS n, bit_xor(hash(id, status, amount)) AS fp FROM lake_orders GROUP BY ALL)
SELECT s.bucket, s.n AS source_rows, l.n AS lake_rows, s.fp = l.fp AS fingerprint_match
FROM s JOIN l USING (bucket)
WHERE s.fp <> l.fp OR s.n <> l.n
ORDER BY s.bucket;
```

| bucket | source_rows | lake_rows | fingerprint_match |
| ---: | ---: | ---: | :--- |
| 1 | 6250 | 6249 | false |
| 2 | 6250 | 6250 | false |

Counts alone would have caught only the lost row; the fingerprint caught the wrong amount in bucket 2, and drilling into two buckets instead of the whole table is what makes this affordable at billions of rows.
In production the hash must be computed identically on both engines (for example `md5` over a canonical string of typed columns), and the comparison must be taken at a consistent point, either a quiesced window or the source position the mirror has applied.

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Capture method | Log-based CDC | Query-based incremental extraction on `updated_at` | Catches deletes and every intermediate change with low source load; cost is connector operations and log-retention risk |
| Apply engine | Flink continuous upsert | Spark micro-batch `MERGE INTO` | Lower latency and checkpoint-aligned commits; Spark is simpler if latency of 15 to 60 minutes is fine |
| Write mode | Merge-on-read for hot tables, copy-on-write for cold | Copy-on-write everywhere | Avoids rewriting hundreds of GB per batch; cost is read amplification and a compaction service |
| Table format | Iceberg | Hudi or Delta | Multi-engine reads and a REST catalog; Hudi has more built-in CDC tooling, Delta is natural on Databricks |
| Topic layout | One topic per table | One topic per database | Independent retention, replay and schemas per table; cost is thousands of topics and partitions |
| Commit cadence | 5 minutes hot, hourly cold | 5 minutes everywhere | Cuts snapshots from 1.38 million to 168,000 per day; cost is freshness on cold tables |
| History | Separate changelog table | Time travel only | Time travel is bounded by snapshot expiry; an explicit changelog is retained as long as needed |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Connector down; PostgreSQL replication slot retains WAL and fills the disk | Slot lag in bytes, connector task state | Alert well before disk limits; heartbeats (`heartbeat.interval.ms` with an action query) advance the slot on quiet databases; runbook to drop and re-snapshot |
| Source failover loses the logical slot or binlog position | Connector errors, position gap | Re-snapshot affected tables incrementally; newer-wins apply makes overlap safe |
| Out-of-order or replayed events | Apply job counters for skipped stale events | Source-position comparison on every apply |
| Incompatible schema change | Registry rejection, apply job paused for one table | Per-table quarantine and human decision; incremental snapshot to rebuild |
| Delete files accumulate, reads slow down | Delete files per partition, query latency | Threshold-driven compaction |
| Compaction conflicts with streaming commits | Failed commit counts | Partial-progress compaction, target cold partitions, retry |
| Mirror silently diverges | Reconciliation mismatch by bucket | Drill down, re-snapshot the affected key range, root-cause before closing |
| Kafka retention shorter than an outage | Consumer lag approaching retention | Size retention for worst-case recovery; fall back to incremental snapshot |

## Interview questions

> [!question]- sd-cdc-lakehouse-why-log-based | Why use log-based CDC instead of querying tables for rows with a newer updated_at?
> Log-based CDC sees every committed change, including hard deletes, in commit order, with little load on the source.
> Query-based extraction misses deletes and intermediate updates and depends on a trustworthy `updated_at`.
> The cost is operating connectors and managing log retention on the source.

> [!question]- sd-cdc-lakehouse-ordering | How do you guarantee changes are applied in the right order per row?
> Key topics by primary key so a row's changes share a partition, and apply an event only if its source position is newer than the row's.
> Partition order alone is not enough because restarts and snapshots replay older events.
> Newer-wins by LSN or binlog position makes the apply idempotent.

> [!question]- sd-cdc-lakehouse-cow-vs-mor | When is copy-on-write the wrong choice for a CDC table?
> When updates are frequent and spread across the table.
> Random updates touch nearly every file, so each micro-batch rewrites the whole table, 500 GB per batch in the example.
> Merge-on-read writes only changed rows plus deletes and relies on compaction to bound read cost.

> [!question]- sd-cdc-lakehouse-incremental-snapshot | How do you add a large table to a running CDC pipeline without stopping replication?
> Trigger a Debezium incremental snapshot with an execute-snapshot signal.
> The connector reads the table in primary-key chunks while streaming continues and drops chunk rows changed during the chunk window.
> Newer-wins apply makes the interleaving converge.

> [!question]- sd-cdc-lakehouse-partition-trap | Why should a mirror table not be partitioned by a column that rows update?
> An update would move the row between partitions, turning an upsert into a cross-partition delete and insert.
> Iceberg's Flink upsert also requires partition source columns to be part of the equality key.
> Bucket by the primary key so each row stays in one partition.

> [!question]- sd-cdc-lakehouse-reconciliation | How do you prove the lake mirror matches the source?
> Compare per-bucket row counts and order-independent row fingerprints at a consistent source position.
> Counts miss wrong values; fingerprints catch them and localise the drift to a few buckets.
> Run it continuously and alert on mismatch rather than trusting job success.

> [!question]- sd-cdc-lakehouse-wal-growth | What happens to PostgreSQL if the Debezium connector stops for a day?
> The replication slot keeps WAL that the connector has not confirmed, so the primary's disk fills.
> Alert on slot lag in bytes and keep a runbook to drop the slot and re-snapshot if needed.
> Heartbeats advance the confirmed position on databases whose captured tables are quiet.

> [!question]- sd-cdc-lakehouse-schema-change | How should the pipeline react to a column rename in a source table?
> Pause that table, alert its owner and decide between a mapped evolution and a rebuild.
> Additive nullable columns can flow automatically because they are backward compatible.
> Renames break downstream SQL even though Iceberg's column ids keep old files readable.

## Further reading

- [Debezium PostgreSQL connector documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) - snapshot modes, incremental snapshots, replica identity and WAL management.
- [Apache Iceberg Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/) - upsert mode and equality fields.
- [Apache Iceberg configuration](https://iceberg.apache.org/docs/latest/configuration/) - write modes, file sizes and snapshot expiry defaults.
- Andreas Andreakis and Ioannis Papapanagiotou, "DBLog: A Watermark Based Change-Data-Capture Framework", arXiv 2010.12597, 2020 - the watermark technique behind chunked snapshots that interleave with streaming.
- [Case Study: Warehouse Migration to the Cloud](10-Case-Study-Warehouse-Migration-to-the-Cloud.md) - the same parity techniques applied to a migration.

## Related in the library

- [The Distinguished Engineer: Outbox, CDC and Event Sourcing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Outbox-CDC-and-Event-Sourcing.md) - CDC and the outbox pattern from the service side.
- [The Distinguished Engineer: Schema Evolution and Migration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Schema-Evolution-and-Migration.md) - schema change strategies for services and databases.
- [The Distinguished Engineer: PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md) - WAL and replication internals behind logical decoding.
