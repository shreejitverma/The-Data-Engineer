---
type: concept
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [change-data-capture]
est_hours: 1.5
aliases: [Zero-ETL, Read replica extraction, Replication slots, Logical replication]
sources: [PostgreSQL 19 documentation - Replication settings https://www.postgresql.org/docs/current/runtime-config-replication.html, PostgreSQL documentation - pg_replication_slots https://www.postgresql.org/docs/current/view-pg-replication-slots.html, PostgreSQL 13 release notes https://www.postgresql.org/docs/13/release-13.html, PostgreSQL 16 release notes https://www.postgresql.org/docs/16/release-16.html, PostgreSQL 17 release notes https://www.postgresql.org/docs/17/release-17.html, Amazon Redshift Management Guide - Zero-ETL integrations https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl-using.html, Amazon Redshift Management Guide - Zero-ETL considerations https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl.reqs-lims.html, Microsoft Fabric documentation - Mirroring overview https://learn.microsoft.com/en-us/fabric/mirroring/overview, Google Cloud documentation - Datastream overview https://docs.cloud.google.com/datastream/docs/overview, Databricks documentation - Lakeflow Connect https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/, Examples executed on PostgreSQL 18.7]
---

# Database Replication for Analytics

## TL;DR

- Analytics must never be the reason a production database slows down or runs out of disk; replication exists so you can read without touching the primary's critical path.
- A physical read replica is the cheapest way to offload extraction queries, but long analytical queries conflict with replay on a hot standby, and the two knobs that resolve it trade query cancellations against replica lag or primary bloat.
- Logical replication and log-based CDC stream row changes, but every logical slot makes the primary retain WAL until the consumer confirms it; an abandoned slot can fill the primary's disk.
- Cap slot retention (`max_slot_wal_keep_size`, PostgreSQL 13 and later; `idle_replication_slot_timeout`, PostgreSQL 18), alert on retained WAL per slot, and decide in advance that a lost slot means a re-snapshot rather than a primary outage.
- Zero-ETL integrations (Aurora and RDS to Redshift, Fabric mirroring, Datastream to BigQuery, Lakeflow Connect) are managed CDC: they remove pipeline code, not the need to monitor freshness, primary keys, unsupported types, and source-side log retention.

## Learning objectives

- Use logical replication and read replicas for analytics extraction, and explain their costs on the primary.
- Explain zero-ETL integrations and their trade-offs.
- Avoid overloading production databases with extraction.
- Handle replication slots and WAL retention risks.

## Core concepts

### The problem: reading a database that is busy serving users

An OLTP primary is sized and tuned for short transactions.
A nightly `SELECT * FROM orders` competes for buffer cache, I/O and CPU, may hold a snapshot that delays vacuum, and in the worst case takes locks that block writers.
Replication moves analytical reads elsewhere.
How physical and logical replication work inside PostgreSQL and MySQL is owned by The-Distinguished-Engineer; this note covers what changes when the consumer is an analytics pipeline.

```mermaid
flowchart LR
    P[(Primary)] -->|physical WAL stream| R[(Hot standby read replica)]
    P -->|logical slot| C[CDC connector or subscriber]
    P -->|managed log reader| Z[Zero-ETL or mirroring service]
    R --> E[Batch extraction queries]
    C --> K[(Kafka or lake raw tables)]
    Z --> W[(Warehouse or lakehouse tables)]
```

### Option 1: extract from a physical read replica

A streaming physical replica replays the primary's WAL byte for byte and serves read-only queries (a hot standby).
Pointing extraction at it removes query load from the primary at no extra licensing cost.
The catch is **query conflicts**.
When the primary vacuums away row versions that a long replica query still needs, replay on the replica must either wait or cancel the query.
PostgreSQL's knobs:

| Setting (default) | Effect | Cost |
| :--- | :--- | :--- |
| `max_standby_streaming_delay` (30 s) | Replay waits up to this long for conflicting queries before cancelling them | Larger values let long queries finish but let the replica fall behind |
| `hot_standby_feedback` (`off`) | The replica tells the primary which rows its queries still need, so the primary does not vacuum them | No cancellations, but long replica queries cause table bloat on the primary |

Neither is free, which is why a dedicated analytics replica with a generous streaming delay is common: its lag is acceptable for batch extraction, and it never feeds the primary's bloat.
Large extractions on any replica should be chunked by primary key, so each query is short and a cancellation retries one chunk instead of the whole table.
A physical replica is also an all-or-nothing copy: every database and table, same version, same schema, so you cannot filter or transform on the way.

### Option 2: logical replication and CDC

Logical replication decodes WAL into row changes for selected tables, which a subscriber (another PostgreSQL) or a CDC connector consumes, see [Change Data Capture](03-Change-Data-Capture.md) and [Debezium and Kafka Connect](04-Debezium-and-Kafka-Connect.md).
It allows filtering by table, cross-version targets and non-PostgreSQL destinations.
PostgreSQL 16 added logical decoding on standbys, so the decoding work can move off the primary, though the standby's slots then depend on the standby staying healthy.
PostgreSQL 17 added failover-enabled logical slots that are synchronized to physical standbys (`sync_replication_slots`, `synchronized_standby_slots` and a `failover` option on the slot), so a primary failover no longer has to mean a full re-snapshot.

### Replication slots and the WAL they pin

A replication slot is the primary's promise not to discard WAL that a consumer has not yet confirmed.
That promise has no upper bound by default: `max_slot_wal_keep_size` defaults to `-1`, meaning a slot "may retain an unlimited amount of WAL files".
If the consumer stops (a failed connector, a deleted pipeline whose slot nobody dropped, a subscriber that is down for a weekend), WAL accumulates until the primary's disk is full and the database stops accepting writes.
Example 1 demonstrates the full cycle.

The `pg_replication_slots` view reports the risk: `wal_status` is `reserved` while retained WAL fits in `max_wal_size`, `extended` beyond that, `unreserved` when the slot is about to lose required files, and `lost` once it is unusable.
`safe_wal_size` shows how many bytes can still be written before the slot is lost (NULL when no cap is set), and `inactive_since` (PostgreSQL 17) shows how long a slot has had no consumer.

The defenses, from most to least important:

1. **Alert** on retained WAL per slot (`pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)`) and on inactive slots, with thresholds well below free disk.
2. **Cap** retention with `max_slot_wal_keep_size`, accepting that a slot over the cap is invalidated and its consumer must re-snapshot.
   That is the right trade: the analytics pipeline pays for its own outage, not the product.
3. **Expire idle slots** with `idle_replication_slot_timeout` (PostgreSQL 18, default `0`, disabled), which invalidates slots that have had no consumer for the configured time.
4. **Own slots.**
   Every slot has a named owner and is dropped when its pipeline is decommissioned.
5. **Keep confirming.**
   A healthy consumer on quiet tables must still advance its confirmed position, which is what Debezium heartbeats are for.

MySQL has the mirror-image risk: the binlog is retained by age (`binlog_expire_logs_seconds`), not by consumer, so a consumer that is down longer than retention silently loses its position and must re-snapshot.
The primary is safe; the pipeline is not.

### Option 3: zero-ETL and managed mirroring

Cloud vendors now package "log-based CDC plus a managed apply into the warehouse" as a product.
As of December 2026:

| Service | Sources and target | What it is |
| :--- | :--- | :--- |
| Amazon Redshift zero-ETL integrations | Aurora MySQL and PostgreSQL, RDS for MySQL, PostgreSQL and Oracle, DynamoDB, several SaaS applications and self-managed databases, into Redshift | Initial load then continuous replication into a read-only destination database |
| Microsoft Fabric mirroring | Azure SQL, Azure PostgreSQL, Cosmos DB, Snowflake, BigQuery, SQL Server, Oracle and others, into OneLake | Continuous replication into Delta tables, with a SQL analytics endpoint |
| Google Datastream | MySQL, PostgreSQL, Oracle and other databases, into BigQuery or Cloud Storage | Serverless CDC and replication service |
| Databricks Lakeflow Connect | SaaS applications and databases including MySQL, PostgreSQL and SQL Server | Managed ingestion pipelines; database connectors use an ingestion gateway and CDC |

The value is real: no connector to run, an initial load handled for you, and freshness measured in seconds to minutes.
The constraints are where the engineering moves to.
For Redshift zero-ETL the documentation lists, among others: source tables must have a primary key or they are not replicated; the destination database is read-only; no transformations happen in flight; values longer than Redshift's 65,535-byte `VARCHAR` put the table into a failed state unless `TRUNCATECOLUMNS` is set; integrations are limited to 50 per target warehouse; DynamoDB sources have a minimum latency of 15 minutes and application sources 1 hour; and some resize and restore operations trigger a full resync during which tables are not queryable by default.
Fabric mirroring advertises free replication compute and a free storage allowance per capacity unit, but requires a running capacity, and mirrored tables vacuum old files on a short default retention, which limits time travel.

The trade-off to state in an interview: zero-ETL removes pipeline code and operational toil for the ingestion step, but it couples you to one vendor's source and target pair, hides the replication slot or log reader you still depend on, and gives you less control over filtering, masking, schema evolution and history than a CDC pipeline you own.
It is a strong default for "replicate this OLTP database into our warehouse" on a single cloud, and a poor fit when you need to land into an open lakehouse, fan out to many consumers, or transform before data lands.

### Protecting the primary when you must read it directly

Sometimes there is no replica and no log access.
Then extraction must be a polite guest:

- Read through a dedicated role with `statement_timeout` and a low connection limit.
- Chunk by primary key range (`WHERE id > :last AND id <= :last + 50000`), never `OFFSET`, so each query is short and uses the index.
- Schedule outside peak hours and throttle between chunks; measure the primary's latency during extraction rather than guessing.
- Use incremental windows on an indexed `updated_at`, see [Full and Incremental Loads](02-Full-and-Incremental-Loads.md).
- Avoid long-lived transactions or snapshots on the primary; they hold back vacuum for every table.

## Worked examples

### Example 1: an abandoned slot pins WAL until it is capped

This ran on PostgreSQL 18.7 configured with `wal_level = logical` and `max_wal_size = 64MB`.
A logical slot named `dbz_demo` exists but no consumer reads it, as after a CDC connector is deleted without dropping its slot.

```sql
CREATE TABLE wal_burner (id bigint, payload text);
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots;
```

| slot_name | active | wal_status | retained_wal |
| :--- | :--- | :--- | :--- |
| dbz_demo | f | reserved | 46 kB |

After one million 200-byte inserts and a checkpoint:

```sql
INSERT INTO wal_burner SELECT g, repeat('x', 200) FROM generate_series(1, 1000000) g;
CHECKPOINT;
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal,
       safe_wal_size
FROM pg_replication_slots;
```

| slot_name | active | wal_status | retained_wal | safe_wal_size |
| :--- | :--- | :--- | :--- | :--- |
| dbz_demo | f | extended | 260 MB | NULL |

The slot now holds 260 MB in this run, four times `max_wal_size`, so `wal_status` is `extended`, and `safe_wal_size` is NULL because no cap is configured: retention is unbounded.
Now cap it and keep writing:

```sql
ALTER SYSTEM SET max_slot_wal_keep_size = '64MB';
SELECT pg_reload_conf();
INSERT INTO wal_burner SELECT g, repeat('y', 200) FROM generate_series(1, 300000) g;
CHECKPOINT;
SELECT slot_name, active, wal_status, invalidation_reason FROM pg_replication_slots;
```

| slot_name | active | wal_status | invalidation_reason |
| :--- | :--- | :--- | :--- |
| dbz_demo | f | lost | wal_removed |

At the next checkpoint PostgreSQL removed the WAL beyond the cap and invalidated the slot.
The primary is safe; the consumer, if it ever returns, must start with a new slot and a new snapshot.
That is the outcome to choose deliberately, with an alert long before the cap is reached.

### Example 2: a monitoring query for every slot

```sql
SELECT slot_name, slot_type, active, wal_status, inactive_since,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal,
       pg_size_pretty(safe_wal_size) AS headroom_before_lost
FROM pg_replication_slots
ORDER BY pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) DESC NULLS LAST;
```

Shown without output; run it on a schedule and alert when `retained_wal` crosses a fraction of free disk, when `wal_status` leaves `reserved`, or when `inactive_since` is older than the consumer's expected restart time.
Column availability depends on version: `inactive_since` needs PostgreSQL 17 or later.

### Example 3: choosing an option

A product team runs Aurora PostgreSQL; analytics lives in Redshift; the requirement is data within 15 minutes and no impact on checkout latency.
A zero-ETL integration meets latency, avoids running connectors and keeps reads off the primary's query path, provided every replicated table has a primary key and no text column exceeds the `VARCHAR` limit.
If the same company later needs the data in an open lakehouse for ML and in Kafka for services, a Debezium pipeline becomes the better hub, because one stream can feed many consumers while zero-ETL feeds one target.

## Pitfalls

- Running long extraction queries on a hot standby with default settings, then retrying cancelled queries from scratch all night.
- Enabling `hot_standby_feedback` on a reporting replica and bloating the primary's tables.
- Leaving `max_slot_wal_keep_size` at unlimited with no retained-WAL alert.
- Deleting a CDC pipeline without dropping its slot.
- Assuming MySQL binlog retention will wait for your consumer.
- Treating zero-ETL as monitoring-free: tables silently stuck in a failed or resync state still need freshness checks.
- Adopting zero-ETL without checking for tables without primary keys and oversized values.
- Extracting from the primary with `OFFSET` pagination or one long transaction.

## Interview questions

> [!question]- ingest-repl-hot-standby | Why do long analytical queries on a PostgreSQL hot standby get cancelled, and what are the fixes?
> Replay of the primary's vacuum removes row versions the query still needs, so replay must wait or cancel it.
> Raising `max_standby_streaming_delay` lets queries finish at the cost of replica lag; `hot_standby_feedback` prevents cancellations at the cost of bloat on the primary.
> Chunk extraction queries so each one is short.

> [!question]- ingest-repl-slot-risk | How can an analytics pipeline take down a PostgreSQL primary?
> An unconsumed logical replication slot makes the primary retain WAL indefinitely by default.
> If the consumer is down long enough, the primary's disk fills and it stops accepting writes.

> [!question]- ingest-repl-slot-cap | What does max_slot_wal_keep_size trade off?
> It bounds the WAL a slot can retain, protecting the primary's disk.
> A slot that exceeds it is invalidated, so its consumer must re-snapshot.
> That moves the cost of a pipeline outage onto the pipeline, which is the right direction.

> [!question]- ingest-repl-mysql-binlog | How does the MySQL failure mode for a stalled CDC consumer differ from PostgreSQL's?
> MySQL expires binlogs by age regardless of consumers, so the primary is safe but a long-stalled consumer loses its position and must re-snapshot.
> PostgreSQL retains WAL for the slot, so the consumer is safe and the primary's disk is at risk.

> [!question]- ingest-repl-zero-etl | What does a zero-ETL integration remove, and what does it not?
> It removes connector code, initial-load logic and pipeline operations for one source-target pair.
> It does not remove primary-key and type constraints, freshness monitoring, resync events or vendor coupling, and it offers little control over filtering, masking or fan-out.

> [!question]- ingest-repl-polite-extraction | How do you extract from a production primary when no replica or log access exists?
> Use a limited role with a statement timeout, chunk by primary-key ranges, run off-peak with throttling, read incrementally on an indexed column, and avoid long transactions that block vacuum.

> [!question]- ingest-repl-failover-slots | Why was database failover painful for logical replication consumers, and what changed in PostgreSQL 17?
> Before PostgreSQL 17, logical slots were never synchronized to physical standbys (PostgreSQL 16 allows decoding on a standby, but from that standby's own slot), so after failover the promoted server had no slot at the consumer's position and the consumer needed a new snapshot.
> PostgreSQL 17 can synchronize failover-enabled logical slots to standbys, so consumers can continue from the promoted standby.

## Further reading

- PostgreSQL documentation, [Replication settings](https://www.postgresql.org/docs/current/runtime-config-replication.html) - slot limits, standby delays and feedback.
- PostgreSQL documentation, [pg_replication_slots](https://www.postgresql.org/docs/current/view-pg-replication-slots.html) - every column used for monitoring here.
- Amazon Redshift Management Guide, [Zero-ETL integrations](https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl-using.html) and [considerations](https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl.reqs-lims.html).
- Microsoft Fabric documentation, [Mirroring overview](https://learn.microsoft.com/en-us/fabric/mirroring/overview).
- [OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md) - why analytical reads hurt transactional engines.

## Related in the library

- [The-Distinguished-Engineer: PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md) - physical and logical replication internals and replication lag.
- [The-Distinguished-Engineer: MySQL and InnoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MySQL-and-InnoDB.md) - binlog formats and replica topologies.
