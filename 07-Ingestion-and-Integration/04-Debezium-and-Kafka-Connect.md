---
type: concept
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [change-data-capture, kafka-producers-and-consumers]
est_hours: 2.5
aliases: [Debezium, Kafka Connect, SMT, Single message transform]
sources: [Apache Kafka 4.4 documentation - Kafka Connect user guide https://kafka.apache.org/44/kafka-connect/user-guide/, Debezium documentation - releases https://debezium.io/releases/, Debezium documentation - PostgreSQL connector https://debezium.io/documentation/reference/stable/connectors/postgresql.html, Debezium documentation - MySQL connector https://debezium.io/documentation/reference/stable/connectors/mysql.html, Debezium documentation - New Record State Extraction https://debezium.io/documentation/reference/stable/transformations/event-flattening.html, Debezium documentation - Outbox Event Router https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html, Debezium documentation - Exactly-once delivery https://debezium.io/documentation/reference/stable/configuration/eos.html, KIP-298 Error Handling in Connect, Examples executed on DuckDB v2.0.1]
---

# Debezium and Kafka Connect

## TL;DR

- Kafka Connect is a framework for moving data between Kafka and other systems: a cluster of workers runs connectors, each split into tasks, with converters handling serialization and single message transforms (SMTs) handling small per-record changes.
- Debezium is a set of Connect source connectors that turn database logs (PostgreSQL WAL, MySQL binlog and others) into change-event topics, one topic per table by default.
- In distributed mode the cluster's state lives in three Kafka topics (configs, offsets, statuses), so workers are stateless and a failed worker's tasks move to another; the source position Debezium resumes from is the offset stored there.
- Most production incidents are operational: a stopped connector that makes PostgreSQL retain WAL, a purged binlog that forces a re-snapshot, a schema change the converter rejects, or offsets that need resetting.
- Debezium supports Connect's exactly-once source mode (Kafka Connect 3.3 and later), but downstream consumers should still apply events idempotently by log position.

## Learning objectives

- Explain Kafka Connect workers, connectors, tasks, converters and internal topics.
- Configure Debezium for PostgreSQL and MySQL, including the source database prerequisites.
- Use single message transforms, including record flattening and the outbox event router.
- Operate connectors: offsets, restarts, schema changes, heartbeats and failures.

## Core concepts

### Why a framework instead of custom producers

Every source-to-Kafka or Kafka-to-sink integration needs the same machinery: scale-out, fault tolerance, offset tracking, serialization, retries and a management API.
Kafka Connect provides it once, so a connector author writes only the system-specific part and an operator manages all connectors the same way.
The trade-off is another distributed system with its own failure modes, and a plugin model where connector quality varies widely.

### The moving parts

```mermaid
flowchart LR
    subgraph CC["Connect cluster, group.id connect-prod"]
      W1[Worker 1: task orders-cdc-0]
      W2[Worker 2: task s3-sink-0, task s3-sink-1]
    end
    DB[(PostgreSQL WAL)] --> W1
    W1 -->|converter + SMTs| K[(Kafka topics: shop.public.orders ...)]
    K --> W2
    W2 --> S3[(Object storage)]
    W1 -.-> CT[(connect-configs)]
    W1 -.-> OT[(connect-offsets)]
    W1 -.-> ST[(connect-status)]
    W2 -.-> CT
    W2 -.-> ST
```

- **Worker.**
  A JVM process that runs tasks.
  In distributed mode, workers sharing a `group.id` form a cluster and rebalance tasks among themselves.
  Standalone mode runs one worker with offsets in a local file and suits only development.
- **Connector.**
  A logical job with a configuration; it decides how to split work into tasks.
  A JDBC sink can run many tasks in parallel; a log-based source reads one ordered log, so parallelism comes from splitting databases across connectors, not tasks.
- **Task.**
  The unit of execution that actually moves records.
- **Converter.**
  Serializes Connect's internal records to bytes in Kafka and back: `key.converter` and `value.converter`, for example JSON (`org.apache.kafka.connect.json.JsonConverter`, with `schemas.enable` controlling whether a schema travels in every message) or Avro and Protobuf through a schema registry, see [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md).
- **Single message transform.**
  A stateless per-record function between connector and converter: rename, drop fields, route to another topic, flatten an envelope.
  Anything that needs state, joins or aggregation belongs in a stream processor, not an SMT.
- **Internal topics.**
  The Kafka 4.4 user guide lists `group.id`, `config.storage.topic`, `offset.storage.topic` and `status.storage.topic` as settings to fix before starting a distributed cluster.
  Because connector configs, source offsets and task statuses live in Kafka, workers hold no durable state.

### Debezium's place

Debezium (latest stable series 3.7 at the time of writing, 3.7.1.Final released 2026-11-06, connectors requiring Java 17 or later and Kafka Connect 3.1 or later) provides source connectors for PostgreSQL, MySQL, MariaDB, MongoDB, SQL Server, Oracle and others.
Each emits the change envelope described in [Change Data Capture](03-Change-Data-Capture.md): `before`, `after`, `source`, `op`, timestamps.
Topic names default to `<topic.prefix>.<schema>.<table>`, keys are the primary key, and a delete is followed by a tombstone (`tombstones.on.delete` defaults to `true`) so log-compacted topics can drop the key.
Debezium Server runs the same connectors without Kafka Connect, writing to sinks such as Kinesis or Pub/Sub, which is useful when Kafka is not otherwise in the stack.

### Configuring the PostgreSQL connector

Source prerequisites: `wal_level = logical`, a role with replication privileges, a publication (if using `pgoutput`) and enough `max_replication_slots` and `max_wal_senders`.
An illustrative configuration (not run here; property names verified against the Debezium 3.7 documentation):

```json
{
  "name": "shop-orders-cdc",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "orders-db.internal",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "${secrets:orders-db/password}",
    "database.dbname": "shop",
    "topic.prefix": "shop",
    "plugin.name": "pgoutput",
    "slot.name": "debezium_shop",
    "publication.name": "dbz_shop",
    "publication.autocreate.mode": "filtered",
    "table.include.list": "public.orders,public.order_lines,public.customers",
    "snapshot.mode": "initial",
    "heartbeat.interval.ms": "30000",
    "signal.data.collection": "public.debezium_signal",
    "provide.transaction.metadata": "false"
  }
}
```

Why the non-obvious settings matter:

- `plugin.name` defaults to `decoderbufs`, which needs a server-side extension; `pgoutput` ships with PostgreSQL, so set it explicitly.
- `publication.autocreate.mode` defaults to `all_tables`; the docs recommend `filtered` with `pgoutput` so the publication contains only included tables.
- `snapshot.mode` defaults to `initial` (snapshot only when no offsets exist); the documented alternatives include `always`, `initial_only`, `no_data`, `when_needed`, `configuration_based` and `custom`.
- `heartbeat.interval.ms` defaults to `0` (no heartbeats).
  On a database where the captured tables are quiet but other tables are busy, the connector has no event to confirm its position with, so the slot pins WAL that keeps growing; heartbeats (and `heartbeat.action.query`, a periodic write to a heartbeat table) let it confirm a recent LSN.
- `signal.data.collection` names the signaling table used to trigger incremental snapshots with an `execute-snapshot` row.

### Configuring the MySQL connector

MySQL must have the binary log enabled with `binlog_format = ROW` and `binlog_row_image = FULL`; GTIDs are optional but simplify failover.
The connector also needs a unique `database.server.id`, because it joins the replication topology like a replica, and a schema history topic (`schema.history.internal.kafka.topic` with `schema.history.internal.kafka.bootstrap.servers`) where it records every DDL statement with its binlog position.
On restart it replays that history to know each table's schema at the resume position.
The history topic must have exactly one partition and infinite retention; losing or truncating it means a new snapshot.
MySQL purges binlogs by age (`binlog_expire_logs_seconds`, default 2,592,000 seconds or 30 days in MySQL 8); if a connector is down longer than retention, its position is gone and it fails unless `snapshot.mode` is `when_needed`, which re-snapshots.

### Single message transforms that matter

**Flattening the envelope.**
Sinks such as JDBC or a warehouse loader usually want the row, not the envelope.
`io.debezium.transforms.ExtractNewRecordState` replaces the envelope with `after`, can append metadata as `__`-prefixed fields, and has a `delete.tombstone.handling.mode` (`tombstone` by default; `drop`, `rewrite`, `rewrite-with-tombstone` and `delete-to-tombstone` are the alternatives):

```properties
transforms=unwrap
transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
transforms.unwrap.add.fields=op,table,lsn,source.ts_ms
transforms.unwrap.delete.tombstone.handling.mode=rewrite
```

With `rewrite`, a delete becomes a record carrying the old key fields and `__deleted: true`, which a sink can turn into a soft delete.
Flatten as late as possible: if the raw envelope goes to Kafka and only the sink flattens, other consumers keep the full history and position.

**Outbox event router.**
For the transactional outbox, where services insert domain events into an outbox table in the same transaction as their state change, `io.debezium.transforms.outbox.EventRouter` turns outbox rows into events on per-aggregate topics.
By default it expects columns `id`, `aggregatetype`, `aggregateid`, `type` and `payload`, and routes to `outbox.event.${routedByValue}`, where the value comes from `aggregatetype`.
The connector should capture only the outbox table.
The pattern itself, and why it solves dual writes, is owned by The-Distinguished-Engineer and linked below.

### Errors, dead letters and delivery guarantees

Connect's error handling (KIP-298) applies to converters and transforms: `errors.tolerance=none` (default) fails the task on the first bad record, while `all` skips it.
The dead letter queue setting `errors.deadletterqueue.topic.name` is documented for sink connectors, where the bad record came from a Kafka topic and can be copied aside; source connectors such as Debezium have no equivalent, so a record the converter cannot serialize stops the connector.
That is usually what you want for CDC: skipping a change silently corrupts the target.

Delivery is at least once by default.
Kafka Connect 3.3 added exactly-once source support (KIP-618), enabled per worker with `exactly.once.source.support=enabled` in distributed mode and per connector with `exactly.once.support=required`.
Debezium documents support for its MariaDB, MongoDB, MySQL, Oracle, PostgreSQL and SQL Server connectors, and also notes that it adds no deduplication of its own and that the correctness of Kafka transactions has not been comprehensively verified.
Treat exactly-once source mode as a reduction in duplicates, not a reason to drop idempotent apply logic downstream.

### Operating connectors

The Connect REST API is the control plane.
The commands below are illustrative; the endpoints are from the Kafka 4.4 user guide.

```bash
# status of the connector and each task
curl -s http://connect:8083/connectors/shop-orders-cdc/status

# restart only what failed, connector and tasks
curl -s -X POST "http://connect:8083/connectors/shop-orders-cdc/restart?includeTasks=true&onlyFailed=true"

# inspect, then reset offsets: the connector must be stopped first
curl -s http://connect:8083/connectors/shop-orders-cdc/offsets
curl -s -X PUT http://connect:8083/connectors/shop-orders-cdc/stop
curl -s -X DELETE http://connect:8083/connectors/shop-orders-cdc/offsets
curl -s -X PUT http://connect:8083/connectors/shop-orders-cdc/resume
```

| Symptom | Likely cause | Action |
| :--- | :--- | :--- |
| Source disk filling, `pg_replication_slots` shows a large retained WAL | Connector stopped or failing, or quiet captured tables with no heartbeat | Fix and restart quickly; enable heartbeats; cap retention with `max_slot_wal_keep_size`; see [Database Replication for Analytics](08-Database-Replication-for-Analytics.md) |
| Task FAILED with a converter or schema error | Incompatible schema change, or a type the converter cannot map | Fix the registry compatibility or column type, then restart failed tasks |
| MySQL connector fails on start: position not found | Binlog purged while the connector was down | Re-snapshot (`when_needed` or a new connector), then raise binlog retention |
| Duplicates downstream after a restart | Normal at-least-once replay from the last committed offset | Idempotent apply by log position |
| Connector deleted and recreated, slot still exists | Slots outlive connectors | Drop the old slot deliberately, or it pins WAL forever |
| New table added to `table.include.list` has no history | Streaming starts from now for the new table | Send an `execute-snapshot` signal for that table |

Two habits prevent most incidents: alert on retained WAL or binlog lag at the source, not only on Kafka consumer lag, and treat connector configuration as code deployed through the REST API from version control.

### Failover of the source database

Before PostgreSQL 17, a logical replication slot was never copied to physical standbys (PostgreSQL 16 allows decoding on a standby, but only from a slot created there), so after failover to a replica the connector had no slot at its position and needed a new snapshot.
PostgreSQL 17 added failover-enabled logical slots that are synchronized to standbys (`sync_replication_slots` and `synchronized_standby_slots`), and the Debezium PostgreSQL connector exposes this as `slot.failover` (default `false`).
On managed services, check whether the provider supports slot synchronization before relying on it.

## Worked examples

### Example 1: reading Debezium envelopes in the warehouse

A common landing pattern writes the raw JSON envelopes (JSON converter with `schemas.enable=false`) to object storage and flattens them in SQL, which keeps the full history and the log position.
These four records are a snapshot read, an update and a delete from one transaction, and the tombstone that follows the delete:

```json
{"key":{"id":1},"value":{"before":null,"after":{"id":1,"email":"ann@x.io","tier":"free"},"source":{"connector":"postgresql","name":"shop","snapshot":"true","schema":"public","table":"customers","txId":750,"lsn":24023128,"ts_ms":1772355600000},"op":"r","ts_ms":1772355601000}}
{"key":{"id":1},"value":{"before":null,"after":{"id":1,"email":"ann@x.io","tier":"pro"},"source":{"connector":"postgresql","name":"shop","snapshot":"false","schema":"public","table":"customers","txId":754,"lsn":24023400,"ts_ms":1772359200000},"op":"u","ts_ms":1772359200150}}
{"key":{"id":2},"value":{"before":{"id":2,"email":null,"tier":null},"after":null,"source":{"connector":"postgresql","name":"shop","snapshot":"false","schema":"public","table":"customers","txId":754,"lsn":24023512,"ts_ms":1772359200000},"op":"d","ts_ms":1772359200151}}
{"key":{"id":2},"value":null}
```

The update has `before: null` and the delete's `before` has only the key populated, which is what the default `REPLICA IDENTITY` produces.

```sql
SELECT key.id AS id,
       value.op AS op,
       value.source.lsn AS lsn,
       value.source.txId AS tx_id,
       coalesce(value.after.email, value.before.email) AS email,
       value.after.tier AS tier,
       make_timestamp(value.source.ts_ms * 1000) AS committed_at,
       value.ts_ms - value.source.ts_ms AS capture_lag_ms,
       value IS NULL AS is_tombstone
FROM read_json('dbz.jsonl', format = 'newline_delimited')
ORDER BY lsn NULLS LAST, id;
```

| id | op | lsn | tx_id | email | tier | committed_at | capture_lag_ms | is_tombstone |
| ---: | :--- | ---: | ---: | :--- | :--- | :--- | ---: | :--- |
| 1 | r | 24023128 | 750 | ann@x.io | free | 2026-03-01 09:00:00 | 1000 | false |
| 1 | u | 24023400 | 754 | ann@x.io | pro | 2026-03-01 10:00:00 | 150 | false |
| 2 | d | 24023512 | 754 | NULL | NULL | 2026-03-01 10:00:00 | 151 | false |
| 2 | NULL | NULL | NULL | NULL | NULL | NULL | NULL | true |

Ran on DuckDB v2.0.1.
`value.ts_ms - value.source.ts_ms` is the capture lag (commit to connector processing), a first-class metric for CDC health.
Tombstones carry no position and should be filtered out of warehouse loads; they exist for Kafka log compaction.
Applying these rows to SCD1 and SCD2 tables is Example 1 of [Change Data Capture](03-Change-Data-Capture.md).

### Example 2: adding a table to a running connector

The team adds `public.refunds` to `table.include.list`.
Streaming picks up new changes to refunds immediately, but the table's existing rows are not in Kafka.
The fix is an incremental snapshot through the signaling table, which runs in chunks while streaming continues:

```sql
INSERT INTO public.debezium_signal (id, type, data)
VALUES ('add-refunds-2026-03-01', 'execute-snapshot',
        '{"data-collections": ["public.refunds"], "type": "incremental"}');
```

Shown for illustration; the signal table and payload shape follow the Debezium signaling documentation.
Consumers see `op = r` events for existing refunds interleaved with live `c`, `u` and `d` events, and position-based apply logic handles the interleaving.

### Example 3: estimating the WAL a stopped connector pins

A PostgreSQL primary writes 12 GB of WAL per hour at peak, and the CDC connector's worker group loses quorum on Friday evening.
If nobody notices until Monday morning, about 60 hours later, the slot retains roughly $12 \times 60 = 720$ GB of WAL.
That fills a 500 GB data volume after about $500 / 12 \approx 41.7$ hours, so the outage of an analytics component would take down the primary on Sunday.
Alert on retained WAL per slot well below free disk, and decide in advance whether `max_slot_wal_keep_size` should sacrifice the slot (forcing a re-snapshot) to protect the primary.

## Pitfalls

- Leaving `plugin.name` at its default and discovering the `decoderbufs` extension is not installed on a managed database.
- No heartbeats on a database where captured tables are quiet, so WAL grows even though the connector is healthy.
- Deleting a connector without dropping its replication slot.
- Partitioning, compacting or expiring the MySQL schema history topic.
- Using `ExtractNewRecordState` on the only copy of the stream, throwing away `before`, `op` and log position that other consumers need.
- Setting `errors.tolerance=all` on a CDC source and silently dropping changes.
- Scaling a log-based source by raising `tasks.max` instead of splitting databases across connectors.
- Monitoring only Kafka consumer lag, not source-side log retention and capture lag.
- Treating exactly-once source mode as permission to skip idempotent apply logic.

## Interview questions

> [!question]- ingest-dbz-connect-parts | Name the components of Kafka Connect and what each does.
> Workers are processes that run tasks; connectors are configured jobs that split work into tasks; tasks move the records.
> Converters serialize records to and from Kafka bytes, and SMTs apply stateless per-record changes.
> In distributed mode, configs, offsets and statuses live in three Kafka topics, so workers are stateless.

> [!question]- ingest-dbz-heartbeat | A Debezium PostgreSQL connector is healthy but the source's WAL keeps growing. What is the likely cause and fix?
> The captured tables are quiet while other tables are busy, so the connector has no event with which to confirm a recent LSN and the slot pins WAL.
> Enable `heartbeat.interval.ms`, and `heartbeat.action.query` for a periodic write, so the confirmed position advances.

> [!question]- ingest-dbz-mysql-history | Why does the Debezium MySQL connector need a schema history topic, and how must it be configured?
> Binlog row events do not carry full table definitions, so the connector records every DDL with its binlog position and replays it on restart to know the schema at the resume point.
> The topic needs one partition and must never be truncated or expire.

> [!question]- ingest-dbz-binlog-purged | A MySQL connector was down for six weeks and now fails on start. Why, and what are the options?
> Its binlog position was purged; MySQL 8 expires binlogs after 30 days by default.
> Re-snapshot, either with `snapshot.mode=when_needed` or a new connector, then raise binlog retention above the longest plausible outage.

> [!question]- ingest-dbz-unwrap | What does ExtractNewRecordState do, and where should it run?
> It replaces the change envelope with the `after` row, optionally adds metadata fields and rewrites deletes.
> Run it at the sink side so the Kafka topic keeps the full envelope, including `before`, `op` and log position, for other consumers.

> [!question]- ingest-dbz-dlq | Why is a dead letter queue not a safety net for Debezium source connectors?
> Connect's DLQ setting is a sink-connector feature, so a source record that fails conversion stops the task.
> For CDC that is desirable: skipping a change silently corrupts every target.

> [!question]- ingest-dbz-eos | Does enabling exactly-once source support remove the need for idempotent CDC consumers?
> No.
> It reduces duplicates written by Connect, but Debezium adds no deduplication of its own, and consumers and sinks can still replay.
> Apply by log position regardless.

> [!question]- ingest-dbz-new-table | You add a table to table.include.list. Why is its history missing, and how do you backfill it?
> Streaming only captures changes from now on for the new table.
> Trigger an incremental snapshot by inserting an `execute-snapshot` signal naming the table; it runs in chunks while streaming continues.

## Further reading

- Apache Kafka documentation, [Kafka Connect user guide](https://kafka.apache.org/44/kafka-connect/user-guide/) - distributed mode, REST API, error handling and exactly-once source support.
- Debezium documentation, [PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) and [MySQL connector](https://debezium.io/documentation/reference/stable/connectors/mysql.html) - setup and every property used here.
- Debezium documentation, [New Record State Extraction](https://debezium.io/documentation/reference/stable/transformations/event-flattening.html) and [Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html).
- Debezium documentation, [Exactly-once delivery](https://debezium.io/documentation/reference/stable/configuration/eos.html) - supported connectors and caveats.
- [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) - the broker side of running these topics.

## Related in the library

- [The-Distinguished-Engineer: Transactional Outbox Pattern](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Transactional-Outbox-Pattern-Solving-Dual-Writes-Between-DB-and-Events.md) - the outbox pattern and a Debezium event router relay in an application context.
