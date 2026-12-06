---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [how-a-database-works, full-and-incremental-loads]
est_hours: 3
aliases: [CDC, Log-based CDC, Change data capture]
sources: [Debezium documentation - PostgreSQL connector https://debezium.io/documentation/reference/stable/connectors/postgresql.html, PostgreSQL documentation - Logical Decoding https://www.postgresql.org/docs/current/logicaldecoding.html, Andreakis and Papapanagiotou - DBLog - A Watermark Based Change-Data-Capture Framework (arXiv 2010.12597 2020), Kleppmann - Designing Data-Intensive Applications ch. 11, Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# Change Data Capture

## TL;DR

- Change data capture (CDC) turns every insert, update and delete in a source database into an ordered stream of change events, so the target can follow the source without full reloads.
- Query-based CDC polls with timestamps and misses deletes and late commits; trigger-based CDC captures everything but taxes every source write; log-based CDC reads the database's own commit log and is the default for production.
- A CDC pipeline starts with a snapshot of existing rows and must hand off to the stream at exactly the log position the snapshot represents, or rows are lost or doubled.
- Order is guaranteed per source log, not per topic partition or consumer: key events by primary key, carry the log position, and apply "highest position wins" so redeliveries and reordering are harmless.
- Applying CDC to a warehouse means deduplicating to the latest event per key for SCD1, or turning the event sequence into validity intervals for SCD2, and handling deletes explicitly.

## Learning objectives

- Compare query-based, trigger-based and log-based CDC on completeness, source impact and operability.
- Explain initial snapshots, incremental snapshots and their consistency with the change stream.
- Preserve ordering and transactional boundaries in CDC pipelines.
- Apply CDC events to a target as SCD1 or SCD2 tables, including deletes.

## Core concepts

### Why CDC

[Full and Incremental Loads](02-Full-and-Incremental-Loads.md) showed what a timestamp watermark cannot see: transactions that commit late, ties at the boundary, skewed clocks and hard deletes.
Every one of those is a symptom of reading table state instead of the history of changes.
The database already keeps that history, in commit order, for its own crash recovery and replication: the write-ahead log in PostgreSQL, the binary log in MySQL, the redo log in Oracle and the transaction log in SQL Server.
CDC reads it.
The dual-write problem and the transactional outbox, where an application needs a database write and an event to agree, are covered in The-Distinguished-Engineer and linked below; this note is about replicating table changes into analytical systems.

### Three ways to capture changes

| Method | How it works | Sees deletes | Sees every intermediate update | Source impact | Typical tools |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Query-based | Poll `WHERE updated_at > watermark` | No | No, only the state at poll time | A query per poll; indexes on the timestamp | Custom jobs, many managed connectors in "cursor" mode |
| Trigger-based | Triggers write each change to a shadow table, which is polled | Yes | Yes | Extra write inside every source transaction | Legacy replication, some SQL Server and Oracle setups |
| Log-based | Decode the commit log through a replication interface | Yes | Yes, in commit order | Reading the log; log retention while the reader is behind | Debezium, managed CDC services, native logical replication |

Log-based CDC wins on completeness and source impact, which is why it is the default.
Its costs are operational: you need replication privileges and log settings (`wal_level = logical` in PostgreSQL, row-based binlog in MySQL), and a stalled reader makes the source retain log segments until disk fills, which [Database Replication for Analytics](08-Database-Replication-for-Analytics.md) covers in detail.

### What a log-based change event contains

A change event describes one row change: the operation, the row before and after, and where in the log it came from.
Debezium, the most common open-source CDC engine (see [Debezium and Kafka Connect](04-Debezium-and-Kafka-Connect.md)), uses an envelope with `op` values `c` (create), `u` (update), `d` (delete), `r` (read, emitted during snapshots), `t` (truncate) and `m` (message), plus `before`, `after`, a `source` block with the log position and commit time, and processing timestamps.

What `before` contains depends on the source.
In PostgreSQL it is controlled per table by `REPLICA IDENTITY`: with the default, an update carries no old row image and a delete carries only the primary key; with `FULL`, both carry every old column.
Example 2 shows this directly from the server.
You need `FULL` when the target must know old values, for example to retract an aggregate, and it costs extra WAL volume for every update and delete on that table.
Tables without a primary key under the default identity cannot produce usable update and delete events, so give every replicated table a primary key.

### Snapshot plus stream

A new CDC pipeline has a problem: the log only contains recent changes, while the target needs every existing row.
So it first takes a snapshot of current table contents, then streams changes.
The hand-off must be exact.

```mermaid
sequenceDiagram
    participant DB as Source database
    participant C as CDC connector
    participant T as Target
    C->>DB: create replication slot, note log position P
    C->>DB: read tables in one transaction consistent with P
    DB-->>C: existing rows
    C->>T: snapshot events (op = r)
    C->>DB: stream changes after P
    DB-->>C: committed changes in log order
    C->>T: change events (op = c, u, d)
```

If the snapshot reflects a state later than the stream's start position, changes in between appear twice; if earlier, they are lost.
Debezium's default snapshot runs inside a transaction, records the log position, and then streams from that point, so the two halves line up.

The classic snapshot has two operational problems on large tables.
It holds a long transaction open, which in PostgreSQL delays vacuum of dead rows across the database, and it is all-or-nothing, so a failure hours in means starting over.
**Incremental snapshots**, based on Netflix's DBLog design (Andreakis and Papapanagiotou, 2020), fix both.
The connector reads the table in primary-key chunks while streaming continues.
Around each chunk it writes a low and a high watermark into a signaling table, so both markers appear in the log.
Any streamed change for a key in the chunk that lands between the watermarks supersedes the chunk's snapshot copy of that row, which the connector then drops.
The result is consistent without a long transaction, resumable at chunk granularity, and triggerable on demand: in Debezium you insert an `execute-snapshot` signal row naming the tables, which is how you backfill a newly added table or re-snapshot one after a schema problem.

### Ordering and transaction boundaries

The source log is totally ordered.
Everything downstream can reorder it:

- Kafka preserves order only within a partition, so CDC topics are keyed by primary key, which keeps all events of one row in one partition.
  Events for different rows, even in the same transaction, can be consumed in any interleaving.
- Connectors deliver at least once.
  After a crash they resume from the last committed offset and replay some events.
- Multiple tables become multiple topics, so a consumer sees an order line before its order header if it reads the line topic faster.

The defense is to carry the log position (LSN in PostgreSQL, binlog file and position or GTID in MySQL) in every event and make the apply logic order-independent: for each key keep the event with the highest position, and never let a lower position overwrite a higher one.
That makes redelivery and per-key reordering harmless, as Example 1 shows.

When consumers need whole transactions, for example to avoid exposing an order without its lines, the connector can emit transaction metadata.
Debezium's `provide.transaction.metadata` (default `false`) adds a `transaction` block to each event and writes BEGIN and END markers, with per-table event counts, to a `<topic.prefix>.transaction` topic.
A consumer buffers events until it has seen every event the END marker promises, then applies them together.
This is costly and rarely necessary for analytics, where eventually consistent micro-batches are acceptable; reserve it for targets that serve transactional reads.

### Applying CDC to an analytical target

Analytical engines are bad at row-by-row updates, so CDC is applied in micro-batches: land raw events append-only, then periodically merge them into modeled tables.

```mermaid
flowchart LR
    K[CDC topic] --> R[(Raw change log, append-only)]
    R --> D[Latest event per key by log position]
    D --> S1[(SCD1 current-state table via MERGE)]
    R --> V[Versions with validity intervals]
    V --> S2[(SCD2 history table)]
```

- **SCD1 (current state).**
  Take the latest event per key by log position, then `MERGE`: delete on `d`, update on `c`, `u` or `r` when the incoming position is newer, insert when missing.
- **SCD2 (history).**
  Every event is a version; the next event's commit time for the same key closes the previous version, and a delete closes the last one without opening a new one.
  [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) owns the SCD types and as-of queries.
- **Deletes.**
  Decide per table whether a delete removes the row, sets a soft-delete flag or closes an interval.
  Compacted Kafka topics also need the tombstone that follows a delete so old values of the key can be removed.
- **Raw log retention.**
  Keep the raw change log; it lets you rebuild either target with corrected logic, and it is the audit trail.

The end-to-end design, including compaction of merge-on-read tables and reconciliation, is the subject of [Case Study: CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md).

### Schema changes

DDL is a change too, and log-based CDC handles it unevenly.
PostgreSQL logical decoding does not emit DDL at all (Example 2's `ALTER TABLE` produced an empty transaction), so connectors detect new columns from the relation metadata sent with the next row change.
MySQL connectors parse DDL from the binlog and keep a schema history.
Either way, additive changes (new nullable column) flow through, while renames, type narrowing and dropped columns need a coordinated plan; see [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md).

## Worked examples

### Example 1: applying an out-of-order, duplicated change feed

A loader received these events for table `customers`; `lsn` is the source log position and `arrival` is the order the loader saw them.
The update at LSN 120 arrived after the one at LSN 160, and LSN 140 was redelivered.

| arrival | lsn | op | id | email | tier |
| ---: | ---: | :--- | ---: | :--- | :--- |
| 1 | 100 | r | 1 | ann@x.io | free |
| 2 | 100 | r | 2 | bob@x.io | free |
| 3 | 160 | u | 1 | ann@y.io | pro |
| 4 | 140 | c | 3 | cy@x.io | free |
| 5 | 120 | u | 1 | ann@x.io | pro |
| 6 | 150 | d | 2 | NULL | NULL |
| 7 | 140 | c | 3 | cy@x.io | free |
| 8 | 170 | u | 3 | cy@x.io | pro |

Applying in arrival order, last write wins, gives a stale email for customer 1 and a row of NULLs for the deleted customer 2:

```sql
SELECT id, email, tier, op AS last_op
FROM cdc_customers
QUALIFY row_number() OVER (PARTITION BY id ORDER BY arrival DESC) = 1
ORDER BY id;
```

| id | email | tier | last_op |
| ---: | :--- | :--- | :--- |
| 1 | ann@x.io | pro | u |
| 2 | NULL | NULL | d |
| 3 | cy@x.io | pro | u |

Ordering by log position and treating `d` as a delete gives the correct SCD1 state (the target already held customer 2 from an earlier load):

```sql
MERGE INTO dim_customer_scd1 t
USING (
  SELECT * FROM cdc_customers
  QUALIFY row_number() OVER (PARTITION BY id ORDER BY lsn DESC, arrival DESC) = 1
) s ON t.id = s.id
WHEN MATCHED AND s.op = 'd' AND s.lsn > t.src_lsn THEN DELETE
WHEN MATCHED AND s.lsn > t.src_lsn THEN UPDATE SET email = s.email, tier = s.tier, src_lsn = s.lsn
WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT VALUES (s.id, s.email, s.tier, s.lsn);
```

| id | email | tier | src_lsn |
| ---: | :--- | :--- | ---: |
| 1 | ann@y.io | pro | 160 |
| 3 | cy@x.io | pro | 170 |

The `s.lsn > t.src_lsn` guards make the merge safe to rerun and safe against an older batch applied after a newer one.
Building SCD2 from the same feed drops exact redeliveries, then derives validity intervals from the next event per key:

```sql
WITH ev AS (
  SELECT DISTINCT lsn, op, id, email, tier, ts FROM cdc_customers
),
versions AS (
  SELECT id, email, tier, op, lsn,
         ts AS valid_from,
         lead(ts) OVER (PARTITION BY id ORDER BY lsn) AS valid_to
  FROM ev
)
SELECT id, email, tier, lsn, valid_from, valid_to, valid_to IS NULL AS is_current
FROM versions
WHERE op <> 'd'
ORDER BY id, lsn;
```

| id | email | tier | lsn | valid_from | valid_to | is_current |
| ---: | :--- | :--- | ---: | :--- | :--- | :--- |
| 1 | ann@x.io | free | 100 | 2026-03-01 09:00:00 | 2026-03-01 10:00:00 | false |
| 1 | ann@x.io | pro | 120 | 2026-03-01 10:00:00 | 2026-03-01 12:00:00 | false |
| 1 | ann@y.io | pro | 160 | 2026-03-01 12:00:00 | NULL | true |
| 2 | bob@x.io | free | 100 | 2026-03-01 09:00:00 | 2026-03-01 11:30:00 | false |
| 3 | cy@x.io | free | 140 | 2026-03-01 11:00:00 | 2026-03-01 13:00:00 | false |
| 3 | cy@x.io | pro | 170 | 2026-03-01 13:00:00 | NULL | true |

Customer 2's delete closed its only version at 11:30 and created no current row.
Run on DuckDB v2.0.1; the script is deterministic because every ordering has a unique tiebreaker.
In a real incremental SCD2 job the new batch must also close the open version already in the target, which is the same `lead` logic applied over the union of the current row and the new events.

### Example 2: what PostgreSQL's log actually contains

This ran against PostgreSQL 18.7 with `wal_level = logical`, using the built-in `test_decoding` output plugin to print decoded changes.

```sql
CREATE TABLE customers (id int PRIMARY KEY, email text, tier text);
INSERT INTO customers VALUES (1, 'ann@x.io', 'free'), (2, 'bob@x.io', 'free');
SELECT slot_name FROM pg_create_logical_replication_slot('dbz_demo', 'test_decoding');
BEGIN;
UPDATE customers SET tier = 'pro' WHERE id = 1;
DELETE FROM customers WHERE id = 2;
COMMIT;
ALTER TABLE customers REPLICA IDENTITY FULL;
UPDATE customers SET email = 'ann@y.io' WHERE id = 1;
SELECT data FROM pg_logical_slot_peek_changes('dbz_demo', NULL, NULL);
```

| data |
| :--- |
| BEGIN 754 |
| table public.customers: UPDATE: id[integer]:1 email[text]:'ann@x.io' tier[text]:'pro' |
| table public.customers: DELETE: id[integer]:2 |
| COMMIT 754 |
| BEGIN 755 |
| COMMIT 755 |
| BEGIN 756 |
| table public.customers: UPDATE: old-key: id[integer]:1 email[text]:'ann@x.io' tier[text]:'pro' new-tuple: id[integer]:1 email[text]:'ann@y.io' tier[text]:'pro' |
| COMMIT 756 |

Four facts are visible.
The inserts before the slot existed are absent, which is why a snapshot is needed.
Under the default replica identity the update has no old image and the delete carries only the key.
The `ALTER TABLE` transaction (755) decodes to nothing, because logical decoding does not emit DDL.
After `REPLICA IDENTITY FULL` the update carries the complete old row.
The transaction ids also show the transaction boundaries the log preserves.

### Example 3: choosing a capture method

A team must replicate a 400 GB PostgreSQL orders database to the lakehouse with deletes, within 5 minutes.
Query-based CDC fails the delete requirement and needs an overlap window to avoid misses.
Trigger-based CDC would add a write to every order transaction on the critical checkout path.
Log-based CDC meets both, at the cost of a replication slot to monitor and a one-time snapshot.
Because 400 GB would hold a snapshot transaction open for hours, use an incremental snapshot so vacuum is not blocked and a failure resumes from the last chunk.

## Pitfalls

- Starting the stream at "now" after a separately run bulk export, which loses or duplicates every change made in between.
- Applying events in arrival order instead of log position, so redeliveries and cross-partition reordering resurrect old values.
- Treating a delete event as an update with NULL columns instead of a delete.
- Leaving tables without primary keys, so updates and deletes cannot be keyed and Kafka partitioning by key breaks.
- Enabling `REPLICA IDENTITY FULL` everywhere by habit, which inflates WAL for every update and delete; use it where old values are needed.
- Running a classic snapshot of a huge table inside one long transaction, which delays vacuum for the whole database and restarts from zero on failure.
- Assuming DDL flows through the CDC stream, then discovering renamed or dropped columns only when the apply job fails.
- Expecting transaction atomicity downstream without enabling and consuming transaction metadata.
- Deleting the raw change log after applying it, which removes the only way to rebuild targets after a logic bug.

## Interview questions

> [!question]- ingest-cdc-methods | Compare query-based, trigger-based and log-based CDC.
> Query-based polls a timestamp, so it misses deletes and intermediate updates and needs an overlap window.
> Trigger-based captures everything but adds a write to every source transaction.
> Log-based reads the commit log, sees every change in order with low source impact, and is the production default; its cost is log retention while the reader lags.

> [!question]- ingest-cdc-snapshot-handoff | Why must the initial snapshot and the change stream agree on one log position?
> If the snapshot reflects a later state than the stream's start, the changes in between are applied twice; if earlier, they are lost.
> Connectors read the snapshot in a transaction consistent with a recorded log position, then stream from exactly that position.

> [!question]- ingest-cdc-incremental-snapshot | How does a watermark-based incremental snapshot stay consistent while streaming continues?
> It reads the table in key chunks and writes low and high watermark markers into the log around each chunk.
> A streamed change to a chunk key between the markers supersedes the chunk's copy of that row, which is dropped.
> No long transaction is held, and a failure resumes from the last chunk.

> [!question]- ingest-cdc-ordering | A Kafka-based CDC pipeline reorders and redelivers events. How do you still apply them correctly?
> Key topics by primary key so each row's events stay in one partition, and carry the source log position in every event.
> Apply "highest position wins" per key, guarding updates and deletes with a position comparison.
> Redelivery and reordering then cannot overwrite newer state.

> [!question]- ingest-cdc-replica-identity | What does PostgreSQL REPLICA IDENTITY change in CDC events?
> With the default, updates carry no old row image and deletes carry only the primary key.
> With FULL, updates and deletes carry every old column, at the cost of more WAL per change.

> [!question]- ingest-cdc-scd2 | How do you turn a CDC feed into an SCD2 table?
> Deduplicate redelivered events, then for each key order events by log position.
> Each event opens a version valid from its commit time until the next event's commit time; a delete closes the last version without opening one.

> [!question]- ingest-cdc-ddl | Does PostgreSQL logical decoding capture schema changes?
> No.
> DDL transactions decode to nothing, so connectors infer new columns from relation metadata on the next row change, and breaking changes need a coordinated migration.

> [!question]- ingest-cdc-transactions | When do you need transaction metadata in a CDC pipeline, and what does it cost?
> When consumers must never see a partial transaction, for example an order without its lines in a serving store.
> Consumers must buffer events until the END marker's counts are satisfied, which adds latency and complexity, so analytics pipelines usually skip it.

## Further reading

- Debezium documentation, [PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) - event envelope, snapshot modes, incremental snapshots and transaction metadata.
- PostgreSQL documentation, [Logical Decoding](https://www.postgresql.org/docs/current/logicaldecoding.html) - slots, output plugins and what is decoded.
- Andreas Andreakis and Ioannis Papapanagiotou, "DBLog: A Watermark Based Change-Data-Capture Framework", arXiv 2010.12597, 2020 - the incremental snapshot algorithm.
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 11 - change data capture and the log as the source of truth.
- [Case Study: CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md) - the end-to-end system built from this note.

## Related in the library

- [The-Distinguished-Engineer: Transactional Outbox Pattern](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Transactional-Outbox-Pattern-Solving-Dual-Writes-Between-DB-and-Events.md) - the dual-write problem and log-tailing relays for application events.
- [The-Distinguished-Engineer: Outbox, CDC and Event Sourcing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Outbox-CDC-and-Event-Sourcing.md) - the system-design view of CDC versus event sourcing.
- [The-Distinguished-Engineer: PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md) - WAL and logical replication internals.
- [The-Distinguished-Engineer: MySQL and InnoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MySQL-and-InnoDB.md) - the binary log and its formats.
