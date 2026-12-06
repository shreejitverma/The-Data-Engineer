---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [distributed-systems-fundamentals]
est_hours: 2
aliases: [Exactly-once, At-least-once, At-most-once, Idempotent writes, Idempotent sinks]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 11 (fault tolerance and exactly-once) and ch. 12 (end-to-end argument), Saltzer Reed and Clark - End-to-End Arguments in System Design (ACM TOCS 1984), Apache Kafka 4.4 documentation - consumer and producer configs https://kafka.apache.org/44/configuration/consumer-configs/, Apache Spark documentation - Structured Streaming fault tolerance semantics https://spark.apache.org/docs/latest/streaming/getting-started.html, DuckDB documentation - INSERT ON CONFLICT and MERGE INTO https://duckdb.org/docs/stable/sql/statements/merge_into, Examples executed on DuckDB v2.0.1 CLI and the duckdb 2.0.1 Python package]
---

# Delivery Semantics and Idempotency

## TL;DR

- At-most-once loses messages on failure, at-least-once duplicates them, and exactly-once means each message affects the result once even though it may be delivered and processed more than once.
- Networks cannot deliver exactly once, so every practical "exactly-once" system is at-least-once delivery plus an idempotent or transactional effect at the sink.
- An idempotent write produces the same final state no matter how many times it runs: keyed upserts (`MERGE`, `ON CONFLICT`), atomic partition overwrites, and dedup tables of processed message ids are the three workhorses.
- Exactly-once is an end-to-end property: Kafka transactions, Flink checkpoints and Spark checkpoints guarantee it only inside their boundary, and the first non-transactional, non-idempotent step outside breaks it.
- Backfills and replays are just deliberate redelivery, so a pipeline that is idempotent for retries is also safe to backfill, provided updates carry a version that stops old data from overwriting new.

## Learning objectives

- Define at-most-once, at-least-once and exactly-once delivery and processing.
- Design idempotent writes with natural keys, upserts and deduplication tables.
- Explain why exactly-once is an end-to-end property and not a feature of one component.
- Apply idempotency to retries, backfills and replays.

## Core concepts

### The three guarantees

A consumer that reads a message, applies its effect and records its progress can fail between any two of those steps.
Where it records progress decides the guarantee.

```mermaid
flowchart TB
    subgraph AMO[At-most-once]
      A1[Read message] --> A2[Commit offset] --> A3[Apply effect]
    end
    subgraph ALO[At-least-once]
      B1[Read message] --> B2[Apply effect] --> B3[Commit offset]
    end
    subgraph EO[Exactly-once effect]
      C1[Read message] --> C2[Apply effect and record offset in one atomic step]
    end
```

| Guarantee | Progress recorded | Crash between steps causes | Acceptable for |
| :--- | :--- | :--- | :--- |
| At-most-once | Before the effect | Lost messages | Metrics sampling, debug logs, anything where loss is cheaper than duplication |
| At-least-once | After the effect | Duplicate effects on replay | Almost everything, if the effect is idempotent |
| Exactly-once (effect) | Atomically with the effect, or the effect is idempotent | Neither loss nor duplication in the result | Financial ledgers, billing, counts that must reconcile |

The distinction between delivery and processing matters.
Delivery is what the network and broker do, and it can at best be at-least-once, because after a lost acknowledgement the sender must resend without knowing whether the first copy arrived ([Distributed Systems Fundamentals](09-Distributed-Systems-Fundamentals.md) shows why).
Processing semantics describe the effect on the result, and that is where exactly-once is achievable.
Vendors' "exactly-once" always means the effect, sometimes called effectively-once.

The message-queue and API-level machinery (idempotency-key headers, the inbox pattern, poison messages) is owned by The-Distinguished-Engineer; this note covers the data-engineering side: idempotent sinks, backfills and replays.

### Idempotency: the property that makes retries safe

An operation $f$ is idempotent when $f(f(x)) = f(x)$: applying it again changes nothing.
"Set balance to 70" is idempotent; "add 30 to balance" is not.
"Replace partition 2026-04-01 with this result" is idempotent; "append this result" is not.
The design job is to turn every write a pipeline makes into the idempotent form.

| Technique | How it works | Needs | Costs |
| :--- | :--- | :--- | :--- |
| Keyed upsert (`MERGE`, `INSERT ... ON CONFLICT`) | A second delivery of the same key overwrites the row with the same values | A stable natural or business key in the data | A join or index lookup per batch; on lakehouse tables, file rewrites |
| Versioned upsert | Update only if the incoming version or timestamp is newer | A monotonically increasing version per key, such as a source LSN or `updated_at` | One extra predicate; trust in the version source |
| Atomic partition overwrite | Delete and re-insert, or swap, a whole partition in one transaction | Output partitioned by the unit of work, usually a date | Rewrites the full partition even for a small change |
| Dedup table (inbox) | Record each processed message id and skip ids already present, in the same transaction as the effect | A unique message id from the producer | A growing table that needs a retention window |
| Transactional offsets | Store the consumer's input offset in the sink, in the same transaction as the data | A transactional sink | Couples the consumer to the sink's transaction support |
| Deterministic output names | Write files with names derived from the input (batch id, partition), so a retry overwrites instead of adding | Object storage overwrite semantics or a table-format commit | Readers must not see half-written attempts, which table formats handle |

The key is the hard part.
A natural key from the source (order id, event id assigned by the producer) is the best idempotency key, because it is the same on every delivery.
A surrogate key generated during loading (an auto-increment, `uuid()` at insert time) is different on every delivery and makes deduplication impossible; generate keys deterministically from the content or the source key instead, as [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) explains.
When the source provides no id, a hash of the full record plus the source position is a fallback, with the caveat that two genuinely identical events will collapse into one.

### Exactly-once is end to end

The end-to-end argument (Saltzer, Reed and Clark, 1984) says a guarantee that must hold between two endpoints can only be fully implemented by the endpoints; intermediate layers can improve performance but cannot provide it alone.
Applied to pipelines: each hop can be exactly-once inside its own boundary, and the guarantee still breaks at the first hop that is neither transactional nor idempotent.

```mermaid
flowchart LR
    S[(Source DB)] -->|CDC, at-least-once| K[Kafka]
    K -->|Kafka transactions: exactly-once inside Kafka| F[Stream job]
    F -->|two-phase commit sink: exactly-once| W[(Warehouse table)]
    W -->|reverse ETL, plain POST| CRM[CRM API]
    CRM -.->|duplicate contacts on retry| X[Guarantee broken here]
```

Concrete boundaries:

- **Kafka.**
  The idempotent producer removes duplicates caused by producer retries within a partition, and transactions make a consume-transform-produce loop atomic across topics and offsets.
  Consumers see that atomicity only with `isolation.level=read_committed`; the default in the Kafka 4.4 documentation is `read_uncommitted`, which also returns records from aborted transactions.
  Nothing Kafka does covers a side effect written to an external database.
- **Spark Structured Streaming.**
  The documentation states the recipe directly: replayable sources with offsets, checkpointing and write-ahead logs that record each trigger's offset range, and idempotent sinks; together they give end-to-end exactly-once, and with a non-idempotent sink they give at-least-once.
- **Flink.**
  Checkpoints make internal state exactly-once, and a sink that pre-commits on checkpoint and commits after it completes (two-phase commit) extends the guarantee to an external system that supports transactions.
- **Batch.**
  An orchestrator retry or a manual rerun is a redelivery of the whole task, so batch jobs need the same idempotent writes; [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) owns the streaming internals.

The practical audit is to walk every hop and classify its write as transactional with the input position, idempotent by key, or neither.
Any "neither" makes the whole pipeline at-least-once, and the reconciliation in [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) is how you detect the duplicates it produces.

### Retries, backfills and replays are the same problem

A retry redelivers one batch seconds later.
A replay redelivers a range of a log after a bug fix, from a saved offset.
A backfill redelivers months of history, often through a different code path.
All three are redelivery, so a pipeline whose writes are idempotent for retries is already most of the way to being safe to backfill.

Backfills add two complications:

- **Stale data overwriting new data.**
  A backfill of last March's snapshots must not overwrite a customer's row that changed yesterday.
  A version guard (`WHEN MATCHED AND s.version > t.version`) makes the upsert order-insensitive, so history can be replayed in any order without regressing current state (Example 2).
- **Partial reruns.**
  A backfill that fails halfway must be restartable, which means each unit of work (a date partition) is written atomically and the orchestrator can rerun any subset.
  [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) and [Scheduling, Backfills and Dependencies](../10-Orchestration/07-Scheduling-Backfills-and-Dependencies.md) cover the operational side.

Replays need the source to be replayable: a Kafka topic within its retention, a CDC log, or the raw landing zone.
This is the strongest argument for keeping raw, immutable input: without it, a bug in a non-idempotent step cannot be repaired by replay at all.

### Deduplication when the effect cannot be made idempotent

Some effects have no idempotent form: sending an email, incrementing a counter in an external system, calling a payment API without idempotency keys.
For those, record each processed message id in a dedup table in the same transaction as the effect and skip ids already present (Example 3).
The dedup table needs a retention window at least as long as the maximum redelivery delay, including the longest replay you might run, or a late redelivery slips through after its id has been purged.
For warehouse tables where duplicates are already present, deduplicate on read with `ROW_NUMBER()` over the natural key, as covered in [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).

## Worked examples

SQL examples ran in the `duckdb` CLI v2.0.1 and the Python example with the duckdb 2.0.1 Python package; each ran twice with identical output.

### Example 1: append versus upsert versus MERGE under a retry

The same three-row batch is delivered twice, as after a lost acknowledgement.

```sql
CREATE TABLE batch AS SELECT * FROM (VALUES
  (1, 'alice', 3, TIMESTAMP '2026-04-01 10:00:00'),
  (2, 'bob',   1, TIMESTAMP '2026-04-01 10:05:00'),
  (3, 'carol', 7, TIMESTAMP '2026-04-01 10:07:00')
) t(customer_id, name, version, updated_at);

CREATE TABLE t_append (customer_id INTEGER, name VARCHAR, version INTEGER, updated_at TIMESTAMP);
CREATE TABLE t_upsert (customer_id INTEGER PRIMARY KEY, name VARCHAR, version INTEGER, updated_at TIMESTAMP);
CREATE TABLE t_merge  (customer_id INTEGER PRIMARY KEY, name VARCHAR, version INTEGER, updated_at TIMESTAMP);

-- each statement below runs twice
INSERT INTO t_append SELECT * FROM batch;

INSERT INTO t_upsert SELECT * FROM batch
ON CONFLICT (customer_id) DO UPDATE SET name = excluded.name, version = excluded.version, updated_at = excluded.updated_at;

MERGE INTO t_merge AS t USING batch AS s ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET name = s.name, version = s.version, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT VALUES (s.customer_id, s.name, s.version, s.updated_at);
```

| target | rows | customers |
| :--- | ---: | ---: |
| append | 6 | 3 |
| merge | 3 | 3 |
| on conflict upsert | 3 | 3 |

The append target doubled; both keyed forms absorbed the redelivery.
`ON CONFLICT` needs a primary key or unique constraint; `MERGE` needs only a join condition, which is why it is the portable form on warehouses and lakehouse tables that do not enforce keys.
A source batch that itself contains two rows for one key is a separate hazard: in DuckDB v2.0.1, two unmatched rows for a new key failed the primary-key constraint, while two source rows matching one existing row updated it silently with one of them and no error.
Deduplicate the batch on its key, keeping the latest version, before every `MERGE`.

### Example 2: a replay of old data must not win

A backfill replays an old version (version 2) of customer 1 after version 3 is already loaded.

```sql
CREATE TABLE stale AS SELECT 1 AS customer_id, 'alice-old-name' AS name, 2 AS version, TIMESTAMP '2026-03-30 09:00:00' AS updated_at;

MERGE INTO t_merge AS t USING stale AS s ON t.customer_id = s.customer_id
WHEN MATCHED AND s.version > t.version THEN UPDATE SET name = s.name, version = s.version, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT VALUES (s.customer_id, s.name, s.version, s.updated_at);

INSERT INTO t_upsert SELECT * FROM stale
ON CONFLICT (customer_id) DO UPDATE SET name = excluded.name, version = excluded.version, updated_at = excluded.updated_at;
```

| target | name | version |
| :--- | :--- | ---: |
| merge with version guard | alice | 3 |
| unguarded upsert | alice-old-name | 2 |

Both writes are idempotent, but only the guarded one is also order-insensitive.
The unguarded upsert regressed the customer to an older state, which is the classic backfill incident: every rerun "succeeds" and the current table silently goes back in time.

### Example 3: making a non-idempotent increment safe with a dedup table

Balance increments are not idempotent, so each message id is recorded in `processed_messages` in the same transaction as the increment.
The second delivery repeats `m2` and `m3` and adds `m4`.

```sql
CREATE TABLE balances (account_id VARCHAR PRIMARY KEY, balance INTEGER);
INSERT INTO balances VALUES ('A', 0), ('B', 0);
CREATE TABLE processed_messages (message_id VARCHAR PRIMARY KEY, processed_at TIMESTAMP);
CREATE TABLE delivery (message_id VARCHAR, account_id VARCHAR, delta INTEGER);

-- per delivery: load it into `delivery`, then run this transaction
BEGIN;
CREATE TEMP TABLE fresh AS
  SELECT d.* FROM delivery d ANTI JOIN processed_messages p USING (message_id);
INSERT INTO processed_messages SELECT message_id, now() FROM fresh;
UPDATE balances SET balance = balance + f.total
FROM (SELECT account_id, sum(delta) AS total FROM fresh GROUP BY account_id) f
WHERE balances.account_id = f.account_id;
DROP TABLE fresh;
COMMIT;
```

On the second delivery:

| redelivered_rows | fresh_rows |
| ---: | ---: |
| 3 | 1 |

Final balances:

| account_id | balance |
| :--- | ---: |
| A | 70 |
| B | 45 |

The correct totals are $100 - 30 = 70$ for A and $40 + 5 = 45$ for B; without the dedup table, the redelivered `m2` and `m3` would have produced 40 and 85.
(The executed script used fixed `processed_at` values instead of `now()` so the run is reproducible.)

### Example 4: where the consumer commits its offset

A consumer reads a replayable log of six orders in batches of two and crashes once, after writing batch 1 to the sink and before committing its offset.
One variant commits the offset separately, as a Kafka consumer committing to the broker does; the other stores the offset in the sink inside the same transaction as the data.

```python
import duckdb

SOURCE = [(offset, f"order-{offset}", 10 * (offset + 1)) for offset in range(6)]  # a replayable log
BATCH = 2
CRASH_AFTER_WRITE_OF_BATCH = 1

def run(transactional: bool) -> tuple[int, int, int]:
    con = duckdb.connect()
    con.execute("CREATE TABLE sink (src_offset BIGINT, order_id VARCHAR, amount INTEGER)")
    con.execute("CREATE TABLE offsets (consumer VARCHAR PRIMARY KEY, next_offset BIGINT)")
    con.execute("INSERT INTO offsets VALUES ('c1', 0)")
    external_committed = 0  # offset kept outside the sink, as with a broker-side commit
    crashed = False
    while True:
        start = con.execute("SELECT next_offset FROM offsets").fetchone()[0] if transactional else external_committed
        batch = SOURCE[start:start + BATCH]
        if not batch:
            break
        batch_no = start // BATCH
        if transactional:
            con.execute("BEGIN")
            con.executemany("INSERT INTO sink VALUES (?, ?, ?)", batch)
            if batch_no == CRASH_AFTER_WRITE_OF_BATCH and not crashed:
                crashed = True
                con.execute("ROLLBACK")  # the crash aborts the open transaction: data and offset vanish together
                continue
            con.execute("UPDATE offsets SET next_offset = ?", [start + len(batch)])
            con.execute("COMMIT")
        else:
            con.executemany("INSERT INTO sink VALUES (?, ?, ?)", batch)  # autocommitted
            if batch_no == CRASH_AFTER_WRITE_OF_BATCH and not crashed:
                crashed = True
                continue  # crash before committing the offset: restart re-reads the batch
            external_committed = start + len(batch)
    return con.execute("SELECT count(*), count(DISTINCT src_offset), sum(amount) FROM sink").fetchone()
```

| offset handling | sink rows | distinct source offsets | sum(amount) |
| :--- | ---: | ---: | ---: |
| offset committed separately (at-least-once) | 8 | 6 | 280 |
| offset stored in the sink transaction (exactly-once effect) | 6 | 6 | 210 |

The correct total is $10 + 20 + \dots + 60 = 210$.
Committing separately re-read batch 1 (orders 2 and 3, worth $30 + 40 = 70$) after the crash, giving 280.
Storing the offset with the data made the crash roll back both, so the restart resumed exactly where the committed state said.
This is the same idea as Kafka's transactional offset commits and Flink's two-phase commit sinks, reduced to one database transaction.

### Example 5: an idempotent daily backfill job

A daily aggregate is written either by appending or by replacing its date partition in one transaction, and each job runs twice (the original and an orchestrator retry).

```sql
BEGIN;
DELETE FROM daily_revenue WHERE day = DATE '2026-04-01';
INSERT INTO daily_revenue
SELECT day, sum(amount) FROM events WHERE day = DATE '2026-04-01' GROUP BY day;
COMMIT;
```

| job | rows | reported_revenue |
| :--- | ---: | ---: |
| append | 2 | 50.00 |
| delete-insert partition | 1 | 25.00 |

The true revenue for 1 April is $10 + 15 = 25$.
The partition-replace job is idempotent and therefore safe to backfill over any date range in any order; table formats offer the same operation as an atomic partition overwrite or `INSERT OVERWRITE`.
The delete and insert must sit in one transaction, or a crash between them leaves the day empty and readers see a gap.

## Pitfalls

- Assuming a component's "exactly-once" feature covers the whole pipeline, when the first non-idempotent hop after it reintroduces duplicates.
- Reading a transactionally produced Kafka topic with the default `isolation.level=read_uncommitted` and counting records from aborted transactions.
- Generating keys at load time (`uuid()`, auto-increment), so each redelivery looks like a new record and cannot be deduplicated.
- Upserting without a version guard, so a backfill or a late replay regresses rows to older states.
- Running `MERGE` with a source batch that contains several rows per key.
- Splitting a partition overwrite into a delete and an insert in separate transactions.
- Committing consumer offsets before the effect is durable (at-most-once by accident), often through auto-commit on a timer.
- Purging the dedup table faster than the longest possible redelivery, including manual replays.
- Using a content hash as the only key when genuinely identical events are legitimate, which silently merges them.
- Treating at-least-once plus a downstream `SELECT DISTINCT` as a fix, which hides the duplicates in one table and leaves them in every other consumer.

## Interview questions

> [!question]- found-delivery-three-semantics | Define at-most-once, at-least-once and exactly-once in terms of where progress is recorded.
> At-most-once records progress before the effect, so a crash loses messages.
> At-least-once records it after the effect, so a crash causes duplicates on replay.
> Exactly-once records it atomically with the effect, or makes the effect idempotent, so neither happens to the result.

> [!question]- found-delivery-no-exactly-once-delivery | Why can no network deliver a message exactly once?
> After a lost acknowledgement the sender cannot tell whether the message arrived, so it must resend or risk loss.
> Exactly-once is therefore achieved on the effect, by deduplicating or making the write idempotent at the receiver.

> [!question]- found-delivery-end-to-end | A pipeline uses Kafka transactions and Flink exactly-once, then calls a CRM API with plain POSTs. What guarantee does it have?
> At-least-once into the CRM, so retries can create duplicate contacts.
> Exactly-once holds only inside transactional or idempotent boundaries, and the first hop that is neither breaks it end to end.

> [!question]- found-delivery-idempotent-forms | Name three ways to make a warehouse write idempotent.
> A keyed upsert with `MERGE` or `ON CONFLICT` on a natural key.
> An atomic overwrite of the partition the job owns.
> A dedup table of processed message ids written in the same transaction as the effect.

> [!question]- found-delivery-version-guard | Why does a backfill upsert need a version guard?
> Without it, replaying old records overwrites newer state, so the table silently regresses.
> Updating only when the incoming version is newer makes the upsert order-insensitive as well as idempotent.

> [!question]- found-delivery-surrogate-keys | Why does generating a UUID at load time break deduplication?
> Each redelivery of the same source record gets a new UUID, so duplicates look like distinct rows.
> The idempotency key must come from the source or be derived deterministically from its content and position.

> [!question]- found-delivery-offset-in-sink | How do you get an exactly-once effect from an at-least-once source into a transactional database?
> Store the consumer's input offset in the database in the same transaction as the data, and resume from it on restart.
> A crash then rolls back data and offset together, so nothing is written twice or skipped.

> [!question]- found-delivery-read-committed | What consumer setting is required to benefit from Kafka transactions, and what is its default?
> `isolation.level=read_committed`.
> The default is `read_uncommitted`, which also returns records from aborted transactions.

> [!question]- found-delivery-dedup-retention | How long must a dedup table keep processed message ids?
> At least as long as the longest possible redelivery delay, including broker retention you might replay and manual backfills.
> An id purged earlier lets a late redelivery through as if it were new.

> [!question]- found-delivery-partition-overwrite | Why must a delete-then-insert partition overwrite run in a single transaction?
> A crash between the two steps leaves the partition empty, so readers see missing data and the rerun is the only repair.
> One transaction or an atomic table-format overwrite makes the swap all or nothing.

## Further reading

- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 11 on fault tolerance and exactly-once in stream processing and chapter 12 on the end-to-end argument for data systems.
- Jerome Saltzer, David Reed and David Clark, "End-to-End Arguments in System Design", ACM TOCS 2(4), 1984.
- Apache Spark documentation, [Structured Streaming fault-tolerance semantics](https://spark.apache.org/docs/latest/streaming/getting-started.html).
- Apache Kafka documentation, [consumer configs](https://kafka.apache.org/44/configuration/consumer-configs/) - `isolation.level`, `enable.auto.commit`.
- [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md) - upsert syntax across dialects.
- [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md), [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) and [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) - where these patterns are applied.

## Related in the library

- [TDE: Idempotency and Delivery](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Idempotency-and-Delivery.md) - delivery semantics, idempotency keys and Kafka effectively-once in general system design.
- [TDE: Idempotent Event Consumers, Inbox Pattern and Poison-Message DLQs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/Idempotent-Event-Consumers-Inbox-Pattern-and-Poison-Message-DLQs.md) - the inbox dedup table and poison messages in depth.
- [TDE: Idempotency-Key Header Specification and State Machine](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/16-Resilience-Rate-Limiting-and-Idempotency/Idempotency-Key-Header-Specification-and-State-Machine-Draft-08.md) - idempotency keys for HTTP APIs, relevant to reverse ETL and API sinks.
- [TDE: Atomic Idempotency Phases and Failure Recovery Across Network Drops](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/16-Resilience-Rate-Limiting-and-Idempotency/Atomic-Idempotency-Phases-and-Failure-Recovery-Across-Network-Drops.md) - the lease protocol behind server-side idempotency.
- [TDE: API Fundamentals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/04-APIs-and-Protocols/API-Fundamentals.md) - safe and idempotent HTTP methods.
- [TDE: Capstone - Resilient Serverless Event Pipeline](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_15_Capstones_Production_Systems/Chapter_01_Capstone_Resilient_Serverless_Event_Pipeline.md) - at-least-once consumers in a full cloud build.
- [The-Quant-Prep: Front-to-Back Architecture](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/01-Front-to-Back-Architecture.md) and [EOD Risk Batch](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/13-EOD-Risk-Batch.md) - applied in finance: idempotent consumers and safe batch retries.
- [The-Quant-Prep: Market Data Feed Handlers and Protocols](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/08-Market-Data-Feed-Handlers-and-Protocols.md) - applied in finance: sequence gaps and retransmission.
