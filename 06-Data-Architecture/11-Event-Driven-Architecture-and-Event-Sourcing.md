---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [kafka-producers-and-consumers]
est_hours: 2
aliases: [EDA, Event sourcing, CQRS, Event-carried state transfer, Read model, Upcasting]
sources: [Martin Fowler - What do you mean by Event-Driven? (2017-02-07) https://martinfowler.com/articles/201701-event-driven.html, Martin Fowler - Event Sourcing (2005) https://martinfowler.com/eaaDev/EventSourcing.html, Kleppmann - Designing Data-Intensive Applications ch. 11 (O'Reilly 2017), Greg Young - Versioning in an Event Sourced System (Leanpub 2017), Examples executed on DuckDB v2.0.1]
---

# Event Driven Architecture and Event Sourcing

## TL;DR

- "Event-driven" covers four different patterns (Fowler, 2017): event notification, event-carried state transfer, event sourcing, and CQRS; mixing them up causes most design arguments.
- For data engineering, event-carried state transfer is the most useful: events that carry the changed data let analytics consume them without calling back into services.
- Event sourcing stores every state change as an immutable event and derives current state by folding over the log; it gives perfect history and replay, at the cost of schema evolution, deletion and query complexity.
- CQRS separates the write model from read models; analytical tables are read models, built and rebuilt from the event stream.
- Events crossing team boundaries are public contracts: name them in the past tense, version them, register their schemas and evolve them compatibly.
- Event-sourced logs are not ready-made analytics tables: you must handle upcasting old versions, compensating events, recorded time versus business time, and personal data that the log cannot simply delete.

## Learning objectives

- Explain event notification, event-carried state transfer and event sourcing, and say what each costs.
- Explain CQRS and how read models, including analytical tables, are built and rebuilt from events.
- Design event schemas as public contracts with versioning and compatibility rules.
- Identify the pitfalls of using event-sourced systems as a source for analytics.

## Core concepts

### Four patterns under one name

Pub/sub decoupling, delivery guarantees and synchronous versus asynchronous trade-offs are covered in The-Distinguished-Engineer's [Pub-Sub Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Pub-Sub-Architecture.md) and [Synchronous vs Asynchronous Communication](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Synchronous-vs-Asynchronous-Communication.md).
Martin Fowler's 2017 article separates four patterns that all get called event-driven, and each has a different consequence for the data platform:

| Pattern | What the event carries | Who holds state | Data engineering consequence |
| :--- | :--- | :--- | :--- |
| Event notification | That something happened, plus an id | The source service | Analytics must call back or join to another source to learn what changed; poor input for pipelines |
| Event-carried state transfer | The changed data itself | Each consumer keeps its own copy | Ideal pipeline input: a lakehouse table can be built from the stream alone |
| Event sourcing | Every state change, as the system of record | The event log; state is derived | Full history and replay, but analytics must fold events and handle versions |
| CQRS | Not an event pattern itself; separates write and read models | Write model and one or more read models | Analytical tables are just more read models |

Fowler's warnings carry over: notification flows make end-to-end logic hard to see, state transfer copies a lot of data, and event sourcing gets hard when replay depends on external systems and event schemas change.

### Domain events versus change data capture

Two sources of events feed most platforms:

- **Change data capture** emits row-level inserts, updates and deletes from a database's log; it is complete and needs no producer code, but it exposes internal table design and says what changed, not why; see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).
- **Domain events** such as `OrderPlaced` or `PaymentRefunded` are designed by the producing team, carry business meaning and are stable across refactors, but someone must design, version and emit them.

The usual bridge is the transactional outbox: the service writes its state change and an outbox row in one database transaction, and CDC on the outbox table publishes the event, so the event is emitted if and only if the change committed.
The outbox and sagas are covered in The-Distinguished-Engineer's [Transactional Outbox](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Transactional-Outbox-Pattern-Solving-Dual-Writes-Between-DB-and-Events.md) and [Saga Pattern](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/05-Distributed-Transactions/saga_pattern.md) notes.

### Event sourcing

In event sourcing the system of record is an append-only log of events per entity (a stream), and current state is a left fold over that stream:

$$\text{state}_n = f(\text{state}_{n-1}, \text{event}_n), \qquad \text{state}_0 = \text{empty}$$

```mermaid
flowchart LR
    C[Command: withdraw 30] --> A[Aggregate loads stream acct-1 and folds it]
    A --> V{Valid against current state?}
    V -- yes --> E[Append MoneyWithdrawn at expected version 3]
    V -- no --> R[Reject command]
    E --> ES[(Event store: append-only streams)]
    ES --> P1[Projection: account balances]
    ES --> P2[Projection: fraud features]
    ES --> P3[Projection: lakehouse tables for analytics]
```

What it buys:

- **Complete history**: every change and its order, so "what did we know and when" is answerable.
- **Replay**: any read model can be rebuilt from scratch with new logic, which is the [kappa](06-Lambda-and-Kappa-Architectures.md) reprocessing idea applied to one system.
- **Audit**: in finance, the trade or ledger event log is the audit trail; The-Quant-Prep's [trade lifecycle note](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/02-Trade-Representation-and-Lifecycle.md) shows event-sourced trades applied in finance.

What it costs:

- **Optimistic concurrency per stream**: appends carry an expected version, and a conflicting append fails rather than overwriting.
- **Schema evolution forever**: old events are never rewritten, so every consumer must read every version that ever existed.
- **Corrections are new events**: a mistake is fixed with a compensating event, never by editing history.
- **Deletion is hard**: an immutable log conflicts with erasure requests, which is why personal data is kept out of events, stored by reference, or encrypted per subject so the key can be destroyed (crypto-shredding).
- **Queries need read models**: "all accounts with balance above 1,000" cannot be answered efficiently from the log; it needs a projection.
- **Long streams need snapshots**: folding millions of events per entity is slow, so state is periodically snapshotted and only the tail replayed.

### CQRS and read models

Command Query Responsibility Segregation uses one model to accept writes and separate models to answer reads.
With event sourcing, each read model is a projection: a consumer that folds events into a table shaped for one query pattern.
The analytical platform is simply a set of read models: a lakehouse table of all events, a current-state table per entity, daily aggregates, ML features.

Read models are disposable by design: when logic changes, create a new projection, replay from the start, switch readers and drop the old one.
They are eventually consistent with the write side, so any read model must expose how far it has processed (a stream position or a timestamp), and consumers that need read-your-writes must wait for it or read the write model.

### Event schemas as public contracts

Once an event leaves the producing team, it is an interface other teams build on, so it deserves the same care as a public API:

- **Name events as facts in the past tense** (`OrderPlaced`, not `PlaceOrder`); commands disguised as events couple the producer to the consumer's behavior.
- **Include an envelope**: event id (for deduplication), event type, schema version, entity id, occurred-at and recorded-at times, producer, and a correlation id.
- **Carry enough state** for consumers to avoid callbacks, which is event-carried state transfer; avoid dumping the whole internal entity.
- **Register schemas** in a schema registry and enforce compatibility on publish; backward-compatible changes (adding optional fields) are routine, breaking changes need a new event type or major version and a migration period; see [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) and [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md).
- **Document the contract** (meaning of each field, ordering and delivery guarantees, partition key); AsyncAPI is the specification format for event-driven interfaces, covered in The-Distinguished-Engineer's [AsyncAPI note](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/Event-Driven-APIs-and-AsyncAPI-3-1-0-Specification.md).
- **Partition by entity id** so all events of one entity are ordered within one partition; there is no global order across partitions.

### Pitfalls of event sourcing for analytics

Event-sourced logs look like perfect analytics input, and they are close, but not ready-made tables:

- **Multiple schema versions** of the same event type coexist forever, so pipelines need an upcasting layer that presents one current shape.
- **Compensating events** (reversals, cancellations, corrections) must be applied, or gross and net figures diverge.
- **Recorded time is not business time**: a correction recorded on 2 December may belong to 1 November, and reports must decide which time they use; see [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md).
- **Internal events leak**: fine-grained events designed for the aggregate (`AddressLine2Changed`) are not business facts, and exposing them couples analytics to the service's internals.
- **Ordering is per stream**: cross-entity questions over a partitioned log need event-time logic, not offset order.
- **Duplicates happen**: at-least-once delivery between the event store and the stream means pipelines deduplicate by event id; see [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).
- **Erasure**: if personal data was written into events, the lakehouse copy inherits the deletion problem.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1), with a table standing in for the event store.

### Example 1: an event store, upcasting, and state as a fold

Version 1 of `MoneyDeposited` carried `amount` in euros; version 2 carries `amount_cents` and `currency`.
Account 2's deposit was later reversed by a compensating event.

```sql
CREATE TABLE event_store (
  stream_id VARCHAR, version INTEGER, event_type VARCHAR, schema_version INTEGER,
  payload JSON, recorded_at TIMESTAMP,
  PRIMARY KEY (stream_id, version));
INSERT INTO event_store VALUES
  ('acct-1', 1, 'AccountOpened', 1, '{"owner": "ada"}',          '2026-11-01 09:00:00'),
  ('acct-1', 2, 'MoneyDeposited', 1, '{"amount": 100.00}',       '2026-11-01 09:05:00'),
  ('acct-1', 3, 'MoneyWithdrawn', 1, '{"amount": 30.00}',        '2026-11-02 12:00:00'),
  ('acct-1', 4, 'MoneyDeposited', 2, '{"amount_cents": 5000, "currency": "EUR"}', '2026-11-03 08:00:00'),
  ('acct-2', 1, 'AccountOpened', 1, '{"owner": "grace"}',        '2026-11-01 10:00:00'),
  ('acct-2', 2, 'MoneyDeposited', 2, '{"amount_cents": 25000, "currency": "EUR"}', '2026-11-02 10:00:00'),
  ('acct-2', 3, 'DepositReversed', 1, '{"reverses_version": 2, "amount": 250.00}', '2026-11-02 16:00:00');

-- Upcasting: one view presents every event in the latest shape
CREATE VIEW events_v2 AS
SELECT stream_id, version, event_type, recorded_at,
       CASE WHEN event_type IN ('MoneyDeposited', 'MoneyWithdrawn', 'DepositReversed') THEN
            CASE WHEN schema_version = 1 THEN CAST(payload->>'amount' AS DECIMAL(12,2))
                 ELSE CAST(payload->>'amount_cents' AS INTEGER) / 100.0 END END AS amount
FROM event_store;

SELECT stream_id,
       SUM(CASE event_type WHEN 'MoneyDeposited' THEN amount
                           WHEN 'MoneyWithdrawn' THEN -amount
                           WHEN 'DepositReversed' THEN -amount ELSE 0 END) AS balance,
       MAX(version) AS stream_version
FROM events_v2 GROUP BY stream_id ORDER BY stream_id;
```

| stream_id | balance | stream_version |
| :--- | ---: | ---: |
| acct-1 | 120.0 | 4 |
| acct-2 | 0.0 | 3 |

The fold is a `SUM` because a balance is additive; for non-additive state (the latest address, a status machine) the fold is "last value per field by version", which is the same idea as applying CDC to a current-state table.
The upcasting view is where schema history is absorbed once, so no downstream model has to know that version 1 existed.

### Example 2: state as of a past moment

Replaying only events recorded before a timestamp reconstructs what the system believed at that moment:

```sql
SELECT stream_id,
       SUM(CASE event_type WHEN 'MoneyDeposited' THEN amount
                           WHEN 'MoneyWithdrawn' THEN -amount
                           WHEN 'DepositReversed' THEN -amount ELSE 0 END) AS balance_at_nov2_noon
FROM events_v2 WHERE recorded_at <= TIMESTAMP '2026-11-02 12:00:00'
GROUP BY stream_id ORDER BY stream_id;
```

| stream_id | balance_at_nov2_noon |
| :--- | ---: |
| acct-1 | 70.0 |
| acct-2 | 250.0 |

At noon on 2 November the system believed account 2 held 250; the reversal was recorded at 16:00.
A state-based table that is overwritten on each change cannot answer this question unless it was designed as a history table, which is the main analytical advantage of keeping the log.

### Example 3: a CQRS read model for analytics

A daily deposits read model is rebuilt from the log; gross and net differ because of the compensating event.

```sql
CREATE TABLE rm_daily_deposits AS
SELECT CAST(recorded_at AS DATE) AS day,
       SUM(amount) FILTER (WHERE event_type = 'MoneyDeposited') AS gross_deposits,
       SUM(amount) FILTER (WHERE event_type = 'MoneyDeposited')
         - COALESCE(SUM(amount) FILTER (WHERE event_type = 'DepositReversed'), 0) AS net_deposits
FROM events_v2 GROUP BY day;
SELECT * FROM rm_daily_deposits ORDER BY day;
```

| day | gross_deposits | net_deposits |
| :--- | ---: | ---: |
| 2026-11-01 | 100.0 | 100.0 |
| 2026-11-02 | 250.0 | 0.0 |
| 2026-11-03 | 50.0 | 50.0 |

The reversal happened on the same day here, so it nets out within 2 November.
Had it been recorded on 5 November, this model would show 250 net on 2 November and -250 on 5 November, which is right for a cash-movement report and wrong for "how much did customers really deposit on 2 November"; the second question needs the reversal attributed to the original event through `reverses_version`.
That choice is a business definition, so it belongs in the read model for each audience, not in the event store.

### Example 4: optimistic concurrency on append

Two writers both read account 1 at version 2 and both try to append version 3.
A separate `account_events` table keeps this example runnable in the same session as Example 1:

```sql
CREATE TABLE account_events (stream_id VARCHAR, version INTEGER, event_type VARCHAR,
                             PRIMARY KEY (stream_id, version));
INSERT INTO account_events VALUES ('acct-1', 1, 'AccountOpened'), ('acct-1', 2, 'MoneyDeposited');
INSERT INTO account_events VALUES ('acct-1', 3, 'MoneyWithdrawn');
INSERT INTO account_events VALUES ('acct-1', 3, 'MoneyWithdrawn');
```

```text
Constraint Error: Duplicate key "stream_id: acct-1, version: 3" violates primary key constraint.
```

The second append fails, so its writer must reload the stream, re-validate the command against the new state (perhaps the balance is now too low) and retry.
A uniqueness constraint on `(stream_id, version)` is the whole concurrency control mechanism of most event stores, which is why streams should be small units of consistency, such as one account, not one customer with every account.

## Pitfalls

- Calling a design "event-driven" without saying which of the four patterns it uses, so producers and consumers assume different guarantees.
- Publishing thin notification events and then making every pipeline call the producer's API to learn what changed, overloading it during backfills.
- Publishing internal, fine-grained events as if they were business facts, coupling analytics to a service's internals.
- Forgetting compensating events in aggregates, so gross and net figures disagree with finance.
- Reading every historical schema version separately in each pipeline instead of upcasting once.
- Using recorded time when the question is about business time, or the reverse, without stating which.
- Writing personal data into immutable events with no erasure strategy.
- Building read models that cannot be rebuilt, which removes the main benefit of keeping the log.
- Making event streams too large (one per customer with all their accounts), so concurrent appends conflict constantly.

## Interview questions

> [!question]- arch-eda-four-patterns | What are the four patterns people mean by "event-driven"?
> Event notification, event-carried state transfer, event sourcing, and CQRS.
> They differ in what events carry and where state lives, so naming the pattern avoids mismatched assumptions.

> [!question]- arch-eda-state-transfer | Which event pattern is best for feeding a data platform, and why?
> Event-carried state transfer, because events carry the changed data.
> Pipelines can build tables from the stream alone without calling back into the producing service.

> [!question]- arch-eda-event-sourcing-cost | What does event sourcing cost compared with storing current state?
> Every historical schema version must be readable forever, corrections become compensating events, deletion conflicts with an immutable log, queries need projections, and long streams need snapshots.
> In return you get complete history, replay and an audit trail.

> [!question]- arch-eda-cqrs-read-models | How do analytical tables relate to CQRS?
> They are read models: projections that fold the event stream into shapes optimized for specific queries.
> Being derived, they can be rebuilt from the log whenever logic changes.

> [!question]- arch-eda-upcasting | What is upcasting and where should it happen?
> Converting old versions of an event into the current shape when reading.
> Do it once, in a layer right after the event store or stream, so no downstream model handles old versions.

> [!question]- arch-eda-schema-contract | What makes an event schema a good public contract?
> Past-tense business names, an envelope with event id, type, version, entity id and both timestamps, registered schemas with enforced compatibility, and enough state to avoid callbacks.
> Breaking changes get a new version or event type and a migration period.

> [!question]- arch-eda-outbox | Why use a transactional outbox to publish domain events?
> Writing to the database and to the broker separately can leave one without the other.
> Writing the event to an outbox table in the same transaction and publishing it with CDC makes the event exist if and only if the change committed.

> [!question]- arch-eda-time | Why do event-sourced analytics need both recorded time and business time?
> Corrections and late events are recorded after the business moment they describe.
> Cash-flow reports use recorded time while "what really happened on day X" uses business time, and mixing them gives inconsistent numbers.

> [!question]- arch-eda-erasure | How do you reconcile an immutable event log with a right-to-erasure request?
> Keep personal data out of events and reference it by id, or encrypt it with a per-subject key and destroy the key on erasure.
> Copies in the lakehouse need the same treatment.

## Further reading

- Martin Fowler, [What do you mean by "Event-Driven"?](https://martinfowler.com/articles/201701-event-driven.html) (2017) and [Event Sourcing](https://martinfowler.com/eaaDev/EventSourcing.html).
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), chapter 11 - streams, change data capture and event sourcing.
- Greg Young, *Versioning in an Event Sourced System* (Leanpub, 2017) - upcasting and schema evolution.
- [Stream-Table Duality and Streaming Joins](../09-Stream-Processing/11-Stream-Table-Duality-and-Streaming-Joins.md) - folding streams into tables.
- [Event and Activity Modeling](../04-Data-Modeling/11-Event-and-Activity-Modeling.md) - modeling events for analytics.

## Related in the library

- [The-Distinguished-Engineer: Outbox, CDC and Event Sourcing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Outbox-CDC-and-Event-Sourcing.md) - a short system-design view of event sourcing and CQRS.
- [The-Distinguished-Engineer: Pub-Sub Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Pub-Sub-Architecture.md) - decoupling and delivery semantics.
- [The-Distinguished-Engineer: Synchronous vs Asynchronous Communication](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Synchronous-vs-Asynchronous-Communication.md) - when to use events at all.
- [The-Distinguished-Engineer: Transactional Outbox](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Transactional-Outbox-Pattern-Solving-Dual-Writes-Between-DB-and-Events.md) - solving dual writes between a database and a broker.
- [The-Distinguished-Engineer: Saga Pattern](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/05-Distributed-Transactions/saga_pattern.md) - multi-service workflows with compensating actions.
- [The-Distinguished-Engineer: Event-Driven APIs and AsyncAPI](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/Event-Driven-APIs-and-AsyncAPI-3-1-0-Specification.md) - documenting event contracts.
- [The-Quant-Prep: Trade Representation and Lifecycle](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/02-Trade-Representation-and-Lifecycle.md) and [Front-to-Back Architecture](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/01-Front-to-Back-Architecture.md) - event-sourced trades and integration patterns, applied in finance.
