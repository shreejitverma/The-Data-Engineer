---
type: concept
track: [streaming, platform, pipelines]
tier: advanced
status: solid
prereqs: [windows-watermarks-and-late-data, kafka-streams-and-ksqldb]
est_hours: 2.5
aliases: [Stream-table duality, Changelog, Interval join, Temporal join, Lookup join, As-of join, Stream enrichment]
sources: [Apache Flink 2.3 documentation - Joins in Flink SQL https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/joins/, Apache Flink 2.3 documentation - Hints (STATE_TTL and LOOKUP) https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/hints/, Apache Spark 4.3.0 documentation - Stream-stream joins https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html, Apache Kafka 4.4 documentation - Kafka Streams DSL joins https://kafka.apache.org/44/streams/developer-guide/dsl-api/, Sax et al. - Streams and Tables: Two Sides of the Same Coin (BIRTE 2018), Kleppmann - Designing Data-Intensive Applications ch. 11, Examples executed on DuckDB v2.0.1 and with uv]
---

# Stream-Table Duality and Streaming Joins

A table is the result of applying a stream of changes, and a stream is the history of changes to a table.
That duality is what lets a stream processor treat a compacted Kafka topic as a lookup table, a CDC feed as a replicated database, and an aggregation as a continuously updated table.
It also explains why streaming joins are hard: a join over unbounded inputs must decide how long to remember each side, and the answer depends on what each side is, an event stream or a changing table.
This note develops the duality and then the four join families every engine offers, with state and lateness behavior for each; engine-specific APIs are in [Apache Flink Deep Dive](08-Apache-Flink-Deep-Dive.md), [Spark Structured Streaming](09-Spark-Structured-Streaming.md) and [Kafka Streams and ksqlDB](10-Kafka-Streams-and-ksqlDB.md).

## TL;DR

- A stream of upserts (key, value, with null as delete) materializes into a table by keeping the latest value per key; a table emits a changelog stream of inserts, updates and deletes; compaction keeps the table and discards the history.
- Stream-stream joins must bound time: an interval or window join keeps each side only as long as the time condition plus the watermark delay allows, so state is bounded and very late records are dropped.
- Stream-table joins enrich events with reference data; whether the event sees the table as of its own event time (temporal join, versioned table) or as of processing time (lookup join, latest value) decides whether replays are reproducible.
- Regular (unbounded) joins between two changing tables keep both inputs in state forever and emit retractions; they need TTL, a different join type, or a streaming database.
- Every join needs co-partitioning or a broadcast: both sides keyed and partitioned the same way, or one side small enough to copy everywhere.

## Learning objectives

- Explain the stream-table duality and how changelogs, compaction and materialization relate.
- Implement stream-stream windowed and interval joins and reason about their state.
- Implement stream-table, temporal and lookup joins, and choose between them.
- Handle join state growth and late data in each join type.

## Core concepts

### Streams and tables are two views of one log

```mermaid
flowchart LR
    S[Stream of changes: c1=DE, c2=FR, c1=AT, c3=US, c2=null, c3=CA] -->|materialize: keep latest per key, drop tombstones| T[(Table: c1=AT, c3=CA)]
    T -->|emit changelog: insert, update, delete with before and after| S2[Change stream]
    S -->|log compaction keeps the last record per key| C[Compacted topic: c1=AT, c2=null until delete.retention, c3=CA]
```

- **Stream to table.**
  Interpret each record as an upsert of its key and fold them in order; the table at offset n is the latest non-deleted value per key among records up to n.
  This is what Kafka Streams does when it reads a topic as a `KTable`, and what a CDC sink does when it applies change events to a warehouse ([Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md)).
- **Table to stream.**
  Every change to a table can be emitted as an event carrying the before and after values; Debezium change events and Flink's changelog rows (`+I`, `-U`, `+U`, `-D`) are this view.
- **Compaction** is the duality applied to storage: a compacted topic keeps only the latest record per key (and tombstones for a while), which is exactly enough to rebuild the table but not to replay its history.

Two consequences matter for design.
An aggregate over a stream is a table, so its output is a changelog, and downstream must apply it as upserts rather than append it.
And a table can be replicated anywhere by shipping its changelog, which is how Kafka Streams state stores, ksqlDB tables and streaming databases all work ([Streaming Databases and Incremental Views](13-Streaming-Databases-and-Incremental-Views.md)).
Event sourcing applies the same idea to application design, covered in [Event-Driven Architecture and Event Sourcing](../06-Data-Architecture/11-Event-Driven-Architecture-and-Event-Sourcing.md).

### The join families

| Join | Inputs | State kept | Output | Late data | Typical use |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Window join | two streams | both sides for the current window, until the watermark passes window end | pairs in the same window | dropped after the window closes | correlating two event streams per minute |
| Interval join | two streams | each row until the watermark passes its time bound | pairs within a time range of each other | dropped once the matching side is evicted | order to payment within 15 minutes, impression to click within 1 hour |
| Temporal (as-of) join | stream and versioned table | the table's versions back to the stream's watermark | each event with the table version valid at its event time | stream rows behind the watermark are dropped | currency conversion, price at order time, slowly changing attributes |
| Lookup join | stream and external table | none, or a cache | each event with the value at processing time | no notion of lateness | enrichment from a database or key-value store |
| Regular join | two tables or streams | both sides forever, unless TTL | an updating result with retractions | none; everything joins forever | joining two CDC tables |

### Stream-stream joins: bounding state with time

An unbounded inner join of two streams must keep every row forever, because any future row on the other side might match it.
The fix is a time condition that makes old rows irrelevant, combined with watermarks that say when "old" has arrived:

$$
\text{order\_ts} \le \text{pay\_ts} \le \text{order\_ts} + 15\,\text{min}
$$

With that condition, an order row can be evicted once the watermark passes `order_ts + 15 min`, and a payment row once it passes `pay_ts`, because any order it could still match would itself be late.
State is then proportional to arrival rate times (time bound plus watermark delay), not to history.

Engine specifics:

- **Flink SQL** recognises an interval join from an equi-join predicate plus a condition bounding time on both sides (`BETWEEN`, two range predicates, or equality of time attributes), and a window join from `window_start` and `window_end` equality after a window TVF.
- **Spark** supports inner joins without watermarks but keeps state forever; to clean it you define watermarks on both inputs and an event-time range or window condition, and outer joins require both.
  Outer `NULL` results are emitted only after the watermark passes, and in micro-batch mode only when a new batch runs, so a quiet input delays them.
- **Kafka Streams** uses `JoinWindows.ofTimeDifferenceAndGrace(...)` between two co-partitioned `KStream`s; with the non-deprecated API, left and outer results without a match are emitted after the grace period, not eagerly.

### Stream-table joins: which version of the table?

Enriching events with reference data is the most common streaming join, and the key question is which version of the reference row an event should see.

- **Temporal join on a versioned table** (Flink `FOR SYSTEM_TIME AS OF o.order_time`, Kafka Streams with a versioned store, DuckDB `ASOF JOIN` in batch): each event joins the row version valid at its event time.
  Results are reproducible on replay and correct for late events, at the cost of keeping table versions back to the watermark.
- **Join against the latest value** (Kafka Streams `KStream`-`KTable` with a non-versioned store, Flink processing-time temporal join, ksqlDB stream-table join): each event joins whatever the table holds when the event is processed.
  Cheap and simple, but a replay or a backlog joins old events with new reference values.
- **Lookup join** (Flink `FOR SYSTEM_TIME AS OF o.proc_time` against a JDBC or key-value connector, or Async I/O in the DataStream API): query an external system per event, usually with a cache.
  No state in the processor and always fresh, but every lookup adds latency and load on the external system, cache staleness is a correctness decision, and replays are not reproducible.

For a slowly changing dimension the temporal join is the streaming analogue of joining a fact to the dimension row valid at the fact's time ([Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md)).

### Regular joins between tables and their state

A regular join in Flink SQL keeps "both sides of the join input in Flink state forever" (Flink 2.3 documentation), and any update on either side produces retractions of old results and new results.
That is the right semantics for joining two CDC tables, but it has three costs: state grows with both tables, each update can fan out into many retractions, and sinks must handle updates.
The mitigations, in order of preference:

1. Replace it with a time-bounded or temporal join if the semantics allow.
2. Set state retention: the `STATE_TTL` hint per input (`/*+ STATE_TTL('o'='1d', 'p'='12h') */`) or `table.exec.state.ttl`, accepting that rows older than the TTL stop joining.
3. Use the newer join operators that reduce state (Flink 2.1 introduced delta join and multi-join for this purpose).
4. Move the join to a system built for incremental views over changing tables, such as a streaming database.

### Partitioning for joins

Both sides of a keyed join must be partitioned by the join key so matching rows meet in one task.
Kafka Streams requires co-partitioned input topics (same key, partition count and partitioner) and inserts a repartition topic when you rekey; Flink and Spark shuffle by the join key automatically.
For a small table, broadcast it instead: Kafka Streams `GlobalKTable`, Flink broadcast state, and Spark broadcast stream-static joins avoid shuffling the large stream at the cost of a full copy per task.
A hot join key (one customer with most of the traffic) skews joins exactly as it skews aggregations.

## Worked examples

All SQL runs as-is in the `duckdb` CLI (v2.0.1); DuckDB is a batch engine, so these show the semantics each streaming join must reproduce incrementally.

### Example 1: materializing a changelog and recovering the change stream

```sql
CREATE TABLE customer_changelog AS SELECT * FROM (VALUES
  (0, 'c1', 'DE'), (1, 'c2', 'FR'), (2, 'c1', 'AT'), (3, 'c3', 'US'), (4, 'c2', NULL), (5, 'c3', 'CA')
) t("offset", customer_id, country);

SELECT 3 AS as_of_offset, customer_id, country
FROM customer_changelog WHERE "offset" <= 3
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY "offset" DESC) = 1 AND country IS NOT NULL
UNION ALL
SELECT 5, customer_id, country
FROM customer_changelog WHERE "offset" <= 5
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY "offset" DESC) = 1 AND country IS NOT NULL
ORDER BY as_of_offset, customer_id;
```

| as_of_offset | customer_id | country |
| ---: | :--- | :--- |
| 3 | c1 | AT |
| 3 | c2 | FR |
| 3 | c3 | US |
| 5 | c1 | AT |
| 5 | c3 | CA |

```sql
SELECT "offset", customer_id,
       LAG(country) OVER (PARTITION BY customer_id ORDER BY "offset") AS before,
       country AS after,
       CASE WHEN LAG("offset") OVER (PARTITION BY customer_id ORDER BY "offset") IS NULL THEN 'insert'
            WHEN country IS NULL THEN 'delete' ELSE 'update' END AS change
FROM customer_changelog ORDER BY "offset";
```

| offset | customer_id | before | after | change |
| ---: | :--- | :--- | :--- | :--- |
| 0 | c1 | NULL | DE | insert |
| 1 | c2 | NULL | FR | insert |
| 2 | c1 | DE | AT | update |
| 3 | c3 | NULL | US | insert |
| 4 | c2 | FR | NULL | delete |
| 5 | c3 | US | CA | update |

The table depends on the offset you stop at, which is why a stream processor's "table" is always a table as of some position; the tombstone at offset 4 removes `c2`.
Recovering `before` and `after` turns the table back into the change stream a CDC tool would emit, using the window functions from [Window Functions](../02-SQL/07-Window-Functions.md).

### Example 2: an interval join and the state it needs

```sql
SELECT o.order_id, o.order_ts, p.payment_id, p.pay_ts
FROM orders o LEFT JOIN payments p
  ON p.order_id = o.order_id
 AND p.pay_ts BETWEEN o.order_ts AND o.order_ts + INTERVAL 15 MINUTE
ORDER BY o.order_id;
```

| order_id | order_ts | payment_id | pay_ts |
| :--- | :--- | :--- | :--- |
| o1 | 2026-12-01 10:00:00 | p1 | 2026-12-01 10:03:00 |
| o2 | 2026-12-01 10:05:00 | NULL | NULL |
| o3 | 2026-12-01 10:20:00 | p3 | 2026-12-01 10:22:00 |

Payment `p2` came 26 minutes after `o2`, outside the bound, so `o2` is unpaid; a streaming engine can only emit that `NULL` row once the watermark passes 10:20, which is why outer interval joins add latency.

To see the state effect, a simulation streams 5,000 orders over 4 hours with 97% paid after an exponential delay averaging 4 minutes, arrival jitter of up to 30 seconds and 1% of payments delayed a further 10 minutes, then runs the join with no eviction and with watermark-based eviction (2-minute watermark delay):

```python
# order rows evicted when watermark > order_ts + 15 min; payment rows when watermark > pay_ts
if evict:
    orders = {k: v for k, v in orders.items() if v + WIN >= wm}
    pays = {k: v for k, v in pays.items() if v >= wm}
```

```text
pairs that satisfy the join condition (ground truth): 4747
```

| strategy | matched pairs | records dropped as late | peak rows in join state | rows in state at end |
| :--- | ---: | ---: | ---: | ---: |
| regular join, no eviction | 4747 | 0 | 9853 | 9853 |
| interval join, watermark 2 min | 4707 | 41 | 454 | 1 |

The interval join keeps at most 454 rows instead of every row ever seen (and the unbounded figure keeps growing with time), at the cost of 40 matches lost to records that arrived more than 2 minutes behind the watermark.
The trade-off is the same as for windows: a longer watermark delay recovers more of those matches and holds proportionally more state.

### Example 3: temporal join versus latest-value join

```sql
SELECT o.order_id, o.order_ts, o.currency, r.valid_from, r.usd_rate,
       ROUND(o.amount * r.usd_rate, 2) AS amount_usd
FROM orders o ASOF LEFT JOIN fx_rates r
  ON o.currency = r.currency AND o.order_ts >= r.valid_from
ORDER BY o.order_id;
```

| order_id | order_ts | currency | valid_from | usd_rate | amount_usd |
| :--- | :--- | :--- | :--- | ---: | ---: |
| o1 | 2026-12-01 10:00:00 | EUR | 2026-12-01 09:00:00 | 1.08 | 108.00 |
| o2 | 2026-12-01 10:05:00 | USD | 2026-12-01 00:00:00 | 1.00 | 50.00 |
| o3 | 2026-12-01 10:20:00 | EUR | 2026-12-01 10:10:00 | 1.09 | 87.20 |

Joining the latest rate instead, as a processing-time lookup at 10:30 would:

| order_id | currency | latest_rate | amount_usd_latest |
| :--- | :--- | ---: | ---: |
| o1 | EUR | 1.09 | 109.00 |
| o2 | USD | 1.00 | 50.00 |
| o3 | EUR | 1.09 | 87.20 |

Order `o1` was placed at 10:00 when EUR was 1.08, so the latest-value join overstates it by 1.00 USD; the error depends on when the job happened to run, and a replay next week would give yet another answer.
In Flink SQL the temporal version is:

```sql
-- Flink 2.x, illustrative: fx_rates must be a versioned table (primary key and event-time attribute).
SELECT o.order_id, o.amount * r.usd_rate AS amount_usd
FROM orders AS o
JOIN fx_rates FOR SYSTEM_TIME AS OF o.order_time AS r
  ON o.currency = r.currency;
```

## Pitfalls

- Writing an unbounded stream-stream join (no time condition), which keeps both inputs in state forever.
- Using a processing-time lookup or latest-value join where the business needs the value at event time, and getting different results on every replay.
- Forgetting that an aggregate's output is a changelog and appending its updates downstream.
- Expecting outer join `NULL` rows promptly; they wait for the watermark, and in Spark for the next micro-batch.
- Joining non-co-partitioned Kafka topics in Kafka Streams, or rekeying without noticing the repartition topic it creates.
- Setting join state TTL shorter than the longest legitimate gap between matching rows, which silently drops matches.
- Hammering an external database with a lookup join without a cache or async I/O.
- Ignoring tombstones when materializing a compacted topic, so deleted keys reappear.

## Interview questions

> [!question]- stream-joins-duality | What is the stream-table duality?
> A table is the result of applying a stream of changes in order, keeping the latest value per key, and a stream is the changelog of a table.
> Each can be converted into the other, which is how compacted topics, KTables and CDC replication work.

> [!question]- stream-joins-aggregate-output | Why must the output of a streaming aggregation be treated as upserts?
> An aggregation produces a table, so each output record is a new value for its key that replaces the previous one.
> Appending the updates downstream counts each key several times.

> [!question]- stream-joins-interval-eviction | How does an interval join bound its state?
> The time condition makes old rows unable to match future rows, and the watermark says when those future rows can no longer arrive.
> Each row is evicted once the watermark passes its time bound, so state scales with arrival rate times the bound plus the watermark delay.

> [!question]- stream-joins-temporal-vs-lookup | What is the difference between a temporal join and a lookup join?
> A temporal join on a versioned table matches each event with the row version valid at the event's time, so replays are reproducible.
> A lookup join queries the external table at processing time, so results depend on when the job ran, but it keeps no state.

> [!question]- stream-joins-regular-join-cost | Why are regular joins between two changing tables expensive in a stream processor?
> Both inputs stay in state forever, and every update on either side retracts and re-emits all affected results.
> Use a TTL, a time-bounded or temporal join, a delta join, or a streaming database instead.

> [!question]- stream-joins-outer-delay | Why does a streaming left outer join emit unmatched rows late?
> The engine can only declare that no match will come after the watermark passes the row's time bound.
> In Spark's micro-batch engine the result also waits for the next batch, which only runs when new data arrives.

> [!question]- stream-joins-broadcast | When would you broadcast the table side of a stream-table join?
> When the table is small enough to copy to every task, so the large stream need not be shuffled or co-partitioned.
> The cost is a full copy per task and, in Kafka Streams' GlobalKTable, no time semantics.

> [!question]- stream-joins-tombstone | What is a tombstone and what happens if a consumer ignores it?
> A record with a key and a null value, meaning the key was deleted.
> A consumer that ignores tombstones while materializing a table keeps deleted rows forever.

## Further reading

- Matthias J. Sax et al., "Streams and Tables: Two Sides of the Same Coin", BIRTE 2018.
- Apache Flink documentation, [Joins](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/joins/) and [Hints](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/hints/).
- Apache Spark documentation, [Stream-stream joins](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html).
- Apache Kafka documentation, [Kafka Streams DSL: joining](https://kafka.apache.org/44/streams/developer-guide/dsl-api/).
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 11, "Stream joins".
- [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) for the batch semantics these joins incrementalize.
