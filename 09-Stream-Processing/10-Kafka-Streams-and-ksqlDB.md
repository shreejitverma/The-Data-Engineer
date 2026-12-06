---
type: concept
track: [streaming, platform, pipelines]
tier: advanced
status: solid
prereqs: [kafka-producers-and-consumers, stateful-stream-processing]
est_hours: 2
aliases: [Kafka Streams, ksqlDB, KStream, KTable, GlobalKTable, Changelog topic, Standby replicas]
sources: [Apache Kafka 4.4 documentation - Kafka Streams DSL https://kafka.apache.org/44/streams/developer-guide/dsl-api/, Apache Kafka 4.4 documentation - Kafka Streams configs https://kafka.apache.org/44/configuration/kafka-streams-configs/, Apache Kafka 4.4 documentation - Streams Rebalance Protocol https://kafka.apache.org/44/streams/developer-guide/streams-rebalance-protocol/, Apache Kafka 4.2 upgrade notes (KIP-1071 production ready) https://kafka.apache.org/44/getting-started/upgrade/, ksqlDB documentation - Time and Windows https://docs.ksqldb.io/en/latest/concepts/time-and-windows-in-ksqldb-queries/, ksqlDB documentation - Queries https://docs.ksqldb.io/en/latest/concepts/queries/, confluentinc/ksql GitHub repository (latest standalone tag v0.29.0 and Confluent Community License) https://github.com/confluentinc/ksql, Sax et al. - Streams and Tables: Two Sides of the Same Coin (BIRTE 2018), Arithmetic executed with uv]
---

# Kafka Streams and ksqlDB

Kafka Streams is a Java library for stateful stream processing that runs inside your application, with Kafka itself as the cluster manager, the state replication layer and the source of truth.
ksqlDB is a SQL server built on Kafka Streams.
Both live entirely on Kafka, which is their strength (no separate processing cluster) and their limit (Kafka in, Kafka out).
No sibling repository covers them; the stream-table duality they are built on is developed in [Stream-Table Duality and Streaming Joins](11-Stream-Table-Duality-and-Streaming-Joins.md), and state concepts in [Stateful Stream Processing](03-Stateful-Stream-Processing.md).

## TL;DR

- A `KStream` is a stream of independent events, a `KTable` is a changelog interpreted as the latest value per key (partitioned like its topic), and a `GlobalKTable` is a full copy of a table on every instance, with no time semantics.
- A topology is split into sub-topologies and tasks, one task per input partition; tasks are the unit of parallelism, state ownership and failover, spread over instances in a consumer group or, since Kafka 4.2, a broker-managed streams group (KIP-1071).
- State stores are local RocksDB (or in-memory) stores backed by compacted changelog topics; failover restores from the changelog, and standby replicas (`num.standby.replicas`, default 0) keep warm copies to make failover fast.
- `processing.guarantee=exactly_once_v2` wraps consume, state update and produce in one Kafka transaction, and commits every 100 ms by default instead of 30 seconds.
- ksqlDB expresses streams, tables, windowed aggregates and joins in SQL with push and pull queries; it is licensed under the Confluent Community License, its last standalone release tag is v0.29.0, and it now ships as part of Confluent Platform.
- Choose Kafka Streams for Kafka-to-Kafka microservices that own their state; choose a separate processing cluster (Flink, Spark) for non-Kafka sources or sinks, very large state, or a shared platform team.

## Learning objectives

- Explain `KStream`, `KTable` and `GlobalKTable` and the semantics of operations on each.
- Explain tasks, state stores, changelog topics, standby replicas and how failover works.
- Write stream processing queries in ksqlDB and explain push and pull queries.
- Decide between Kafka Streams, ksqlDB and a separate processing cluster.

## Core concepts

### The library model

```mermaid
flowchart LR
    subgraph App instance 1
        T0[Task 0_0: partition 0] --> S0[(RocksDB store, partition 0)]
        T1[Task 0_1: partition 1] --> S1[(RocksDB store, partition 1)]
        SB[Standby of task 0_2] --> S2b[(Copy of store, partition 2)]
    end
    subgraph App instance 2
        T2[Task 0_2: partition 2] --> S2[(RocksDB store, partition 2)]
        SB2[Standby of task 0_0]
    end
    IN[(Input topic: 3 partitions)] --> T0
    IN --> T1
    IN --> T2
    S0 -->|every update| CL[(Changelog topic, compacted, 3 partitions)]
    S1 --> CL
    S2 --> CL
    CL -->|continuous replay| SB
    CL -->|continuous replay| SB2
    T0 --> OUT[(Output topic)]
    T1 --> OUT
    T2 --> OUT
```

- There is no cluster to deploy: you run N instances of your application with the same `application.id`, and Kafka assigns work among them.
- The topology is cut into **sub-topologies** at repartition points, and each sub-topology into **tasks**, one per partition of its input topics; a task owns its partitions' state, so tasks are the unit of parallelism and failover.
- Each task's state lives in a local store and every write is also sent to a compacted **changelog topic**; a task moved to another instance rebuilds its store by replaying the changelog.
- **Standby replicas** are tasks that only replay a changelog to keep a warm copy; on failover the standby becomes active after replaying a small tail instead of the whole store.
- **Repartition topics** are internal topics created when an operation needs data keyed differently (`groupBy` on a new key, a join on a non-key column), the Kafka Streams equivalent of a shuffle; each one costs a full extra write and read of the data through Kafka.

Kafka Streams 4.x requires Java 11 or later, and its clients follow the broker compatibility rules in [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md).

### KStream, KTable and GlobalKTable

| Abstraction | A record means | Partitioning | Typical operations | Time semantics |
| :--- | :--- | :--- | :--- | :--- |
| `KStream` | an independent event | as the topic | `filter`, `map`, `flatMap`, `groupByKey`, windowed aggregation, stream-stream join | record timestamps and windows |
| `KTable` | an upsert of the value for its key (null deletes) | as the topic, so a co-partitioned stream can join it | aggregations into tables, table-table joins, foreign-key joins | a versioned store keeps history for timestamp-correct joins |
| `GlobalKTable` | an upsert, but every instance reads all partitions | none: full copy on each instance | stream-to-global-table joins on any field without repartitioning | none: "a GlobalKTable has no notion of time" |

Semantics that cause bugs:

- Aggregating a `KStream` produces a `KTable`, so its output topic is a changelog: consumers must treat it as upserts per key, not as events.
- A `KTable` emits an update for every change unless suppressed or cached; `cache.max.bytes.buffering` and the commit interval decide how many intermediate updates reach downstream.
- `GlobalKTable` lookups are not time-synchronized with the stream: a stream record joins whatever value the global table holds at processing time, which makes replays non-deterministic.
- Stream-table joins with a regular `KTable` are also processing-order based unless the table uses a versioned store, in which case the stream record joins "the latest-by-timestamp record with timestamp less than or equal to the stream record's timestamp" (Kafka 4.4 DSL docs).

### Windowing and emission

Kafka Streams has no watermarks; windows close when stream time (the largest timestamp a task has seen) passes the window end plus the grace period, as explained in [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md).
Use `TimeWindows.ofSizeAndGrace(...)` or `ofSizeWithNoGrace(...)` to make grace explicit, and `suppress(Suppressed.untilWindowCloses(...))` to emit one final result per window instead of every update.
ksqlDB uses a default grace period of 24 hours when none is specified, so windows stay open, and state stays allocated, for a day unless you set `GRACE PERIOD` explicitly.

### Exactly-once and commits

With `processing.guarantee=exactly_once_v2`, each task's commit is a Kafka transaction containing its output records, its changelog writes and its input offsets ([Exactly Once Processing](04-Exactly-Once-Processing.md)).
The default `commit.interval.ms` becomes 100 ms (30 seconds under `at_least_once`, the default guarantee), because output is visible to `read_committed` consumers only at commit.
The documentation notes that exactly-once needs at least three brokers by default for the transaction state log.
On failure, uncommitted state changes are discarded with the aborted transaction and the store is rebuilt from the changelog's committed contents, which is why an unclean shutdown under exactly-once can trigger a full store restore.

### Rebalancing: classic and streams groups

Classically, Kafka Streams uses the consumer group protocol with a client-side task assignor that balances stateful tasks, prefers instances with caught-up state, and uses warmup replicas to move tasks gradually (`acceptable.recovery.lag`, 10,000 offsets by default, defines "caught up").
KIP-1071 adds a broker-driven **streams group** (`group.protocol=streams`), production ready since Kafka 4.2 and enabled by default on new 4.2 clusters; the broker computes assignments with the `sticky` assignor and removes the global synchronization barrier, much as KIP-848 did for consumers.
In Kafka 4.4 it still has documented gaps: no warmup tasks, no built-in rack-aware or high-availability assignor, no regex subscriptions, no online migration from classic groups, and significant topology changes require a new group.
Static membership with streams groups requires 4.4 clients and brokers.

### Error handling

Kafka 4.4 defaults to stopping on bad records (`LogAndFailExceptionHandler` for deserialization, `LogAndFailProcessingExceptionHandler` for processing).
`errors.dead.letter.queue.topic.name` makes the default handlers write failing records to a dead-letter topic instead, as described in [Schema Registry and Stream Serialization](07-Schema-Registry-and-Stream-Serialization.md).

### ksqlDB

ksqlDB runs Kafka Streams topologies generated from SQL.

```sql
-- ksqlDB, illustrative; not executed here.
CREATE STREAM pageviews (user_id VARCHAR KEY, page VARCHAR, ts BIGINT)
  WITH (KAFKA_TOPIC = 'pageviews', VALUE_FORMAT = 'AVRO', TIMESTAMP = 'ts');

CREATE TABLE users (user_id VARCHAR PRIMARY KEY, country VARCHAR)
  WITH (KAFKA_TOPIC = 'users', VALUE_FORMAT = 'AVRO');

-- Persistent query: a continuously maintained table, written to a changelog topic
CREATE TABLE views_per_country AS
  SELECT u.country, COUNT(*) AS views
  FROM pageviews p JOIN users u ON p.user_id = u.user_id
  WINDOW TUMBLING (SIZE 1 MINUTE, GRACE PERIOD 30 SECONDS)
  GROUP BY u.country
  EMIT CHANGES;

-- Pull query: current value for one key, like a database lookup
SELECT * FROM views_per_country WHERE country = 'DE';

-- Push query: subscribe to changes
SELECT * FROM views_per_country EMIT CHANGES;
```

- **Persistent queries** (`CREATE STREAM AS SELECT`, `CREATE TABLE AS SELECT`) run continuously and write to Kafka topics.
- **Push queries** (`EMIT CHANGES`) stream refinements to a client as results change.
- **Pull queries** look up the current state of a materialized table, like a key-value read.
- `EMIT FINAL` on a windowed aggregation suppresses intermediate results and emits once per window.

Status matters for platform choices: ksqlDB is source-available under the Confluent Community License rather than Apache 2.0, its last standalone release tag on GitHub is v0.29.0 (later builds are versioned with Confluent Platform), and Confluent Cloud also offers Flink SQL.
Treat it as a good fit when you already run Confluent Platform and want SQL over Kafka topics, and evaluate Flink SQL for new platforms.

### When to use Kafka Streams, ksqlDB or a processing cluster

| Criterion | Kafka Streams | ksqlDB | Flink or Spark cluster |
| :--- | :--- | :--- | :--- |
| Sources and sinks | Kafka only (Connect for the rest) | Kafka only | Kafka, files, databases, lakehouse tables, queues |
| Deployment | a library inside your service; scale by running more instances | a server cluster you operate | a separate cluster or managed service |
| Ownership | the service team owns code, state and on-call | a platform team operates servers; users write SQL | usually a platform team |
| State size | per-instance local RocksDB, restored from changelogs; restore time grows with state | same as Kafka Streams | RocksDB or remote state with incremental checkpoints to object storage |
| Event-time features | grace and suppression, no watermarks, no side outputs | windows with grace and `EMIT FINAL` | watermarks, allowed lateness, side outputs, alignment |
| Exactly-once | within Kafka (`exactly_once_v2`) | within Kafka | two-phase-commit sinks to Kafka, files and table formats |
| Best fit | stateful microservices: enrichment, aggregation, materialized views for a service | SQL over topics for teams already on Confluent | shared streaming platform, complex pipelines, large state, lakehouse sinks |

The decisive question is usually ownership: Kafka Streams fits when one team owns a Kafka-to-Kafka service end to end and wants to deploy it like any other service; a processing cluster fits when many pipelines share infrastructure and operators.

## Worked examples

### Example 1: a Kafka Streams enrichment and windowed aggregation

```java
// Kafka Streams 4.x, illustrative; not executed here.
Properties props = new Properties();
props.put(StreamsConfig.APPLICATION_ID_CONFIG, "orders-per-country");
props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9092");
props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
props.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 1);
props.put("group.protocol", "streams");                           // KIP-1071, Kafka 4.2+ brokers

StreamsBuilder builder = new StreamsBuilder();
KStream<String, Order> orders = builder.stream("orders");          // keyed by customer_id
KTable<String, Customer> customers = builder.table("customers");   // keyed by customer_id

orders.join(customers, (order, customer) -> new CountryAmount(customer.country(), order.amount()))
      .selectKey((customerId, ca) -> ca.country())                // rekey: creates a repartition topic
      .groupByKey()
      .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(30)))
      .aggregate(() -> 0L, (country, ca, sum) -> sum + ca.amount())
      .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
      .toStream()
      .to("revenue-per-country-per-minute");

new KafkaStreams(builder.build(props), props).start();
```

- The stream-table join requires `orders` and `customers` to be co-partitioned: same key, same partition count, same partitioner.
- The startup co-partitioning check compares only partition counts and fails the application if they differ; a different partitioner or key serialisation passes the check and silently loses joins, so repartition one side first in either case.
- `selectKey` changes the key, so the following `groupByKey` writes through a repartition topic, doubling Kafka traffic for this stream.
- Without a versioned store on `customers`, a replay joins each order with the customer row present at processing time, not at order time; with one, the join is timestamp-correct.
- `suppress` emits exactly one record per country per minute, after stream time passes the window end plus 30 seconds.

### Example 2: how long does failover take?

Assumptions: a 48-partition input (48 tasks), 6 instances, 300 GB of state in total, and an assumed 80 MB/s changelog restore rate per instance (measure yours; it depends on RocksDB settings, disk and broker load).

```python
tasks_per_instance = 48 / 6
gb_per_instance = 300 / 6
restore_s = gb_per_instance * 1000 / 80
standby_catchup_s = 10_000 * 1 / 1000 / 80      # acceptable.recovery.lag records of 1 KB
```

```text
tasks per instance = 48 / 6 = 8
state per instance = 300 GB / 6 = 50 GB (6.25 GB per task)
restore after losing one instance, no standby: 50 GB / 80 MB/s = 625 s = 10.4 min (spread over survivors: 125 s if perfectly parallel)
with a caught-up standby: replay at most 10000 records x 1 KB = 10 MB -> 0.125 s
standby cost: extra local disk 50 GB per instance per standby replica, plus changelog read traffic
```

Without standbys, the tasks of a failed instance are unavailable for roughly 2 to 10 minutes while their stores are rebuilt, depending on how evenly the restore spreads.
One standby replica turns that into a sub-second catch-up, at the cost of doubling local state disk and changelog read traffic.
For services with latency SLOs, `num.standby.replicas=1` is the norm; the default of 0 suits only small state or tolerant consumers.

### Example 3: the same aggregation in ksqlDB

```sql
CREATE TABLE revenue_per_country AS
  SELECT c.country, SUM(o.amount) AS revenue
  FROM orders o JOIN customers c ON o.customer_id = c.customer_id
  WINDOW TUMBLING (SIZE 1 MINUTE, GRACE PERIOD 30 SECONDS)
  GROUP BY c.country
  EMIT FINAL;
```

ksqlDB generates the same topology as Example 1, including the repartition by country and the changelog for the aggregate, and runs it on its server cluster.
The trade-off is control: you cannot add custom state, side outputs or a versioned-store choice beyond what the SQL dialect exposes, and every query shares the servers' resources.

## Pitfalls

- Joining a stream and a table that are not co-partitioned (different partition counts or partitioners) and getting missing joins.
- Rekeying casually (`selectKey`, `groupBy` on a new key), creating repartition topics that double traffic and storage.
- Running large state without standby replicas and discovering a 10-minute restore during the first node failure.
- Treating the output of a `KTable` aggregation as an event stream and summing its updates downstream.
- Using a `GlobalKTable` for data that must join at event time; it has no time semantics.
- Changing the topology (adding an operator before a stateful one) without explicit names for processors and stores, which renames internal topics and orphans state.
- Leaving ksqlDB windows at the default 24-hour grace period and paying for a day of state.
- Placing the `state.dir` on ephemeral container storage without standbys, so every pod restart is a full restore.

## Interview questions

> [!question]- stream-kstreams-kstream-vs-ktable | What is the difference between a KStream and a KTable?
> A `KStream` treats each record as an independent event, while a `KTable` treats each record as an upsert of the latest value for its key, with null meaning delete.
> Aggregating a stream yields a table, whose output topic is a changelog of updates.

> [!question]- stream-kstreams-globalktable | When would you use a GlobalKTable instead of a KTable?
> For small reference data you want to join on any field without co-partitioning or repartitioning, since every instance holds the full table.
> The cost is a full copy per instance and no time semantics, so joins are processing-order dependent.

> [!question]- stream-kstreams-changelog | How does Kafka Streams make local state fault tolerant?
> Every store write is also written to a compacted changelog topic.
> A task moved to another instance rebuilds its store by replaying that changelog, or takes over a standby replica that has been replaying it continuously.

> [!question]- stream-kstreams-standby | What do standby replicas buy and cost?
> Near-instant failover, because the standby only replays the changelog tail before becoming active.
> They cost a second copy of the state on disk and extra changelog read traffic.

> [!question]- stream-kstreams-eos-commit | Why does the default commit interval drop from 30 seconds to 100 ms under exactly_once_v2?
> Each commit is a Kafka transaction, and downstream `read_committed` consumers see output only when it commits.
> A short interval keeps end-to-end latency low, at the cost of more transactions.

> [!question]- stream-kstreams-copartition | What does co-partitioning mean, and why does a stream-table join need it?
> Both topics have the same key, the same number of partitions and the same partitioner, so a given key lands in the same partition number on both.
> Each task joins only its own partitions, so without co-partitioning matching records would be in different tasks.

> [!question]- stream-kstreams-kip1071 | What does the KIP-1071 streams rebalance protocol change, and what is still missing in Kafka 4.4?
> The broker computes task assignments for a dedicated streams group, removing the client-side leader and global synchronization barrier; it is production ready since 4.2.
> In 4.4 it lacks warmup tasks, a built-in rack-aware or high-availability assignor, regex subscriptions and online migration from classic groups.

> [!question]- stream-kstreams-vs-cluster | When is Kafka Streams a better choice than Flink?
> When one team owns a Kafka-to-Kafka service and wants to deploy it like any other application, with moderate state and no non-Kafka sinks.
> Flink is better for shared platforms, very large state, non-Kafka sources and sinks, and rich event-time handling.

> [!question]- stream-kstreams-ksqldb-pull-push | What is the difference between a push query and a pull query in ksqlDB?
> A push query subscribes to a stream of result changes and keeps running.
> A pull query returns the current state of a materialized table for a key and terminates, like a database lookup.

## Further reading

- Apache Kafka documentation, [Kafka Streams DSL](https://kafka.apache.org/44/streams/developer-guide/dsl-api/) and [Streams Rebalance Protocol](https://kafka.apache.org/44/streams/developer-guide/streams-rebalance-protocol/).
- Apache Kafka documentation, [Kafka Streams configs](https://kafka.apache.org/44/configuration/kafka-streams-configs/).
- Matthias J. Sax et al., "Streams and Tables: Two Sides of the Same Coin", BIRTE 2018.
- ksqlDB documentation, [Time and Windows](https://docs.ksqldb.io/en/latest/concepts/time-and-windows-in-ksqldb-queries/) and [Queries](https://docs.ksqldb.io/en/latest/concepts/queries/).
- Mitch Seymour, *Mastering Kafka Streams and ksqlDB*, O'Reilly 2021.
- Apache Kafka, KIP-889 "Versioned State Stores" and KIP-1071 "Streams Rebalance Protocol".
