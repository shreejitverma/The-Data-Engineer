---
type: concept
track: [streaming, platform, pipelines]
tier: senior
status: solid
prereqs: [stream-table-duality-and-streaming-joins]
est_hours: 2
aliases: [Streaming database, Incremental view maintenance, IVM, Materialize, RisingWave, Differential dataflow, DBSP, Dynamic tables]
sources: [Materialize documentation - Isolation levels https://materialize.com/docs/get-started/isolation-level/, Materialize documentation - Views and Clusters https://materialize.com/docs/concepts/views/, Materialize platform database architecture design doc https://github.com/MaterializeInc/materialize/blob/main/doc/developer/platform/architecture-db.md, Materialize repository README and LICENSE (Business Source License 1.1) https://github.com/MaterializeInc/materialize, RisingWave documentation - Architecture https://docs.risingwave.com/get-started/architecture, RisingWave design docs - Architecture design https://risingwavelabs.github.io/risingwave/design/architecture-design.html, RisingWave repository README (Apache-2.0; v3.1.2 on 2026-11-23) https://github.com/risingwavelabs/risingwave, Budiu Chajed McSherry Ryzhyk Tannen - DBSP Automatic Incremental View Maintenance for Rich Query Languages (VLDB 2023), McSherry Murray Isaacs Isard - Differential Dataflow (CIDR 2013), Murray et al. - Naiad A Timely Dataflow System (SOSP 2013), Apache Flink 2.3 documentation - Materialized Table https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/materialized-table/overview/, Snowflake documentation - CREATE DYNAMIC TABLE https://docs.snowflake.com/en/sql-reference/sql/create-dynamic-table, Gupta and Mumick - Maintenance of Materialized Views Problems Techniques and Applications (IEEE Data Engineering Bulletin 1995), Simulation executed with uv]
---

# Streaming Databases and Incremental Views

A streaming database lets you write ordinary SQL views over changing data and keeps their results up to date as inputs change, instead of recomputing them on a schedule or making you write a stream processing job.
The idea underneath is incremental view maintenance (IVM): when a base table changes by $\Delta$, compute the change to the view from $\Delta$ and a small amount of state, not from the whole table.
This note explains IVM, the architectures of Materialize and RisingWave, how streaming databases compare with a stream processor plus an OLAP store, and what consistency a streaming SQL system actually gives you.
It builds directly on [Stream-Table Duality and Streaming Joins](11-Stream-Table-Duality-and-Streaming-Joins.md); no sibling repository covers this topic.

## TL;DR

- Incremental view maintenance represents changes as weighted rows (+1 insert, -1 delete, update as both) and derives each operator's output delta from its input deltas; filter, project and union need no state, linear aggregates (SUM, COUNT) need one small record per group, joins need indexed state of both inputs, and non-invertible aggregates (MIN, MAX, distinct) need the full multiset.
- Materialize builds on Timely and Differential Dataflow with separate storage, compute and adapter layers, durable timestamped changelogs in object storage, and strict serializable reads by default.
- RisingWave is a PostgreSQL-wire-compatible streaming database that keeps operator state and materialized views in an LSM store (Hummock) on object storage, checkpointed by barriers like Flink.
- Compared with "Flink plus an OLAP store", a streaming database removes a hop and a second copy, and makes the view and its serving layer consistent with each other; it is weaker at ad hoc scans over huge history and at arbitrary non-SQL logic.
- The consistency question to ask any streaming SQL system is: do reads see a single consistent timestamp across all inputs and views, or can a query observe a join half-updated?

## Learning objectives

- Explain incremental view maintenance and which operators are cheap or expensive to maintain.
- Describe the Materialize and RisingWave architectures and what each optimises for.
- Compare streaming databases with stream processors plus OLAP stores and with scheduled incremental refresh.
- Identify the consistency guarantees of streaming SQL systems and test for them.

## Core concepts

### From batch views to incremental views

A batch materialized view is recomputed on a schedule: correct at refresh time, stale in between, and costing a full scan each time.
A stream processor job is incremental but makes you think in streams, windows and state.
Incremental view maintenance gives the SQL author the batch mental model with the stream processor's cost model: write `CREATE MATERIALIZED VIEW ... AS SELECT ...`, and the system keeps it current.

The classic database literature on view maintenance dates back to the 1980s and 1990s (Gupta and Mumick's 1995 survey); what changed is that dataflow engines made it general and scalable:

- **Differential Dataflow** (McSherry et al., CIDR 2013), built on Naiad's timely dataflow model (SOSP 2013), maintains arbitrary relational and iterative computations over collections that change at logical timestamps.
- **DBSP** (Budiu, Chajed, McSherry, Ryzhyk and Tannen, VLDB 2023) gives a small algebra of streams of changes with a mechanical rule for incrementalizing any query built from its operators, and underlies the Feldera engine.

### Changes as weighted rows

Represent a table as a multiset where each row has an integer weight: inserting a row adds +1, deleting adds -1, and an update is a -1 for the old row plus a +1 for the new one.
DBSP calls these Z-sets; Flink's changelog rows (`+I`, `-U`, `+U`, `-D`) and Debezium's before and after images are the same idea in different clothes.
With that representation, maintaining a view means pushing weighted deltas through the query plan:

| Operator | Output delta | State needed |
| :--- | :--- | :--- |
| Filter, project, union | apply the operator to the delta itself | none |
| `GROUP BY` with `COUNT`, `SUM` | add weighted values of the delta to each group's totals | one small record per group |
| `AVG` | maintain `SUM` and `COUNT`, divide on read | one small record per group |
| Join $R \bowtie S$ | $\Delta R \bowtie S + R \bowtie \Delta S + \Delta R \bowtie \Delta S$ | both inputs, indexed by the join key (an arrangement) |
| `MIN`, `MAX`, `COUNT(DISTINCT)` | recompute the group's extreme when the current one is deleted | the full multiset of values per group |
| `ORDER BY ... LIMIT k` (Top-N) | update the top k; refill from the remaining rows on delete | all rows per group, or a bounded buffer with fallback |
| Outer joins | inner join delta plus retractions of padded `NULL` rows | as join, plus match counts |
| Recursion (`WITH RECURSIVE`) | iterate deltas to a fixed point | per-iteration state (supported by Differential Dataflow and DBSP-based systems) |

The pattern: invertible, linear operators are cheap; joins cost memory proportional to their inputs; non-invertible aggregates cost memory proportional to the data, not the result.
That is the same state-sizing reasoning as in [Stateful Stream Processing](03-Stateful-Stream-Processing.md), now derived automatically by the planner.

### Materialize

```mermaid
flowchart LR
    SRC[Sources: Postgres and MySQL CDC, Kafka, webhooks] --> ST[STORAGE: ingests and writes definite collections]
    ST --> P[(Durable timestamped changelogs in object storage)]
    P --> CO[COMPUTE clusters: Differential Dataflow keeps indexed and materialized views current]
    CO --> P
    AD[ADAPTER: SQL front end on the Postgres wire protocol, picks read timestamps] --> CO
    AD --> ST
    CL[psql, dbt, BI tools, services] --> AD
    CO --> SK[Sinks: Kafka, Iceberg]
```

- **Layers.**
  Materialize's architecture document splits the system into STORAGE (ingests sources and maintains "definite collections": durable, explicitly timestamped changelogs), COMPUTE (maintains views over those collections) and ADAPTER (interprets SQL and coordinates the others); the compute layer is built on the Timely and Differential Dataflow libraries.
- **Views, indexes and materialized views.**
  A plain view is recomputed on access; an index on a view keeps its results incrementally updated in memory within one cluster; a materialized view persists incrementally updated results to durable storage so other clusters and sinks can use them.
- **Clusters** are pools of compute (CPU, memory, scratch disk) that isolate workloads from each other, so a heavy ingestion view cannot starve serving queries on another cluster.
- **Consistency.**
  Every change carries a logical timestamp, and reads choose a timestamp at which all inputs are complete.
  The default isolation level is strict serializable (serializable plus linearizable); serializable and a bounded-staleness mode trade recency for latency.
- **Interfaces.**
  PostgreSQL wire protocol and dialect for reads, `SUBSCRIBE` for push-style change streams, and dbt for managing views.
- **License.**
  The source is under the Business Source License 1.1, with a free community license for self-managed deployments up to 24 GiB of memory and 48 GiB of disk, per the repository README.

### RisingWave

```mermaid
flowchart LR
    SRC[Sources: Kafka, Pulsar, Kinesis, CDC] --> SN[Streaming nodes: stream graph of actors, operator state]
    SN --> H[(Hummock: LSM state store with SST files in S3, GCS or Azure Blob)]
    CP[Compactor nodes: compact Hummock SSTs] --> H
    M[Meta node: catalog, barrier manager, Hummock manifest] -->|inject barriers per epoch| SN
    FE[Serving nodes: Postgres wire protocol, ad hoc and batch queries] --> H
    SN --> SK[Sinks: Kafka, Iceberg, databases]
    PG[psql, JDBC, BI tools] --> FE
```

- **Disaggregated storage.**
  All persistent data, including operator state and materialized views, lives in object storage through Hummock, an LSM-tree store whose manifest the meta node manages and whose files compactor nodes compact; local disk serves as a cache.
  The README frames the benefit as elastic scaling without data rebalancing and fast recovery.
- **Checkpoints.**
  The meta node injects barriers at the sources; streaming nodes commit their state as barriers pass and forward them; once all barriers are collected and state is uploaded, the checkpoint is a consistent snapshot, and recovery restarts from the last one.
  This is Flink's barrier algorithm ([Apache Flink Deep Dive](08-Apache-Flink-Deep-Dive.md)) applied inside a database.
- **Serving.**
  Serving nodes speak the PostgreSQL wire protocol and run ad hoc queries against tables and materialized views, so applications and BI tools connect as to Postgres.
- **Lakehouse.**
  RisingWave writes Apache Iceberg tables, hosts an Iceberg REST catalog and runs table maintenance itself, per its README.
- **License and version.**
  Apache 2.0; v3.1.2 was released on 23 November 2026.

### Other incremental systems

| System | Model | Where it fits |
| :--- | :--- | :--- |
| Feldera | DBSP-based incremental SQL engine | incremental pipelines with rich SQL, including recursion |
| Flink materialized tables | declare a query and a data freshness target (defaults: 3 minutes in continuous mode, 1 hour in full mode); Flink derives a continuous or scheduled refresh pipeline | Flink-centric lakehouses that want table semantics |
| Snowflake dynamic tables | `TARGET_LAG` plus `REFRESH_MODE` (`AUTO`, `FULL`, `INCREMENTAL` and newer modes), refreshed by a warehouse | warehouse-native pipelines with minutes of lag |
| dbt incremental models | user-written incremental logic on a schedule ([dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md)) | batch pipelines; the author, not the engine, guarantees correctness |

Flink materialized tables and Snowflake dynamic tables express freshness as a target rather than a guarantee, and both are closer to "scheduled incremental refresh with a lag budget" than to the per-change maintenance of Materialize or RisingWave.

### Streaming database or stream processor plus OLAP?

```mermaid
flowchart TB
    subgraph A[Stream processor plus OLAP store]
        K1[Kafka] --> F[Flink job: joins and aggregates] --> K2[Kafka] --> O[(Real-time OLAP: Pinot, Druid, ClickHouse)] --> Q1[Queries]
    end
    subgraph B[Streaming database]
        K3[Kafka or CDC] --> SD[(Streaming database: views maintained and served in one system)] --> Q2[Queries]
    end
```

| Criterion | Stream processor plus OLAP store | Streaming database |
| :--- | :--- | :--- |
| What is precomputed | whatever the job writes; the OLAP store aggregates the rest at query time | each view, maintained per change |
| Query flexibility | high: OLAP stores scan and aggregate large histories ad hoc | best for queries known in advance; ad hoc queries over large history are slower |
| Consistency between views | each pipeline and table is consistent on its own; cross-table reads can mix versions | reads at one timestamp across views (Materialize by default) or one checkpoint snapshot |
| Moving parts | processor, broker topics between stages, OLAP ingestion, schema mapping | one system plus sources |
| Logic beyond SQL | any code (DataStream, process functions) | SQL and user-defined functions |
| Scale profile | proven at very high ingest and query volumes | state is bounded by memory or object storage and the cost of maintaining many views |
| Team fit | platform teams fluent in streaming engines | analysts and application developers fluent in SQL |

Real-time OLAP engines are covered in [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md).
A practical rule: if the questions are known (dashboards, API responses, alerts, feature values) and must be consistent across several derived tables, a streaming database is simpler; if users explore large histories ad hoc, keep an OLAP store and precompute only the expensive parts.

### Consistency of streaming SQL

"Eventually consistent" streaming SQL can return answers that were never true.
The classic failure: a view joins orders with payments, each maintained by a separate pipeline or topic; a reader queries both while one has processed up to 10:00:05 and the other only to 10:00:02, and sees orders without their payments, or totals that do not reconcile.
Questions to ask any system:

- **Internal consistency.** Is every output the result of the query over a consistent prefix of all inputs, or can a join or aggregate emit intermediate results that reflect one input but not another (for example, a retraction and its replacement in different batches)?
- **Read consistency.** Do reads across several views observe a single timestamp or snapshot?
- **Recency.** Does a read reflect everything committed before it started (linearizability), or a possibly older snapshot?
- **Transactionality of sources.** Are upstream transactions applied atomically (all rows of a Postgres transaction at one timestamp), or row by row?

Materialize addresses these with explicit timestamps on every change and strict serializable reads by default; RisingWave builds consistent snapshots of all operator state at each barrier checkpoint, so check how its read path relates to the checkpoint interval for your freshness target; stream processors plus OLAP stores usually provide none of the cross-table guarantees unless you design for them.
The trade-off is the usual one: stronger guarantees mean waiting for all inputs to reach a timestamp, so one slow source delays every view that depends on it.

## Worked examples

### Example 1: incremental maintenance checked against full recomputation

The simulation maintains three views over a stream of 400 changes to an `orders` table (60% inserts, 25% updates as delete plus insert, 15% deletes) and four tier changes in a `customers` table, using weighted deltas, and compares each view with a full recomputation every 100 changes.

```python
# V1: SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region
v1[region][0] += w; v1[region][1] += w * amt
# V2: SELECT o.region, c.tier, SUM(o.amount) FROM orders o JOIN customers c USING (cust) GROUP BY 1, 2
#     dV = dO join C (lookup the customer's tier) + O join dC (lookup orders by customer)
# V3: SELECT region, MIN(amount) FROM orders GROUP BY region
v3_multiset[region][amt] += w          # MIN is not invertible: keep the multiset
```

| after change | live orders | V1 count and sum matches recompute | V2 join matches recompute | V3 min matches recompute |
| ---: | ---: | :--- | :--- | :--- |
| 100 | 46 | True | True | True |
| 200 | 107 | True | True | True |
| 300 | 156 | True | True | True |
| 400 | 204 | True | True | True |

```text
rows touched, incremental: 524; rows scanned by recomputing after every change: 41938; ratio 80.0x
final V1: {'apac': (68, 17356), 'eu': (72, 18585), 'us': (64, 15672)}
state for V1: 3 groups x 2 numbers; state for V3: 195 distinct (region, amount) entries
```

- The incremental views match full recomputation at every checkpoint, including after updates and deletes and after customers change tier, which is the correctness contract of IVM.
- Work is proportional to the size of the changes (524 row touches, including the join lookups when a customer changes tier) rather than to the table after every change (41,938 row scans), and the gap grows with table size.
- The cost is state: `COUNT` and `SUM` need 6 numbers for 3 groups, while `MIN` needs the whole multiset of 195 entries, because deleting the current minimum requires knowing the next one.

### Example 2: the same dashboard, two architectures

Requirement: a live operations dashboard showing, per warehouse, open orders, orders shipped late in the last hour and the share of orders paid, joined from three CDC streams (orders, shipments, payments), refreshed within seconds, with numbers that must reconcile with each other.

- **Flink plus OLAP.**
  One Flink SQL job per metric or a combined job joins the three CDC streams, writes upserts to Kafka, and a real-time OLAP store ingests them; the dashboard queries the OLAP store.
  Every metric is fresh, but the three metrics come from tables ingested at slightly different positions, so "paid share" may briefly disagree with "open orders"; cross-metric consistency would need extra design (one job emitting all metrics atomically).
- **Streaming database.**
  Three CDC sources and three materialized views defined in SQL, queried directly by the dashboard over the Postgres protocol; reads at one timestamp make the metrics reconcile by construction.
  The limits: if analysts later want ad hoc exploration over a year of orders, the OLAP store or the lakehouse is the better home for that history.

The decision follows from the requirement "numbers must reconcile", which favours a system with timestamped, consistent reads.

### Example 3: a materialized view in RisingWave or Materialize SQL

```sql
-- Illustrative PostgreSQL-dialect SQL accepted, with source-specific options, by both systems; not executed here.
CREATE MATERIALIZED VIEW warehouse_ops AS
SELECT o.warehouse_id,
       COUNT(*) FILTER (WHERE o.status = 'open')                     AS open_orders,
       COUNT(*) FILTER (WHERE s.shipped_at > o.promised_at)          AS late_shipments,
       ROUND(100.0 * COUNT(p.order_id) / NULLIF(COUNT(*), 0), 1)     AS paid_pct
FROM orders o
LEFT JOIN shipments s ON s.order_id = o.order_id
LEFT JOIN payments  p ON p.order_id = o.order_id
GROUP BY o.warehouse_id;
```

Each `COUNT` and the `FILTER` clauses are linear and cheap to maintain; the two left joins require both sides indexed by `order_id`, which is the dominant state; there is no `MIN`, `MAX` or `DISTINCT`, so no per-group multisets.
Checking a view definition against the operator table above is the fastest way to predict its memory footprint before deploying it.

## Pitfalls

- Defining views with `MIN`, `MAX`, `COUNT(DISTINCT)` or Top-N over high-cardinality data without budgeting for the multiset state they need.
- Joining large tables on low-selectivity keys in a maintained view, which keeps both sides indexed in memory.
- Assuming a streaming database is a general OLAP engine and running ad hoc scans over years of history against it.
- Using `now()` or other non-deterministic functions in maintained views without understanding how the system handles time (temporal filters are the supported pattern in Materialize).
- Treating Flink materialized tables or Snowflake dynamic tables as per-change maintenance; their freshness is a target lag, not a guarantee.
- Building a dashboard from several independently maintained tables and assuming the numbers reconcile.
- Ignoring licensing: Materialize is source-available under the Business Source License, RisingWave and Feldera are under open-source licenses; check what your deployment model requires.

## Interview questions

> [!question]- stream-sdb-ivm | What is incremental view maintenance?
> Keeping a view's result current by computing the change to the view from the change to its inputs, plus a small amount of state, instead of recomputing the whole query.
> Work is proportional to the size of the changes, not the size of the data.

> [!question]- stream-sdb-weights | How do streaming SQL engines represent inserts, updates and deletes for maintenance?
> As weighted rows: +1 for an insert, -1 for a delete, and an update as a -1 for the old row plus a +1 for the new one.
> Every operator then maps input deltas to output deltas, which is DBSP's Z-set model and Flink's changelog rows.

> [!question]- stream-sdb-min-state | Why is MIN more expensive to maintain incrementally than SUM?
> SUM is invertible: a delete subtracts the value, so one number per group suffices.
> MIN is not: deleting the current minimum requires the next one, so the engine keeps the full multiset of values per group.

> [!question]- stream-sdb-join-delta | What is the delta rule for maintaining a join, and what state does it need?
> $\Delta(R \bowtie S) = \Delta R \bowtie S + R \bowtie \Delta S + \Delta R \bowtie \Delta S$.
> It needs both inputs indexed by the join key, so join state scales with the inputs.

> [!question]- stream-sdb-materialize-arch | What are the main layers of Materialize and what does each do?
> STORAGE ingests sources into durable, timestamped changelogs; COMPUTE maintains views over them with Differential Dataflow; ADAPTER handles SQL and chooses read timestamps.
> Clusters isolate compute workloads, and reads are strict serializable by default.

> [!question]- stream-sdb-risingwave-arch | How does RisingWave store state and stay consistent?
> Operator state and materialized views live in Hummock, an LSM store on object storage, compacted by dedicated nodes.
> Barriers injected by the meta node produce consistent checkpoint snapshots of all state, from which recovery restarts.

> [!question]- stream-sdb-vs-olap | When would you choose a streaming database over Flink plus a real-time OLAP store?
> When the queries are known in advance and several derived tables must be consistent with each other, served directly over SQL.
> Keep Flink plus OLAP for ad hoc exploration of large histories, non-SQL logic or very high scale.

> [!question]- stream-sdb-consistency | What consistency problem can a dashboard built on separately maintained streaming tables show?
> Each table reflects a different input position, so a query joining or comparing them can see states that never existed together, such as orders without their payments.
> Systems with timestamped, consistent reads avoid this by answering every query at one timestamp across all inputs.

> [!question]- stream-sdb-dynamic-tables | How do Snowflake dynamic tables and Flink materialized tables differ from a streaming database's views?
> They refresh to meet a target lag or freshness, as scheduled incremental or full refreshes.
> Streaming databases maintain views per change, so results are fresher and consistent at a timestamp, at the cost of always-on compute.

## Further reading

- Mihai Budiu, Tej Chajed, Frank McSherry, Leonid Ryzhyk and Val Tannen, "DBSP: Automatic Incremental View Maintenance for Rich Query Languages", VLDB 2023.
- Frank McSherry, Derek G. Murray, Rebecca Isaacs and Michael Isard, "Differential Dataflow", CIDR 2013.
- Derek G. Murray et al., "Naiad: A Timely Dataflow System", SOSP 2013.
- Ashish Gupta and Inderpal Singh Mumick, "Maintenance of Materialized Views: Problems, Techniques, and Applications", IEEE Data Engineering Bulletin 18(2), 1995.
- Materialize documentation, [Isolation levels](https://materialize.com/docs/get-started/isolation-level/) and [Views](https://materialize.com/docs/concepts/views/).
- RisingWave documentation, [Architecture](https://docs.risingwave.com/get-started/architecture).
- Apache Flink documentation, [Materialized Table](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/materialized-table/overview/); Snowflake documentation, [CREATE DYNAMIC TABLE](https://docs.snowflake.com/en/sql-reference/sql/create-dynamic-table).
- [OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md) for where streaming databases sit among database types.
