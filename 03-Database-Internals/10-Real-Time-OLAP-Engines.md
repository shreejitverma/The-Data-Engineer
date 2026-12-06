---
type: concept
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [row-stores-vs-column-stores]
est_hours: 2.5
aliases: [ClickHouse, Apache Druid, Apache Pinot, MergeTree, User-facing analytics, RTOLAP]
sources: [ClickHouse documentation - MergeTree table engine https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree, ClickHouse documentation - UPDATE statement https://clickhouse.com/docs/sql-reference/statements/update, Schulze et al. - ClickHouse Lightning Fast Analytics for Everyone (PVLDB 2024), Yang et al. - Druid A Real-time Analytical Data Store (SIGMOD 2014), Apache Druid documentation - Architecture https://druid.apache.org/docs/latest/design/architecture/, Apache Druid documentation - Segment size optimization https://druid.apache.org/docs/latest/operations/segment-optimization/, Apache Druid documentation - SQL-based ingestion https://druid.apache.org/docs/latest/multi-stage-query/, Im et al. - Pinot Realtime OLAP for 530 Million Users (SIGMOD 2018), Apache Pinot documentation - Architecture https://docs.pinot.apache.org/basics/architecture, Apache Pinot documentation - Upsert https://docs.pinot.apache.org/manage-data/data-import/upsert-and-dedup/upsert, Examples executed on ClickHouse 26.11.1.1 embedded in chdb 4.5.1]
---

# Real-Time OLAP Engines

## TL;DR

- Real-time OLAP engines (ClickHouse, Apache Druid, Apache Pinot, StarRocks and similar) serve aggregations over fresh event data with sub-second latency at hundreds to thousands of concurrent queries, which is what user-facing analytics needs and what general warehouses are not designed for.
- They get there with columnar storage sorted by a key chosen for the main query pattern, sparse indexes that skip whole blocks, pre-aggregation at ingest time, and ingestion that makes streamed rows queryable within seconds.
- ClickHouse's MergeTree writes each insert as an immutable sorted part and merges parts in the background; its primary key is a sparse index with one entry per 8,192-row granule, and it does not enforce uniqueness.
- Druid and Pinot split data into time-based segments served by stateless-ish brokers and data servers, with deep storage as the source of truth; both ingest streams directly from Kafka and batches from files.
- Updates and deduplication are the weak spot: engines provide replacing or upsert tables, lightweight deletes and query-time `FINAL`, each with a cost, so model data as append-only events where possible.
- Measured here: a tenant-and-time filter read 2 of 1,224 granules thanks to the sort key, while a filter on a non-key column read all 1,224 until a Bloom-filter skipping index cut it to 136.

## Learning objectives

- Explain ClickHouse MergeTree tables, parts and merges, sorting keys, sparse primary indexes, partitions, skipping indexes and incremental materialized views.
- Explain Apache Druid and Apache Pinot segment architectures and their streaming and batch ingestion.
- Compare real-time OLAP engines with cloud warehouses for user-facing analytics.
- Design tables and ingestion for sub-second queries at high concurrency.

## Core concepts

### The problem these engines solve

A product that shows each customer their own analytics (an ad platform's campaign dashboard, a delivery app's restaurant console, an observability product's charts) has a workload no other engine class fits:

| Requirement | Typical value | Why other engines struggle |
| :--- | :--- | :--- |
| Freshness | Seconds after the event | Warehouses ingest in micro-batches and cache results; batch pipelines are minutes to hours behind |
| Latency | p99 well under a second | Warehouse queries carry planning, scheduling and remote-storage overhead sized for large scans |
| Concurrency | Hundreds to thousands of queries per second | Warehouse concurrency is bounded by compute clusters and billed per running cluster |
| Query shape | Filter by tenant and time, aggregate a few columns, group by a few dimensions | OLTP databases scan rows and cannot aggregate billions of events quickly |

Real-time OLAP engines trade generality for this shape.
They are columnar like warehouses (see [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md)), but they keep data on local disks or caches of always-on servers, sort it by the dominant filter key, precompute aggregates where possible and accept rows from a stream directly.
Their joins, updates and ad hoc flexibility are weaker than a warehouse's, which is the main trade-off.

### ClickHouse MergeTree

ClickHouse is a column-oriented database whose main table engine family is MergeTree.
The design is close to an LSM tree (see [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md)) applied to columnar data:

```mermaid
flowchart LR
    I1[INSERT batch] --> P1[Part: sorted by ORDER BY, one file per column, sparse index, marks]
    I2[INSERT batch] --> P2[Part]
    I3[INSERT batch] --> P3[Part]
    P1 --> M[Background merge within a partition]
    P2 --> M
    P3 --> M
    M --> PM[Larger merged part, higher level]
    PM --> Q[Query: prune partitions, binary search sparse index, read granules]
```

- **Parts.**
  Every `INSERT` writes a new immutable part, sorted by the table's `ORDER BY` key, with each column stored separately and compressed.
  Background merges combine parts of the same partition into larger ones, much like LSM compaction; the part name encodes the partition, the block-number range and the merge level.
  Many tiny inserts create many tiny parts and eventually "too many parts" errors, so ingestion must batch (or use asynchronous inserts that batch on the server).
- **Sorting key and sparse primary index.**
  Rows are sorted by `ORDER BY`, and the primary index stores the key of the first row of every granule (8,192 rows by default, adaptively smaller when rows are wide, bounded by `index_granularity_bytes` of 10 MiB).
  A query with a predicate on a prefix of the key binary-searches this small index and reads only matching granules.
  The primary key does not enforce uniqueness; it is purely a data-skipping structure.
- **Partitions.**
  `PARTITION BY` (typically by month or day) groups parts so that merges never cross partitions and whole partitions can be dropped or moved cheaply for retention.
  Partitions are a management tool, not the main pruning mechanism; too many partitions create too many parts.
- **Data-skipping indexes.**
  Secondary "indexes" store a summary per block of granules (min/max, set of values, Bloom filter) for columns outside the sort key, letting the engine skip blocks that cannot match.
- **Specialized engines.**
  `ReplacingMergeTree` keeps the latest version per sorting key at merge time, `SummingMergeTree` and `AggregatingMergeTree` combine rows with the same key during merges, and `CollapsingMergeTree` cancels rows with sign columns.
  All of them are eventually consistent: until a merge happens, queries see duplicates unless they use `FINAL` or aggregate explicitly.
- **Incremental materialized views.**
  A ClickHouse materialized view is an insert trigger: each new block inserted into the source table is transformed by the view's query and inserted into a target table, typically an `AggregatingMergeTree` holding partial aggregate states.
  It never re-reads the source table, so existing rows are not backfilled automatically and updates to the source are not reflected.
- **Deletes and updates.**
  `ALTER TABLE ... DELETE` and `UPDATE` mutations rewrite whole parts asynchronously.
  Lightweight `DELETE FROM` marks rows as deleted and removes them physically during later merges.
  Lightweight `UPDATE` writes small patch parts and is labeled beta in the current documentation; it requires the `_block_number` column to be enabled on the table.

### Apache Druid

Druid was built at Metamarkets for interactive ad analytics and is organized around time-partitioned, immutable segments:

| Service | Role |
| :--- | :--- |
| Broker | Receives queries, fans out subqueries to data servers and merges results |
| Router | Optional gateway in front of Brokers, Overlords and Coordinators; hosts the web console |
| Historical | Downloads segments from deep storage and serves queries on them; accepts no writes |
| MiddleManager and Peon (or Indexer) | Run ingestion tasks, serve queries on data still being ingested and publish new segments |
| Coordinator | Assigns segments to Historicals and balances them |
| Overlord | Assigns ingestion tasks and coordinates segment publishing |

Deep storage (S3, HDFS or similar) holds every published segment, a metadata store (PostgreSQL or MySQL) records which segments are in use, and ZooKeeper handles discovery and leader election.
Because Historicals can always re-download segments, data servers are replaceable, and compute can be scaled by adding Historicals.

Druid's documentation recommends segments of around 5 million rows and 300 to 700 MB; many small segments, the usual result of streaming ingestion, are fixed by compaction tasks.
Data is partitioned first by time (segment granularity such as hour or day) and optionally by secondary dimensions, and Druid can roll up rows at ingestion: events with identical dimension values within a query granularity are pre-aggregated into one row, which can shrink data by orders of magnitude at the cost of losing raw events.
Streams are ingested from Kafka or Kinesis by long-running supervisor tasks, so rows are queryable as soon as they are consumed; batch data is loaded with SQL-based ingestion (`INSERT` and `REPLACE` statements on the multi-stage query engine) or native batch tasks.

### Apache Pinot

Pinot was built at LinkedIn for user-facing analytics such as "who viewed my profile" and has a similar shape with different emphasis:

- **Components**: a controller (one active at a time, using Apache Helix on ZooKeeper for cluster state), brokers that route queries by a segment-to-server routing table, servers that store segments and execute queries, and optional minions for background tasks such as converting files to segments or purging records.
- **Tables**: real-time tables consume from Kafka and make rows queryable immediately in a consuming segment that is periodically committed to a completed segment and uploaded to deep store; offline tables are loaded from batch files; a hybrid table combines both under one name, with the broker routing each time range to the right side.
- **Indexes**: Pinot offers per-column inverted, sorted, range, Bloom-filter, JSON and text indexes, plus the star-tree index, a pre-aggregated cube over chosen dimensions that bounds the work per query.
- **Upserts**: real-time tables support full and partial upserts, and offline and hybrid tables full upserts; the input stream must be partitioned by primary key, and the server keeps an in-memory map from primary key to record location, so memory grows with the number of keys.

### Real-time OLAP versus a cloud warehouse

| Dimension | Real-time OLAP engine | Cloud warehouse |
| :--- | :--- | :--- |
| Freshness | Seconds, from a stream | Minutes typically, with streaming ingestion options |
| Latency at high concurrency | Designed for sub-second at hundreds to thousands of QPS | Designed for fewer, larger queries; concurrency scales with clusters and cost |
| Joins | Limited or expensive; denormalize at ingest | Full SQL with large distributed joins |
| Updates | Append-first; upserts and deletes with caveats | `MERGE`, `UPDATE` and `DELETE` with transactional semantics |
| Cost model | Always-on servers sized for peak QPS | Pay per compute time or bytes scanned |
| Operations | Self-managed clusters or a managed service; you design sort keys and pre-aggregations | Mostly managed; clustering and caching are partly automatic |

The common architecture uses both: events flow through Kafka into the real-time engine for product-facing queries and into the lakehouse or warehouse for history, cross-source joins and modeling.
How warehouses execute queries is covered in [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md), and streaming systems that maintain query results incrementally are covered in [Streaming Databases and Incremental Views](../09-Stream-Processing/13-Streaming-Databases-and-Incremental-Views.md).

### Designing for sub-second queries at high concurrency

1. **Start from the query patterns.**
   Write down the top five queries with their filters, group-bys and latency targets before choosing any key.
2. **Choose the sort key for the dominant filter.**
   For multi-tenant products, lead with the tenant id, then time: `ORDER BY (tenant_id, ts)` in ClickHouse, or partitioning and sorting by tenant in Druid and Pinot.
   Order key columns from low to high cardinality where filters allow, so the prefix narrows quickly and runs compress well.
3. **Denormalize at ingest.**
   Join dimensions in the stream processor or with dictionary lookups, so queries avoid large joins at read time.
4. **Pre-aggregate.**
   Use rollup, materialized views into aggregating tables, or star-tree indexes for the dashboards that run most often, keeping raw data for drill-down.
5. **Bound every query.**
   Require a tenant and time-range filter, cap result sizes and set per-query memory and timeout limits, so one heavy query cannot hurt everyone.
6. **Batch ingestion and compact.**
   Feed the engine in batches of thousands of rows or seconds of data, and let merges or compaction keep part and segment counts low.
7. **Plan for change.**
   Keep events append-only where possible; where state changes (order status), use replacing or upsert tables and accept their query-time or memory cost.
8. **Cache and replicate for reads.**
   Add replicas to scale QPS, and cache repeated dashboard queries at the broker or application layer.

## Worked examples

All examples ran on ClickHouse 26.11.1.1 embedded in chdb 4.5.1 (Python, `uv run --with chdb==4.5.1`), using a persistent session directory.

### Example 1: parts, partitions and merges

```sql
CREATE TABLE shop.events (
    tenant_id UInt32, ts DateTime, user_id UInt64,
    event_type LowCardinality(String), amount Decimal(10,2)
) ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, ts);
-- four INSERT ... SELECT batches of 2,500,000 rows, 15 days apart in time, for 1,000 tenants
```

Shortly after the inserts, `system.parts` showed:

| partition | name | rows | level |
| :--- | :--- | ---: | ---: |
| 202601 | 202601_1_6_1 | 5000000 | 1 |
| 202601 | 202601_7_7_0 | 1111953 | 0 |
| 202601 | 202601_8_8_0 | 616047 | 0 |
| 202602 | 202602_10_10_0 | 276094 | 0 |
| 202602 | 202602_11_11_0 | 1111953 | 0 |
| 202602 | 202602_12_12_0 | 1111953 | 0 |
| 202602 | 202602_13_13_0 | 276094 | 0 |
| 202602 | 202602_9_9_0 | 495906 | 0 |

Each insert block became one or more level-0 parts per partition, and a background merge had already combined blocks 1 to 6 into a level-1 part; the exact state depends on merge timing, so a rerun can show different part names.
After `OPTIMIZE TABLE shop.events FINAL`, each partition held one part (`202601_1_8_2` with 6,728,000 rows and `202602_9_13_1` with 3,272,000), and parts never merge across partitions.
`system.merge_tree_settings` reported `index_granularity = 8192` and `index_granularity_bytes = 10485760`.

### Example 2: the sparse primary index at work

```sql
EXPLAIN indexes = 1
SELECT count(), sum(amount) FROM shop.events
WHERE tenant_id = 42 AND ts >= '2026-02-01' AND ts < '2026-02-08';
```

Trimmed to the index section (before `OPTIMIZE`, with eight parts):

```text
Indexes:
  Min-Max      Keys: ts                Parts: 2/8   Granules: 95/1224
  Partition    Keys: toYYYYMM(ts)      Parts: 2/2   Granules: 95/95
  PrimaryKey   Keys: tenant_id, ts     Parts: 2/2   Granules: 2/95
               Search Algorithm: binary search
```

The query returned `count() = 772` and `sum(amount) = 40378.4` after reading 2 of 1,224 granules, about 16,000 rows out of 10,000,000.
Partition and min/max pruning removed six parts, and the binary search on `(tenant_id, ts)` narrowed 95 granules to 2.
The same plan for a filter on `user_id`, which is not in the sort key, showed `Granules: 1224/1224` for every index: a full scan.

### Example 3: a skipping index for a non-key column

```sql
ALTER TABLE shop.events ADD INDEX user_bf user_id TYPE bloom_filter(0.01) GRANULARITY 4;
ALTER TABLE shop.events MATERIALIZE INDEX user_bf SETTINGS mutations_sync = 1;
EXPLAIN indexes = 1 SELECT count() FROM shop.events WHERE user_id = 4242;
```

After `OPTIMIZE`, the table had 1,222 granules in two parts; the primary key and partition indexes still selected all of them, and the skipping index `user_bf` cut them to 136, returning 28 matching rows.
Each Bloom filter covers four granules (`GRANULARITY 4`), so a hit reads 32,768 rows even for one match; skipping indexes help for rare values and are no substitute for a good sort key.

### Example 4: ReplacingMergeTree and FINAL

```sql
CREATE TABLE shop.orders_latest (order_id UInt64, status String, updated_at DateTime)
ENGINE = ReplacingMergeTree(updated_at) ORDER BY order_id;
INSERT INTO shop.orders_latest VALUES (1,'placed','2026-03-01 10:00:00'),(2,'placed','2026-03-01 10:01:00');
INSERT INTO shop.orders_latest VALUES (1,'shipped','2026-03-02 09:00:00');
INSERT INTO shop.orders_latest VALUES (1,'delivered','2026-03-03 15:30:00'),(2,'cancelled','2026-03-01 12:00:00');
```

| Query | Rows returned |
| :--- | :--- |
| `SELECT ... ORDER BY order_id, updated_at` | 5 rows: every version of orders 1 and 2 |
| `SELECT ... FINAL ORDER BY order_id` | 2 rows: `1, delivered, 2026-03-03 15:30:00` and `2, cancelled, 2026-03-01 12:00:00` |

Without `FINAL`, the three parts had not merged yet, so all versions are visible.
`FINAL` deduplicates at query time by the sorting key, keeping the row with the highest `updated_at`; it costs extra work on every query, which is why high-QPS tables prefer append-only modeling or `argMax`-style aggregation.

### Example 5: an incremental materialized view

```sql
CREATE TABLE shop.daily_tenant (
  day Date, tenant_id UInt32,
  events AggregateFunction(count), users AggregateFunction(uniq, UInt64),
  revenue AggregateFunction(sum, Decimal(10,2))
) ENGINE = AggregatingMergeTree ORDER BY (tenant_id, day);

CREATE MATERIALIZED VIEW shop.daily_tenant_mv TO shop.daily_tenant AS
SELECT toDate(ts) AS day, tenant_id, countState() AS events,
       uniqState(user_id) AS users, sumState(amount) AS revenue
FROM shop.events GROUP BY day, tenant_id;

-- two later inserts for tenant 42 on 2026-03-10: 1,000 purchases of 10.00 by 300 users,
-- then 2,000 views of 0.00 by 500 users
SELECT day, tenant_id, countMerge(events) AS events, uniqMerge(users) AS users, sumMerge(revenue) AS revenue
FROM shop.daily_tenant WHERE tenant_id = 42 AND day = '2026-03-10' GROUP BY day, tenant_id;
```

| day | tenant_id | events | users | revenue |
| ---: | ---: | ---: | ---: | ---: |
| 2026-03-10 | 42 | 3000 | 500 | 10000 |

`daily_tenant` held exactly 2 state rows: one per insert block, because the view runs per inserted block and the 10,000,000 rows loaded before it existed were not backfilled.
The two partial states merge at query time (and eventually on disk) into exact counts and sums and an approximate distinct count; `uniq` is approximate in general, though exact for these 500 users.

### Example 6: a lightweight delete

```sql
DELETE FROM shop.events WHERE tenant_id = 7 AND ts < '2026-01-05';
SELECT count() FROM shop.events WHERE tenant_id = 7 AND ts < '2026-01-05';   -- 0
SELECT name, rows, has_lightweight_delete FROM system.parts
WHERE database = 'shop' AND table = 'events' AND active;
```

The count dropped to 0, yet the January part still reported 6,728,000 rows with `has_lightweight_delete = 1`: the rows are masked, not removed, until a merge rewrites the part.
An `UPDATE` on the same table failed with `Lightweight updates are supported only for tables with materialized _block_number column`, the table setting that lightweight updates require.

## Pitfalls

- Inserting one row at a time into ClickHouse, Druid or Pinot; each insert creates a part or tiny segment, and merges fall behind.
- Choosing a sort key by habit (event time first) when every query filters by tenant first; the index then prunes nothing for the dominant query.
- Expecting a ClickHouse primary key or a Druid dimension to enforce uniqueness; duplicates from at-least-once ingestion survive unless you design for them.
- Querying `ReplacingMergeTree` tables without `FINAL` or an `argMax` pattern and reporting duplicated rows.
- Assuming a ClickHouse materialized view backfills or reflects updates; it only processes new inserts into its source table.
- Using a real-time OLAP engine for large ad hoc joins across many tables, which belongs in a warehouse.
- Over-partitioning (by hour or by tenant) in ClickHouse, producing thousands of partitions and parts.
- Rolling up in Druid before confirming that nobody needs raw events, then being unable to answer a new question.
- Sizing Pinot upsert tables without accounting for the in-memory primary-key map.

## Interview questions

> [!question]- dbi-rtolap-when | When do you choose a real-time OLAP engine over a cloud warehouse?
> When many users query fresh event data concurrently and need sub-second answers, as in user-facing analytics.
> Warehouses are built for fewer, larger queries and add latency and cost at thousands of QPS.

> [!question]- dbi-rtolap-sparse-index | How does ClickHouse's primary index find rows without an entry per row?
> It stores the sort-key values of the first row of each 8,192-row granule and binary-searches that small index for predicates on a key prefix.
> It then reads only the matching granules, so it skips data rather than locating individual rows.

> [!question]- dbi-rtolap-pk-unique | Does a ClickHouse primary key guarantee uniqueness? How do you handle duplicates?
> No, it only orders data for skipping.
> Use `ReplacingMergeTree` with `FINAL` or `argMax` queries, or deduplicate upstream, accepting eventual consistency until merges run.

> [!question]- dbi-rtolap-small-inserts | Why must you batch inserts into ClickHouse?
> Every insert creates an immutable part that background merges must later combine.
> Thousands of tiny inserts create more parts than merges can absorb, slowing queries and eventually failing with too many parts.

> [!question]- dbi-rtolap-mv | How do ClickHouse materialized views differ from warehouse materialized views?
> They are insert triggers that transform each new block into a target table, often holding partial aggregate states.
> They do not re-read the source, so they neither backfill existing data nor reflect updates or deletes.

> [!question]- dbi-rtolap-druid-arch | Why can Druid lose a Historical node without losing data?
> Published segments live in deep storage and are recorded in the metadata store.
> The Coordinator simply assigns the lost node's segments to other Historicals, which download them again.

> [!question]- dbi-rtolap-rollup | What does Druid rollup buy and what does it cost?
> It pre-aggregates rows with identical dimensions within a time granularity at ingest, shrinking data and speeding queries.
> Raw events are lost, so questions needing finer detail or other dimensions cannot be answered.

> [!question]- dbi-rtolap-pinot-upsert | What does Pinot require for upserts on a real-time table?
> The input stream must be partitioned by primary key so each key's records reach the same server.
> Servers keep an in-memory map from key to latest record location, so memory grows with key count.

> [!question]- dbi-rtolap-sort-key | A multi-tenant dashboard always filters by tenant and the last 7 days. Design the ClickHouse sort key and partitioning.
> `ORDER BY (tenant_id, ts)` so the sparse index narrows to one tenant's time range, and `PARTITION BY toYYYYMM(ts)` for retention.
> Putting `ts` first would spread each tenant across all granules of the time range.

## Further reading

- Robert Schulze et al., "ClickHouse - Lightning Fast Analytics for Everyone", PVLDB 17(12), 2024 - the MergeTree design from its authors.
- ClickHouse documentation, [MergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree) - parts, granules, skipping indexes and settings.
- Fangjin Yang et al., "Druid: A Real-time Analytical Data Store", SIGMOD 2014.
- Apache Druid documentation, [Architecture](https://druid.apache.org/docs/latest/design/architecture/) and [Segment size optimization](https://druid.apache.org/docs/latest/operations/segment-optimization/).
- Jean-Francois Im et al., "Pinot: Realtime OLAP for 530 Million Users", SIGMOD 2018.
- Apache Pinot documentation, [Architecture](https://docs.pinot.apache.org/basics/architecture) and [Upsert](https://docs.pinot.apache.org/manage-data/data-import/upsert-and-dedup/upsert).
- [Case Study: Ad Click Aggregation](../17-System-Design/07-Case-Study-Ad-Click-Aggregation.md) - a design that uses a real-time OLAP store.

## Related in the library

- [BigQuery, Dremel, Capacitor and Slot Orchestration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_13_BigQuery_Dremel_Capacitor_and_Slot_Orchestration.md) - how a serverless warehouse executes the queries these engines compete with.
- [Tick Data Storage and Time-Series Databases (The-Quant-Prep)](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - applied in finance: columnar stores for high-rate market data.
