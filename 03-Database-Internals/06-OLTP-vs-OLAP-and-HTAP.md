---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [row-stores-vs-column-stores]
est_hours: 1.5
aliases: [OLTP, OLAP, HTAP, Hybrid transactional analytical processing, Operational analytics]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 3, Ozcan Tian and Toezuen - Hybrid Transactional/Analytical Processing A Survey (SIGMOD 2017 tutorial), Huang et al. - TiDB A Raft-based HTAP Database (PVLDB 2020), PingCAP TiDB v8.5 documentation - TiFlash Overview https://docs.pingcap.com/tidb/stable/tiflash-overview/, Google Cloud documentation - AlloyDB columnar engine https://docs.cloud.google.com/alloydb/docs/columnar-engine/about, Microsoft Learn - Columnstore indexes overview https://learn.microsoft.com/en-us/sql/relational-databases/indexes/columnstore-indexes-overview, SingleStore documentation - Universal Storage https://docs.singlestore.com/cloud/create-a-database/columnstore/universal-storage/, pg_duckdb repository https://github.com/duckdb/pg_duckdb, Oracle Database 21c In-Memory Guide - In-Memory Column Store Architecture https://docs.oracle.com/en/database/oracle/oracle-database/21/inmem/in-memory-column-store-architecture.html, Examples executed on PostgreSQL 18.7 and DuckDB v2.0.1]
---

# OLTP vs OLAP and HTAP

## TL;DR

- OLTP serves many small, concurrent, latency-critical reads and writes of individual records; OLAP serves few large scans and aggregations over history; their storage layouts, indexes, schemas and hardware all pull in opposite directions.
- Analytics moves off the operational database for four reasons: it competes for CPU, memory and I/O with user-facing traffic, it holds long snapshots that block cleanup, the row layout makes it slow, and the operational schema is the wrong shape for questions across systems and time.
- The standard architecture copies data out (batch extract or CDC) into a columnar warehouse or lakehouse, trading freshness of minutes to hours for isolation and speed.
- HTAP systems keep a columnar copy inside or beside the transactional engine (TiDB with TiFlash, SQL Server columnstore indexes, AlloyDB's columnar engine, SingleStore, Oracle Database In-Memory), giving seconds of freshness for analytics on that one database's data.
- HTAP does not replace the warehouse when analytics must join many sources, keep full history or serve many teams; it fits operational analytics on one application's data.
- Measured here: the same aggregate took 189 to 343 ms in PostgreSQL, about 550 to 600 ms when DuckDB read it from PostgreSQL row by row, and 4 to 8 ms on DuckDB's columnar copy.

## Learning objectives

- Contrast OLTP and OLAP workloads, schemas and hardware profiles.
- Explain why analytics is moved off the operational database.
- Describe HTAP systems, their designs and their trade-offs.
- Choose the right engine class for a workload description.

## Core concepts

### Two workloads that want opposite things

| Dimension | OLTP | OLAP |
| :--- | :--- | :--- |
| Typical query | Read or write one order, one account, one session | Aggregate a year of orders by region and product |
| Rows touched per query | 1 to hundreds | Millions to billions |
| Columns touched | Most columns of few rows | Few columns of many rows |
| Concurrency | Thousands of short transactions per second | Tens to hundreds of long queries |
| Latency target | Milliseconds at p99 | Seconds to minutes, sub-second for interactive dashboards |
| Writes | Constant small inserts and updates | Bulk loads, appends, periodic merges |
| Data scope | Current state of one application | History across many sources |
| Schema | Normalized (3NF) to keep updates consistent | Denormalized star schemas or wide tables to make scans simple |
| Storage layout | Row store with B-tree indexes | Column store with zone maps, sort keys and partitions |
| Bottleneck | Random I/O, lock and latch contention, commit latency | Scan bandwidth, memory for joins and aggregates, network shuffles |
| Scaling pattern | Vertical, read replicas, sharding by key | Massively parallel scans across nodes, separated storage and compute |

The layout reasons are covered in [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md), the schema reasons in [Normalization and Denormalization](../04-Data-Modeling/02-Normalization-and-Denormalization.md) and [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md).
The point of the table is that the two columns are not a matter of tuning: every row of the OLTP column is a design decision that makes the OLAP column slower, and the reverse.

### Why analytics leaves the operational database

Running analytics directly on the application's PostgreSQL or MySQL primary is tempting because the data is fresh and already there.
It fails for four separate reasons, and each one alone is often enough:

1. **Resource contention.**
   A large aggregation uses parallel workers, large sort and hash memory and full-table scans, all of which compete with the latency-sensitive transactions the business depends on.
   The database cannot tell a revenue-critical checkout from a curious analyst.
2. **Long snapshots.**
   A one-hour analytical query holds an MVCC snapshot for an hour, so PostgreSQL cannot vacuum any row version that was updated or deleted after the snapshot was taken, and tables and indexes bloat for every user; see [How a Database Works](01-How-a-Database-Works.md).
3. **The wrong layout.**
   A row store reads every column of every row for a three-column aggregate, and the B-tree indexes that make OLTP fast do not help scans.
4. **The wrong scope.**
   Analytical questions join orders with marketing spend, support tickets and product events, keep history the application deletes, and need stable definitions; none of that belongs in the application's schema.

Read replicas fix the first point partly, not the others, and a replica with `hot_standby_feedback` enabled brings the snapshot problem back to the primary.

### The default architecture: copy out, then analyze

```mermaid
flowchart LR
    APP[Application] --> OLTP[(OLTP database: row store)]
    OLTP -->|batch extract or CDC log| ING[Ingestion]
    ING --> LAKE[(Warehouse or lakehouse: column store)]
    LAKE --> BI[BI, data science, reverse ETL]
    subgraph HTAP[HTAP: copy kept inside the database]
        ROW[(Row store)] -->|replicated or maintained by the engine| COLS[(Columnar replica or index)]
    end
    APP2[Application] --> ROW
    COLS --> OPS[Operational analytics on fresh data]
```

The copy-out path decouples the systems completely: the warehouse can be down without affecting checkout, and analytics can be as heavy as its budget allows.
The cost is freshness and machinery.
Batch extracts give hours of lag; log-based change data capture gives seconds to minutes but adds Kafka, connectors and merge logic; see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) and [Database Replication for Analytics](../07-Ingestion-and-Integration/08-Database-Replication-for-Analytics.md), which also covers managed "zero-ETL" integrations that run this pipeline for you.
Where freshness of seconds matters for user-facing analytics, the copy usually lands in a real-time OLAP engine instead of a warehouse; see [Real-Time OLAP Engines](10-Real-Time-OLAP-Engines.md).

### HTAP: one system, two layouts

Hybrid transactional/analytical processing keeps a second, columnar representation of the data managed by the database itself, so analytical queries see fresh data without an external pipeline.
The designs differ mainly in where the columnar copy lives and how it is kept consistent.

| System | Columnar copy | How it stays current | Isolation from OLTP |
| :--- | :--- | :--- | :--- |
| TiDB with TiFlash | Separate columnar storage nodes per table you opt in | Asynchronous Raft learner replication from TiKV; reads check replication progress, giving snapshot isolation | Separate nodes, so strong |
| SQL Server and Azure SQL | Nonclustered columnstore index on a rowstore table | Maintained by the engine on every change, through a deltastore and delete bitmap | Shared server; same CPU and memory |
| AlloyDB for PostgreSQL | In-memory column store for selected columns, chosen manually or by auto-columnarization | Frequent row updates invalidate columnar blocks until they are refreshed | Usable on read pool instances to isolate the load |
| SingleStore | Columnstore tables ("Universal Storage") with hash indexes, row-level locking and upserts | One storage engine designed for both | Shared nodes |
| Oracle Database In-Memory | In-memory columnar format (IMCUs) of selected tables alongside the row-format buffer cache | Kept transactionally consistent by the engine as rows change | Shared instance |

Common properties and costs:

- **Freshness** is seconds or better, far better than any extract pipeline.
- **The optimizer chooses** which representation to read per query or per table; TiDB, for example, picks TiKV or TiFlash by estimated cost and can use both in one query.
- **Write overhead** exists on every design: the columnar copy must be maintained, replicated or invalidated.
- **Memory or extra nodes** are needed for the columnar copy.
- **Scope stays narrow**: an HTAP database analyzes its own data, so cross-source analytics, long history and governed metrics still need a warehouse or lakehouse.

A related, lighter-weight pattern embeds an analytical engine in the operational database: PostgreSQL extensions such as `pg_duckdb` (developed with Hydra and MotherDuck, supporting PostgreSQL 14 to 18 and later) run analytical queries on Postgres tables with DuckDB's vectorized engine and can read Parquet, Iceberg and Delta files.
They speed up the execution layer but not the row layout underneath, as the worked example shows, and they still share the server with the OLTP workload.

### Choosing the engine class

A workload description almost always contains the signals you need:

| Signal in the description | Points to |
| :--- | :--- |
| "Each request reads or writes one entity", "p99 under 10 ms", "thousands of writes per second" | OLTP: PostgreSQL, MySQL, a distributed SQL database, or a key-value store |
| "Dashboards over years of history", "joins across many sources", "analysts write ad hoc SQL" | Cloud warehouse or lakehouse |
| "Customer-facing analytics", "thousands of concurrent queries", "sub-second on data seconds old" | Real-time OLAP engine fed by a stream |
| "Operational dashboard on this app's data", "seconds of freshness", "no pipeline team" | HTAP or a columnstore index on the operational database |
| "Analysts query a few GB of files", "one machine is enough" | Embedded analytical engine such as DuckDB; see [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md) |

[Choosing a Database](11-Choosing-a-Database.md) turns these signals into a full decision framework.

## Worked examples

### Example 1: the same aggregate in three places

PostgreSQL 18.7 holds the 2,000,000-row `orders` table from [How a Database Works](01-How-a-Database-Works.md).
The query is a typical dashboard aggregate:

```sql
SELECT status, count(*) AS n, sum(amount) AS revenue
FROM orders GROUP BY status ORDER BY status;
```

| status | n | revenue |
| :--- | ---: | ---: |
| delivered | 500000 | 250000000.00 |
| placed | 500000 | 249990000.00 |
| returned | 500000 | 249995000.00 |
| shipped | 500000 | 250005000.00 |

It ran in three configurations on one laptop, each repeated (wall-clock times; one machine's numbers, not a benchmark):

```sql
-- DuckDB v2.0.1, reading the PostgreSQL table through the postgres extension
INSTALL postgres; LOAD postgres;
ATTACH 'host=... port=54331 user=postgres dbname=postgres' AS pg (TYPE postgres, READ_ONLY);
SELECT status, count(*) AS n, sum(amount) AS revenue FROM pg.public.orders GROUP BY status ORDER BY status;

-- DuckDB v2.0.1, after copying the table into its own columnar storage
CREATE TABLE orders AS SELECT * FROM pg.public.orders;
SELECT status, count(*) AS n, sum(amount) AS revenue FROM orders GROUP BY status ORDER BY status;
```

| Configuration | Runs | Wall-clock time |
| :--- | ---: | ---: |
| PostgreSQL executes on its own row store | 3 | 343, 228 and 189 ms |
| DuckDB executes, reading rows from PostgreSQL | 2 | 602 and 552 ms |
| One-time copy into DuckDB's column store | 1 | 738 ms |
| DuckDB executes on its columnar copy | 3 | 8, 4 and 4 ms |

Putting a faster, vectorized engine on top of the row store did not help: shipping every row out of PostgreSQL cost more than PostgreSQL's own scan.
The columnar copy answered about 40 times faster than PostgreSQL, and the copy itself cost about as much as two or three queries.
That is the HTAP and warehouse argument in miniature: the win comes from the second, columnar representation, and the engineering question is how to keep that copy fresh and who pays for maintaining it.

### Example 2: classify five workloads

Each answer names the engine class first, then the deciding signal.

1. **A payments service records 5,000 card authorizations per second and must read an account's balance in under 5 ms.**
   OLTP relational database with strong consistency; single-row reads and writes with transactional guarantees are the whole workload.
2. **Finance wants monthly revenue by product line joined with marketing spend from three SaaS tools, with seven years of history.**
   Warehouse or lakehouse fed by batch ingestion; cross-source joins and long history rule out any single operational system.
3. **A delivery app shows each restaurant a live dashboard of today's orders, refreshed every few seconds, for 200,000 restaurants.**
   Real-time OLAP engine fed by CDC or events; high concurrency, per-tenant filters and seconds of freshness.
4. **An internal operations team wants a dashboard of open support tickets in the ticketing application's own PostgreSQL database, refreshed every minute.**
   HTAP-style options on the operational database, such as a read replica with a columnar engine or extension, or a small CDC copy; the scope is one application and the load is light.
5. **A data scientist explores 20 GB of Parquet logs on a laptop.**
   Embedded analytical engine; one machine handles it and no server is needed.

## Pitfalls

- Pointing BI tools directly at the production primary because "it is only a few dashboards"; dashboards multiply and refresh on schedules nobody owns.
- Moving analytics to a read replica and assuming isolation is complete; long queries on a replica either get cancelled or, with `hot_standby_feedback`, bloat the primary.
- Expecting HTAP to replace the warehouse; it does not integrate other sources, keep deleted history or provide governed models.
- Ignoring the write cost of HTAP: columnstore indexes, invalidated columnar blocks and learner replicas all add work to the transactional path or need extra nodes.
- Building a CDC pipeline into a warehouse for a dashboard that needs second-level freshness and thousands of concurrent users; that is a real-time OLAP problem.
- Normalizing the analytical copy like the source schema, then paying for 12-way joins in every dashboard query.
- Judging engines by single-query latency instead of concurrency, freshness and cost per query for the actual workload.

## Interview questions

> [!question]- dbi-htap-workload-contrast | Contrast OLTP and OLAP in one sentence each on queries, layout and bottleneck.
> OLTP runs many short reads and writes of individual rows on a row store with B-tree indexes and is bound by random I/O, contention and commit latency.
> OLAP runs few large scans and aggregates on a column store with zone maps and is bound by scan bandwidth, memory for joins and shuffles.

> [!question]- dbi-htap-why-move | Give four reasons to move analytics off the operational database.
> Resource contention with latency-critical transactions.
> Long MVCC snapshots that block cleanup and bloat tables.
> A row layout that is slow for scans.
> A scope limited to one application's current data, when analytics needs many sources and history.

> [!question]- dbi-htap-replica | Does running analytics on a read replica solve the problem? What remains?
> It removes most resource contention from the primary.
> Long queries are cancelled by replication conflicts or, with `hot_standby_feedback`, push snapshot bloat back to the primary, and the layout and scope problems remain.

> [!question]- dbi-htap-definition | What is HTAP and what does it buy you?
> A database that keeps a columnar representation alongside its row store and keeps it current itself.
> It gives analytics on data seconds old without an external pipeline.

> [!question]- dbi-htap-tiflash | How does TiDB keep TiFlash consistent with TiKV without slowing writes?
> TiFlash is an asynchronous Raft learner, so it does not participate in the write quorum.
> Before serving a read it checks with the leader that it has replicated up to the read timestamp, which gives snapshot isolation.

> [!question]- dbi-htap-limits | When is HTAP the wrong answer?
> When analytics must join many sources, keep history the application deletes, serve many teams with governed models or scale independently of the OLTP database.
> Those needs still call for a warehouse or lakehouse.

> [!question]- dbi-htap-federation | Why does putting a vectorized engine on top of a row-store table often fail to speed up aggregates?
> The bottleneck is reading and transferring every column of every row from the row layout, not the aggregation itself.
> The speed-up comes from a columnar copy, which is what HTAP systems and warehouses maintain.

> [!question]- dbi-htap-classify | A product wants per-customer analytics embedded in its app: 10,000 concurrent users, sub-second queries, data at most 10 seconds old. Which engine class?
> A real-time OLAP engine fed by a stream or CDC.
> Warehouses struggle with that concurrency at sub-second latency, and the operational database cannot absorb the scan load.

> [!question]- dbi-htap-freshness-cost | What do you trade for each step up in freshness from nightly batch to HTAP?
> Nightly batch is simple and isolated but hours stale.
> CDC gives minutes or seconds at the cost of streaming infrastructure and merge logic.
> HTAP gives seconds without a pipeline at the cost of write overhead, memory or nodes, and a narrow scope.

## Further reading

- Martin Kleppmann, Designing Data-Intensive Applications (O'Reilly), chapter 3 - transaction processing versus analytics and column-oriented storage.
- Fatma Ozcan, Yuanyuan Tian and Pinar Toezuen, "Hybrid Transactional/Analytical Processing: A Survey", SIGMOD 2017 tutorial.
- Dongxu Huang et al., "TiDB: A Raft-based HTAP Database", PVLDB 13(12), 2020.
- PingCAP, [TiFlash Overview](https://docs.pingcap.com/tidb/stable/tiflash-overview/).
- Google Cloud, [AlloyDB columnar engine](https://docs.cloud.google.com/alloydb/docs/columnar-engine/about).
- Microsoft Learn, [Columnstore indexes overview](https://learn.microsoft.com/en-us/sql/relational-databases/indexes/columnstore-indexes-overview) - real-time operational analytics with nonclustered columnstore indexes.

## Related in the library

- [AlloyDB for PostgreSQL: Disaggregated Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_12_AlloyDB_for_PostgreSQL_Disaggregated_Architecture.md) - AlloyDB's storage disaggregation and columnar engine in depth.
- [RDBMS vs NoSQL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/RDBMS-vs-NoSQL.md) - operational database selection.
