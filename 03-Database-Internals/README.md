---
type: moc
prefix: dbi
title: Database Internals
summary: How databases store, index, query and protect data, and how to choose among relational, NoSQL and analytical engines.
---

# Database Internals

How databases store, index, query and protect data, and how to choose among relational, NoSQL and analytical engines.

## How to study this section

- Read [How a Database Works](01-How-a-Database-Works.md) first on every track; it introduces pages, the buffer pool and process models that every later note assumes.
- Then read the storage-engine pair in order, [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md) and [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md), followed by [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md); together they explain almost every performance difference between engines.
- Pipelines track: continue with [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md), [NoSQL Databases for Data Engineers](07-NoSQL-Databases-for-Data-Engineers.md) and [Choosing a Database](11-Choosing-a-Database.md), which focus on extracting from and choosing operational stores.
- Platform track: add [Query Processing and Optimizers](04-Query-Processing-and-Optimizers.md) after reading [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md), then the specialized engines in notes 08 to 10.
- Streaming track: prioritize [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md), [Time Series Databases](09-Time-Series-Databases.md) and [Real-Time OLAP Engines](10-Real-Time-OLAP-Engines.md), since streaming state stores and real-time serving layers are built on them.
- Run the worked examples as you read: most use DuckDB or a throwaway PostgreSQL 18 instance, and changing one parameter (fill factor, sort order, join order) teaches more than rereading.
- Budget about 23 hours for the whole section; the core path (notes 01, 02, 03, 05, 06, 07 and 11) takes about 14.5 hours.
- Finish with [Choosing a Database](11-Choosing-a-Database.md) even on the platform and streaming tracks, because it ties every engine class to the access patterns that justify it.

## Concept map

```mermaid
flowchart TD
    HDW[How a Database Works] --> BT[B-Tree Storage Engines]
    BT --> LSM[LSM-Tree Storage Engines]
    HDW --> RC[Row Stores vs Column Stores]
    HDW --> QP[Query Processing and Optimizers]
    QP --> RC
    RC --> OH[OLTP vs OLAP and HTAP]
    RC --> RT[Real-Time OLAP Engines]
    LSM --> NS[NoSQL Databases for Data Engineers]
    LSM --> TS[Time Series Databases]
    LSM --> RT
    HDW --> GR[Graph Databases]
    OH --> CH[Choosing a Database]
    NS --> CH
    TS --> CH
    GR --> CH
    RT --> CH
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [How a Database Works](01-How-a-Database-Works.md) | concept | core | 2 | solid | - |
| 02 | [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md) | concept | core | 2.5 | solid | [How a Database Works](01-How-a-Database-Works.md) |
| 03 | [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md) | concept | core | 2.5 | solid | [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md) |
| 04 | [Query Processing and Optimizers](04-Query-Processing-and-Optimizers.md) | concept | advanced | 3 | solid | [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md) |
| 05 | [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md) | concept | core | 2 | solid | [How a Database Works](01-How-a-Database-Works.md) |
| 06 | [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md) | concept | core | 1.5 | solid | [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md) |
| 07 | [NoSQL Databases for Data Engineers](07-NoSQL-Databases-for-Data-Engineers.md) | concept | core | 2.5 | solid | [How a Database Works](01-How-a-Database-Works.md), [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md) |
| 08 | [Graph Databases](08-Graph-Databases.md) | concept | advanced | 1.5 | solid | [How a Database Works](01-How-a-Database-Works.md) |
| 09 | [Time Series Databases](09-Time-Series-Databases.md) | concept | advanced | 1.5 | solid | [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md) |
| 10 | [Real-Time OLAP Engines](10-Real-Time-OLAP-Engines.md) | concept | advanced | 2.5 | solid | [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md) |
| 11 | [Choosing a Database](11-Choosing-a-Database.md) | concept | core | 1.5 | solid | [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md), [NoSQL Databases for Data Engineers](07-NoSQL-Databases-for-Data-Engineers.md) |

11 notes, 11 solid, about 23 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Write-ahead logging and crash recovery: [Write Ahead Log](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/03-Database-Internals/Write-Ahead-Log.md); [PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md).
- Concurrency control, MVCC and vacuum: [Optimistic vs Pessimistic Locking](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Optimistic-vs-Pessimistic-Locking.md); [PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md).
- Distributed SQL: Spanner, CockroachDB and Aurora DSQL: [CockroachDB Distributed SQL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/CockroachDB-Distributed-SQL.md); [Chapter 10 Cloud Spanner TrueTime and External Consistency](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_10_Cloud_Spanner_TrueTime_and_External_Consistency.md).
- Search engines and inverted indexes: [Elasticsearch and Apache Solr](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Elasticsearch-and-Apache-Solr.md).
