---
type: moc
prefix: arch
title: Data Architecture
summary: Warehouses, lakes, lakehouses, mesh, lambda and kappa, and the principles for choosing between them.
---

# Data Architecture

Warehouses, lakes, lakehouses, mesh, lambda and kappa, and the principles for choosing between them.

## How to study this section

- Start with [Data Architecture Principles](01-Data-Architecture-Principles.md): its one-way and two-way door framing and weighted decision matrix are used in every later note.
- Read the storage lineage in order next, warehouse, lake, lakehouse, medallion (02 to 05), about 7 hours; each note answers a limit of the one before it.
- Analytics engineers then go to [Modern Data Stack Reference Architectures](09-Modern-Data-Stack-Reference-Architectures.md) and [Reverse ETL and Operational Analytics](10-Reverse-ETL-and-Operational-Analytics.md).
- Streaming engineers go to [Lambda and Kappa Architectures](06-Lambda-and-Kappa-Architectures.md), [Batch vs Streaming Decision Framework](12-Batch-vs-Streaming-Decision-Framework.md) and [Event Driven Architecture and Event Sourcing](11-Event-Driven-Architecture-and-Event-Sourcing.md), after the streaming fundamentals in section 09.
- Platform and senior candidates finish with the organizational and cross-boundary notes: [Data Mesh](07-Data-Mesh.md), [Data Fabric and Data Virtualization](08-Data-Fabric-and-Data-Virtualization.md) and [Data Sharing and Multi Tenancy](13-Data-Sharing-and-Multi-Tenancy.md).
- Run every worked example in DuckDB as you read; the whole section takes about 22 hours.
- Test yourself with the cards, then practise defending one architecture choice out loud with the five review items from note 12.

## Concept map

```mermaid
flowchart TD
    P[Data Architecture Principles] --> W[Data Warehouse Architecture]
    P --> MESH[Data Mesh]
    P --> FAB[Data Fabric and Data Virtualization]
    W --> L[Data Lake Architecture]
    L --> LH[Lakehouse Architecture]
    W --> LH
    LH --> MED[Medallion Architecture]
    W --> MDS[Modern Data Stack Reference Architectures]
    LH --> MDS
    W --> RETL[Reverse ETL and Operational Analytics]
    LK[Lambda and Kappa Architectures] --> BVS[Batch vs Streaming Decision Framework]
    EDA[Event Driven Architecture and Event Sourcing] --> LK
    LH --> LK
    LH --> SHARE[Data Sharing and Multi Tenancy]
    MESH --> MDS
    FAB --> MDS
    MDS --> RETL
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Data Architecture Principles](01-Data-Architecture-Principles.md) | concept | core | 1.5 | solid | [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) |
| 02 | [Data Warehouse Architecture](02-Data-Warehouse-Architecture.md) | concept | core | 2 | solid | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md), [OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md) |
| 03 | [Data Lake Architecture](03-Data-Lake-Architecture.md) | concept | core | 1.5 | solid | [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) |
| 04 | [Lakehouse Architecture](04-Lakehouse-Architecture.md) | concept | core | 2 | solid | [Data Lake Architecture](03-Data-Lake-Architecture.md), [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) |
| 05 | [Medallion Architecture](05-Medallion-Architecture.md) | concept | core | 1.5 | solid | [Lakehouse Architecture](04-Lakehouse-Architecture.md) |
| 06 | [Lambda and Kappa Architectures](06-Lambda-and-Kappa-Architectures.md) | concept | core | 2 | solid | [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) |
| 07 | [Data Mesh](07-Data-Mesh.md) | concept | advanced | 2 | solid | [Data Architecture Principles](01-Data-Architecture-Principles.md) |
| 08 | [Data Fabric and Data Virtualization](08-Data-Fabric-and-Data-Virtualization.md) | concept | advanced | 1.5 | solid | [Data Architecture Principles](01-Data-Architecture-Principles.md) |
| 09 | [Modern Data Stack Reference Architectures](09-Modern-Data-Stack-Reference-Architectures.md) | concept | core | 1.5 | solid | [Data Warehouse Architecture](02-Data-Warehouse-Architecture.md), [Lakehouse Architecture](04-Lakehouse-Architecture.md) |
| 10 | [Reverse ETL and Operational Analytics](10-Reverse-ETL-and-Operational-Analytics.md) | concept | core | 1.5 | solid | [Data Warehouse Architecture](02-Data-Warehouse-Architecture.md) |
| 11 | [Event Driven Architecture and Event Sourcing](11-Event-Driven-Architecture-and-Event-Sourcing.md) | concept | advanced | 2 | solid | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| 12 | [Batch vs Streaming Decision Framework](12-Batch-vs-Streaming-Decision-Framework.md) | concept | core | 1.5 | solid | [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md), [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md) |
| 13 | [Data Sharing and Multi Tenancy](13-Data-Sharing-and-Multi-Tenancy.md) | concept | advanced | 1.5 | solid | [Lakehouse Architecture](04-Lakehouse-Architecture.md) |

13 notes, 13 solid, about 22 hours of focused study.
<!-- de:moc:end -->
