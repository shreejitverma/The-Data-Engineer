---
type: moc
prefix: ingest
title: Ingestion and Integration
summary: "Getting data in: full and incremental loads, CDC, APIs, files, events, managed connectors, backfills and deduplication."
---

# Ingestion and Integration

Getting data in: full and incremental loads, CDC, APIs, files, events, managed connectors, backfills and deduplication.

## How to study this section

- Start with [Ingestion Patterns](01-Ingestion-Patterns.md), then [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) and [Change Data Capture](03-Change-Data-Capture.md); together they are the core every pipelines candidate needs, about 6.5 hours.
- Pipelines track: continue with [API Extraction Pipelines](05-API-Extraction-Pipelines.md), [File Based Ingestion](06-File-Based-Ingestion.md), [Backfills and Reprocessing](10-Backfills-and-Reprocessing.md) and [Deduplication and Late Arriving Data](11-Deduplication-and-Late-Arriving-Data.md).
- Streaming track: after CDC, read [Debezium and Kafka Connect](04-Debezium-and-Kafka-Connect.md) and [Event Collection and Tracking](09-Event-Collection-and-Tracking.md), then move to the stream processing section.
- Platform track: add [Database Replication for Analytics](08-Database-Replication-for-Analytics.md) and [Managed ELT and Connector Frameworks](07-Managed-ELT-and-Connector-Frameworks.md), which cover source-side risk, zero-ETL and build-versus-buy.
- Run every SQL example in DuckDB as you read; the incremental-load, CDC-apply, backfill and lateness examples are designed to be modified and rerun.
- Budget about 21 hours for the whole section; finish with [Case Study: CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md) to see the pieces combined.

## Concept map

```mermaid
flowchart TD
    IP[Ingestion Patterns] --> FIL[Full and Incremental Loads]
    IP --> API[API Extraction Pipelines]
    IP --> FILE[File Based Ingestion]
    IP --> ELT[Managed ELT and Connector Frameworks]
    FIL --> CDC[Change Data Capture]
    CDC --> DBZ[Debezium and Kafka Connect]
    CDC --> REP[Database Replication for Analytics]
    FIL --> BF[Backfills and Reprocessing]
    API --> DD[Deduplication and Late Arriving Data]
    EVT[Event Collection and Tracking] --> DD
    CDC --> DD
    DD --> BF
    ELT --> CDC
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Ingestion Patterns](01-Ingestion-Patterns.md) | concept | core | 1.5 | solid | [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) |
| 02 | [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) | concept | core | 2 | solid | [Ingestion Patterns](01-Ingestion-Patterns.md), [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md) |
| 03 | [Change Data Capture](03-Change-Data-Capture.md) | concept | core | 3 | solid | [How a Database Works](../03-Database-Internals/01-How-a-Database-Works.md), [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) |
| 04 | [Debezium and Kafka Connect](04-Debezium-and-Kafka-Connect.md) | concept | advanced | 2.5 | solid | [Change Data Capture](03-Change-Data-Capture.md), [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| 05 | [API Extraction Pipelines](05-API-Extraction-Pipelines.md) | concept | core | 2 | solid | [Ingestion Patterns](01-Ingestion-Patterns.md), [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md) |
| 06 | [File Based Ingestion](06-File-Based-Ingestion.md) | concept | core | 1.5 | solid | [Ingestion Patterns](01-Ingestion-Patterns.md) |
| 07 | [Managed ELT and Connector Frameworks](07-Managed-ELT-and-Connector-Frameworks.md) | concept | core | 1.5 | solid | [Ingestion Patterns](01-Ingestion-Patterns.md) |
| 08 | [Database Replication for Analytics](08-Database-Replication-for-Analytics.md) | concept | advanced | 1.5 | solid | [Change Data Capture](03-Change-Data-Capture.md) |
| 09 | [Event Collection and Tracking](09-Event-Collection-and-Tracking.md) | concept | core | 1.5 | solid | [Event and Activity Modeling](../04-Data-Modeling/11-Event-and-Activity-Modeling.md) |
| 10 | [Backfills and Reprocessing](10-Backfills-and-Reprocessing.md) | concept | core | 2 | solid | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md), [Full and Incremental Loads](02-Full-and-Incremental-Loads.md) |
| 11 | [Deduplication and Late Arriving Data](11-Deduplication-and-Late-Arriving-Data.md) | concept | core | 2 | solid | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |

11 notes, 11 solid, about 21 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Transactional outbox and inbox patterns: [Transactional Outbox Pattern Solving Dual Writes Between DB and Events](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Transactional-Outbox-Pattern-Solving-Dual-Writes-Between-DB-and-Events.md); [Outbox CDC and Event Sourcing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Outbox-CDC-and-Event-Sourcing.md).
