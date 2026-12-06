---
type: moc
prefix: sd
title: Data System Design
summary: A framework for data system design interviews and real reviews, with fully worked case studies.
---

# Data System Design

A framework for data system design interviews and real reviews, with fully worked case studies.

## How to study this section

- Read [Data System Design Framework](01-Data-System-Design-Framework.md) first, then work every problem in [Back of the Envelope Estimation](02-Back-of-the-Envelope-Estimation.md) with a calculator before reading the solutions; together they take about 4 hours.
- Every case study follows the same skeleton (requirements, estimates, design, deep dives, trade-offs, failure modes), so after the first one, try to sketch the design and estimates yourself before reading.
- Pipelines track: start with [Case Study: CDC to Lakehouse](05-Case-Study-CDC-to-Lakehouse.md) and [Case Study: Warehouse Migration to the Cloud](10-Case-Study-Warehouse-Migration-to-the-Cloud.md), then [Case Study: Clickstream Analytics Platform](03-Case-Study-Clickstream-Analytics-Platform.md).
- Streaming track: start with [Case Study: Clickstream Analytics Platform](03-Case-Study-Clickstream-Analytics-Platform.md), then [Case Study: Ad Click Aggregation](07-Case-Study-Ad-Click-Aggregation.md), [Case Study: Real-Time Fraud Detection](04-Case-Study-Real-Time-Fraud-Detection.md) and [Case Study: IoT Telemetry Platform](08-Case-Study-IoT-Telemetry-Platform.md).
- Platform track: add [Case Study: Log Analytics Platform](12-Case-Study-Log-Analytics-Platform.md) and [Case Study: Ride-Sharing Data Platform](06-Case-Study-Ride-Sharing-Data-Platform.md) for tiering, residency and multi-consumer designs.
- ML track: read [Case Study: Real-Time Fraud Detection](04-Case-Study-Real-Time-Fraud-Detection.md), then [Case Study: Recommendation Feature Pipeline](11-Case-Study-Recommendation-Feature-Pipeline.md) and [Case Study: Experimentation Platform](09-Case-Study-Experimentation-Platform.md).
- Each case study takes 2 to 2.5 hours; rerun its estimate script with your own assumptions and redo the cards a week later.
- For the 45-minute interview format, pair this section with [System Design Interview Playbook](../18-Interview-Prep/07-System-Design-Interview-Playbook.md).

## Concept map

```mermaid
flowchart TD
    F[Data System Design Framework] --> E[Back of the Envelope Estimation]
    F --> C3[Case Study: Clickstream Analytics Platform]
    F --> C5[Case Study: CDC to Lakehouse]
    F --> C10[Case Study: Warehouse Migration to the Cloud]
    E --> C3
    E --> C8[Case Study: IoT Telemetry Platform]
    E --> C12[Case Study: Log Analytics Platform]
    C3 -->|provisional vs final results| C7[Case Study: Ad Click Aggregation]
    C3 -->|exposure logging| C9[Case Study: Experimentation Platform]
    C3 -->|engagement events| C11[Case Study: Recommendation Feature Pipeline]
    C4[Case Study: Real-Time Fraud Detection] -->|online features and point-in-time training| C11
    C5 -->|reconciliation and parity| C10
    C8 -->|buffer and tier pattern| C12
    C6[Case Study: Ride-Sharing Data Platform] -->|payment events| C4
    F --> C4
    F --> C6
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Data System Design Framework](01-Data-System-Design-Framework.md) | playbook | core | 2 | solid | [Data Architecture Principles](../06-Data-Architecture/01-Data-Architecture-Principles.md) |
| 02 | [Back of the Envelope Estimation](02-Back-of-the-Envelope-Estimation.md) | problem-set | core | 2 | solid | [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md) |
| 03 | [Case Study: Clickstream Analytics Platform](03-Case-Study-Clickstream-Analytics-Platform.md) | case-study | advanced | 2.5 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md) |
| 04 | [Case Study: Real-Time Fraud Detection](04-Case-Study-Real-Time-Fraud-Detection.md) | case-study | advanced | 2.5 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) |
| 05 | [Case Study: CDC to Lakehouse](05-Case-Study-CDC-to-Lakehouse.md) | case-study | advanced | 2.5 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md), [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| 06 | [Case Study: Ride-Sharing Data Platform](06-Case-Study-Ride-Sharing-Data-Platform.md) | case-study | advanced | 2.5 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md) |
| 07 | [Case Study: Ad Click Aggregation](07-Case-Study-Ad-Click-Aggregation.md) | case-study | advanced | 2.5 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Exactly Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) |
| 08 | [Case Study: IoT Telemetry Platform](08-Case-Study-IoT-Telemetry-Platform.md) | case-study | advanced | 2 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Time Series Databases](../03-Database-Internals/09-Time-Series-Databases.md) |
| 09 | [Case Study: Experimentation Platform](09-Case-Study-Experimentation-Platform.md) | case-study | senior | 2 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Metrics and Experimentation Data](../11-Analytics-Engineering/09-Metrics-and-Experimentation-Data.md) |
| 10 | [Case Study: Warehouse Migration to the Cloud](10-Case-Study-Warehouse-Migration-to-the-Cloud.md) | case-study | advanced | 2 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) |
| 11 | [Case Study: Recommendation Feature Pipeline](11-Case-Study-Recommendation-Feature-Pipeline.md) | case-study | senior | 2 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md) |
| 12 | [Case Study: Log Analytics Platform](12-Case-Study-Log-Analytics-Platform.md) | case-study | advanced | 2 | solid | [Data System Design Framework](01-Data-System-Design-Framework.md), [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md) |

12 notes, 12 solid, about 26.5 hours of focused study.
<!-- de:moc:end -->
