---
type: moc
prefix: dq
title: Data Quality and Observability
summary: "Making data trustworthy: quality dimensions, testing, contracts, observability, lineage, SLOs and reconciliation."
---

# Data Quality and Observability

Making data trustworthy: quality dimensions, testing, contracts, observability, lineage, SLOs and reconciliation.

## How to study this section

- Start with [Data Quality Dimensions](01-Data-Quality-Dimensions.md); every later note turns one or more of its dimensions into a check, a monitor or a promise.
- Core path for every track, about 11 hours: dimensions, [Data Testing Strategies](02-Data-Testing-Strategies.md), [Validation Frameworks](03-Validation-Frameworks.md), [Reconciliation and Write-Audit-Publish](09-Reconciliation-and-Write-Audit-Publish.md), [Data Contracts](04-Data-Contracts.md) and [SLAs, SLOs and Data Incident Management](08-SLAs-SLOs-and-Data-Incident-Management.md).
- Analytics engineers should read the dbt notes in section 11 alongside testing and frameworks, then contracts, because dbt tests and model contracts are where most of this lands for them.
- Pipelines and streaming engineers should prioritize reconciliation and write-audit-publish, then contracts, because lost and duplicated records are their most common silent failure.
- Platform engineers should add [Data Observability](05-Data-Observability.md), [Data Lineage and OpenLineage](06-Data-Lineage-and-OpenLineage.md) and [Anomaly Detection for Data](07-Anomaly-Detection-for-Data.md), the advanced trio that scales coverage beyond hand-written rules, about 6 more hours.
- Run every worked example in DuckDB or under `uv`; changing a threshold or a planted defect and predicting the new output is the fastest way to internalize the trade-offs.

## Concept map

```mermaid
flowchart TB
    DIM[Data Quality Dimensions] --> TEST[Data Testing Strategies]
    DIM --> OBS[Data Observability]
    TEST --> FW[Validation Frameworks]
    TEST --> REC[Reconciliation and Write-Audit-Publish]
    TEST --> CON[Data Contracts]
    FW --> CON
    OBS --> LIN[Data Lineage and OpenLineage]
    OBS --> ANOM[Anomaly Detection for Data]
    OBS --> SLO[SLAs, SLOs and Data Incident Management]
    CON --> SLO
    REC --> SLO
    ANOM --> SLO
    LIN --> SLO
    LIN --> CON
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Data Quality Dimensions](01-Data-Quality-Dimensions.md) | concept | core | 1.5 | solid | [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) |
| 02 | [Data Testing Strategies](02-Data-Testing-Strategies.md) | concept | core | 2 | solid | [Data Quality Dimensions](01-Data-Quality-Dimensions.md) |
| 03 | [Validation Frameworks](03-Validation-Frameworks.md) | concept | core | 2 | solid | [Data Testing Strategies](02-Data-Testing-Strategies.md) |
| 04 | [Data Contracts](04-Data-Contracts.md) | concept | core | 2 | solid | [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md), [Data Testing Strategies](02-Data-Testing-Strategies.md) |
| 05 | [Data Observability](05-Data-Observability.md) | concept | core | 2 | solid | [Data Quality Dimensions](01-Data-Quality-Dimensions.md) |
| 06 | [Data Lineage and OpenLineage](06-Data-Lineage-and-OpenLineage.md) | concept | advanced | 2 | solid | [Data Observability](05-Data-Observability.md) |
| 07 | [Anomaly Detection for Data](07-Anomaly-Detection-for-Data.md) | concept | advanced | 2 | solid | [Data Observability](05-Data-Observability.md) |
| 08 | [SLAs, SLOs and Data Incident Management](08-SLAs-SLOs-and-Data-Incident-Management.md) | concept | core | 1.5 | solid | [Data Observability](05-Data-Observability.md) |
| 09 | [Reconciliation and Write-Audit-Publish](09-Reconciliation-and-Write-Audit-Publish.md) | concept | core | 2 | solid | [Data Testing Strategies](02-Data-Testing-Strategies.md) |

9 notes, 9 solid, about 17 hours of focused study.
<!-- de:moc:end -->
