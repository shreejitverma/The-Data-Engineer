---
type: moc
prefix: ae
title: Analytics Engineering
summary: Transforming warehouse data into trusted models and metrics with dbt, semantic layers and BI.
---

# Analytics Engineering

Transforming warehouse data into trusted models and metrics with dbt, semantic layers and BI.

## How to study this section

- Read [Analytics Engineering Overview](01-Analytics-Engineering-Overview.md) first on every track; it frames the rest in about an hour.
- Analytics track: work through notes 02 to 05 in order with a local dbt project (`uv run --with dbt-duckdb dbt ...` is enough), then 06, 08 and 09; plan on about 17 hours.
- Pipelines track: 02, 03 and 05 are core (incremental logic, snapshots and CI are where pipeline engineers meet dbt); skim 06 and 08 for the vocabulary.
- Platform track: 05 and 07 matter most, because environments, state, CI cost and framework choice are platform decisions.
- Prerequisites that pay off: [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) before 06 and 08, and [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) before 03.
- Every dbt example was run on dbt-core 1.12.8 and re-checked on dbt 2.0.14 (the Fusion engine); rerun them yourself, since the tooling changed vendor, engine and licence during 2025 and 2026.

## Concept map

```mermaid
flowchart LR
    OV[Analytics Engineering Overview] --> FUND[dbt Fundamentals]
    FUND --> INC[dbt Incremental Models and Snapshots]
    FUND --> TEST[dbt Testing and Documentation]
    TEST --> STRUCT[dbt Project Structure and Best Practices]
    INC --> STRUCT
    FUND --> SQLM[SQLMesh and Transformation Alternatives]
    STRUCT --> SQLM
    FUND --> SEM[Semantic Layer and Metrics]
    SEM --> BI[BI and Dashboard Engineering]
    SEM --> EXP[Metrics and Experimentation Data]
    TEST --> EXP
    BI --> EXP
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Analytics Engineering Overview](01-Analytics-Engineering-Overview.md) | concept | core | 1 | solid | [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) |
| 02 | [dbt Fundamentals](02-dbt-Fundamentals.md) | concept | core | 3 | solid | [Analytics Engineering Overview](01-Analytics-Engineering-Overview.md), [Subqueries and CTEs](../02-SQL/05-Subqueries-and-CTEs.md) |
| 03 | [dbt Incremental Models and Snapshots](03-dbt-Incremental-Models-and-Snapshots.md) | concept | core | 2.5 | solid | [dbt Fundamentals](02-dbt-Fundamentals.md), [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) |
| 04 | [dbt Testing and Documentation](04-dbt-Testing-and-Documentation.md) | concept | core | 2 | solid | [dbt Fundamentals](02-dbt-Fundamentals.md) |
| 05 | [dbt Project Structure and Best Practices](05-dbt-Project-Structure-and-Best-Practices.md) | concept | core | 2 | solid | [dbt Testing and Documentation](04-dbt-Testing-and-Documentation.md) |
| 06 | [Semantic Layer and Metrics](06-Semantic-Layer-and-Metrics.md) | concept | advanced | 2 | solid | [dbt Fundamentals](02-dbt-Fundamentals.md), [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) |
| 07 | [SQLMesh and Transformation Alternatives](07-SQLMesh-and-Transformation-Alternatives.md) | concept | advanced | 1.5 | solid | [dbt Fundamentals](02-dbt-Fundamentals.md) |
| 08 | [BI and Dashboard Engineering](08-BI-and-Dashboard-Engineering.md) | concept | core | 1.5 | solid | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) |
| 09 | [Metrics and Experimentation Data](09-Metrics-and-Experimentation-Data.md) | concept | advanced | 2 | solid | [Semantic Layer and Metrics](06-Semantic-Layer-and-Metrics.md) |

9 notes, 9 solid, about 17.5 hours of focused study.
<!-- de:moc:end -->
