---
type: moc
prefix: orch
title: Orchestration
summary: Scheduling and coordinating pipelines with Airflow, Dagster and friends, and the patterns that keep them reliable.
---

# Orchestration

Scheduling and coordinating pipelines with Airflow, Dagster and friends, and the patterns that keep them reliable.

## How to study this section

- Read [Orchestration Fundamentals](01-Orchestration-Fundamentals.md) first; it defines DAGs, triggers, task versus asset orchestration and idempotent tasks, which every later note assumes.
- Airflow path (most interviews): [Apache Airflow Architecture](02-Apache-Airflow-Architecture.md), [Airflow DAG Authoring](03-Airflow-DAG-Authoring.md), then [Airflow Best Practices and Anti-Patterns](04-Airflow-Best-Practices-and-Anti-Patterns.md), about 7.5 hours; all examples target Airflow 3.4.
- Analytics track: read [Dagster and Asset Based Orchestration](05-Dagster-and-Asset-Based-Orchestration.md) after the fundamentals to see asset-based orchestration end to end.
- Platform and senior candidates: add [Prefect, Temporal and Other Orchestrators](06-Prefect-Temporal-and-Other-Orchestrators.md) for the tool-choice discussion and [Workflow Design Patterns](08-Workflow-Design-Patterns.md) for fan-out, quarantine and write-audit-publish.
- Read [Scheduling, Backfills and Dependencies](07-Scheduling-Backfills-and-Dependencies.md) after [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md); data intervals and cross-team dependencies are a frequent source of real incidents.
- Install Airflow, Dagster or Prefect locally in a virtual environment and run the example DAGs; parsing errors teach the APIs faster than reading.
- Budget about 16.5 hours for the whole section.

## Concept map

```mermaid
flowchart TD
    OF[Orchestration Fundamentals] --> AA[Apache Airflow Architecture]
    AA --> AD[Airflow DAG Authoring]
    AD --> BP[Airflow Best Practices and Anti-Patterns]
    OF --> DG[Dagster and Asset Based Orchestration]
    OF --> PT[Prefect, Temporal and Other Orchestrators]
    AD --> SB[Scheduling, Backfills and Dependencies]
    DG --> SB
    OF --> WP[Workflow Design Patterns]
    AD --> WP
    DG --> WP
    PT --> WP
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Orchestration Fundamentals](01-Orchestration-Fundamentals.md) | concept | core | 1.5 | solid | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |
| 02 | [Apache Airflow Architecture](02-Apache-Airflow-Architecture.md) | concept | core | 2.5 | solid | [Orchestration Fundamentals](01-Orchestration-Fundamentals.md) |
| 03 | [Airflow DAG Authoring](03-Airflow-DAG-Authoring.md) | concept | core | 3 | solid | [Apache Airflow Architecture](02-Apache-Airflow-Architecture.md) |
| 04 | [Airflow Best Practices and Anti-Patterns](04-Airflow-Best-Practices-and-Anti-Patterns.md) | concept | core | 2 | solid | [Airflow DAG Authoring](03-Airflow-DAG-Authoring.md) |
| 05 | [Dagster and Asset Based Orchestration](05-Dagster-and-Asset-Based-Orchestration.md) | concept | core | 2 | solid | [Orchestration Fundamentals](01-Orchestration-Fundamentals.md) |
| 06 | [Prefect, Temporal and Other Orchestrators](06-Prefect-Temporal-and-Other-Orchestrators.md) | concept | advanced | 1.5 | solid | [Orchestration Fundamentals](01-Orchestration-Fundamentals.md) |
| 07 | [Scheduling, Backfills and Dependencies](07-Scheduling-Backfills-and-Dependencies.md) | concept | core | 2 | solid | [Airflow DAG Authoring](03-Airflow-DAG-Authoring.md), [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) |
| 08 | [Workflow Design Patterns](08-Workflow-Design-Patterns.md) | concept | advanced | 2 | solid | [Orchestration Fundamentals](01-Orchestration-Fundamentals.md) |

8 notes, 8 solid, about 16.5 hours of focused study.
<!-- de:moc:end -->
