---
type: moc
prefix: model
title: Data Modeling
summary: "Modeling data for operational systems, warehouses and lakehouses: normalization, Kimball, Data Vault, wide tables and temporal data."
---

# Data Modeling

Modeling data for operational systems, warehouses and lakehouses: normalization, Kimball, Data Vault, wide tables and temporal data.

## How to study this section

- Read [Data Modeling Fundamentals](01-Data-Modeling-Fundamentals.md), [Normalization and Denormalization](02-Normalization-and-Denormalization.md) and [Keys: Surrogate, Natural and Hash](14-Keys-Surrogate-Natural-and-Hash.md) first; grain, fan-out and key choice recur in every later note.
- Then work through the Kimball core in order: [Dimensional Modeling](03-Dimensional-Modeling.md), [Fact Table Types](04-Fact-Table-Types.md), [Dimension Design Patterns](05-Dimension-Design-Patterns.md) and [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md); this is the interview core for every track and takes about 10 hours.
- Analytics engineers continue with [Enterprise Data Warehouse Design](07-Enterprise-Data-Warehouse-Design.md), [Wide Tables and One Big Table](09-Wide-Tables-and-One-Big-Table.md) and [Event and Activity Modeling](11-Event-and-Activity-Modeling.md).
- Pipeline and platform engineers add [Modeling in the Lakehouse](10-Modeling-in-the-Lakehouse.md), [Data Vault](08-Data-Vault.md) and [Access-Pattern-Driven NoSQL Modeling](12-Access-Pattern-Driven-NoSQL-Modeling.md).
- ML data engineers prioritise grain, wide tables and [Temporal and Bitemporal Modeling](13-Temporal-and-Bitemporal-Modeling.md), because point-in-time correctness decides whether training data leaks.
- Every worked example is runnable DuckDB SQL; rerun them and change one thing at a time (a grain, a join, an SCD policy) to see the numbers move.
- Finish with the timed design drills in [Data Modeling Interview Problems](../18-Interview-Prep/04-Data-Modeling-Interview-Problems.md); the whole section is about 31 hours of focused study.

## Concept map

```mermaid
flowchart TD
    F[Data Modeling Fundamentals] --> N[Normalization and Denormalization]
    F --> K[Keys: Surrogate, Natural and Hash]
    N --> D[Dimensional Modeling]
    D --> FT[Fact Table Types]
    D --> DP[Dimension Design Patterns]
    DP --> S[Slowly Changing Dimensions]
    K --> S
    D --> E[Enterprise Data Warehouse Design]
    E --> V[Data Vault]
    K --> V
    D --> W[Wide Tables and One Big Table]
    N --> W
    D --> L[Modeling in the Lakehouse]
    S --> L
    FT --> EV[Event and Activity Modeling]
    F --> NS[Access-Pattern-Driven NoSQL Modeling]
    S --> T[Temporal and Bitemporal Modeling]
    V --> T
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Data Modeling Fundamentals](01-Data-Modeling-Fundamentals.md) | concept | core | 2 | solid | [Relational Model and SQL Basics](../02-SQL/01-Relational-Model-and-SQL-Basics.md) |
| 02 | [Normalization and Denormalization](02-Normalization-and-Denormalization.md) | concept | core | 2 | solid | [Data Modeling Fundamentals](01-Data-Modeling-Fundamentals.md) |
| 03 | [Dimensional Modeling](03-Dimensional-Modeling.md) | concept | core | 3 | solid | [Normalization and Denormalization](02-Normalization-and-Denormalization.md) |
| 04 | [Fact Table Types](04-Fact-Table-Types.md) | concept | core | 2 | solid | [Dimensional Modeling](03-Dimensional-Modeling.md) |
| 05 | [Dimension Design Patterns](05-Dimension-Design-Patterns.md) | concept | core | 2.5 | solid | [Dimensional Modeling](03-Dimensional-Modeling.md) |
| 06 | [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md) | concept | core | 3 | solid | [Dimension Design Patterns](05-Dimension-Design-Patterns.md), [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md) |
| 07 | [Enterprise Data Warehouse Design](07-Enterprise-Data-Warehouse-Design.md) | concept | advanced | 2 | solid | [Dimensional Modeling](03-Dimensional-Modeling.md) |
| 08 | [Data Vault](08-Data-Vault.md) | concept | advanced | 3 | solid | [Enterprise Data Warehouse Design](07-Enterprise-Data-Warehouse-Design.md) |
| 09 | [Wide Tables and One Big Table](09-Wide-Tables-and-One-Big-Table.md) | concept | core | 1.5 | solid | [Dimensional Modeling](03-Dimensional-Modeling.md) |
| 10 | [Modeling in the Lakehouse](10-Modeling-in-the-Lakehouse.md) | concept | advanced | 2 | solid | [Dimensional Modeling](03-Dimensional-Modeling.md), [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) |
| 11 | [Event and Activity Modeling](11-Event-and-Activity-Modeling.md) | concept | advanced | 2 | solid | [Fact Table Types](04-Fact-Table-Types.md) |
| 12 | [Access-Pattern-Driven NoSQL Modeling](12-Access-Pattern-Driven-NoSQL-Modeling.md) | concept | advanced | 2 | solid | [NoSQL Databases for Data Engineers](../03-Database-Internals/07-NoSQL-Databases-for-Data-Engineers.md) |
| 13 | [Temporal and Bitemporal Modeling](13-Temporal-and-Bitemporal-Modeling.md) | concept | senior | 2.5 | solid | [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md) |
| 14 | [Keys: Surrogate, Natural and Hash](14-Keys-Surrogate-Natural-and-Hash.md) | concept | core | 1.5 | solid | [Data Modeling Fundamentals](01-Data-Modeling-Fundamentals.md) |

14 notes, 14 solid, about 31 hours of focused study.
<!-- de:moc:end -->
