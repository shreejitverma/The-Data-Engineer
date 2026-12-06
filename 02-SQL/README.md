---
type: moc
prefix: sql
title: SQL
summary: SQL from the relational model to the analytical patterns asked in every data-engineering interview, verified on DuckDB.
---

# SQL

SQL from the relational model to the analytical patterns asked in every data-engineering interview, verified on DuckDB.

## How to study this section

- Read notes 01 to 07 in order first; they are the core every track is tested on, and together take about 15.5 hours.
- Install the `duckdb` CLI and run every worked example yourself, since each output in these notes was produced by DuckDB and is reproducible.
- Pipelines and platform track: after the core, read 11 (MERGE and upserts), 12 (query plans) and 13 (indexing), because idempotent loads and slow queries are what you will own in production.
- Analytics track: after the core, read 09 (dates and time zones), 10 (strings and JSON) and 15 (analytics patterns), then 14 for views and materialized views.
- Streaming and ML tracks: prioritise 07 (windows), 09 (time) and 15 (sessionization, dedup and rolling metrics), which map directly onto stream and feature computations.
- Read 08 (recursive CTEs) and 16 (dialects) when you meet hierarchies or a second warehouse; both are advanced and can wait.
- Finish with 17, the practice workbook, under a timer, and drill the archived DataCamp exercises it links until each problem takes under five minutes.
- Budget about 44.5 hours for the whole section, or 36.5 hours for the core-tier notes including the workbook.

## Concept map

```mermaid
flowchart TD
    REL[Relational Model and SQL Basics] --> NUL[NULLs and Three-Valued Logic]
    REL --> AGG[Aggregation and Grouping]
    REL --> SET[Set Operations]
    REL --> DT[Dates, Times and Time Zones in SQL]
    REL --> STR[Strings, JSON and Semi-Structured Data]
    NUL --> JOIN[Joins Deep Dive]
    REL --> JOIN
    JOIN --> SUB[Subqueries and CTEs]
    SUB --> REC[Recursive CTEs and Hierarchical Data]
    AGG --> WIN[Window Functions]
    JOIN --> DML[DML, MERGE and Upserts]
    JOIN --> PLAN[Query Plans and Optimization]
    PLAN --> IDX[Indexing Strategies]
    DML --> VIEW[Views Stored Procedures and Triggers]
    WIN --> PAT[SQL Patterns for Analytics]
    DT --> PAT
    PAT --> DIA[SQL Dialects Compared]
    PAT --> WB[SQL Practice Workbook]
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md) | concept | core | 2 | solid | - |
| 02 | [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md) | concept | core | 1.5 | solid | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md) |
| 03 | [Aggregation and Grouping](03-Aggregation-and-Grouping.md) | concept | core | 2 | solid | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md) |
| 04 | [Joins Deep Dive](04-Joins-Deep-Dive.md) | concept | core | 3 | solid | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md), [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md) |
| 05 | [Subqueries and CTEs](05-Subqueries-and-CTEs.md) | concept | core | 2 | solid | [Joins Deep Dive](04-Joins-Deep-Dive.md) |
| 06 | [Set Operations](06-Set-Operations.md) | concept | core | 1 | solid | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md) |
| 07 | [Window Functions](07-Window-Functions.md) | concept | core | 4 | solid | [Aggregation and Grouping](03-Aggregation-and-Grouping.md) |
| 08 | [Recursive CTEs and Hierarchical Data](08-Recursive-CTEs-and-Hierarchical-Data.md) | concept | advanced | 2.5 | solid | [Subqueries and CTEs](05-Subqueries-and-CTEs.md) |
| 09 | [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md) | concept | core | 2.5 | solid | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md) |
| 10 | [Strings, JSON and Semi-Structured Data](10-Strings-JSON-and-Semi-Structured-Data.md) | concept | core | 2.5 | solid | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md) |
| 11 | [DML, MERGE and Upserts](11-DML-MERGE-and-Upserts.md) | concept | core | 2.5 | solid | [Joins Deep Dive](04-Joins-Deep-Dive.md) |
| 12 | [Query Plans and Optimization](12-Query-Plans-and-Optimization.md) | concept | core | 3 | solid | [Joins Deep Dive](04-Joins-Deep-Dive.md) |
| 13 | [Indexing Strategies](13-Indexing-Strategies.md) | concept | core | 2.5 | solid | [Query Plans and Optimization](12-Query-Plans-and-Optimization.md) |
| 14 | [Views Stored Procedures and Triggers](14-Views-Stored-Procedures-and-Triggers.md) | concept | core | 2 | solid | [DML, MERGE and Upserts](11-DML-MERGE-and-Upserts.md) |
| 15 | [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md) | concept | advanced | 4 | solid | [Window Functions](07-Window-Functions.md) |
| 16 | [SQL Dialects Compared](16-SQL-Dialects-Compared.md) | concept | advanced | 1.5 | solid | [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md) |
| 17 | [SQL Practice Workbook](17-SQL-Practice-Workbook.md) | problem-set | core | 6 | solid | [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md) |

17 notes, 17 solid, about 44.5 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Transactions, ACID and isolation levels: [04 transactions indexes](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/04-transactions-indexes.md); [ACID vs BASE](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/ACID-vs-BASE.md); [Transaction Isolation Levels and Concurrency Anomalies in APIs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Transaction-Isolation-Levels-and-Concurrency-Anomalies-in-APIs.md).
