---
type: moc
prefix: res
title: Resources
summary: Glossary, cheat sheets, numbers, papers, books and hands-on project specs.
---

# Resources

Glossary, cheat sheets, numbers, papers, books and hands-on project specs.

## How to study this section

- This section is reference material: keep it open while studying the other sections rather than reading it cover to cover.
- Start with the [Glossary](01-Glossary.md) whenever a term is unfamiliar; every entry links the note that owns it.
- Before interviews, review the [SQL Cheat Sheet](04-SQL-Cheat-Sheet.md) and, by track, the [Spark Cheat Sheet](05-Spark-Cheat-Sheet.md), [Kafka Cheat Sheet](06-Kafka-Cheat-Sheet.md) or [Airflow Cheat Sheet](07-Airflow-Cheat-Sheet.md); each lists verified commands and defaults for a stated version.
- Learn the orders of magnitude in [Latency and Throughput Numbers](08-Latency-and-Throughput-Numbers.md) before practicing [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md).
- Use [Books and Courses](03-Books-and-Courses.md) to pick one book per area, and [Foundational Papers](02-Foundational-Papers.md) for a six-week reading schedule (advanced and senior tracks).
- Build projects from [Hands-On Projects](10-Hands-On-Projects.md) in order; each rung adds one layer of the platform.
- Use the [Data Engineering Tools Landscape](09-Data-Engineering-Tools-Landscape.md) when choosing a tool; it is dated, so recheck vendor facts before decisions.

## Concept map

```mermaid
flowchart TD
    GL[Glossary] --> CS[SQL Cheat Sheet]
    GL --> SPK[Spark Cheat Sheet]
    GL --> KF[Kafka Cheat Sheet]
    GL --> AF[Airflow Cheat Sheet]
    NUM[Latency and Throughput Numbers] --> HP[Hands-On Projects]
    BK[Books and Courses] --> FP[Foundational Papers]
    TL[Data Engineering Tools Landscape] --> HP
    CS --> HP
    SPK --> HP
    KF --> HP
    AF --> HP
    FP --> TL
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Glossary](01-Glossary.md) | reference | core | 1 | solid | - |
| 02 | [Foundational Papers](02-Foundational-Papers.md) | reference | advanced | 6 | solid | - |
| 03 | [Books and Courses](03-Books-and-Courses.md) | reference | core | 0.5 | solid | - |
| 04 | [SQL Cheat Sheet](04-SQL-Cheat-Sheet.md) | reference | core | 0.5 | solid | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| 05 | [Spark Cheat Sheet](05-Spark-Cheat-Sheet.md) | reference | core | 0.5 | solid | [PySpark in Practice](../08-Batch-Processing/07-PySpark-in-Practice.md) |
| 06 | [Kafka Cheat Sheet](06-Kafka-Cheat-Sheet.md) | reference | core | 0.5 | solid | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| 07 | [Airflow Cheat Sheet](07-Airflow-Cheat-Sheet.md) | reference | core | 0.5 | solid | [Airflow DAG Authoring](../10-Orchestration/03-Airflow-DAG-Authoring.md) |
| 08 | [Latency and Throughput Numbers](08-Latency-and-Throughput-Numbers.md) | reference | core | 0.5 | solid | [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md) |
| 09 | [Data Engineering Tools Landscape](09-Data-Engineering-Tools-Landscape.md) | reference | core | 1 | solid | - |
| 10 | [Hands-On Projects](10-Hands-On-Projects.md) | reference | core | 20 | solid | - |

10 notes, 10 solid, about 31 hours of focused study.
<!-- de:moc:end -->
