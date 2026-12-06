---
type: moc
prefix: int
title: Interview Prep
summary: How data-engineering interviews work and graded practice for every round.
---

# Interview Prep

How data-engineering interviews work and graded practice for every round.

## How to study this section

- Start with [Data Engineering Interview Guide](01-Data-Engineering-Interview-Guide.md): it maps each round to a note here and gives two-week, six-week and twelve-week plans.
- Every candidate drills [SQL Interview Problems](02-SQL-Interview-Problems.md) and [Python Interview Problems for Data Engineers](03-Python-Interview-Problems-for-Data-Engineers.md) first, solving each problem before reading the answer, because the SQL and coding rounds are the most common screens.
- Analytics engineers then go deep on [Data Modeling Interview Problems](04-Data-Modeling-Interview-Problems.md); pipeline and platform engineers add [Spark and Distributed Processing Interview Questions](05-Spark-and-Distributed-Processing-Interview-Questions.md); streaming engineers add [Streaming and Kafka Interview Questions](06-Streaming-and-Kafka-Interview-Questions.md).
- Read [System Design Interview Playbook](07-System-Design-Interview-Playbook.md) after the [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md), then practice one case study a week, timed.
- Write your story bank with [Behavioral Interviews for Data Engineers](08-Behavioral-Interviews-for-Data-Engineers.md) early, because good stories need time to recall and quantify.
- Read [Take Home Assignments and Portfolio Projects](09-Take-Home-Assignments-and-Portfolio-Projects.md) before starting a take-home or a portfolio project.
- The whole section is about 28 hours of reading and drilling; budget the same again for mock interviews.

## Concept map

```mermaid
flowchart TD
    G[Data Engineering Interview Guide] --> SQL[SQL Interview Problems]
    G --> PY[Python Interview Problems for Data Engineers]
    G --> DM[Data Modeling Interview Problems]
    G --> SD[System Design Interview Playbook]
    G --> BH[Behavioral Interviews for Data Engineers]
    G --> TH[Take Home Assignments and Portfolio Projects]
    SD --> SP[Spark and Distributed Processing Interview Questions]
    SD --> ST[Streaming and Kafka Interview Questions]
    DM --> SD
    SQL --> DM
    PY --> TH
    BH --> TH
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Data Engineering Interview Guide](01-Data-Engineering-Interview-Guide.md) | playbook | core | 1.5 | solid | - |
| 02 | [SQL Interview Problems](02-SQL-Interview-Problems.md) | problem-set | core | 6 | solid | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| 03 | [Python Interview Problems for Data Engineers](03-Python-Interview-Problems-for-Data-Engineers.md) | problem-set | core | 5 | solid | [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md) |
| 04 | [Data Modeling Interview Problems](04-Data-Modeling-Interview-Problems.md) | problem-set | core | 4 | solid | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md), [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) |
| 05 | [Spark and Distributed Processing Interview Questions](05-Spark-and-Distributed-Processing-Interview-Questions.md) | problem-set | core | 3 | solid | [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |
| 06 | [Streaming and Kafka Interview Questions](06-Streaming-and-Kafka-Interview-Questions.md) | problem-set | core | 3 | solid | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md), [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) |
| 07 | [System Design Interview Playbook](07-System-Design-Interview-Playbook.md) | playbook | core | 2 | solid | [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) |
| 08 | [Behavioral Interviews for Data Engineers](08-Behavioral-Interviews-for-Data-Engineers.md) | playbook | core | 1.5 | solid | [Data Engineering Interview Guide](01-Data-Engineering-Interview-Guide.md) |
| 09 | [Take Home Assignments and Portfolio Projects](09-Take-Home-Assignments-and-Portfolio-Projects.md) | playbook | core | 2 | solid | [Data Engineering Interview Guide](01-Data-Engineering-Interview-Guide.md) |

9 notes, 9 solid, about 28 hours of focused study.
<!-- de:moc:end -->
