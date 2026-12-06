---
type: moc
prefix: batch
title: Batch Processing
summary: Spark internals in depth, plus Hadoop, Trino, DuckDB, Polars and MPP warehouse execution; MapReduce and Spark architecture basics are linked from The-Distinguished-Engineer.
---

# Batch Processing

Spark internals in depth, plus Hadoop, Trino, DuckDB, Polars and MPP warehouse execution; MapReduce and Spark architecture basics are linked from The-Distinguished-Engineer.

## How to study this section

- Read The-Distinguished-Engineer's [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) overview first if driver, executors, stages and lineage are new; every Spark note here builds on it.
- Core path for every pipelines engineer (about 10 hours): [Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md), [PySpark in Practice](07-PySpark-in-Practice.md), [Single-Node Engines: DuckDB and Polars](10-Single-Node-Engines-DuckDB-and-Polars.md), [DataFrame Libraries and Python Parallelism](11-DataFrame-Libraries-and-Python-Parallelism.md), then [Hadoop Ecosystem](01-Hadoop-Ecosystem.md) for legacy context and migrations.
- Spark performance path (about 11 hours): Catalyst and Tungsten, then shuffles, then joins and skew, then memory tuning, in note order 03 to 06; run the worked examples locally with `uv run --with pyspark` as you go, because reading plans is the skill being tested.
- Platform track: add [Spark Deployment and Operations](08-Spark-Deployment-and-Operations.md), [Distributed Query Engines: Trino and Presto](09-Distributed-Query-Engines-Trino-and-Presto.md) and [MPP Warehouse Query Execution](12-MPP-Warehouse-Query-Execution.md) (about 6 hours).
- Analytics track: [Single-Node Engines: DuckDB and Polars](10-Single-Node-Engines-DuckDB-and-Polars.md) and [MPP Warehouse Query Execution](12-MPP-Warehouse-Query-Execution.md) are the two that matter most; skim the Spark notes for plan reading.
- ML track: [PySpark in Practice](07-PySpark-in-Practice.md) and [DataFrame Libraries and Python Parallelism](11-DataFrame-Libraries-and-Python-Parallelism.md) cover the Python boundary, pandas UDFs, Dask and Ray Data.
- The full section is about 27 hours; after each note, answer its cards cold before moving on, and revisit the skew and memory cards a week later.

## Concept map

```mermaid
flowchart LR
    H[Hadoop Ecosystem] --> R[Spark RDDs, DataFrames and Datasets]
    R --> C[Spark SQL, Catalyst and Tungsten]
    R --> S[Spark Shuffles and Partitioning]
    R --> P[PySpark in Practice]
    R --> D[Spark Deployment and Operations]
    H --> D
    S --> J[Spark Joins and Data Skew]
    C --> J
    S --> M[Spark Memory and Performance Tuning]
    J --> M
    P --> M
    C --> T[Distributed Query Engines: Trino and Presto]
    T --> W[MPP Warehouse Query Execution]
    J --> W
    N[Single-Node Engines: DuckDB and Polars] --> W
    N --> F[DataFrame Libraries and Python Parallelism]
    P --> F
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Hadoop Ecosystem](01-Hadoop-Ecosystem.md) | concept | core | 1.5 | solid | - |
| 02 | [Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md) | concept | core | 2 | solid | [Algorithms and Data Structures for Data Engineering](../01-Foundations/07-Algorithms-and-Data-Structures-for-Data-Engineering.md) |
| 03 | [Spark SQL, Catalyst and Tungsten](03-Spark-SQL-Catalyst-and-Tungsten.md) | concept | advanced | 2.5 | solid | [Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md), [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md) |
| 04 | [Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md) | concept | advanced | 2.5 | solid | [Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md) |
| 05 | [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md) | concept | advanced | 3 | solid | [Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md), [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) |
| 06 | [Spark Memory and Performance Tuning](06-Spark-Memory-and-Performance-Tuning.md) | concept | advanced | 3 | solid | [Spark Shuffles and Partitioning](04-Spark-Shuffles-and-Partitioning.md) |
| 07 | [PySpark in Practice](07-PySpark-in-Practice.md) | concept | core | 2.5 | solid | [Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md), [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md) |
| 08 | [Spark Deployment and Operations](08-Spark-Deployment-and-Operations.md) | concept | advanced | 2 | solid | [Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md) |
| 09 | [Distributed Query Engines: Trino and Presto](09-Distributed-Query-Engines-Trino-and-Presto.md) | concept | advanced | 2 | solid | [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md) |
| 10 | [Single-Node Engines: DuckDB and Polars](10-Single-Node-Engines-DuckDB-and-Polars.md) | concept | core | 2 | solid | [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) |
| 11 | [DataFrame Libraries and Python Parallelism](11-DataFrame-Libraries-and-Python-Parallelism.md) | concept | core | 2 | solid | [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md) |
| 12 | [MPP Warehouse Query Execution](12-MPP-Warehouse-Query-Execution.md) | concept | advanced | 2 | solid | [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md), [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) |

12 notes, 12 solid, about 27 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- MapReduce, shuffle and spill fundamentals: [MapReduce Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/MapReduce-Architecture.md).
- Apache Spark architecture overview: [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md).
