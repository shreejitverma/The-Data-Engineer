---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 0.5
aliases: [Data engineering books, Data engineering courses]
sources: [Kleppmann - Designing Data-Intensive Applications 2nd edition announcement https://martin.kleppmann.com/2026/03/24/designing-data-intensive-applications-2e.html, Manning - Data Pipelines with Apache Airflow Second Edition https://www.manning.com/books/data-pipelines-with-apache-airflow-second-edition, O'Reilly catalog pages for the listed titles, Course pages checked on 2026-12-06]
---

# Books and Courses

## TL;DR

- One book per area is enough to start: *Fundamentals of Data Engineering* for the map, *Designing Data-Intensive Applications* for the systems, *The Data Warehouse Toolkit* for modeling, and *Streaming Systems* for time and streams.
- *Designing Data-Intensive Applications* has a second edition by Martin Kleppmann and Chris Riccomini (O'Reilly, March 2026); prefer it over the 2017 first edition.
- Tool books age fast, so for Spark, Kafka, Flink, Airflow, dbt and the table formats, read the official documentation for your version first and use books for the concepts behind it.
- Free, high-quality courses cover the gaps: CMU 15-445 for database internals, MIT 6.5840 for distributed systems, and the DataTalksClub Data Engineering Zoomcamp for an end-to-end project.
- Editions and dates below were checked on 2026-12-06; the vault section each resource supports is listed so you can read it alongside the notes.

## Core books

| Book | Edition | Supports | Read first |
| :--- | :--- | :--- | :--- |
| Joe Reis and Matt Housley, *Fundamentals of Data Engineering* | O'Reilly, 2022 | [01-Foundations](../01-Foundations/01-Data-Engineering-Lifecycle.md), [06-Data-Architecture](../06-Data-Architecture/01-Data-Architecture-Principles.md) | Chapters 1 to 3 (lifecycle, undercurrents, architecture) |
| Martin Kleppmann and Chris Riccomini, *Designing Data-Intensive Applications* | 2nd edition, O'Reilly, March 2026 (1st edition by Kleppmann, 2017) | [03-Database-Internals](../03-Database-Internals/01-How-a-Database-Works.md), [01-Foundations](../01-Foundations/09-Distributed-Systems-Fundamentals.md), [09-Stream-Processing](../09-Stream-Processing/01-Streaming-Fundamentals.md) | Storage and retrieval, encoding, replication, partitioning, transactions, then batch and stream processing |
| Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit* | 3rd edition, Wiley, 2013 | [04-Data-Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) | Chapters 1 to 6, then the case-study chapters for your domain |
| Tyler Akidau, Slava Chernyak and Reuven Lax, *Streaming Systems* | O'Reilly, 2018 | [09-Stream-Processing](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) | Chapters 1 to 3 (what, where, when, how; watermarks) and 6 (streams and tables) |
| Alex Petrov, *Database Internals* | O'Reilly, 2019 | [03-Database-Internals](../03-Database-Internals/02-B-Tree-Storage-Engines.md) | Part I on storage engines (B-trees, LSM trees) |
| Anthony Molinaro and Robert de Graaf, *SQL Cookbook* | 2nd edition, O'Reilly, 2020 | [02-SQL](../02-SQL/15-SQL-Patterns-for-Analytics.md) | Window functions, date arithmetic and reporting recipes |

## Books by area

| Area | Book | Edition | Notes |
| :--- | :--- | :--- | :--- |
| Data modeling | Dan Linstedt and Michael Olschimke, *Building a Scalable Data Warehouse with Data Vault 2.0* | Morgan Kaufmann, 2015 | For [Data Vault](../04-Data-Modeling/08-Data-Vault.md). |
| Data modeling | Richard Snodgrass, *Developing Time-Oriented Database Applications in SQL* | Morgan Kaufmann, 2000 | For [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md). |
| Batch processing | Bill Chambers and Matei Zaharia, *Spark: The Definitive Guide* | O'Reilly, 2018 | Spark 2 era; concepts hold, check APIs against the Spark 4 docs. |
| Batch processing | Jules Damji, Brooke Wenig, Tathagata Das and Denny Lee, *Learning Spark* | 2nd edition, O'Reilly, 2020 | Spark 3.0 era; good on DataFrames, SQL and Delta. |
| Streaming | Gwen Shapira, Todd Palino, Rajini Sivaram and Krit Petty, *Kafka: The Definitive Guide* | 2nd edition, O'Reilly, 2021 | Written for ZooKeeper-era Kafka; read [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) for KRaft and Kafka 4. |
| Streaming | Fabian Hueske and Vasiliki Kalavri, *Stream Processing with Apache Flink* | O'Reilly, 2019 | Concepts of state, time and checkpoints; APIs predate Flink 2. |
| Table formats | Tomer Shiran, Jason Hughes and Alex Merced, *Apache Iceberg: The Definitive Guide* | O'Reilly, 2024 | For [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md). |
| Table formats | Denny Lee, Tristen Wentling, Scott Haines and Prashanth Babu, *Delta Lake: The Definitive Guide* | O'Reilly, 2024 | For [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md). |
| Orchestration | Julian de Ruiter, Ismael Cabral, Kris Geusebroek, Daniel van der Ende and Bas Harenslak, *Data Pipelines with Apache Airflow* | 2nd edition, Manning, early 2026 | Covers Airflow 3; pair with the [Airflow Cheat Sheet](07-Airflow-Cheat-Sheet.md). |
| Pipelines | James Densmore, *Data Pipelines Pocket Reference* | O'Reilly, 2021 | Short, practical tour of ingestion and transformation patterns. |
| Architecture | Zhamak Dehghani, *Data Mesh* | O'Reilly, 2022 | For [Data Mesh](../06-Data-Architecture/07-Data-Mesh.md). |
| Data quality | Barr Moses, Lior Gavish and Molly Vorwerck, *Data Quality Fundamentals* | O'Reilly, 2022 | For [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md). |
| ML data | Chip Huyen, *Designing Machine Learning Systems* | O'Reilly, 2022 | Chapters on training data and feature engineering for [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md). |
| Operations | Betsy Beyer, Chris Jones, Jennifer Petoff and Niall Richard Murphy (eds.), *[Site Reliability Engineering](https://sre.google/sre-book/table-of-contents/)* | O'Reilly, 2016, free online | SLOs, monitoring and postmortems for [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md). |
| Database theory | Peter Bailis, Joseph Hellerstein and Michael Stonebraker (eds.), *[Readings in Database Systems](http://www.redbook.io/)* | 5th edition, 2015, free online | Annotated paper collection; pairs with [Foundational Papers](02-Foundational-Papers.md). |

## Courses

| Course | Format | Supports |
| :--- | :--- | :--- |
| [CMU 15-445/645 Intro to Database Systems](https://15445.courses.cs.cmu.edu/) | University course with public lectures and projects | [03-Database-Internals](../03-Database-Internals/01-How-a-Database-Works.md) |
| [CMU 15-721 Advanced Database Systems](https://15721.courses.cs.cmu.edu/) | University course on analytical engines, with a paper list | [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md), [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md) |
| [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.824/) (formerly 6.824) | University course with labs (Raft, sharded key-value store) | [Distributed Systems Fundamentals](../01-Foundations/09-Distributed-Systems-Fundamentals.md) |
| [DataTalksClub Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp) | Free nine-week cohort or self-paced course with a project | End-to-end practice for [Hands-On Projects](10-Hands-On-Projects.md) |
| [dbt Learn](https://learn.getdbt.com/) | Free vendor courses | [11-Analytics-Engineering](../11-Analytics-Engineering/02-dbt-Fundamentals.md) |
| [Confluent Developer courses](https://developer.confluent.io/courses/) | Free vendor courses on Kafka, Kafka Streams and Flink | [09-Stream-Processing](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| [Learn Flink](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/overview/) | Official hands-on training in the Flink docs | [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) |

## Official documentation to read in full

| Documentation | Why |
| :--- | :--- |
| [Spark SQL, DataFrames and Datasets Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html) | Includes the performance tuning and adaptive query execution pages that most Spark books predate. |
| [Apache Airflow tutorials](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/index.html) | Airflow 3 changed imports, assets and backfills, so older tutorials mislead. |
| [Kimball Group dimensional modeling techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/) | A free index of every technique in *The Data Warehouse Toolkit*. |
| [dbt best practices](https://docs.getdbt.com/best-practices) | Project structure and modeling conventions for [dbt Project Structure and Best Practices](../11-Analytics-Engineering/05-dbt-Project-Structure-and-Best-Practices.md). |

## A reading order by track

| Track | Order |
| :--- | :--- |
| Pipelines | *Fundamentals of Data Engineering*, then *Designing Data-Intensive Applications*, then *The Data Warehouse Toolkit*, then the Airflow book. |
| Analytics | *The Data Warehouse Toolkit*, then *SQL Cookbook*, then dbt Learn, then *Fundamentals of Data Engineering*. |
| Platform | *Designing Data-Intensive Applications*, then *Database Internals*, then CMU 15-445, then the table-format guides. |
| Streaming | *Designing Data-Intensive Applications* (stream chapters), then *Streaming Systems*, then *Kafka: The Definitive Guide*, then the Flink book and Learn Flink. |
| ML | *Fundamentals of Data Engineering*, then *Designing Machine Learning Systems*, then *Designing Data-Intensive Applications*. |

## Related in the library

- [The-Data-Scientist: Books](https://github.com/shreejitverma/The-Data-Scientist/blob/main/20-Resources/01-Books.md) and [Courses and Lectures](https://github.com/shreejitverma/The-Data-Scientist/blob/main/20-Resources/02-Courses-and-Lectures.md) - curated data-science reading, for the statistics and modeling this vault does not cover.
