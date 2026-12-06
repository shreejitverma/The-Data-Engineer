---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 1
aliases: [Data tools landscape, Modern data stack tools]
sources: [GitHub REST API repository metadata (license and archived status) queried 2026-12-06, IBM press release - IBM completes acquisition of Confluent (2026-03-17) https://newsroom.ibm.com/2026-03-17-ibm-completes-acquisition-of-confluent-making-real-time-data-the-engine-of-enterprise-ai-and-agents, Business Wire - Fivetran and dbt Labs complete merger (2026-06-01), Apache Kafka 4.0.0 release announcement https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/]
---

# Data Engineering Tools Landscape

## TL;DR

- This page maps tools to the categories of the data-engineering lifecycle, with licensing, what each is for and when to choose it, as of December 2026.
- Choose by category criteria first (latency, scale, team skills, openness of formats, operational burden, cost model), then by tool; the vault note linked for each category explains the criteria.
- Prefer open formats and protocols (Parquet, Iceberg or Delta, Kafka's protocol, SQL, OpenLineage) at the boundaries, so that individual tools can be replaced without migrating data.
- The market consolidated through 2026: IBM completed its acquisition of Confluent on 2026-03-17, and Fivetran and dbt Labs completed their merger on 2026-06-01.
- Two repositories commonly recommended in older guides are archived and read-only on GitHub as of 2026-12-06: Amundsen (data catalog) and Redpanda's public source repository; prefer maintained alternatives or check the vendor's current distribution.

## How to read this page

Licenses come from each project's GitHub repository metadata, queried on 2026-12-06.
"Apache-2.0" and "MIT" are permissive open-source licenses; Where GitHub reports no standard SPDX identifier, the license named here was read from the project's license file on the same date; source-available licenses such as the Elastic License 2.0 and the Business Source License restrict some uses, so read them before adopting the tool.
"Managed" means a commercial cloud service; pricing and features change often, so check the vendor's current documentation.
Tools appear in the category where they are most used, even when they span several.

## Selection criteria that apply to every category

| Criterion | Question to ask |
| :--- | :--- |
| Workload fit | Does it meet the latency, throughput and data-size requirements with measured headroom? |
| Openness | Does it read and write open formats and protocols, so you can leave? |
| Operational burden | Who runs upgrades, scaling and on-call: you or a vendor? |
| Ecosystem | Does it integrate with your catalog, orchestrator, lineage and security model? |
| Team skills | Can the team operate and debug it, not just write code for it? |
| Cost model | Per node, per query, per byte scanned, per row synced or per seat, and how does that scale with your growth? |
| Project health | Active releases, multiple maintainers or vendor backing, and a license compatible with your use. |

## Ingestion and ELT

Concepts: [Ingestion Patterns](../07-Ingestion-and-Integration/01-Ingestion-Patterns.md) and [Managed ELT and Connector Frameworks](../07-Ingestion-and-Integration/07-Managed-ELT-and-Connector-Frameworks.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Fivetran | Managed | Many SaaS and database sources, little engineering time, and a per-volume price is acceptable. |
| Airbyte | Elastic License 2.0 (source-available) | You want a large connector catalog you can self-host or extend. |
| dlt | Apache-2.0 | You write ingestion in Python and want schema inference and incremental loading as a library. |
| Meltano | MIT | You want Singer-based connectors managed as code. |
| Kafka Connect | Apache-2.0 (part of Kafka) | Sources and sinks around a Kafka backbone. |

## Change data capture

Concepts: [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) and [Debezium and Kafka Connect](../07-Ingestion-and-Integration/04-Debezium-and-Kafka-Connect.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Debezium | Apache-2.0 | Log-based CDC from PostgreSQL, MySQL, SQL Server, Oracle, MongoDB and others into Kafka. |
| Managed CDC in ELT tools and clouds | Managed | You prefer replication as a service over operating connectors. |

## Streaming platforms

Concepts: [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) and [Managed Streaming Services](../09-Stream-Processing/12-Managed-Streaming-Services.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Apache Kafka | Apache-2.0 | The default event log; Kafka 4 runs without ZooKeeper (KRaft only). |
| Confluent Platform and Confluent Cloud | Commercial, IBM-owned since 2026-03-17 | Managed or supported Kafka with Schema Registry, connectors and Flink. |
| Amazon MSK, Azure Event Hubs (Kafka endpoint) | Managed | Kafka protocol inside one cloud with its IAM and networking. |
| Amazon Kinesis Data Streams, Google Cloud Pub/Sub | Managed | Cloud-native streams when Kafka compatibility is not required. |
| Apache Pulsar | Apache-2.0 | Multi-tenancy, geo-replication and tiered storage designed in from the start. |
| Redpanda | Commercial; public source repository archived on GitHub (checked 2026-12-06) | A Kafka-API-compatible broker without the JVM; check the vendor's current distribution and license. |

## Stream processing

Concepts: [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md), [Spark Structured Streaming](../09-Stream-Processing/09-Spark-Structured-Streaming.md), [Kafka Streams and ksqlDB](../09-Stream-Processing/10-Kafka-Streams-and-ksqlDB.md) and [Streaming Databases and Incremental Views](../09-Stream-Processing/13-Streaming-Databases-and-Incremental-Views.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Apache Flink | Apache-2.0 | Low-latency stateful processing with event time and large state. |
| Spark Structured Streaming | Apache-2.0 | You already run Spark and seconds of latency are acceptable. |
| Kafka Streams | Apache-2.0 (part of Kafka) | Stream processing embedded in a Java service, with Kafka as the only dependency. |
| Apache Beam | Apache-2.0 | One pipeline definition portable across runners such as Dataflow and Flink. |
| RisingWave | Apache-2.0 | Incrementally maintained SQL views over streams, queried like a database. |
| Materialize | Business Source License (source-available) | Strongly consistent incremental views with PostgreSQL compatibility. |

## Batch and query engines

Concepts: [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md), [Distributed Query Engines: Trino and Presto](../08-Batch-Processing/09-Distributed-Query-Engines-Trino-and-Presto.md) and [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Apache Spark | Apache-2.0 | Large batch transformations and ML preprocessing across a cluster. |
| Trino | Apache-2.0 | Interactive SQL over data in place across lakes and databases. |
| DuckDB | MIT | Data that fits one machine; local development, tests and embedded analytics. |
| Polars | MIT | Fast DataFrame work in Python or Rust on one machine. |
| Apache DataFusion | Apache-2.0 | Building your own engine or service on an embeddable Rust query engine. |
| Apache Arrow | Apache-2.0 | The in-memory columnar format and libraries that connect the engines above. |

## Warehouses and real-time OLAP

Concepts: [Data Warehouse Architecture](../06-Data-Architecture/02-Data-Warehouse-Architecture.md), the [12-Cloud-Data-Platforms](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md) deep dives and [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Snowflake | Managed | SQL-first warehouse with separated storage and compute and minimal tuning. |
| Google BigQuery | Managed | Serverless warehouse with per-byte or capacity pricing inside Google Cloud. |
| Amazon Redshift | Managed | Warehouse integrated with AWS, provisioned or serverless. |
| Databricks SQL | Managed | Warehouse workloads on a Databricks lakehouse. |
| ClickHouse | Apache-2.0, also managed | Very fast analytical queries on large event tables, self-hosted or cloud. |
| Apache Druid, Apache Pinot | Apache-2.0 | Sub-second aggregations on fresh streaming data for user-facing analytics. |
| Apache Doris, StarRocks | Apache-2.0 | MPP OLAP with MySQL-protocol access and lakehouse querying. |

## Table formats and catalogs

Concepts: [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) and [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Apache Iceberg | Apache-2.0 | Engine-neutral tables read and written by many engines. |
| Delta Lake | Apache-2.0 | Tables centred on Spark and Databricks, with readers for other engines. |
| Apache Hudi | Apache-2.0 | Upsert-heavy and incremental-pull workloads. |
| Apache Polaris | Apache-2.0 | An open-source Iceberg REST catalog. |
| Unity Catalog (open source) | Apache-2.0 | An open-source catalog for tables, volumes and models; the managed version runs in Databricks. |
| Hive Metastore | Apache-2.0 (part of Hive) | Legacy compatibility; many engines still read it. |

## Orchestration

Concepts: [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md), [Dagster and Asset-Based Orchestration](../10-Orchestration/05-Dagster-and-Asset-Based-Orchestration.md) and [Prefect, Temporal and Other Orchestrators](../10-Orchestration/06-Prefect-Temporal-and-Other-Orchestrators.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Apache Airflow | Apache-2.0, also managed by clouds and vendors | The most widely deployed scheduler, with a large provider ecosystem. |
| Dagster | Apache-2.0, also managed | Asset-centric pipelines with strong local testing and lineage. |
| Prefect | Apache-2.0, also managed | Python-native dynamic workflows with little ceremony. |
| Temporal | MIT, also managed | Long-running, stateful application workflows with durable execution. |

## Transformation and analytics engineering

Concepts: [dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md) and [SQLMesh and Transformation Alternatives](../11-Analytics-Engineering/07-SQLMesh-and-Transformation-Alternatives.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| dbt | Apache-2.0 (repository `dbt-labs/dbt`), also managed; Fivetran and dbt Labs merged on 2026-06-01 | SQL models with tests, documentation and lineage as code. |
| SQLMesh | Apache-2.0 | Transformation with virtual environments, plans and column-level change awareness. |

## Data quality and observability

Concepts: [Validation Frameworks](../13-Data-Quality-and-Observability/03-Validation-Frameworks.md) and [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Great Expectations | Apache-2.0; repository owned by the `fivetran` GitHub organization as of 2026-12-06 | Python-defined expectations with data docs. |
| Soda Core | Elastic License 2.0 (source-available) | Declarative checks and data contracts in YAML. |
| dbt tests and Elementary | Apache-2.0 | Tests and anomaly monitoring inside a dbt project. |
| Commercial observability platforms | Managed | Automated freshness, volume and schema monitoring across many tables. |

## Lineage, metadata and governance

Concepts: [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) and [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| OpenLineage and Marquez | Apache-2.0 | A standard for emitting lineage events and a reference backend to store them. |
| DataHub | Apache-2.0, also managed | A maintained open-source catalog with lineage, ownership and search. |
| OpenMetadata | Apache-2.0, also managed | A maintained open-source catalog with a unified metadata schema and quality features. |
| Amundsen | Apache-2.0, archived and read-only on GitHub (checked 2026-12-06) | Do not adopt for new work; migrate to a maintained catalog. |

## BI and semantic layers

Concepts: [BI and Dashboard Engineering](../11-Analytics-Engineering/08-BI-and-Dashboard-Engineering.md) and [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Apache Superset | Apache-2.0 | Self-hosted SQL-first dashboards. |
| Metabase | AGPL, with a commercial license for its enterprise code | Simple self-service BI for non-technical users. |
| Cube | Apache-2.0 and MIT (Cube Core) | A semantic layer and API in front of many BI and AI clients. |
| Commercial BI suites | Managed | Enterprise governance, broad connectors and support. |

## Reverse ETL and operational analytics

Concepts: [Reverse ETL and Operational Analytics](../06-Data-Architecture/10-Reverse-ETL-and-Operational-Analytics.md).
Managed reverse-ETL services sync modeled warehouse tables to CRMs and marketing tools; choose by destination coverage, sync frequency and how they handle deletes and rate limits.

## ML features and vector stores

Concepts: [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md) and [Unstructured Data Processing](../16-ML-and-AI-Data-Engineering/03-Unstructured-Data-Processing.md).

| Tool | License or model | Choose when |
| :--- | :--- | :--- |
| Feast | Apache-2.0 | An open-source feature store with offline and online stores. |
| pgvector | PostgreSQL License (permissive) | Vector search inside an existing PostgreSQL database. |
| Milvus, Qdrant | Apache-2.0 | Dedicated vector databases for large embedding collections. |
| Weaviate | BSD-3-Clause, with some code under the Weaviate License | A vector database with hybrid keyword and vector search. |

## Related in the library

- [The-Distinguished-Engineer: Cloud and AI engineering glossary](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Appendices/Appendix_A_Glossary.md) - definitions of the cloud and infrastructure terms used to describe these tools.
- [The-Data-Scientist: Tools and Libraries](https://github.com/shreejitverma/The-Data-Scientist/blob/main/20-Resources/06-Tools-and-Libraries.md) - the data science tool landscape.
