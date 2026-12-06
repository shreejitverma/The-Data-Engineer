---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 1
aliases: [Data engineering glossary, DE terms]
sources: [Kleppmann - Designing Data-Intensive Applications glossary, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. glossary, Reis and Housley - Fundamentals of Data Engineering, Apache Kafka 4.0.0 release announcement https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/, Definitions written to match the home notes linked from each entry]
---

# Glossary

## TL;DR

- 195 data-engineering terms, each with a one-sentence definition and a link to the vault note that owns the concept, where the full explanation, examples and trade-offs live.
- Terms are grouped alphabetically; abbreviations are listed under their expansion with the abbreviation in parentheses, for example "Change data capture (CDC)".
- General distributed-systems and cloud vocabulary that is not specific to data engineering (quorum, consensus, leader election, egress, availability zone) is defined in The Distinguished Engineer's glossary instead of here.
- When two meanings collide, the entry names the context, as with watermark (incremental loads versus streaming) and partition (Kafka versus tables).

## How to use this glossary

Search the page for a term, read the one-line definition, then follow the home-note link for depth.
In Obsidian, the aliases on each home note make the same terms discoverable from the quick switcher.
If a term is missing, the closest concept usually appears in [Learning Paths](../00-Start-Here/Learning-Paths.md) or in the section README of the relevant part of the curriculum.

## Terms

### 0-9

| Term | Definition | Home note |
| :--- | :--- | :--- |
| 2PC (two-phase commit) | A protocol in which a coordinator asks all participants to prepare and then to commit, so a distributed transaction commits everywhere or nowhere; stream processors use it for exactly-once sinks. | [Exactly Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) |

### A

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Accumulating snapshot fact | A fact table with one row per process instance that is updated as milestones occur, holding milestone dates and lag measures. | [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) |
| ACID | Atomicity, consistency, isolation and durability, the guarantees of a database transaction; table formats bring them to files in object storage. | [How a Database Works](../03-Database-Internals/01-How-a-Database-Works.md) |
| Adaptive query execution (AQE) | Spark's runtime re-optimization after each shuffle stage, which coalesces partitions, switches join strategies and splits skewed partitions. | [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md) |
| Additive measure | A fact measure that can be summed across every dimension, such as quantity or revenue. | [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) |
| Airflow | An open-source orchestrator that schedules and monitors DAGs of tasks defined in Python. | [Apache Airflow Architecture](../10-Orchestration/02-Apache-Airflow-Architecture.md) |
| Anomaly detection (data) | Automatic detection of unusual values in data metrics such as volume, freshness or distributions, used to catch silent pipeline failures. | [Anomaly Detection for Data](../13-Data-Quality-and-Observability/07-Anomaly-Detection-for-Data.md) |
| Anti-join | A join that returns rows from the left input that have no match on the right, written with NOT EXISTS or LEFT JOIN with an IS NULL test. | [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) |
| Apache Arrow | A language-independent in-memory columnar format that lets engines and libraries exchange data without serialization. | [Apache Arrow and In Memory Columnar Data](../05-Storage-and-File-Formats/05-Apache-Arrow-and-In-Memory-Columnar-Data.md) |
| Asset (orchestration) | A data object such as a table or file that an orchestrator tracks and can use to trigger work, called an asset in Dagster and Airflow 3. | [Dagster and Asset Based Orchestration](../10-Orchestration/05-Dagster-and-Asset-Based-Orchestration.md) |
| At-least-once delivery | A guarantee that every record is delivered one or more times, so consumers must tolerate duplicates. | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |
| At-most-once delivery | A guarantee that every record is delivered zero or one times, so records can be lost but never duplicated. | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |
| Avro | A row-oriented binary serialization format with schemas and well-defined schema-resolution rules, common in Kafka pipelines. | [Row-Oriented Formats: CSV, JSON and Avro](../05-Storage-and-File-Formats/02-Row-Oriented-Formats-CSV-JSON-and-Avro.md) |

### B

| Term | Definition | Home note |
| :--- | :--- | :--- |
| B-tree | A balanced tree index that keeps keys sorted in pages, giving logarithmic lookups and range scans; the default index in most OLTP databases. | [B-Tree Storage Engines](../03-Database-Internals/02-B-Tree-Storage-Engines.md) |
| Backfill | Running a pipeline over a historical range to populate or recompute data. | [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) |
| Backpressure | A signal from a slow downstream stage that makes upstream stages slow down instead of buffering without bound. | [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) |
| Backward compatibility (schema) | A schema change after which consumers using the new schema can read data written with the old one. | [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) |
| Batch processing | Processing a bounded dataset as a whole, typically on a schedule. | [Batch vs Streaming Decision Framework](../06-Data-Architecture/12-Batch-vs-Streaming-Decision-Framework.md) |
| Bitemporal data | Data that records two time axes: when a fact was true in the world (valid time) and when the database recorded it (transaction time). | [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md) |
| Bloom filter | A compact probabilistic set that answers "definitely not present" or "possibly present", used to skip files and row groups. | [Algorithms and Data Structures for Data Engineering](../01-Foundations/07-Algorithms-and-Data-Structures-for-Data-Engineering.md) |
| Bridge table | A table that resolves a many-to-many relationship between a fact and a dimension, often with weights to avoid double counting. | [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) |
| Broadcast join | A distributed join that copies the small side to every task so the large side is joined without a shuffle. | [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |
| Bronze, silver and gold layers | The raw, cleaned and business-ready layers of the medallion architecture. | [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md) |
| Bucketing | Hash-partitioning a table's rows into a fixed number of files by a key so joins and aggregations on that key avoid a shuffle. | [Partitioning Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) |

### C

| Term | Definition | Home note |
| :--- | :--- | :--- |
| CAP theorem | The result that a distributed system that must tolerate network partitions has to choose between consistency and availability during a partition. | [Distributed Systems Fundamentals](../01-Foundations/09-Distributed-Systems-Fundamentals.md) |
| Catalog (table) | A service that maps table names to their current metadata location and schema, such as a Hive Metastore, an Iceberg REST catalog or Unity Catalog. | [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md) |
| Catalyst | Spark SQL's rule- and cost-based optimizer that turns logical plans into physical plans. | [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md) |
| Catchup | An orchestrator setting that creates runs for every missed schedule interval since the start date. | [Scheduling, Backfills and Dependencies](../10-Orchestration/07-Scheduling-Backfills-and-Dependencies.md) |
| Change data capture (CDC) | Capturing inserts, updates and deletes from a database, usually from its transaction log, and publishing them as change events. | [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) |
| Checkpoint (streaming) | A consistent snapshot of a stream job's state and input positions from which it can recover after a failure. | [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) |
| Clock skew | The difference between clocks on different machines, which makes cross-machine timestamps unreliable for ordering. | [Time Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md) |
| Closure table | A table of every ancestor and descendant pair in a hierarchy, which makes rollups to any level a simple join. | [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) |
| Clustering (storage) | Physically ordering or co-locating rows by chosen columns so that queries filtering on them read fewer files or blocks. | [Partitioning Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) |
| Columnar storage | Storing each column's values together, which lets analytical queries read only the columns they need and compress well. | [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) |
| Compaction | Rewriting many small files or log segments into fewer larger ones, and in some systems discarding obsolete versions. | [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) |
| Compression codec | An algorithm such as Snappy, LZ4, Zstandard or gzip that trades CPU time for smaller data. | [Compression Codecs](../05-Storage-and-File-Formats/06-Compression-Codecs.md) |
| Conformed dimension | A dimension shared with identical keys and attributes across several fact tables, so their metrics can be compared. | [Enterprise Data Warehouse Design](../04-Data-Modeling/07-Enterprise-Data-Warehouse-Design.md) |
| Consumer group | A set of Kafka consumers that divide a topic's partitions among themselves, each partition read by one member. | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Consumer lag | The difference between a partition's latest offset and the offset a consumer group has committed. | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Copy-on-write | A table-update strategy that rewrites whole data files containing changed rows, making reads fast and writes expensive. | [Apache Hudi Deep Dive](../05-Storage-and-File-Formats/12-Apache-Hudi-Deep-Dive.md) |
| CTE (common table expression) | A named subquery introduced with WITH that can be referenced later in the same statement. | [Subqueries and CTEs](../02-SQL/05-Subqueries-and-CTEs.md) |

### D

| Term | Definition | Home note |
| :--- | :--- | :--- |
| DAG (directed acyclic graph) | A graph of tasks with dependencies and no cycles, the structure orchestrators and query engines execute. | [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |
| Data catalog | A searchable inventory of datasets with ownership, documentation, lineage and usage metadata. | [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md) |
| Data contract | An agreement between a data producer and its consumers on schema, semantics, quality and change process, enforced by checks. | [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) |
| Data fabric | An architecture that uses metadata and virtualization to integrate data across systems without centralizing it physically. | [Data Fabric and Data Virtualization](../06-Data-Architecture/08-Data-Fabric-and-Data-Virtualization.md) |
| Data lake | A store of raw and processed files in open formats on cheap object storage, read by many engines. | [Data Lake Architecture](../06-Data-Architecture/03-Data-Lake-Architecture.md) |
| Data lineage | The record of which inputs and transformations produced each dataset or column. | [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) |
| Data mesh | An organizational approach in which domain teams own and publish their data as products on a self-serve platform under federated governance. | [Data Mesh](../06-Data-Architecture/07-Data-Mesh.md) |
| Data observability | Monitoring the health of data itself (freshness, volume, schema, distribution and lineage) rather than only the jobs that produce it. | [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) |
| Data quality dimensions | The properties used to judge data, such as accuracy, completeness, consistency, timeliness, validity and uniqueness. | [Data Quality Dimensions](../13-Data-Quality-and-Observability/01-Data-Quality-Dimensions.md) |
| Data sharing | Giving other accounts or organizations live, governed read access to data without copying it. | [Data Sharing and Multi Tenancy](../06-Data-Architecture/13-Data-Sharing-and-Multi-Tenancy.md) |
| Data vault | A modeling method with hubs for business keys, links for relationships and satellites for history, designed for auditable integration of many sources. | [Data Vault](../04-Data-Modeling/08-Data-Vault.md) |
| Data warehouse | A database optimized for analytical queries over integrated, modeled historical data. | [Data Warehouse Architecture](../06-Data-Architecture/02-Data-Warehouse-Architecture.md) |
| DataOps | Applying software delivery practices such as version control, CI/CD, testing and monitoring to data pipelines. | [DataOps Principles](../15-DataOps-and-Infrastructure/01-DataOps-Principles.md) |
| dbt | A transformation tool that compiles templated SQL models into tables and views in dependency order, with tests and documentation. | [dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md) |
| Dead-letter queue | A destination for records that repeatedly fail processing, so they can be inspected without blocking the pipeline. | [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) |
| Debezium | An open-source CDC platform that reads database transaction logs and emits change events, usually through Kafka Connect. | [Debezium and Kafka Connect](../07-Ingestion-and-Integration/04-Debezium-and-Kafka-Connect.md) |
| Deduplication | Removing repeated records, usually by a business or event key with a deterministic rule for which copy to keep. | [Deduplication and Late Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) |
| Degenerate dimension | A dimension key, such as an order number, stored on the fact table without a dimension table. | [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) |
| Delivery semantics | The guarantee a system gives about how many times each record is processed: at-most-once, at-least-once or exactly-once. | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |
| Delta Lake | An open table format that keeps a transaction log of JSON and checkpoint files next to Parquet data to provide ACID tables. | [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md) |
| Denormalization | Deliberately duplicating data across tables to make reads simpler or faster at the cost of update complexity. | [Normalization and Denormalization](../04-Data-Modeling/02-Normalization-and-Denormalization.md) |
| Dictionary encoding | Replacing repeated values with small integer codes into a dictionary, a core columnar compression technique. | [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md) |
| Dimension table | A table of descriptive attributes, such as customer or product, that facts are analysed by. | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) |
| Dimensional modeling | Kimball's approach of organizing analytical data into facts at a declared grain surrounded by dimensions. | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) |
| DuckDB | An in-process analytical database that runs vectorized columnar queries on local and remote files. | [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md) |
| Dynamic partition pruning | Skipping partitions of a large table at runtime using the filtered keys of a joined smaller table. | [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md) |
| Dynamic task mapping | Creating a variable number of task instances at runtime from the output of an upstream task, as Airflow's expand does. | [Airflow DAG Authoring](../10-Orchestration/03-Airflow-DAG-Authoring.md) |

### E

| Term | Definition | Home note |
| :--- | :--- | :--- |
| ELT | Extract, load, then transform inside the target warehouse or lakehouse. | [Ingestion Patterns](../07-Ingestion-and-Integration/01-Ingestion-Patterns.md) |
| ETL | Extract, transform in a separate engine, then load the result into the target. | [Ingestion Patterns](../07-Ingestion-and-Integration/01-Ingestion-Patterns.md) |
| Event sourcing | Storing state as an append-only log of events from which current state is derived. | [Event Driven Architecture and Event Sourcing](../06-Data-Architecture/11-Event-Driven-Architecture-and-Event-Sourcing.md) |
| Event time | The time an event actually happened at its source, as opposed to when it is processed. | [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) |
| Exactly-once processing | The guarantee that each record affects the results exactly once despite failures and retries, usually built from replayable sources, consistent state and transactional or idempotent sinks. | [Exactly Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) |
| Experiment exposure | The record that a user was assigned to and saw a variant of an experiment, the denominator of experiment metrics. | [Metrics and Experimentation Data](../11-Analytics-Engineering/09-Metrics-and-Experimentation-Data.md) |

### F

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Fact table | A table of measurements of a business process at a declared grain, with foreign keys to dimensions. | [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) |
| Factless fact table | A fact table with keys but no measures that records events or coverage, such as attendance or promotion eligibility. | [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) |
| Feature store | A system that computes, stores and serves machine-learning features consistently for training and inference. | [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md) |
| Flink | A distributed stream processor with event-time semantics, keyed state and checkpoint-based exactly-once recovery. | [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) |
| Forward compatibility (schema) | A schema change after which consumers using the old schema can read data written with the new one. | [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) |
| Freshness | How recently a dataset was updated relative to the data it represents, often expressed as an SLO. | [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md) |
| Full load | Reloading an entire source dataset on every run. | [Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md) |

### G

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Gaps and islands | The SQL pattern of finding runs of consecutive values, usually by subtracting a row number from an ordered value. | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| Grain | The precise meaning of one row in a table, such as one row per order line. | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) |
| GROUPING SETS | A GROUP BY extension that computes several groupings, such as subtotals and a grand total, in one query. | [Aggregation and Grouping](../02-SQL/03-Aggregation-and-Grouping.md) |

### H

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Hash key | A surrogate key computed by hashing a normalized business key, which lets parallel loads agree on keys without a sequence. | [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) |
| HTAP | Hybrid transactional and analytical processing, serving both workloads from one system. | [OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md) |
| Hudi | An open table format focused on upserts and incremental processing, with copy-on-write and merge-on-read tables. | [Apache Hudi Deep Dive](../05-Storage-and-File-Formats/12-Apache-Hudi-Deep-Dive.md) |
| HyperLogLog | A probabilistic sketch that estimates the number of distinct values with small fixed memory. | [Algorithms and Data Structures for Data Engineering](../01-Foundations/07-Algorithms-and-Data-Structures-for-Data-Engineering.md) |

### I

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Iceberg | An open table format that tracks a table's files through snapshots, manifest lists and manifests, with hidden partitioning and schema evolution. | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Idempotency | The property that applying an operation more than once has the same effect as applying it once. | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |
| In-sync replicas (ISR) | The set of a Kafka partition's replicas that are caught up with the leader. | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Incremental load | Loading only data that is new or changed since the previous run, tracked by a watermark or change log. | [Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md) |
| Incremental view maintenance | Updating a materialized view by applying only the changes to its inputs instead of recomputing it. | [Streaming Databases and Incremental Views](../09-Stream-Processing/13-Streaming-Databases-and-Incremental-Views.md) |
| Index | An auxiliary structure that speeds up lookups and range scans on chosen columns at the cost of write overhead and storage. | [Indexing Strategies](../02-SQL/13-Indexing-Strategies.md) |
| Inferred member | A placeholder dimension row created from a natural key when a fact arrives before its dimension record. | [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) |

### J

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Junk dimension | A dimension that combines several unrelated low-cardinality flags so the fact table stays narrow. | [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) |

### K

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Kafka | A distributed, partitioned, replicated commit log used as the backbone for event streaming. | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Kafka Connect | Kafka's framework for running source and sink connectors that move data between Kafka and other systems. | [Debezium and Kafka Connect](../07-Ingestion-and-Integration/04-Debezium-and-Kafka-Connect.md) |
| Kafka Streams | A Java library for stateful stream processing that runs inside applications and uses Kafka for state changelogs. | [Kafka Streams and ksqlDB](../09-Stream-Processing/10-Kafka-Streams-and-ksqlDB.md) |
| Kappa architecture | An architecture that uses one streaming pipeline for both real-time and historical processing by replaying the log. | [Lambda and Kappa Architectures](../06-Data-Architecture/06-Lambda-and-Kappa-Architectures.md) |
| KRaft | Kafka's built-in Raft-based metadata quorum that replaced ZooKeeper; Kafka 4.0 and later run only in KRaft mode. | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |

### L

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Lakehouse | An architecture that adds table formats, catalogs and governance to a data lake so it serves warehouse-style workloads. | [Lakehouse Architecture](../06-Data-Architecture/04-Lakehouse-Architecture.md) |
| Lambda architecture | An architecture with a batch layer for complete results and a speed layer for low-latency approximate results, merged at serving time. | [Lambda and Kappa Architectures](../06-Data-Architecture/06-Lambda-and-Kappa-Architectures.md) |
| Late-arriving data | Records that arrive after the window or partition they belong to has been processed. | [Deduplication and Late Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) |
| Lateral join | A join whose right side is a subquery evaluated per left row and allowed to reference it. | [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) |
| Log compaction | A Kafka retention mode that keeps at least the latest record per key instead of deleting by age. | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| LSM tree | A log-structured merge tree that buffers writes in memory, flushes sorted files and merges them in the background, favoring write throughput. | [LSM-Tree Storage Engines](../03-Database-Internals/03-LSM-Tree-Storage-Engines.md) |

### M

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Master data management | The processes and systems that maintain one authoritative version of core entities such as customers and products. | [Master and Reference Data Management](../14-Governance-and-Security/07-Master-and-Reference-Data-Management.md) |
| Materialized view | A query result stored as a table and refreshed on a schedule or incrementally. | [Views Stored Procedures and Triggers](../02-SQL/14-Views-Stored-Procedures-and-Triggers.md) |
| Medallion architecture | Organizing lakehouse data into bronze (raw), silver (cleaned) and gold (business-ready) layers. | [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md) |
| MERGE | A SQL statement that inserts, updates or deletes target rows based on a join with a source in one atomic operation. | [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md) |
| Merge-on-read | A table-update strategy that writes changes to delta files and merges them with base files at read time, making writes cheap and reads costlier. | [Apache Hudi Deep Dive](../05-Storage-and-File-Formats/12-Apache-Hudi-Deep-Dive.md) |
| Metadata | Data about data, such as schemas, owners, lineage, statistics and usage. | [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md) |
| Micro-batch | A streaming execution model that processes the stream as a sequence of small batches, as Spark Structured Streaming does by default. | [Spark Structured Streaming](../09-Stream-Processing/09-Spark-Structured-Streaming.md) |
| Modern data stack | A set of managed, cloud-native tools for ingestion, warehousing, transformation, orchestration and BI. | [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) |
| MPP | Massively parallel processing, a shared-nothing architecture that splits a query across many nodes. | [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md) |

### N

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Natural key | A key that has business meaning in the source, such as an email or order number. | [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) |
| Normalization | Organizing tables to remove redundancy and update anomalies, usually up to third normal form. | [Normalization and Denormalization](../04-Data-Modeling/02-Normalization-and-Denormalization.md) |
| NULL | The SQL marker for a missing or unknown value, which makes comparisons evaluate to unknown under three-valued logic. | [NULLs and Three-Valued Logic](../02-SQL/02-NULLs-and-Three-Valued-Logic.md) |

### O

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Object storage | A storage service that holds immutable objects by key with HTTP access, such as Amazon S3, the foundation of data lakes. | [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) |
| Offset (Kafka) | The sequential position of a record within a partition. | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| OLAP | Online analytical processing, workloads of large scans and aggregations over historical data. | [OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md) |
| OLTP | Online transaction processing, workloads of many small reads and writes with strict consistency. | [OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md) |
| One big table (OBT) | A wide denormalized table that pre-joins facts with their dimension attributes for simple, fast queries. | [Wide Tables and One Big Table](../04-Data-Modeling/09-Wide-Tables-and-One-Big-Table.md) |
| OpenLineage | An open standard and API for emitting lineage events from jobs and pipelines. | [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) |
| ORC | A columnar file format from the Hadoop ecosystem with stripes, indexes and built-in statistics. | [ORC and Format Comparison](../05-Storage-and-File-Formats/04-ORC-and-Format-Comparison.md) |
| Orchestration | Scheduling, ordering, retrying and monitoring the tasks of data pipelines. | [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |

### P

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Parquet | A columnar file format with row groups, column chunks, pages, encodings and statistics, the default format of data lakes. | [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md) |
| Partition (Kafka) | An ordered, append-only log that is the unit of ordering, parallelism and replication in a Kafka topic. | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Partition (table) | A subset of a table's data, usually a directory or file group per value of a partition column such as a date. | [Partitioning Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) |
| Partition pruning | Skipping partitions whose values cannot match a query's filter. | [Partitioning Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) |
| Periodic snapshot fact | A fact table with one row per entity per period that records a state such as a balance or inventory level. | [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) |
| PII | Personally identifiable information, data that can identify a person directly or in combination. | [PII, Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md) |
| Point-in-time join | A join that attaches the version of a record valid at each event's timestamp, used for SCD lookups and ML training sets. | [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md) |
| Predicate pushdown | Evaluating filters as close to the data as possible, such as in the file reader using statistics, so less data is read. | [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md) |
| Processing time | The time at which a record is processed by the system, as opposed to when it happened. | [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) |
| Pseudonymization | Replacing identifiers with tokens that can be re-linked only with a separately protected key. | [PII, Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md) |

### Q

| Term | Definition | Home note |
| :--- | :--- | :--- |
| QUALIFY | A SQL clause that filters rows on window-function results, supported by DuckDB, Snowflake, BigQuery and Databricks. | [Window Functions](../02-SQL/07-Window-Functions.md) |
| Query plan | The tree of operators an engine chooses to execute a query, shown by EXPLAIN. | [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md) |

### R

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Real-time OLAP | Analytical databases such as Apache Pinot, Apache Druid and ClickHouse that serve low-latency aggregates over fresh data. | [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md) |
| Rebalance | Redistributing partitions among the members of a consumer group when members join, leave or fail. | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Reconciliation | Comparing counts, sums or checksums between a source and a target to prove that data moved completely and correctly. | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |
| Recursive CTE | A CTE that references itself, used to traverse hierarchies and graphs or generate series. | [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) |
| Reference data | Shared code lists such as currencies, countries and status codes used across systems. | [Master and Reference Data Management](../14-Governance-and-Security/07-Master-and-Reference-Data-Management.md) |
| Replication factor | The number of copies kept of each partition or block. | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Retention policy | The rule for how long data is kept before it is archived or deleted. | [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md) |
| Reverse ETL | Syncing modeled warehouse data back into operational tools such as CRMs and ad platforms. | [Reverse ETL and Operational Analytics](../06-Data-Architecture/10-Reverse-ETL-and-Operational-Analytics.md) |
| Right to erasure | The legal right, under regulations such as the GDPR, to have personal data deleted. | [Privacy Regulations for Data Engineers](../14-Governance-and-Security/05-Privacy-Regulations-for-Data-Engineers.md) |
| Role-playing dimension | One dimension table used several times in a fact under different roles, such as order date and ship date. | [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) |
| Row group | A horizontal slice of a Parquet file containing one column chunk per column. | [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md) |
| Row-level security | Restricting which rows of a table each user can read, based on a policy. | [Access Control and Row and Column Security](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md) |

### S

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Salting | Adding a random component to a hot key so its rows spread across several partitions, followed by a second aggregation. | [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |
| Schema evolution | Changing a dataset's schema over time while keeping existing data and consumers working. | [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) |
| Schema on read | Applying a schema when data is read rather than when it is written. | [Data Lake Architecture](../06-Data-Architecture/03-Data-Lake-Architecture.md) |
| Schema registry | A service that stores versioned schemas for stream topics and enforces compatibility rules on producers. | [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) |
| Semantic layer | A layer that defines metrics and dimensions once so every tool computes them the same way. | [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md) |
| Semi-additive measure | A measure, such as a balance or inventory level, that can be summed across some dimensions but not across time. | [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) |
| Semi-join | A join that returns left rows that have at least one match, without duplicating them. | [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) |
| Serialization | Encoding in-memory data into bytes for storage or transmission, and decoding it back. | [Data Encoding and Serialization](../01-Foundations/08-Data-Encoding-and-Serialization.md) |
| Sessionization | Grouping a user's events into sessions separated by a period of inactivity. | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| Shuffle | Redistributing data across the network so rows with the same key end up in the same partition. | [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md) |
| SLA, SLO and SLI | The agreement with consumers, the internal target, and the measured indicator, such as freshness or completeness. | [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md) |
| Slowly changing dimension (SCD) | A dimension that tracks attribute changes over time, by overwriting (Type 1), adding versioned rows (Type 2) or other variants. | [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) |
| Small files problem | The overhead in metadata, listing and per-file I/O caused by too many small files in a table. | [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) |
| Snapshot (table format) | A consistent version of a table at a point in time, used for isolation and time travel. | [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) |
| Snapshot isolation | An isolation level in which each transaction reads a consistent snapshot as of its start. | [How a Database Works](../03-Database-Internals/01-How-a-Database-Works.md) |
| Snowflake schema | A dimensional model whose dimensions are normalized into several related tables. | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) |
| Sort-merge join | A join that sorts both inputs by the key and merges them, the default for large distributed joins. | [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |
| Spark | A distributed processing engine that executes DataFrame and SQL plans as stages of parallel tasks. | [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md) |
| Spill | Writing intermediate data to disk when it does not fit in the memory available to an operator. | [Spark Memory and Performance Tuning](../08-Batch-Processing/06-Spark-Memory-and-Performance-Tuning.md) |
| Star schema | A dimensional model with a central fact table joined to denormalized dimension tables. | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) |
| State backend | The storage a stream processor uses for operator state, such as heap memory or an embedded RocksDB. | [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) |
| Stateful stream processing | Stream processing that keeps information across events, such as counts per key or join buffers. | [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) |
| Stream-table duality | The equivalence that a table is the aggregate of a stream of changes and a stream is the changelog of a table. | [Stream-Table Duality and Streaming Joins](../09-Stream-Processing/11-Stream-Table-Duality-and-Streaming-Joins.md) |
| Streaming database | A database that maintains query results incrementally as new data streams in. | [Streaming Databases and Incremental Views](../09-Stream-Processing/13-Streaming-Databases-and-Incremental-Views.md) |
| Surrogate key | A system-generated key with no business meaning, used to join facts to dimension versions. | [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) |

### T

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Table format | A metadata layer, such as Iceberg, Delta Lake or Hudi, that turns a set of data files into a table with transactions, schema and snapshots. | [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) |
| Three-valued logic | SQL's logic of TRUE, FALSE and UNKNOWN, which arises from comparisons with NULL. | [NULLs and Three-Valued Logic](../02-SQL/02-NULLs-and-Three-Valued-Logic.md) |
| Time travel | Querying a table as of an earlier snapshot or timestamp. | [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) |
| Tombstone | A marker that records a deletion, such as a Kafka record with a null value or a delete flag in a table. | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Training data pipeline (LLM) | The pipeline that collects, filters, deduplicates and tokenizes text for language-model training. | [LLM Training Data Pipelines](../16-ML-and-AI-Data-Engineering/02-LLM-Training-Data-Pipelines.md) |
| Transaction fact | A fact table with one row per business event at the moment it occurred. | [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) |
| Trino | A distributed SQL query engine that queries data in place across many sources without loading it. | [Distributed Query Engines: Trino and Presto](../08-Batch-Processing/09-Distributed-Query-Engines-Trino-and-Presto.md) |
| Tungsten | Spark's execution layer for compact binary row formats, off-heap memory management and generated code. | [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md) |

### U

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Unity Catalog | Databricks' governance catalog for tables, files, models and permissions across workspaces. | [Databricks Deep Dive](../12-Cloud-Data-Platforms/05-Databricks-Deep-Dive.md) |
| Upsert | An insert that updates the existing row when the key already exists. | [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md) |

### V

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Vector database | A store that indexes embedding vectors for approximate nearest-neighbour search. | [Unstructured Data Processing](../16-ML-and-AI-Data-Engineering/03-Unstructured-Data-Processing.md) |
| Virtual warehouse | A Snowflake compute cluster that is sized, started and suspended independently of storage. | [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md) |

### W

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Watermark (incremental load) | The highest timestamp or ID loaded so far, used to select new rows on the next run. | [Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md) |
| Watermark (streaming) | An assertion that no more events with event time earlier than a given time are expected, which lets windows close. | [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) |
| Window (streaming) | A finite grouping of an unbounded stream by time or count, such as tumbling, sliding or session windows. | [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) |
| Window function | A SQL function computed over a set of rows related to the current row without collapsing them. | [Window Functions](../02-SQL/07-Window-Functions.md) |
| Write-audit-publish (WAP) | Writing new data to an isolated location, validating it, and only then making it visible to consumers. | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |

### Z

| Term | Definition | Home note |
| :--- | :--- | :--- |
| Z-ordering | Clustering data by interleaving the bits of several columns so files can be skipped on filters over any of them. | [Partitioning Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) |
| Zone maps | Per-block minimum and maximum statistics that let a scan skip blocks that cannot match a filter. | [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) |

## Related in the library

- [The-Distinguished-Engineer: Cloud and AI engineering glossary](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Appendices/Appendix_A_Glossary.md) - general cloud, distributed-systems and AI terms such as quorum, consensus, egress and availability zones, which this glossary does not redefine.
- [The-Data-Scientist: Glossary](https://github.com/shreejitverma/The-Data-Scientist/blob/main/20-Resources/07-Glossary.md) - statistics, machine learning and analytics terms.
