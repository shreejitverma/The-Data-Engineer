---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: []
est_hours: 6
aliases: [Data engineering papers, Seminal data systems papers]
sources: [Paper titles and authors checked against the linked PDFs and publisher pages on 2026-12-06, The-Distinguished-Engineer 17-Cloud-AI-Engineering Volume 13 seminal paper reviews, The-Distinguished-Engineer 15-Technical-Whitepapers seminal computer science papers]
---

# Foundational Papers

## TL;DR

- Thirty-three papers and one specification in six stages, read in order: storage and batch processing, databases and query engines, columnar analytics, streaming, table formats and the lakehouse, and data quality and management.
- Each entry gives the citation, a verified link to the paper, and one or two lines on the problem it solved and its legacy in today's tools.
- Where The Distinguished Engineer already has a long review (GFS, MapReduce, Bigtable, Dynamo, Spanner, Aurora, Dremel, MillWheel and the Dataflow model, Codd, ARIES), this page links that review instead of summarizing the paper again.
- A first pass of the starred papers (about one hour each) is enough for interviews; the full list is a semester of reading.
- The vault note that teaches each paper's ideas is linked so you can move from the paper to its modern practice.

## How to read these papers

Read the abstract, introduction and conclusion first, then the figures, then only the sections that explain the core mechanism.
For each paper, write three lines: the problem, the key idea and the cost or limitation, and compare them with how a current tool does it.
Starred papers (`*`) are the core set.
All links were checked on 2026-12-06; papers from publishers' sites may require a library login, so author-hosted copies are linked where they exist.

```mermaid
flowchart LR
    A[1 Storage and batch] --> B[2 Databases and query engines]
    B --> C[3 Columnar analytics]
    A --> D[4 Streaming]
    C --> E[5 Table formats and lakehouse]
    D --> E
    E --> F[6 Data quality and management]
```

## Stage 1: storage and batch processing

| Paper | Problem and legacy |
| :--- | :--- |
| `*` Sanjay Ghemawat, Howard Gobioff and Shun-Tak Leung, "[The Google File System](https://research.google/pubs/the-google-file-system/)", SOSP 2003 | Large files on commodity disks with failures as the norm; the ancestor of HDFS. Reviewed in TDE's [GFS and Colossus](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_09_GFS_and_Colossus.md). |
| `*` Jeffrey Dean and Sanjay Ghemawat, "[MapReduce: Simplified Data Processing on Large Clusters](https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/)", OSDI 2004 | A two-function programming model with automatic parallelism and fault tolerance; the shuffle it introduced is still the core cost of distributed jobs. Summarized in TDE's [Cloud Infrastructure and Big Data papers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/15-Technical-Whitepapers/09-Seminal-Computer-Science-Papers/03-Cloud-Infrastructure-and-Big-Data.md). |
| Fay Chang et al., "[Bigtable: A Distributed Storage System for Structured Data](https://research.google/pubs/bigtable-a-distributed-storage-system-for-structured-data/)", OSDI 2006 | A sorted, sparse, multi-dimensional map on GFS, built from SSTables and memtables; the template for HBase and Cassandra's storage. Reviewed in TDE's [Google Bigtable](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_08_Google_Bigtable.md). |
| Giuseppe DeCandia et al., "[Dynamo: Amazon's Highly Available Key-value Store](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)", SOSP 2007 | Availability over consistency with consistent hashing, quorums and vector clocks; the model behind Cassandra and the access-pattern modeling of DynamoDB. Reviewed in TDE's [Dynamo and DynamoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_01_Dynamo_and_DynamoDB.md). |
| `*` Matei Zaharia et al., "[Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing](https://www.usenix.org/conference/nsdi12/technical-sessions/presentation/zaharia)", NSDI 2012 | Recompute lost partitions from lineage instead of replicating intermediate data, which made iterative in-memory processing practical; the foundation of Spark. Taught in [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md). |
| `*` Michael Armbrust et al., "[Spark SQL: Relational Data Processing in Spark](https://people.csail.mit.edu/matei/papers/2015/sigmod_spark_sql.pdf)", SIGMOD 2015 | DataFrames plus the extensible Catalyst optimizer unified relational and procedural code; every PySpark DataFrame job runs through it. Taught in [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md). |

## Stage 2: databases and query engines

| Paper | Problem and legacy |
| :--- | :--- |
| `*` E. F. Codd, "[A Relational Model of Data for Large Shared Data Banks](https://www.seas.upenn.edu/~zives/03f/cis550/codd.pdf)", Communications of the ACM 13(6), 1970 | Separating the logical model of data from its physical storage; the basis of SQL. Summarized in TDE's [Databases and Transaction Processing papers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/15-Technical-Whitepapers/09-Seminal-Computer-Science-Papers/04-Databases-and-Transaction-Processing.md). |
| `*` P. Griffiths Selinger et al., "[Access Path Selection in a Relational Database Management System](https://cs.stanford.edu/people/chrismre/cs345/rl/selinger.pdf)", SIGMOD 1979 | Cost-based optimization with statistics and dynamic programming over join orders; still how optimizers choose plans. Taught in [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md). |
| C. Mohan et al., "ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging", ACM TODS 17(1), 1992 | Write-ahead logging and recovery; the reason database logs exist for CDC to read. Summarized in TDE's [Databases and Transaction Processing papers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/15-Technical-Whitepapers/09-Seminal-Computer-Science-Papers/04-Databases-and-Transaction-Processing.md). |
| Patrick O'Neil, Edward Cheng, Dieter Gawlick and Elizabeth O'Neil, "[The Log-Structured Merge-Tree (LSM-Tree)](https://www.cs.umb.edu/~poneil/lsmtree.pdf)", Acta Informatica 33(4), 1996 | Batch writes in memory and merge sorted runs on disk to trade read cost for write throughput; the engine inside RocksDB, Cassandra and many stream-processor state backends. Taught in [LSM Tree Storage Engines](../03-Database-Internals/03-LSM-Tree-Storage-Engines.md). |
| James C. Corbett et al., "[Spanner: Google's Globally-Distributed Database](https://research.google/pubs/spanner-googles-globally-distributed-database-2/)", OSDI 2012 | Externally consistent transactions across data centers using synchronized clocks with bounded uncertainty. Reviewed in TDE's [Google Spanner](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_06_Google_Spanner.md). |
| Alexandre Verbitski et al., "Amazon Aurora: Design Considerations for High Throughput Cloud-Native Relational Databases", SIGMOD 2017 | Push the redo log to a distributed storage service so the database ships only log records over the network. Reviewed in TDE's [Amazon Aurora](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_02_Amazon_Aurora.md). |
| Viktor Leis, Peter Boncz, Alfons Kemper and Thomas Neumann, "[Morsel-Driven Parallelism: A NUMA-Aware Query Evaluation Framework for the Many-Core Age](https://db.in.tum.de/~leis/papers/morsels.pdf)", SIGMOD 2014 | Split work into small morsels scheduled dynamically across cores; the parallelism model of DuckDB and other modern engines. Taught in [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md). |
| Raghav Sethi et al., "[Presto: SQL on Everything](https://trino.io/paper.html)", ICDE 2019 | One SQL engine querying many storage systems in place through connectors; the design of Presto and Trino. Taught in [Distributed Query Engines: Trino and Presto](../08-Batch-Processing/09-Distributed-Query-Engines-Trino-and-Presto.md). |

## Stage 3: columnar analytics

| Paper | Problem and legacy |
| :--- | :--- |
| `*` Mike Stonebraker et al., "[C-Store: A Column-oriented DBMS](https://www.vldb.org/conf/2005/papers/p553-stonebraker.pdf)", VLDB 2005 | Store columns separately, sorted and compressed, for read-mostly analytics; the lineage of Vertica and the columnar warehouses. Taught in [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md). |
| `*` Peter Boncz, Marcin Zukowski and Niels Nes, "[MonetDB/X100: Hyper-Pipelining Query Execution](https://www.cidrdb.org/cidr2005/papers/P19.pdf)", CIDR 2005 | Vectorized execution over batches of values to keep CPUs busy; the execution model of Vectorwise, Snowflake's engine and DuckDB. Taught in [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md). |
| `*` Sergey Melnik et al., "[Dremel: Interactive Analysis of Web-Scale Datasets](https://research.google/pubs/dremel-interactive-analysis-of-web-scale-datasets-2/)", VLDB 2010 | Columnar storage of nested records with repetition and definition levels plus a serving tree; the encoding Parquet adopted and the basis of BigQuery. Reviewed in TDE's [Dremel](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_10_Dremel_Interactive_Analysis.md); applied in [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md). |
| Ashish Gupta et al., "[Mesa: Geo-Replicated, Near Real-Time, Scalable Data Warehousing](https://www.vldb.org/pvldb/vol7/p1259-gupta.pdf)", PVLDB 7(12), 2014 | Versioned, atomically updated aggregate tables with compaction of deltas; an early model for incremental warehouse updates. Taught in [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md). |
| `*` Benoit Dageville et al., "[The Snowflake Elastic Data Warehouse](https://info.snowflake.net/rs/252-RFO-227/images/Snowflake_SIGMOD.pdf)", SIGMOD 2016 | Separate storage on object stores from elastic compute clusters, with micro-partitions and metadata pruning; the template of cloud warehouses. Taught in [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md). |
| Mark Raasveldt and Hannes Mühleisen, "[DuckDB: an Embeddable Analytical Database](https://mytherin.github.io/papers/2019-duckdbdemo.pdf)", SIGMOD 2019 demo | An in-process analytical database, "SQLite for analytics", with vectorized execution. Taught in [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md). |
| Pedro Pedreira et al., "[Velox: Meta's Unified Execution Engine](https://www.vldb.org/pvldb/vol15/p3372-pedreira.pdf)", PVLDB 15(12), 2022 | A reusable C++ vectorized execution library shared by several engines, avoiding one engine per workload. Taught in [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md). |

## Stage 4: streaming

| Paper | Problem and legacy |
| :--- | :--- |
| `*` Jay Kreps, Neha Narkhede and Jun Rao, "[Kafka: a Distributed Messaging System for Log Processing](https://notes.stephenholiday.com/Kafka.pdf)", NetDB 2011 | A partitioned, append-only log with consumer-managed offsets for high-throughput log delivery; the original Kafka design. Taught in [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md). |
| Tyler Akidau et al., "[MillWheel: Fault-Tolerant Stream Processing at Internet Scale](https://www.vldb.org/pvldb/vol6/p1033-akidau.pdf)", PVLDB 6(11), 2013 | Low watermarks, persistent state and exactly-once delivery per key for stream processing. Reviewed with the Dataflow model in TDE's [MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md). |
| `*` Tyler Akidau et al., "[The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing](https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf)", PVLDB 8(12), 2015 | Windows, triggers, watermarks and accumulation as separate questions (what, where, when, how); the vocabulary of Beam, Flink and Spark streaming. Reviewed in the same TDE chapter; applied in [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md). |
| `*` Paris Carbone et al., "[Apache Flink: Stream and Batch Processing in a Single Engine](http://sites.computer.org/debull/A15dec/p28.pdf)", IEEE Data Engineering Bulletin 38(4), 2015 | One dataflow engine treating batch as bounded streams. Taught in [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md). |
| Paris Carbone et al., "[Lightweight Asynchronous Snapshots for Distributed Dataflows](https://arxiv.org/abs/1506.08603)", arXiv 1506.08603, 2015 | Barrier-based consistent snapshots without stopping the stream; the checkpoint algorithm behind Flink's exactly-once state. Taught in [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md). |

## Stage 5: table formats and the lakehouse

| Paper | Problem and legacy |
| :--- | :--- |
| `*` Michael Armbrust et al., "[Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores](https://www.vldb.org/pvldb/vol13/p3411-armbrust.pdf)", PVLDB 13(12), 2020 | A transaction log next to Parquet files gives ACID tables, time travel and scalable metadata on object stores. Taught in [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md). |
| `*` Michael Armbrust, Ali Ghodsi, Reynold Xin and Matei Zaharia, "[Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf)", CIDR 2021 | The argument for warehouse features (transactions, indexing, governance) directly on open formats in the lake. Taught in [Lakehouse Architecture](../06-Data-Architecture/04-Lakehouse-Architecture.md). |
| Alexander Behm et al., "[Photon: A Fast Query Engine for Lakehouse Systems](https://people.eecs.berkeley.edu/~matei/papers/2022/sigmod_photon.pdf)", SIGMOD 2022 | A native vectorized engine for raw, uncurated lake data behind a Spark API. Taught in [Databricks Deep Dive](../12-Cloud-Data-Platforms/05-Databricks-Deep-Dive.md). |
| Apache Iceberg, "[Iceberg Table Spec](https://iceberg.apache.org/spec/)" | Iceberg has no peer-reviewed founding paper; its specification is the primary source for snapshots, manifests, hidden partitioning and the format versions. Taught in [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md). |

## Stage 6: data quality and data management

| Paper | Problem and legacy |
| :--- | :--- |
| `*` D. Sculley et al., "[Hidden Technical Debt in Machine Learning Systems](https://papers.nips.cc/paper/5656-hidden-technical-debt-in-machine-learning-systems)", NIPS 2015 | Data dependencies, glue code and pipeline jungles as the dominant cost of ML systems; the case for data engineering discipline in ML. Taught in [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md). |
| Sebastian Schelter et al., "[Automating Large-Scale Data Quality Verification](https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf)", PVLDB 11(12), 2018 | Declarative data unit tests computed as scalable aggregations, with constraint suggestion; the design of Deequ. Taught in [Validation Frameworks](../13-Data-Quality-and-Observability/03-Validation-Frameworks.md). |
| Eric Breck, Neoklis Polyzotis, Sudip Roy, Steven Euijong Whang and Martin Zinkevich, "[Data Validation for Machine Learning](https://mlsys.org/Conferences/2019/doc/2019/167.pdf)", SysML 2019 | Schema inference, anomaly detection and training-serving skew checks for ML input data at Google. Taught in [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md). |
| Alon Halevy et al., "[Goods: Organizing Google's Datasets](https://research.google/pubs/goods-organizing-googles-datasets/)", SIGMOD 2016 | Building a catalog of billions of datasets after the fact from logs and metadata; the motivation for modern data catalogs and lineage. Taught in [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md). |

## Suggested schedule

| Week | Papers |
| ---: | :--- |
| 1 | GFS, MapReduce, Codd, Selinger |
| 2 | RDD, Spark SQL, C-Store, MonetDB/X100 |
| 3 | Dremel, Snowflake, Kafka, the Dataflow Model |
| 4 | Flink, lightweight asynchronous snapshots, Delta Lake, Lakehouse |
| 5 | Hidden technical debt in ML, Deequ, Data Validation for ML, Goods |
| 6 | The remaining unstarred papers, in any order |

## Related in the library

- [The-Distinguished-Engineer: Seminal Papers and Case Studies](https://github.com/shreejitverma/The-Distinguished-Engineer/tree/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies) - long-form reviews of GFS, Bigtable, Dynamo, Dremel, MillWheel and Dataflow, Spanner and Aurora.
- [The-Distinguished-Engineer: Essential Papers and Primary Sources](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Appendices/Appendix_D_Essential_Papers_and_Primary_Sources.md) - a broader reading list for cloud and AI infrastructure.
- [The-Distinguished-Engineer: Distributed Systems and Consensus papers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/15-Technical-Whitepapers/09-Seminal-Computer-Science-Papers/02-Distributed-Systems-and-Consensus.md) - Lamport clocks, FLP, Paxos, Raft and CAP, the theory under stages 1 and 4.
- [The-Distinguished-Engineer: Cloud Infrastructure and Big Data papers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/15-Technical-Whitepapers/09-Seminal-Computer-Science-Papers/03-Cloud-Infrastructure-and-Big-Data.md) - short summaries of GFS, MapReduce, Bigtable, Dynamo and RDD.
- [The-Distinguished-Engineer: Databases and Transaction Processing papers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/15-Technical-Whitepapers/09-Seminal-Computer-Science-Papers/04-Databases-and-Transaction-Processing.md) - Codd, Gray and ARIES.
- [The-Data-Scientist: Papers Every Data Scientist Should Read](https://github.com/shreejitverma/The-Data-Scientist/blob/main/20-Resources/03-Papers-Every-Data-Scientist-Should-Read.md) - the statistics and machine learning reading list.
