---
type: concept
track: [pipelines, platform, ml]
tier: core
status: solid
prereqs: []
est_hours: 1.5
aliases: [Hadoop, HDFS, YARN, Hive, HBase, Oozie, Sqoop, Hadoop migration]
sources: [Shvachko et al. - The Hadoop Distributed File System MSST 2010, Vavilapalli et al. - Apache Hadoop YARN SoCC 2013, Thusoo et al. - Hive A Petabyte Scale Data Warehouse Using Hadoop ICDE 2010, Apache Hadoop releases https://hadoop.apache.org/releases.html, Apache Hadoop 3 docs - HDFS Erasure Coding https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSErasureCoding.html, Apache Hadoop docs - S3A Committers https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/committers.html, Apache Hive downloads and EOL notices https://hive.apache.org/general/downloads/, Apache Attic https://attic.apache.org/, Apache Spark 4.3.0 docs - SQL Migration Guide https://spark.apache.org/docs/latest/sql-migration-guide.html, Apache Iceberg docs - Spark Procedures https://iceberg.apache.org/docs/latest/spark-procedures/, Examples executed on PySpark 4.3.0 local mode]
---

# Hadoop Ecosystem

## TL;DR

- Hadoop is three layers: HDFS for storage, YARN for allocating cluster resources, and engines (MapReduce, then Tez and Spark) that run on YARN; around them grew Hive, HBase, Pig, Oozie and Sqoop.
- Its lasting ideas are everywhere: move computation to data, partitioned files plus a metastore as a "table", schema on read, and batch jobs as DAGs of stages.
- The Hive Metastore outlived Hive-on-MapReduce: it is still the catalog behind many Spark, Trino and table-format deployments, while HiveQL survives as the dialect Spark SQL grew from.
- Sqoop and Oozie are retired to the Apache Attic; MapReduce and Pig are legacy; HBase is alive but niche.
- Migrating off Hadoop is mostly a metadata, semantics and operations project, not a copy: inventory, move data with verification, convert tables to an open table format, port HiveQL and Oozie, dual-run and reconcile, then cut over.

## Learning objectives

- Explain HDFS NameNode and DataNode architecture at the level needed to operate and migrate it.
- Explain YARN resource management and how Spark uses it.
- Describe Hive, HBase, Pig, Oozie and Sqoop, and what replaced each in modern stacks.
- Plan a migration from Hadoop to cloud object storage and Spark, including validation.

## Core concepts

### Recap: HDFS and YARN

HDFS splits files into large blocks (128 MB by default in Hadoop 3) replicated across DataNodes, with a single active NameNode holding the whole namespace in memory and an edit log plus `fsimage` for durability; YARN separates cluster resource management (ResourceManager, per-node NodeManagers) from per-application scheduling (an ApplicationMaster per job).
The-Distinguished-Engineer covers NameNode and DataNode internals, the write pipeline, rack awareness, YARN and the MapReduce engine in [Hadoop and HDFS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Hadoop-and-HDFS.md), and the GFS design HDFS cloned in its [GFS and Colossus](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_09_GFS_and_Colossus.md) chapter.
This note covers what a data engineer meets on top of that: the ecosystem tools, their modern replacements, and how to leave.

### The stack and what replaced each layer

```mermaid
flowchart TB
    subgraph Hadoop era
        OZ[Oozie: workflow scheduling]
        SQ[Sqoop: RDBMS import and export]
        HV[Hive: SQL to MapReduce or Tez]
        PG[Pig: dataflow scripts]
        HB[HBase: wide-column store]
        MR[MapReduce and Tez engines]
        YR[YARN: resources]
        HD[HDFS: storage]
        HMS[Hive Metastore: tables, partitions, schemas]
    end
    subgraph Modern equivalent
        AF[Airflow, Dagster, Prefect]
        CDC[CDC with Debezium or managed ELT]
        SS[Spark SQL, Trino, warehouses]
        DF[DataFrame APIs and dbt]
        KV[Cloud NoSQL, HBase where it remains]
        SP[Spark, Trino, Flink]
        K8[Kubernetes, serverless, YARN on EMR]
        OS[Object storage]
        CAT[Iceberg REST, Glue, Unity, HMS still]
    end
    OZ --> AF
    SQ --> CDC
    HV --> SS
    PG --> DF
    HB --> KV
    MR --> SP
    YR --> K8
    HD --> OS
    HMS --> CAT
```

| Component | What it did | Status (December 2026) | Replacement |
| :--- | :--- | :--- | :--- |
| HDFS | Distributed file system with data locality | Maintained; Hadoop 3.5.0 released April 2026 | Object storage, see [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) |
| YARN | Cluster resource manager | Maintained; still the default on EMR on EC2 and on Google Managed Service for Apache Spark (formerly Dataproc) clusters | Kubernetes or managed serverless runtimes |
| MapReduce | Disk-based map, shuffle, reduce engine | Legacy | Spark, Trino, Flink |
| Hive | SQL compiled to MapReduce, then Tez | Hive 4.x maintained (4.2.1, August 2026); 1.x, 2.x and 3.x declared end of life in 2024 | Spark SQL, Trino, warehouses |
| Hive Metastore | Table and partition catalog in an RDBMS | Widely used, including standalone | Iceberg REST catalogs, AWS Glue, Unity Catalog, see [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md) |
| HBase | Wide-column, row-key ordered store on HDFS (Bigtable clone) | Maintained, niche | Bigtable, DynamoDB, Cassandra, see [NoSQL Databases for Data Engineers](../03-Database-Internals/07-NoSQL-Databases-for-Data-Engineers.md) |
| Pig | Pig Latin dataflow scripts compiled to MapReduce | Legacy | DataFrame APIs |
| Oozie | XML-defined workflow and coordinator scheduler | Retired to the Apache Attic | Airflow and peers, see [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |
| Sqoop | Parallel JDBC import and export with MapReduce | Retired to the Apache Attic | CDC and managed ELT, see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) |

### Hive: the parts that survived

Hive made Hadoop usable by analysts: `CREATE TABLE` over a directory, `PARTITIONED BY (dt)` mapped to subdirectories `dt=2026-01-01/`, and SQL compiled into MapReduce jobs.
Three of its inventions are still load-bearing.

- **The metastore.**
  A relational database (MySQL or PostgreSQL behind a Thrift service) that records each table's location, format, schema and partitions.
  Spark, Trino, Impala and table formats all learned to read it, which is why "Hive table" often just means "a directory of files with an HMS entry".
- **Hive-style partitioning.**
  `key=value` directories that engines prune by path, which [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) treats in depth.
  Its weakness is that partitions live as metastore rows and directory listings, which scale poorly and give no atomic multi-partition commits, the problems that [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) solve.
- **SerDes and schema on read.**
  The table schema is applied when reading, so files can be written by anything; the price is that bad files fail at query time, not at write time.

Hive's engine story moved from MapReduce to Tez, a DAG engine that avoids writing intermediate results to HDFS between stages, and LLAP daemons for interactive queries; the Hive project now encourages Hive 4 users to run on Tez.
Spark SQL began with HiveQL compatibility, and Spark still ships Hive support for the metastore and Hive SerDes, but defaults diverged: since Spark 4.0, `CREATE TABLE` without `USING` creates a Spark data source table (Parquet by default) rather than a Hive SerDe table, and ANSI mode makes casts and arithmetic stricter than HiveQL (Example 1).

### HBase in one paragraph

HBase stores rows sorted by key in regions served by RegionServers, writes through a write-ahead log and memstore into HFiles on HDFS (an LSM design, see [LSM-Tree Storage Engines](../03-Database-Internals/03-LSM-Tree-Storage-Engines.md)), and offers single-row atomicity with fast point reads and range scans by row key.
It suits high-write, key-access workloads co-located with a Hadoop cluster; it is a poor analytics store, because scans of all rows for a column are expensive.
Teams leaving Hadoop usually move HBase workloads to a managed wide-column or key-value service and move analytical copies to columnar files.

### Erasure coding and the storage bill

HDFS's default triple replication stores every byte three times.
Hadoop 3 added erasure coding: the `RS-6-3-1024k` policy stores six data cells plus three parity cells, which tolerates three lost cells at $9/6 = 1.5\times$ storage instead of $3\times$.
The cost is CPU for encoding, more network traffic on reads and repairs, and lost data locality, so it is used for cold data.
When estimating a migration, count logical bytes (what object storage will bill), not raw disk usage: 3 PB of raw HDFS capacity under 3x replication is 1 PB of data.

### Why teams leave Hadoop

- **Coupled storage and compute.**
  Adding storage means adding servers with CPUs, and peak compute must be provisioned year-round.
- **Operations.**
  NameNode memory and small files, Kerberos, rolling upgrades of many interdependent components, and a shrinking talent pool.
- **The ecosystem moved.**
  Table formats, object storage, Kubernetes, serverless engines and managed warehouses replaced most components.

What you give up is data locality and HDFS's cheap atomic rename; object storage needs commit protocols that avoid rename, such as Hadoop's S3A committers or, better, table formats whose commits are metadata swaps.

### A migration plan

```mermaid
flowchart LR
    A[Inventory: data, tables, jobs, users, SLAs] --> B[Target design: object storage, table format, catalog, engines, orchestrator]
    B --> C[Move data: bulk copy plus incremental sync]
    C --> D[Convert metadata: HMS tables to Iceberg or Delta]
    D --> E[Port workloads: HiveQL to Spark SQL, Oozie to Airflow, Sqoop to CDC]
    E --> F[Dual-run and reconcile per table and partition]
    F --> G[Cut over consumers, freeze old writes]
    G --> H[Decommission and archive]
```

1. **Inventory.**
   Tables and sizes from the metastore and `hdfs dfs -du`, partitions per table, file counts (small-file hot spots), every Oozie workflow and cron entry, UDF jars, consumers by table, and SLAs.
   Rank tables by consumers and cost; most clusters have a long tail of tables nobody reads.
2. **Target design.**
   Object storage, an open table format (see [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) and [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md)), a catalog, Spark for batch and Trino or a warehouse for interactive SQL, and an orchestrator.
   Map Kerberos and Ranger policies to cloud identity and catalog permissions early; security is the usual critical path.
3. **Move data.**
   `hadoop distcp` (or a managed transfer service) for the bulk copy, then incremental copies of new partitions until cutover; compact small files on the way rather than copying the problem (see [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md)).
4. **Convert metadata.**
   Iceberg's Spark procedures `snapshot` (a test table over the same files) and `migrate` (replace the Hive table in place) convert Hive tables without rewriting data, as long as the files are Parquet, ORC or Avro.
5. **Port workloads.**
   HiveQL mostly runs in Spark SQL, but test for semantic differences: ANSI casts and overflow, string-to-date coercion, `NULL` ordering, integer division, and Hive UDFs that must be re-registered or rewritten.
   Oozie coordinators become orchestrator DAGs; Sqoop imports become CDC or ELT connectors.
6. **Dual-run and reconcile.**
   Run old and new pipelines in parallel and compare per partition: row counts, sums of key measures and an order-independent hash of rows (Example 2); investigate every mismatch before cutover (see [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md)).
7. **Cut over** consumers table by table, freeze writes to the old copies, keep them read-only for a rollback window, then decommission.

The full system-design treatment of a warehouse migration is the [Warehouse Migration to the Cloud case study](../17-System-Design/10-Case-Study-Warehouse-Migration-to-the-Cloud.md).

## Worked examples

Both examples ran on PySpark 4.3.0 in local mode; directories stand in for HDFS and object storage.

### Example 1: Hive DDL means something different in Spark 4

```python
spark.sql("CREATE TABLE legacy_style (order_id BIGINT, amount DOUBLE, dt STRING) PARTITIONED BY (dt)")
for r in spark.sql("DESCRIBE TABLE EXTENDED legacy_style").collect():
    if r.col_name in ("Provider", "Type", "Location", "Partition Provider"):
        print(r.col_name, "|", r.data_type)
```

```text
Type | MANAGED
Provider | parquet
Location | file:/tmp/batch_wh01/legacy_style
Partition Provider | Catalog
```

HiveQL DDL without `USING` or `STORED AS` produced a Parquet data source table, not a Hive SerDe table, because of the Spark 4.0 change to `spark.sql.legacy.createHiveTableByDefault`.
Migrated DDL scripts therefore change table formats silently unless they state `USING` explicitly, which they should.

### Example 2: reconciling a migrated copy

Three million rows partitioned by `dt` into five partitions were copied to a second location with one row deliberately dropped from `dt=3`.
Each side is fingerprinted per partition with a row count and an order-independent hash sum:

```python
def fingerprint(df):
    return df.groupBy("dt").agg(
        F.count("*").alias("rows"),
        F.sum(F.xxhash64("id", "amount").cast("decimal(38,0)")).alias("hash_sum"))
```

```text
+---+--------+--------+----------+
| dt|src_rows|dst_rows|hash_match|
+---+--------+--------+----------+
|  0|  600000|  600000|      true|
|  1|  600000|  600000|      true|
|  2|  600000|  600000|      true|
|  3|  600000|  599999|     false|
|  4|  600000|  600000|      true|
+---+--------+--------+----------+
```

The partition-level fingerprint pinpoints the one bad partition without moving rows between systems, and the hash catches changed values that equal counts would miss.
The first version of this check summed the raw 64-bit hashes and failed with `[ARITHMETIC_OVERFLOW] overflow. Use 'try_add' to tolerate overflow and return NULL instead.`: Spark 4's ANSI mode refuses to wrap a `BIGINT` sum silently, which is exactly the class of HiveQL-era code that breaks on migration.
Casting to `DECIMAL(38,0)` keeps the sum exact, because 600,000 hashes of at most $2^{63}$ each sum to under $2^{83}$, far below the $10^{38} \approx 2^{126}$ capacity.

## Pitfalls

- Treating migration as a copy job and discovering semantic differences (ANSI casts, date coercion, UDFs) after cutover.
- Copying millions of small HDFS files into object storage, where listing and per-request costs make them worse.
- Estimating cloud storage from raw HDFS capacity instead of logical bytes after replication.
- Writing to object storage with rename-based commit protocols and getting slow or inconsistent job commits; use table formats or the S3A committers.
- Leaving the Hive Metastore as an unowned single point of failure after the move, when it is now the catalog for every engine.
- Porting Oozie XML one-to-one into an orchestrator instead of redesigning dependencies around data assets and idempotent tasks.
- Decommissioning before a dual-run period with reconciliation, so there is no evidence the new pipelines are correct.
- Migrating security last, then blocking cutover on Kerberos-to-IAM mapping.

## Interview questions

> [!question]- batch-hadoop-layers | What are Hadoop's three core layers, and what replaced each in a typical cloud stack?
> HDFS for storage, replaced by object storage; YARN for resource management, replaced by Kubernetes or managed serverless runtimes; MapReduce for compute, replaced by Spark, Trino and Flink.

> [!question]- batch-hadoop-metastore-survival | Why did the Hive Metastore outlive Hive's execution engine?
> It solved a problem every engine has: mapping a table name to a location, format, schema and partitions.
> Spark, Trino and table formats integrated with it, so it became shared catalog infrastructure independent of Hive queries.

> [!question]- batch-hadoop-hive-partition-limits | What are the limits of Hive-style partitioning that table formats fix?
> Partitions are metastore rows and directory listings, so large partition counts are slow to plan and there are no atomic multi-partition commits or snapshot isolation.
> Table formats track files in their own metadata and commit by swapping a metadata pointer.

> [!question]- batch-hadoop-erasure-coding | How much storage does HDFS RS-6-3 erasure coding use compared with 3x replication, and what does it cost?
> $9/6 = 1.5\times$ instead of $3\times$.
> It costs encode CPU, extra network traffic for reads and reconstruction, and data locality, so it suits cold data.

> [!question]- batch-hadoop-sqoop-oozie | What replaced Sqoop and Oozie, and why?
> Both are retired to the Apache Attic.
> Sqoop's batch JDBC pulls gave way to log-based CDC and managed ELT connectors, and Oozie's XML workflows to code-defined orchestrators such as Airflow and Dagster.

> [!question]- batch-hadoop-migration-validation | How do you prove a migrated table matches its Hadoop source?
> Dual-run, then compare per partition: row counts, sums of key measures, and an order-independent hash of row contents.
> Partition-level fingerprints localize mismatches without moving the data between systems.

> [!question]- batch-hadoop-rename | Why does moving from HDFS to object storage break naive Spark and Hive job commits?
> Classic output committers write to a temporary directory and rename on commit, which is atomic and cheap on HDFS.
> On object storage, rename is a copy and delete, slow and not atomic, so use S3A committers or table formats that commit by metadata.

> [!question]- batch-hadoop-hiveql-spark4 | Name two ways HiveQL scripts can behave differently on Spark 4.
> `CREATE TABLE` without `USING` creates a Parquet data source table instead of a Hive SerDe table.
> ANSI mode raises errors on invalid casts and overflow where Hive returned `NULL` or wrapped values.

## Further reading

- Konstantin Shvachko et al., "The Hadoop Distributed File System", MSST 2010.
- Vinod Kumar Vavilapalli et al., "Apache Hadoop YARN: Yet Another Resource Negotiator", SoCC 2013.
- Ashish Thusoo et al., "Hive - A Petabyte Scale Data Warehouse Using Hadoop", ICDE 2010.
- Apache Hadoop documentation, [HDFS Erasure Coding](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSErasureCoding.html) and [S3A Committers](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/committers.html).
- Apache Iceberg documentation, [Spark Procedures](https://iceberg.apache.org/docs/latest/spark-procedures/) - `snapshot` and `migrate` for Hive tables.
- [Spark Deployment and Operations](08-Spark-Deployment-and-Operations.md) - running Spark on YARN and Kubernetes.

## Related in the library

- [The-Distinguished-Engineer: Hadoop and HDFS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Hadoop-and-HDFS.md) - NameNode and DataNode, fsimage and edits, the write pipeline, YARN and the MapReduce engine.
- [The-Distinguished-Engineer: GFS and Colossus](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_09_GFS_and_Colossus.md) - the GFS master and chunkserver design HDFS cloned, and its Colossus successor.
- [The-Data-Scientist archive: Spark and HDFS notebooks](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/Spark) and [MapReduce notebooks](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/MapReduce) - optional practice with HDFS shell commands and an mrjob example.
