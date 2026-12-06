---
type: concept
track: [pipelines, platform]
tier: core
status: solid
prereqs: [modern-data-stack-reference-architectures]
est_hours: 3
aliases: [AWS data stack, AWS Glue, Amazon EMR, Lake Formation, Amazon Athena]
sources: [AWS Glue documentation - Worker types https://docs.aws.amazon.com/glue/latest/dg/worker-types.html, AWS Glue release notes (Glue 6.0) https://docs.aws.amazon.com/glue/latest/dg/release-notes.html, AWS Glue pricing (checked 2026-12-06) https://aws.amazon.com/glue/pricing/, AWS Glue 6.0 30 percent price reduction (2026-08-21) https://aws.amazon.com/about-aws/whats-new/2026/08/aws-glue-6-0-price-reduction-iceberg-v3/, Amazon EMR release guide emr-7.14.0 https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-7140-release.html, Amazon EMR pricing https://aws.amazon.com/emr/pricing/, Amazon Athena pricing https://aws.amazon.com/athena/pricing/, Amazon Athena engine versions https://docs.aws.amazon.com/athena/latest/ug/engine-versions.html, AWS Lake Formation - Tag-based access control https://docs.aws.amazon.com/lake-formation/latest/dg/tag-based-access-control.html, AWS Lake Formation - Data filtering https://docs.aws.amazon.com/lake-formation/latest/dg/data-filtering.html, AWS Step Functions - Choosing workflow type https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html, Amazon MWAA - Airflow versions https://docs.aws.amazon.com/mwaa/latest/userguide/airflow-versions.html, Amazon S3 Tables https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables.html, Amazon MSK supported Kafka versions https://docs.aws.amazon.com/msk/latest/developerguide/supported-kafka-versions.html, Amazon SageMaker Unified Studio GA 2025-03-13 https://aws.amazon.com/about-aws/whats-new/2025/03/amazon-sagemaker-unified-studio-generally-available/]
---

# AWS Data Services

## TL;DR

- On AWS the lake is S3 plus a catalog (Glue Data Catalog, or S3 Tables for managed Iceberg), governed by Lake Formation; engines (Athena, EMR, Glue, Redshift) are separate services that read the same tables.
- Pick batch compute by shape: Athena for SQL billed per TB scanned, Glue for serverless Spark billed per DPU-hour, EMR (on EC2, EKS or Serverless) for control over Spark and the open-source stack, Redshift for a provisioned or serverless warehouse.
- Streaming ingestion is Kinesis Data Streams, Amazon Data Firehose (delivery with buffering) or MSK (Kafka, 4.2.x supported since 2026-07-15); orchestration is Step Functions for AWS-native state machines or MWAA for Airflow (3.3.1 supported since 2026-09-01).
- Lake Formation adds grants by LF-tag and row, column and cell filters on top of IAM, so table-level governance is not done with S3 bucket policies.
- Most AWS data costs are one of three shapes: bytes scanned (Athena, Spectrum), capacity-time (Glue DPU-hours, EMR instance or vCPU-hours, Redshift node or RPU-hours) or throughput units (Kinesis shards, MSK brokers); design so the billed unit tracks useful work.

## Learning objectives

- Map AWS services to the data lifecycle: S3, Glue, EMR, Athena, Redshift, Kinesis, MSK, Lambda and Step Functions.
- Use Lake Formation for lake governance with LF-tags and data filters.
- Design a reference AWS data platform and justify each component.
- Know the limits and pricing models of the main services, and estimate a monthly bill from them.

## Core concepts

### Where the internals live

S3, Kinesis, MSK, Lambda and Athena internals are covered in depth in The-Distinguished-Engineer's AWS volume: S3 consistency and ShardStore, the SQS, SNS, EventBridge and MSK chapter, the Lambda internals chapter, and the AWS-to-GCP streaming and analytics translation, all linked at the end.
In one sentence: S3 is a strongly consistent object store with per-prefix request scaling and conditional writes, and Kinesis and MSK are partitioned logs with per-shard or per-broker capacity.
This note maps services to data-platform decisions; object-store behavior for lakes is in [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md), and streaming service comparisons are in [Managed Streaming Services](../09-Stream-Processing/12-Managed-Streaming-Services.md).

### The lifecycle map

| Stage | Service | Use it for | Key limits and facts (checked 2026-12-06) | Pricing shape |
| :--- | :--- | :--- | :--- | :--- |
| Ingest, batch and CDC | AWS DMS, Glue connectors, zero-ETL into Redshift | Database replication and SaaS pulls | Zero-ETL sources into Redshift include Aurora, RDS, DynamoDB and several SaaS apps | Per instance-hour (DMS); zero-ETL has no separate Redshift fee |
| Ingest, streaming | Kinesis Data Streams | Ordered event streams with replay | Per shard 1 MB/s or 1,000 records/s in, 2 MB/s out; retention 24 h default, up to 365 days; on-demand mode available | Per shard-hour plus PUT units (provisioned), or per GB (on-demand) |
| Ingest, streaming | Amazon Data Firehose (formerly Kinesis Data Firehose) | Buffered delivery to S3, Redshift, OpenSearch, Iceberg | Buffers by size and interval before writing | Per GB ingested |
| Ingest, streaming | Amazon MSK | Kafka API, Kafka Connect, Kafka ecosystem | Standard and Express brokers, MSK Serverless; Kafka 4.2.x supported, KRaft from 3.7.x | Per broker-hour plus storage, or throughput-based (Serverless) |
| Store | S3 | The lake: raw files and table data | Strong read-after-write consistency, conditional writes; storage classes for tiering | Per GB-month plus requests |
| Store and catalog | S3 Tables | Managed Apache Iceberg tables in table buckets with automatic compaction and snapshot cleanup | Announced 2024-12-03; supports Iceberg v3 | Storage, requests and maintenance |
| Catalog | Glue Data Catalog | Hive-compatible and Iceberg REST catalog for Athena, EMR, Glue, Redshift Spectrum | First 1 million objects and 1 million requests per month free | Per 100,000 objects and per million requests beyond that |
| Govern | Lake Formation | Fine-grained grants, LF-tags, data filters, cross-account sharing | Filters apply to `SELECT`; cross-account via AWS RAM | No separate charge for permissions |
| Process, SQL | Athena | Interactive and scheduled SQL on the lake | Engine version 3 (built from Trino and Presto) | $5 per TB scanned, 10 MB minimum per query; or capacity reservations at $0.30 per DPU-hour |
| Process, Spark serverless | AWS Glue ETL | Serverless Spark jobs, crawlers, Glue Data Quality | Glue 6.0 is the default (Spark 4.1.1, Python 3.13); 1 DPU = 4 vCPU and 16 GB | Glue 6.0 Spark jobs $0.308 per DPU-hour ($0.277 Graviton), Flex $0.203; Glue 5.1 and earlier $0.44, Flex $0.29 (us-east-1); per-second billing, 1-minute minimum |
| Process, Spark managed | Amazon EMR on EC2, on EKS, Serverless | Control over Spark, Flink, Trino, Hive versions and tuning | emr-7.14.0 (2026-09-08) ships Spark 3.5.8, Flink 1.20.0, Trino 479, Iceberg 1.10.1 | EC2 or EKS capacity plus an EMR fee; Serverless per vCPU-hour and GB-hour |
| Process, functions | Lambda | Event-driven glue: file arrival, small transforms | 15-minute maximum run time | Per request and GB-second |
| Serve, warehouse | Redshift (provisioned RA3 or RG, Serverless) | BI concurrency, star schemas, materialized views | See [Amazon Redshift Deep Dive](06-Amazon-Redshift-Deep-Dive.md) | Node-hours, or RPU-hours with a 60-second minimum |
| Orchestrate | Step Functions | AWS-native state machines across services | Standard up to 1 year exactly-once; Express up to 5 minutes | Standard per state transition ($0.025 per 1,000); Express per request and duration |
| Orchestrate | Amazon MWAA | Managed Airflow | Airflow 3.3.1 latest; environment classes mw1.micro to mw1.2xlarge | Per environment-hour plus workers |
| ML handoff | SageMaker Unified Studio | One studio over data, analytics and ML tools, with SageMaker Lakehouse for unified data access | GA 2025-03-13 | Per underlying service |

Prices above are the rates shown on each AWS pricing page's worked examples on 2026-12-06 (Step Functions explicitly us-east-1); confirm the region you deploy in.

### Glue: three products under one name

- **Data Catalog.**
  The metastore most AWS engines share; it now also exposes an Iceberg REST endpoint, which [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md) explains.
  Crawlers infer schemas and partitions from S3 paths; they are convenient for discovery and dangerous for production schemas, because a stray file can change a table's inferred type.
  Prefer declaring tables from the writing job or through a table format.
- **ETL jobs.**
  Serverless Spark (and Python shell jobs) billed per DPU-hour, with per-second billing and a 1-minute minimum since Glue 2.0.
  Worker types run from G.1X (1 DPU, 4 vCPU, 16 GB) through G.16X (16 DPU), plus memory-optimized R types and, from Glue 6.0, Graviton variants.
  Glue 6.0 cut the Spark job rate by 30%, from $0.44 to $0.308 per DPU-hour in us-east-1 ($0.277 on Graviton workers); jobs pinned to Glue 5.1 or earlier keep the old rate, so upgrading the version is itself a cost lever.
  Flex execution runs non-urgent jobs on spare capacity at a lower rate ($0.203 versus $0.308 per DPU-hour on Glue 6.0, $0.29 versus $0.44 before), at the cost of possible start delays.
- **Data Quality and DataBrew.**
  Rules-based checks inside Glue jobs and a visual preparation tool; useful, but they lock checks into Glue.

Glue suits teams that want Spark without clusters and accept less control over Spark configuration and versions.
Its weak spots are cold-start latency for short jobs, less tuning control than EMR, and cost for long-running or always-on workloads.

### EMR: one engine distribution, three deployment models

| Model | You manage | Good for | Cost shape |
| :--- | :--- | :--- | :--- |
| EMR on EC2 | Clusters, instance fleets, scaling, Spot mix | Long-running or tuned clusters, HBase, Presto or Trino fleets | EC2 plus EMR uplift per instance-hour |
| EMR on EKS | Kubernetes cluster shared with other workloads | Organizations standardized on Kubernetes | EKS capacity plus EMR uplift |
| EMR Serverless | Applications and job runs only | Spark and Hive jobs without cluster management | Per vCPU-hour and GB-hour of memory, with the first 20 GB of worker storage included |

EMR exists for control: pinned engine versions, custom configurations, Spot instance fleets with allocation strategies, and the wider open-source stack.
Spark tuning itself is in [Spark Deployment and Operations](../08-Batch-Processing/08-Spark-Deployment-and-Operations.md) and [Spark Memory and Performance Tuning](../08-Batch-Processing/06-Spark-Memory-and-Performance-Tuning.md).

### Athena

Athena runs SQL directly on S3 data through the Glue Data Catalog.
Its billing makes data layout the whole cost story: $5 per TB scanned with a 10 MB minimum per query, so Parquet with column pruning, partitioning or Iceberg metadata pruning, and compaction of small files decide both cost and speed.
Capacity reservations ($0.30 per DPU-hour, minimum 4 DPUs) turn it into a provisioned engine when scanned volume is high and predictable.
Use it for ad hoc lake SQL, scheduled transformations on modest volumes, and as dbt's engine on a lake; prefer Redshift when many concurrent dashboard users need sub-second responses on the same hot data.

### Lake Formation

S3 bucket policies and IAM can grant access to objects, not to columns, rows or tables.
Lake Formation sits between engines and the catalog and grants at table, column, row and cell level:

- **LF-tags (LF-TBAC).**
  Tag databases, tables and columns (`domain=finance`, `sensitivity=pii`) and grant on tag expressions; new tables that carry the tags are governed without new grants, which is how permissions scale.
- **Data filters.**
  Row filter expressions plus column inclusion or exclusion give row-, column- and cell-level security, applied to `SELECT`.
- **Cross-account sharing.**
  Grants to other accounts, organizations or OUs through AWS RAM; consumers query shared tables through resource links.

Integrated engines (Athena, Redshift Spectrum, EMR, Glue) enforce the grants; anything reading S3 directly with broad IAM permissions bypasses them, so lock raw bucket access down to the engines' roles.
General access-control design is in [Access Control and Row and Column Security](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md).

### Orchestration: Step Functions or MWAA

Step Functions models a workflow as a state machine that calls AWS APIs directly, with retries, catch blocks and parallel branches; Standard workflows run up to a year with exactly-once state transitions, Express workflows up to 5 minutes for high-volume event processing.
MWAA runs Apache Airflow (versions 2.7.2 through 3.3.1 supported on 2026-12-06), which brings the Airflow ecosystem, cross-cloud operators and Python DAGs, at the cost of an always-on environment.
Choose Step Functions for AWS-only, event-driven pipelines with few steps, and Airflow when pipelines span many systems or teams already author DAGs ([Apache Airflow Architecture](../10-Orchestration/02-Apache-Airflow-Architecture.md)).

### A reference platform

```mermaid
flowchart LR
    subgraph Sources
        DB[(Aurora and RDS)]
        SAAS[SaaS apps]
        APP[App events]
    end
    DB -->|DMS CDC or zero-ETL| RAW
    SAAS -->|Glue or managed ELT| RAW
    APP -->|Kinesis or MSK| FH[Data Firehose]
    FH --> RAW
    subgraph Lake on S3
        RAW[(Raw zone)] --> SILVER[(Iceberg tables: cleaned)]
        SILVER --> GOLD[(Iceberg tables: marts)]
    end
    CAT[Glue Data Catalog or S3 Tables] --- SILVER
    CAT --- GOLD
    LF[Lake Formation grants] --- CAT
    GLUE[Glue or EMR Spark] --> SILVER
    DBT[dbt on Athena or Redshift] --> GOLD
    GOLD --> ATH[Athena ad hoc]
    GOLD --> RS[Redshift for BI concurrency]
    RS --> BI[BI tools]
    ORCH[MWAA or Step Functions] -.-> GLUE
    ORCH -.-> DBT
```

Design notes:

- Land raw data immutably, then build Iceberg tables so every engine sees the same snapshots ([Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md)).
- Keep one catalog of record for each table; Lake Formation grants attach to it.
- Put Redshift in front of BI only when concurrency or latency requires it; Athena is enough for many internal dashboards.
- Separate accounts for producing domains and consuming analytics, with Lake Formation cross-account grants, scale ownership better than one shared account.

### Trade-offs that come up in design reviews

| Choice | Prefer the first when | Prefer the second when |
| :--- | :--- | :--- |
| Athena or Redshift | Spiky, ad hoc or low-concurrency SQL on lake data | Many concurrent BI users, heavy joins on hot data, workload management needs |
| Glue or EMR Serverless | You want the Glue catalog, crawlers and job bookmarks in one service | You need specific engine versions or Spark configuration control at serverless pricing |
| EMR Serverless or EMR on EC2 | Bursty jobs, no cluster operations | Long-running clusters, Spot fleets, components beyond Spark and Hive |
| Kinesis or MSK | AWS-native producers and consumers, per-shard simplicity | Kafka clients, Kafka Connect, cross-cloud portability |
| Step Functions or MWAA | AWS-only, event-driven flows | Cross-system DAGs, Airflow skills, backfill tooling |

## Worked examples

### Example 1: pricing one daily batch transform three ways

Each day a job reads 400 GB of new compressed Parquet plus a 20 GB dimension and writes a result.
Rates are those on the AWS pricing pages on 2026-12-06 for us-east-1 (Glue 6.0 x86 workers); the job shapes are assumptions to be replaced by measurements.

```python
DAYS = 30
GLUE_RATE, FLEX_RATE, ATHENA_PER_TB = 0.308, 0.203, 5.00

glue_dpu_hours = 10 * 0.5
glue = glue_dpu_hours * GLUE_RATE * DAYS
flex = glue_dpu_hours * FLEX_RATE * DAYS
athena_tb = (400 + 20) / 1000
athena = athena_tb * ATHENA_PER_TB * DAYS
print(f"Glue standard: {glue_dpu_hours:.1f} DPU-hours/day -> ${glue:,.2f}/month")
print(f"Glue Flex:     {glue_dpu_hours:.1f} DPU-hours/day -> ${flex:,.2f}/month")
print(f"Athena CTAS:   {athena_tb:.2f} TB scanned/day -> ${athena:,.2f}/month")
# Athena scanning unpartitioned history instead of the new day's data
hist_tb = 400 * 365 / 1000
print(f"Athena without partition pruning, a year of history: {hist_tb:.1f} TB/day -> ${hist_tb * ATHENA_PER_TB * DAYS:,.2f}/month")
```

```text
Glue standard: 5.0 DPU-hours/day -> $46.20/month
Glue Flex:     5.0 DPU-hours/day -> $30.45/month
Athena CTAS:   0.42 TB scanned/day -> $63.00/month
Athena without partition pruning, a year of history: 146.0 TB/day -> $21,900.00/month
```

At this volume the engines cost the same order of magnitude ($30 to $63 a month); the decision rests on latency, skills and operational fit.
The last line is the real lesson: one missing partition filter turns a $63 job into a $21,900 one, because Athena bills what it scans.
Glue's cost follows runtime instead, so an inefficient job there shows up as more DPU-hours, which is easier to notice but just as real.

### Example 2: governing a shared lake with LF-tags (illustrative)

A finance domain publishes tables to analysts in another account.
The design, written as the grants an administrator would create (AWS CLI and console syntax omitted):

1. Define LF-tags `domain` (`finance`, `marketing`) and `sensitivity` (`public`, `pii`).
2. Tag the `finance` database `domain=finance`, and tag columns such as `customer_email` `sensitivity=pii`.
3. Grant the analyst role `SELECT` on resources matching `domain=finance AND sensitivity=public`.
4. Create a data filter on `finance.orders` with row filter `region = 'EU'` for the EU team.
5. Share to the consumer account through cross-account grants; the consumer creates resource links and queries through Athena.

New finance tables are governed the moment they are tagged, and PII columns stay hidden from every role that lacks a `sensitivity=pii` grant.
The failure mode to test: a role with direct `s3:GetObject` on the bucket can read the files and bypass every grant.

### Example 3: choosing compute for a mixed workload

A team runs 40 nightly Spark jobs (5 to 60 minutes each), an hourly 2 GB incremental, and analysts querying two years of clickstream ad hoc.

- Nightly Spark: EMR Serverless or Glue, both billed only while jobs run; Glue if the team values crawlers and job bookmarks, EMR Serverless if it needs a specific Spark configuration.
- Hourly incremental: a small Glue job or Athena `INSERT INTO` on Iceberg, since a 1-minute billing minimum costs little at this size.
- Ad hoc clickstream: Athena on Iceberg partitioned by date, with workgroup per-query data limits to stop runaway scans.
- No always-on cluster is needed; Redshift enters only if a high-concurrency dashboard appears.

## Pitfalls

- Letting Glue crawlers define production schemas, so a malformed file silently changes a column type.
- Querying unpartitioned or small-file data with Athena and paying for full scans on every query.
- Granting broad S3 read permissions to analysts, which bypasses Lake Formation's row and column controls.
- Running short, frequent jobs on Glue or EMR Serverless without checking start-up latency and minimum billing against the job length.
- Standing up Redshift for a handful of analysts whose queries Athena would serve.
- Using Lambda for heavy transformations and hitting the 15-minute limit or memory ceiling.
- Choosing MSK when the team only needs a buffered delivery path that Firehose provides without brokers.
- Quoting prices without the region and date; AWS rates differ by region and change.

## Interview questions

> [!question]- cloud-aws-athena-cost | What decides the cost of an Athena query and how do you control it?
> Bytes scanned, at $5 per TB with a 10 MB minimum per query on the 2026-12 price list.
> Columnar formats, partition or Iceberg metadata pruning, compaction and workgroup data limits control it.

> [!question]- cloud-aws-glue-vs-emr | When do you choose Glue over EMR for Spark?
> Glue when you want serverless Spark with the Data Catalog, crawlers and bookmarks and accept less version and configuration control.
> EMR when you need specific engine versions, tuning, Spot fleets or components beyond Spark.

> [!question]- cloud-aws-lake-formation | What does Lake Formation add over IAM and bucket policies?
> Table, column, row and cell permissions enforced by the query engines, grants by LF-tag that cover new tables automatically, and cross-account sharing.
> IAM and bucket policies only see objects, not tables or columns.

> [!question]- cloud-aws-lf-bypass | How can a user bypass Lake Formation permissions, and how do you prevent it?
> By reading the S3 objects directly with IAM permissions on the bucket.
> Restrict bucket access to the registered engine roles so all reads go through integrated engines.

> [!question]- cloud-aws-step-functions-vs-mwaa | Step Functions or MWAA for a data pipeline?
> Step Functions for AWS-only, event-driven state machines with few steps, billed per transition or per request.
> MWAA for cross-system DAGs, Airflow skills and backfill tooling, at the cost of an always-on environment.

> [!question]- cloud-aws-s3-tables | What problem do S3 Tables solve?
> They provide managed Apache Iceberg tables in table buckets, with compaction, snapshot management and unreferenced-file cleanup run by S3.
> Teams get table-format semantics without operating the maintenance jobs themselves.

> [!question]- cloud-aws-firehose-vs-kinesis | When is Data Firehose enough and when do you need Kinesis Data Streams or MSK?
> Firehose is enough when you only need buffered delivery to a sink such as S3 or Redshift.
> You need a stream (Kinesis or MSK) when consumers must replay, process in order per key, or fan out to several readers.

> [!question]- cloud-aws-redshift-vs-athena | When does a team on an S3 lake need Redshift at all?
> When many concurrent users need low-latency queries on hot data, with workload management and materialized views.
> For occasional or ad hoc lake SQL, Athena avoids paying for idle capacity.

## Further reading

- AWS documentation, [AWS Glue worker types](https://docs.aws.amazon.com/glue/latest/dg/worker-types.html) and [release notes](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html).
- AWS documentation, [Lake Formation tag-based access control](https://docs.aws.amazon.com/lake-formation/latest/dg/tag-based-access-control.html) and [data filtering](https://docs.aws.amazon.com/lake-formation/latest/dg/data-filtering.html).
- AWS documentation, [Amazon S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables.html).
- AWS documentation, [Choosing a Step Functions workflow type](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html).
- [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) - where these services sit in a vendor-neutral design.
- [Cloud Cost Optimization](07-Cloud-Cost-Optimization.md) - controlling the bills these services produce.

## Related in the library

- [The-Distinguished-Engineer: S3 Deep Dive, Consistency and ShardStore](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_08_S3_Deep_Dive_Consistency_and_ShardStore.md) - S3 internals, consistency, conditional writes and Express One Zone.
- [The-Distinguished-Engineer: Messaging and Streaming, SQS, SNS, EventBridge and MSK](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_13_Messaging_and_Streaming_SQS_SNS_EventBridge_and_MSK.md) - queue and log mechanics, MSK tiered storage.
- [The-Distinguished-Engineer: Serverless Compute and Lambda Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_05_Serverless_Compute_and_Lambda_Internals.md) - Lambda execution model and limits.
- [The-Distinguished-Engineer: Messaging, Streaming and Analytics Translation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_04_AWS_vs_GCP_Translation/Chapter_05_Messaging_Streaming_and_Analytics_Translation.md) - Kinesis shards and Athena-versus-BigQuery storage models side by side.
- [The-Data-Scientist archive: AWS notebook](https://github.com/shreejitverma/The-Data-Scientist/blob/main/90-Archive/17-Big-Data-and-Cloud/AWS/aws.ipynb) - legacy boto, EMR and Redshift snippets, optional practice only.
