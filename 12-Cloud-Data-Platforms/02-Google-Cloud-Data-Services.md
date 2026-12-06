---
type: concept
track: [pipelines, platform]
tier: core
status: solid
prereqs: [modern-data-stack-reference-architectures]
est_hours: 2.5
aliases: [GCP data stack, BigQuery editions, Dataproc, Cloud Composer, Dataplex, BigLake, Knowledge Catalog]
sources: [BigQuery pricing (checked 2026-12-06 us-central1 view) https://cloud.google.com/bigquery/pricing, Dataflow pricing https://cloud.google.com/dataflow/pricing, Managed Service for Apache Spark (formerly Dataproc) serverless pricing https://cloud.google.com/dataproc-serverless/pricing, Managed Service for Apache Spark cluster image versions https://docs.cloud.google.com/dataproc/docs/concepts/versioning/dataproc-version-clusters, Managed Service for Apache Airflow (formerly Cloud Composer) versions https://docs.cloud.google.com/composer/docs/composer-versions, Knowledge Catalog (formerly Dataplex Universal Catalog) introduction https://docs.cloud.google.com/dataplex/docs/introduction, Lakehouse runtime catalog (formerly BigLake metastore) https://docs.cloud.google.com/biglake/docs/about-blms, Apache Iceberg managed tables in BigQuery https://docs.cloud.google.com/bigquery/docs/iceberg-tables, Pub/Sub pricing https://cloud.google.com/pubsub/pricing, Pub/Sub Lite migration and turndown https://docs.cloud.google.com/pubsub/lite/docs/migrate-pubsub-lite-to-pubsub, Datastream sources and destinations https://docs.cloud.google.com/datastream/docs/sources, Dataform pricing https://cloud.google.com/dataform/pricing]
---

# Google Cloud Data Services

## TL;DR

- Google Cloud's data platform centres on BigQuery: storage and compute are separate, the same tables serve SQL, BI, ML and Spark, and most other services feed it or read from it.
- BigQuery bills compute either on demand ($6.25 per TiB scanned, first 1 TiB per month free) or by slot-hour in editions (Standard, Enterprise, Enterprise Plus), and the break-even depends on how many slot-hours your queries use per TiB.
- Streaming is Pub/Sub ($40 per TiB of throughput) into Dataflow (Apache Beam) or straight into BigQuery subscriptions; CDC from databases is Datastream; Pub/Sub Lite turns down on 2027-01-31.
- Several products were renamed in 2026: Dataproc is "Managed Service for Apache Spark", Cloud Composer is "Managed Service for Apache Airflow", Dataplex Universal Catalog is "Knowledge Catalog", the BigLake metastore is the "Lakehouse runtime catalog", and BigQuery's Iceberg tables are "Apache Iceberg managed tables".
- Open lakehouse on Google Cloud means Iceberg on Cloud Storage, cataloged by the Lakehouse runtime catalog (Iceberg REST), queried by BigQuery and Spark, and governed through Knowledge Catalog.

## Learning objectives

- Map Google Cloud services to the lifecycle: Cloud Storage, BigQuery, Dataflow, Pub/Sub, Managed Service for Apache Spark (Dataproc) and Managed Service for Apache Airflow (Composer).
- Use Knowledge Catalog (formerly Dataplex) and BigLake components for governance and open-format tables.
- Design a reference Google Cloud data platform.
- Know the limits and pricing models of the main services and choose between BigQuery on-demand and editions.

## Core concepts

### Where the internals live

BigQuery's Dremel execution, Capacitor storage and slot scheduling, Cloud Storage on Colossus, and Pub/Sub plus Dataflow streaming semantics are covered in depth in The-Distinguished-Engineer's GCP volume, linked at the end.
In two sentences: BigQuery runs queries as dynamic DAGs of stages on shared slots over columnar storage with an in-memory shuffle, and Pub/Sub is a partitionless log whose subscribers lease messages while Dataflow tracks event time with watermarks.
This note is the data-platform map; streaming service comparisons are in [Managed Streaming Services](../09-Stream-Processing/12-Managed-Streaming-Services.md) and warehouse execution in [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md).

### Names in 2026

Google renamed several data products, and both names appear in documentation, job postings and interviews:

| Current name (2026-12) | Former name | What it is |
| :--- | :--- | :--- |
| Managed Service for Apache Spark | Dataproc | Managed Spark and Hadoop clusters, plus a serverless mode |
| Managed Service for Apache Spark serverless | Dataproc Serverless | Spark batches and sessions without clusters |
| Managed Service for Apache Airflow | Cloud Composer | Managed Airflow, generations Gen 3, Gen 2 and legacy Gen 1 |
| Knowledge Catalog | Dataplex Universal Catalog, earlier Dataplex and Data Catalog | Metadata catalog, lineage, glossaries, data quality and profiling |
| Lakehouse runtime catalog | BigLake metastore | Iceberg REST catalog for open-format tables |
| Apache Iceberg managed tables | BigLake tables for Apache Iceberg in BigQuery | BigQuery-managed Iceberg tables on Cloud Storage |

This note uses the current names and gives the former one once.

### The lifecycle map

| Stage | Service | Use it for | Key limits and facts (checked 2026-12-06) | Pricing shape |
| :--- | :--- | :--- | :--- | :--- |
| Ingest, CDC | Datastream | Change data capture from operational databases | Sources include MySQL, PostgreSQL, Oracle, SQL Server, MongoDB, Spanner and Salesforce; destinations BigQuery, Cloud Storage and Iceberg tables in BigQuery | Volume-based; see the Datastream pricing page |
| Ingest, streaming | Pub/Sub | Event ingestion, fan-out | Partitionless; ordering keys for per-key order; BigQuery and Cloud Storage subscriptions write directly | $40 per TiB throughput (first 10 GiB per month free); BigQuery and Cloud Storage subscriptions $50 per TiB |
| Ingest, streaming | Managed Service for Apache Kafka | Kafka API workloads | See [Managed Streaming Services](../09-Stream-Processing/12-Managed-Streaming-Services.md) | Provisioned cluster capacity |
| Store | Cloud Storage | Lake files, staging, exports | Storage classes for tiering | Per GB-month plus operations |
| Store and serve | BigQuery storage | Managed columnar tables | Data unchanged for 90 days becomes long-term storage (about 30% cheaper for logical storage in us-central1, half price for physical storage and for logical storage in the US multi-region); logical or physical (compressed) billing per dataset | Active logical about $0.023 per GiB-month (long-term $0.016), active physical about $0.04 (long-term $0.02) (us-central1, converted from per-GiB-hour rates) |
| Catalog and govern | Knowledge Catalog | Discovery, lineage, glossaries, data quality, profiling | Crawls BigQuery, Cloud Storage, Spanner, Looker and the Lakehouse runtime catalog | Processing for scans and quality jobs plus metadata storage; see the Dataplex pricing page |
| Catalog, open format | Lakehouse runtime catalog | Iceberg REST catalog for Spark, BigQuery and other engines | Iceberg v2 GA, v3 tables and Iceberg views in Preview | See BigLake pricing |
| Process, SQL | BigQuery | ELT, BI, ML in SQL | Dry runs report bytes before execution | On demand $6.25 per TiB; editions per slot-hour (below) |
| Process, Spark | Managed Service for Apache Spark (Dataproc) | Spark, Hadoop and Trino clusters; serverless Spark | Cluster images 2.1 to 4.0 listed, image 3.0 ships Spark 4.1.2 | Clusters: Compute Engine plus $0.010 per vCPU-hour; serverless $0.06 per DCU-hour standard, $0.089 premium |
| Process, Beam | Dataflow | Unified batch and streaming pipelines on Apache Beam | Streaming Engine, Shuffle service, FlexRS for delayed batch | Per vCPU, memory and data processed; Dataflow Prime in DCUs |
| Transform, SQL | Dataform | dbt-like SQLX workflows on BigQuery | BigQuery only | Free; queries billed by BigQuery |
| Orchestrate | Managed Service for Apache Airflow (Composer) | Airflow DAGs | Gen 3 supports Airflow 2 and 3; Airflow 3.3.1 newest, 2.11.1 the default image on 2026-12-06 | Per environment and worker resources |
| ML handoff | Vertex AI with BigQuery ML | Training and serving from warehouse data | Not covered here | Per training and prediction use |

BigQuery editions on 2026-12-06 (us-central1 view of the pricing page):

| Edition | Pay as you go, per slot-hour | 1-year commitment | 3-year commitment | Notes |
| :--- | ---: | ---: | ---: | :--- |
| Standard | $0.04 | $0.036 | $0.032 | Spend-based discounts only; no slot commitments |
| Enterprise | $0.06 | $0.054 | $0.048 | Resource commitments $0.048 (1 year) and $0.036 (3 years) |
| Enterprise Plus | $0.10 | $0.09 | $0.08 | Resource commitments $0.08 and $0.06 |

Slots are billed per second with a 1-minute minimum through the autoscaler, plus any committed baseline.

### BigQuery: on-demand or editions

On-demand pricing charges for bytes scanned and gives each project a shared pool of slots; editions charge for slot capacity whether a query scans 1 GB or 1 TB.
So the choice turns on compute intensity: queries that do heavy joins, window functions or ML over small inputs burn many slot-hours per TiB and are cheap on demand, while simple scans of huge tables are cheap on slots.
The way to decide is to measure: `INFORMATION_SCHEMA.JOBS` reports `total_slot_ms` and `total_bytes_billed` per job, so you can price last month's workload both ways.
The TDE BigQuery chapter walks through measuring compute intensity before sizing a reservation; Example 1 below shows the break-even arithmetic.

Other levers that matter more than the pricing model:

- Partition by date and cluster by common filters, so both models touch less data.
- Set `maximum_bytes_billed` on scheduled and BI queries so a bad query fails instead of scanning everything ([Cloud Cost Optimization](07-Cloud-Cost-Optimization.md)).
- Use separate reservations or projects for ELT and BI so they do not compete for slots.

### Dataflow or Spark

| Need | Dataflow | Managed Service for Apache Spark |
| :--- | :--- | :--- |
| Streaming with event time, watermarks, exactly-once sinks | Native Beam model, autoscaling streaming | Spark Structured Streaming, more manual operations |
| Existing Spark code, notebooks, Spark ML | Rewrite in Beam | Runs as is |
| Operations | Serverless workers | Clusters or serverless batches |
| Portability | Beam runs on Flink and Spark runners too | Spark everywhere |

Dataflow is the default for new streaming pipelines on Google Cloud; Spark is the default for teams with Spark code or skills and for batch that does not fit SQL.
Many batch transformations need neither: SQL in BigQuery, orchestrated by Dataform or dbt, is cheaper to build and operate.

### Open lakehouse components

Google's open-format story uses three pieces:

- **Cloud Storage** holds Iceberg data and metadata files.
- **Lakehouse runtime catalog** is an Iceberg REST catalog, so Spark, Flink, Trino and BigQuery commit to the same tables ([Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md)).
- **Apache Iceberg managed tables** let BigQuery write Iceberg to your bucket with BigQuery's DML and streaming, while other engines read the same files.

Knowledge Catalog sits over all of it for discovery, lineage, glossaries and data quality rules; [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md) covers what a catalog should do.
Choose BigQuery native tables when only BigQuery queries the data, because they get the most optimization; choose Iceberg when several engines must read and write the same tables.

### A reference platform

```mermaid
flowchart LR
    subgraph Sources
        OLTP[(Cloud SQL, AlloyDB, Oracle)]
        APP[App and web events]
        SAAS[SaaS]
    end
    OLTP -->|Datastream CDC| BQRAW
    APP --> PS[Pub/Sub]
    PS -->|BigQuery subscription| BQRAW
    PS -->|Dataflow streaming| BQRAW
    SAAS -->|managed ELT| BQRAW
    subgraph BigQuery
        BQRAW[(raw datasets)] --> BQSTG[(staging)]
        BQSTG --> BQMART[(marts)]
    end
    GCS[(Cloud Storage: Iceberg tables)] <--> LRC[Lakehouse runtime catalog]
    LRC --- BQMART
    SPARK[Managed Service for Apache Spark] --> GCS
    DF[Dataform or dbt] --> BQSTG
    DF --> BQMART
    AF[Managed Service for Apache Airflow] -.-> DF
    AF -.-> SPARK
    KC[Knowledge Catalog: lineage, quality, glossary] -.- BQMART
    BQMART --> LOOKER[Looker and BI]
    BQMART --> VERTEX[Vertex AI]
```

Design notes:

- Prefer BigQuery subscriptions or Datastream for simple landing, and Dataflow only when the stream needs transformation, enrichment or exactly-once windowed aggregation.
- Keep raw, staging and marts in separate datasets so permissions and expiration settings differ by layer.
- Use separate projects or reservations for ingestion, transformation and BI to attribute and cap cost.

### Pub/Sub Lite is going away

Pub/Sub Lite, the zonal, capacity-priced variant, closed to new customers after 2024-09-24 and turns down on 2027-01-31.
Pipelines still on it need to move to Pub/Sub or Managed Service for Apache Kafka before then; any interview answer recommending Pub/Sub Lite for cheap streaming is now out of date.

## Worked examples

### Example 1: on-demand or Enterprise slots

Using the 2026-12-06 rates (us-central1 view), what monthly scan volume would cost the same on demand as a given slot spend?

```python
ON_DEMAND, ENT_PAYG, ENT_1Y = 6.25, 0.06, 0.048
HOURS = 730

def breakeven_tib(slot_cost: float) -> float:
    return slot_cost / ON_DEMAND + 1  # +1 for the free TiB

for slots, hours, rate, label in [
    (100, HOURS, ENT_1Y, "100 slots baseline, 1-year commitment, 24x7"),
    (100, HOURS, ENT_PAYG, "100 slots autoscaled, busy 24x7 (pay as you go)"),
    (100, 22 * 10, ENT_PAYG, "100 slots autoscaled, busy 10 h x 22 workdays"),
    (500, 22 * 10, ENT_PAYG, "500 slots autoscaled, busy 10 h x 22 workdays"),
]:
    cost = slots * hours * rate
    print(f"{label:50s} ${cost:9,.2f}/month = on-demand cost of {breakeven_tib(cost):7.1f} TiB")
```

```text
100 slots baseline, 1-year commitment, 24x7        $ 3,504.00/month = on-demand cost of   561.6 TiB
100 slots autoscaled, busy 24x7 (pay as you go)    $ 4,380.00/month = on-demand cost of   701.8 TiB
100 slots autoscaled, busy 10 h x 22 workdays      $ 1,320.00/month = on-demand cost of   212.2 TiB
500 slots autoscaled, busy 10 h x 22 workdays      $ 6,600.00/month = on-demand cost of  1057.0 TiB
```

If a team scans 300 TiB a month on demand ($1,868.75 after the free TiB), 100 autoscaled slots during business hours would cost less, but only if those slots finish the work in time; if the workload needs 500 slots to meet its deadlines, on demand stays cheaper.
The missing input is slot-hours per TiB for your queries, which comes from `INFORMATION_SCHEMA.JOBS`, not from the price list.

### Example 2: choosing an ingestion path for app events

Requirements: 30,000 events per second at peak, about 1 KB each, available in BigQuery within a minute, no transformation beyond schema mapping.

- Throughput: 30,000 x 1 KB is about 30 MB/s at peak, well within Pub/Sub's partitionless scaling.
- A BigQuery subscription writes messages straight into a table with the topic schema, with no pipeline to run; at $50 per TiB its cost is visible and linear.
- Dataflow would add value only for enrichment, deduplication by event id, or windowed aggregation before landing; it adds workers and operations.
- Decision: Pub/Sub with a BigQuery subscription into a raw table, deduplication and modeling downstream in SQL.

### Example 3: one table, two engines

A data science team runs Spark feature jobs while analysts query the same order history in BigQuery.

- Store `orders` as an Apache Iceberg managed table in a Cloud Storage bucket, cataloged in the Lakehouse runtime catalog.
- BigQuery handles analyst SQL and DML; Spark on Managed Service for Apache Spark reads through the Iceberg REST catalog.
- One catalog of record avoids two pointers to one table; Knowledge Catalog records lineage across both engines.
- The cost: Iceberg tables give up some BigQuery-native optimizations and require attention to file sizes and snapshot expiry ([Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md)).

## Pitfalls

- Choosing editions or on-demand from the price list without measuring slot-hours per TiB.
- Running scheduled queries without partition filters or `maximum_bytes_billed`, so one bad query scans years of data.
- Building Dataflow pipelines for streams that only need landing, where a BigQuery subscription suffices.
- Sharing one reservation between ELT and BI, so morning loads slow dashboards.
- Keeping workloads on Pub/Sub Lite past its 2027-01-31 turndown.
- Using old product names in designs and searches, then missing current documentation; Dataproc, Composer, Dataplex and BigLake metastore were all renamed.
- Treating Knowledge Catalog as a substitute for access control; permissions are still IAM and BigQuery policy tags.
- Putting tables in Iceberg "for openness" when only BigQuery reads them, and losing native-table optimizations for nothing.

## Interview questions

> [!question]- cloud-gcp-ondemand-vs-editions | How do you decide between BigQuery on-demand and editions?
> Measure the workload's slot-hours per TiB scanned from `INFORMATION_SCHEMA.JOBS` and price it both ways.
> Compute-heavy queries on modest data favour on-demand, large simple scans favour slots, and both need partitioning and byte limits.

> [!question]- cloud-gcp-bq-subscription | When is a Pub/Sub BigQuery subscription better than a Dataflow pipeline?
> When events only need to land in a table with schema mapping, because the subscription writes directly with no pipeline to operate.
> Dataflow earns its cost when you need enrichment, deduplication or windowed aggregation before landing.

> [!question]- cloud-gcp-dataflow-vs-spark | Dataflow or Managed Service for Apache Spark for a new pipeline?
> Dataflow for new streaming pipelines that need event time, watermarks and autoscaling without clusters.
> Spark when the team has Spark code or skills, or for batch that needs Spark libraries.

> [!question]- cloud-gcp-renames | What are Dataproc, Cloud Composer and Dataplex called in late 2026?
> Managed Service for Apache Spark, Managed Service for Apache Airflow, and Knowledge Catalog.
> The BigLake metastore became the Lakehouse runtime catalog, and BigQuery's Iceberg tables became Apache Iceberg managed tables.

> [!question]- cloud-gcp-iceberg-or-native | When should a BigQuery table be an Iceberg managed table instead of a native table?
> When other engines such as Spark must read or write the same table through an open catalog.
> If only BigQuery uses it, native tables get more optimization and less maintenance.

> [!question]- cloud-gcp-pubsub-lite | A design uses Pub/Sub Lite to save money. What is wrong?
> Pub/Sub Lite closed to new customers in 2024 and turns down on 2027-01-31.
> Use Pub/Sub or Managed Service for Apache Kafka instead and size cost from their throughput pricing.

> [!question]- cloud-gcp-long-term-storage | How does BigQuery reduce storage cost for data that is not modified?
> Table data or partitions unchanged for 90 consecutive days move to long-term storage at a lower rate, with no performance difference.
> The discount is half for physical storage and for logical storage in the US multi-region, but only about 30% for logical storage in us-central1 ($0.023 to $0.016 per GiB-month).
> Partitioning by date lets old partitions age into long-term pricing while new ones stay active.

## Further reading

- Google Cloud, [BigQuery pricing](https://cloud.google.com/bigquery/pricing) - on-demand, editions and storage.
- Google Cloud, [Managed Service for Apache Airflow versions](https://docs.cloud.google.com/composer/docs/composer-versions).
- Google Cloud, [Knowledge Catalog introduction](https://docs.cloud.google.com/dataplex/docs/introduction) and [Lakehouse runtime catalog](https://docs.cloud.google.com/biglake/docs/about-blms).
- Google Cloud, [Migrate from Pub/Sub Lite to Pub/Sub](https://docs.cloud.google.com/pubsub/lite/docs/migrate-pubsub-lite-to-pubsub).
- [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) - the table format behind the open lakehouse pieces.
- [Cloud Cost Optimization](07-Cloud-Cost-Optimization.md) - dry runs, byte caps and reservation sizing in practice.

## Related in the library

- [The-Distinguished-Engineer: BigQuery, Dremel, Capacitor and Slot Orchestration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_13_BigQuery_Dremel_Capacitor_and_Slot_Orchestration.md) - BigQuery internals and how to size a reservation from measured compute intensity.
- [The-Distinguished-Engineer: Cloud Pub/Sub and Dataflow](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_14_Messaging_and_Streaming_Cloud_Pub_Sub_and_Dataflow.md) - lease mechanics, exactly-once delivery and Dataflow watermarks.
- [The-Distinguished-Engineer: Cloud Storage and Colossus](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_09_Cloud_Storage_and_Colossus_Filesystem.md) - object storage internals under the lake.
- [The-Distinguished-Engineer: Messaging, Streaming and Analytics Translation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_04_AWS_vs_GCP_Translation/Chapter_05_Messaging_Streaming_and_Analytics_Translation.md) - Pub/Sub versus Kinesis and BigQuery versus Athena storage models.
