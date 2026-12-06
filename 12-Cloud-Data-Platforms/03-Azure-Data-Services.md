---
type: concept
track: [pipelines, platform]
tier: core
status: solid
prereqs: [modern-data-stack-reference-architectures]
est_hours: 2.5
aliases: [Azure data stack, Microsoft Fabric, OneLake, ADLS Gen2, Azure Data Factory, Event Hubs]
sources: [Microsoft Learn - Data Lake Storage hierarchical namespace (updated 2026-07-03) https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-namespace, Microsoft Learn - Data Lake Storage access control (updated 2026-11-07) https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-access-control, Azure Data Factory pricing (checked 2026-12-06 US East) https://azure.microsoft.com/en-us/pricing/details/data-factory/data-pipeline/, Microsoft Learn - Data Factory in Microsoft Fabric (updated 2026-09-29) https://learn.microsoft.com/en-us/fabric/data-factory/data-factory-overview, Microsoft Learn - Synapse Spark 3.5 runtime and retirement statement (updated 2026-11-09) https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-35-runtime, Microsoft Learn - Fabric licenses and capacity SKUs (updated 2026-11-10) https://learn.microsoft.com/en-us/fabric/enterprise/licenses, Microsoft Learn - Fabric pause and resume (updated 2026-08-14) https://learn.microsoft.com/en-us/fabric/enterprise/pause-resume, Microsoft Learn - OneLake overview (updated 2026-11-02) https://learn.microsoft.com/en-us/fabric/onelake/onelake-overview, Microsoft Learn - OneLake shortcuts (updated 2026-11-08) https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts, Microsoft Learn - Direct Lake overview (updated 2026-11-02) https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview, Microsoft Learn - Event Hubs tiers (updated 2026-08-26) https://learn.microsoft.com/en-us/azure/event-hubs/compare-tiers, Microsoft Learn - Event Hubs scalability (updated 2026-02-06) https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-scalability, Azure Stream Analytics pricing https://azure.microsoft.com/en-us/pricing/details/stream-analytics/, Microsoft Learn - Purview Unified Catalog retirement notice (updated 2026-11-12) https://learn.microsoft.com/en-us/purview/unified-catalog]
---

# Azure Data Services

## TL;DR

- Azure has two overlapping data stacks: the component services (ADLS Gen2, Data Factory, Synapse, Event Hubs, Stream Analytics, Azure Databricks) and Microsoft Fabric, a SaaS platform that bundles lake, warehouse, Spark, pipelines, real-time analytics and Power BI on one capacity.
- ADLS Gen2 is Blob Storage with a hierarchical namespace: real directories, atomic directory renames and POSIX-like ACLs, which is what makes it a good lake file system.
- Fabric's OneLake is one logical lake per tenant, stored as Delta Parquet (with Iceberg interoperability); shortcuts mount data in ADLS, S3, GCS and other stores without copying, and everything runs on capacity units (F2 = 2 CU up to F8192).
- Microsoft calls Fabric its "strategic platform for new analytics innovation" but has announced no retirement of Azure Synapse (statement updated 2026-11-09); Purview's data governance features (Unified Catalog) are being retired, in maintenance through 2027-11-12, while governance moves into Fabric.
- Pricing shapes: storage per GB, Data Factory per activity run and DIU-hour, Event Hubs per throughput or processing unit, Stream Analytics per streaming unit, Fabric per capacity unit-second, Azure Databricks per DBU plus VMs.

## Learning objectives

- Map Azure services to the lifecycle: ADLS Gen2, Data Factory, Synapse, Fabric, Event Hubs and Azure Databricks.
- Explain Microsoft Fabric OneLake, shortcuts, mirroring and capacity units.
- Design a reference Azure data platform and decide between Fabric, Synapse and Azure Databricks.
- Know the limits and pricing models of the main services and size them from requirements.

## Core concepts

### Two stacks, one decision

Before 2023 an Azure data platform was assembled from services: ADLS Gen2 for the lake, Data Factory for movement, Synapse Analytics for SQL and Spark, Event Hubs and Stream Analytics for streaming, Azure Databricks for Spark, Purview for governance, Power BI for BI.
Microsoft Fabric repackages most of these as workloads in one SaaS product with one storage layer (OneLake), one security model and one capacity bill.
The architectural question on Azure is therefore less "which service" than "Fabric, component services, or Azure Databricks at the centre", and many estates run a mix.

### The lifecycle map

| Stage | Service | Use it for | Key limits and facts (checked 2026-12-06) | Pricing shape |
| :--- | :--- | :--- | :--- | :--- |
| Ingest, batch | Azure Data Factory, or Data Factory in Fabric | Copy from many connectors, orchestration of pipelines | Fabric's Data Factory adds Copy job, Mirroring, Dataflow Gen2, dbt jobs and Airflow jobs | ADF US East: $1.00 per 1,000 orchestration runs, $0.25 per DIU-hour of copy, data flows $0.274 per vCore-hour (minimum 8 vCores) |
| Ingest, streaming | Event Hubs | Partitioned event ingestion, Kafka endpoint | Tiers Basic, Standard, Premium, Dedicated; Kafka protocol on all but Basic; retention 1 day (Basic), 7 days (Standard), 90 days (Premium and Dedicated) | Standard $0.03 per TU-hour, Premium $1.027 per PU-hour (US East) |
| Process, streaming | Azure Stream Analytics | SQL over streams with windows | V2 streaming units, minimum one third of an SU | $0.33 per SU-hour for the first 730 hours (US East), lower in higher tiers |
| Store | ADLS Gen2 | The lake file system | Hierarchical namespace with atomic directory operations, cannot be disabled once enabled; ACLs of up to 32 entries per item | Per GB-month plus transactions |
| Store, SaaS | OneLake | One lake per Fabric tenant | Delta Parquet tables readable as Iceberg and vice versa; shortcuts and mirroring | Included in Fabric storage billing |
| Process, SQL and Spark | Azure Synapse Analytics | Dedicated SQL pools (MPP), serverless SQL over the lake, Spark pools | No retirement announced; migration tooling to Fabric Data Warehouse exists | DWU-hours (dedicated), per TB processed (serverless), vCore-hours (Spark) |
| Process, SaaS | Microsoft Fabric | Lakehouse, Warehouse, Spark, Real-Time Intelligence, Data Factory, Power BI | F SKUs from F2 (2 CU) to F8192, pay-as-you-go per second with a 1-minute minimum or yearly reservation; pause and resume | Per capacity unit |
| Process, Spark | Azure Databricks | Spark and lakehouse platform | See [Databricks Deep Dive](05-Databricks-Deep-Dive.md) | DBUs plus Azure VMs |
| Govern | Microsoft Purview | Data security and compliance continue; data governance (Unified Catalog) retiring | No new governance accounts; maintenance through 2027-11-12 | Per capability |
| Serve | Power BI and Fabric semantic models | BI, including Direct Lake over OneLake | Direct Lake guardrails scale with the F SKU | Fabric capacity or Power BI licences |

### ADLS Gen2: why the hierarchical namespace matters

Plain object storage has no directories: renaming a "folder" means copying and deleting every object under a prefix, which is slow and not atomic ([Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md)).
ADLS Gen2's hierarchical namespace makes directories real, so move, rename and delete of a directory are single atomic metadata operations.
That makes Hadoop-style commit protocols and directory-based partition swaps safe and fast, and it allows POSIX-like ACLs (access and default ACLs) per directory and file on top of Azure RBAC.
The costs: the namespace cannot be turned off once enabled, ACLs are limited to 32 entries per item (use Entra ID groups, not users), and some Blob features behave differently on namespace-enabled accounts.

### Microsoft Fabric and OneLake

```mermaid
flowchart TB
    subgraph Fabric capacity F64
        DF[Data Factory: pipelines, Copy job, Dataflow Gen2]
        LH[Lakehouse: Spark notebooks and SQL endpoint]
        WH[Warehouse: T-SQL]
        RTI[Real-Time Intelligence: Eventstream, Eventhouse]
        PBI[Power BI: Direct Lake semantic models]
    end
    subgraph OneLake - one per tenant
        T1[(Delta Parquet tables)]
        SC[Shortcuts]
        MR[Mirrored databases]
    end
    DF --> T1
    LH <--> T1
    WH <--> T1
    RTI --> T1
    PBI --> T1
    SC -.-> ADLS[(ADLS Gen2)]
    SC -.-> S3[(Amazon S3)]
    SC -.-> GCS[(Cloud Storage)]
    MR -.-> SQLDB[(Azure SQL, Snowflake, Azure Databricks catalog)]
```

- **OneLake** is built on ADLS and is exactly one per tenant, organized by workspace and item; all Fabric engines read and write the same Delta Parquet files, and Iceberg readers can read them too.
- **Shortcuts** are references to data elsewhere (ADLS Gen2, Blob, S3, S3-compatible stores, GCS, Dataverse, Iceberg tables, on-premises through a gateway), so engines query it in place without a copy.
- **Mirroring** continuously replicates operational databases (database mirroring) or exposes another catalog's metadata (metadata mirroring) into OneLake.
- **Capacity units.**
  An F SKU's number is its CU count (F64 = 64 CU, roughly equivalent to Power BI Premium P1); every workload draws from the same capacity, with smoothing of bursts.
  Capacities can be paused, at which point any outstanding smoothed usage is billed immediately.
  Microsoft is retiring the Power BI Premium per-capacity P SKUs in favour of F SKUs.
- **Direct Lake** lets Power BI load Delta columns from OneLake into memory on demand; see [BI and Dashboard Engineering](../11-Analytics-Engineering/08-BI-and-Dashboard-Engineering.md).

What Fabric buys: one storage layer, one security model and one bill, with less integration work.
What it costs: a shared capacity where one heavy Spark job can throttle Power BI for everyone on that capacity, SaaS-level control over engines and versions, and lock-in to Microsoft's tenancy model.

### Synapse, Fabric or Azure Databricks

| Situation | Leaning | Why |
| :--- | :--- | :--- |
| Existing Synapse dedicated SQL pools that work | Keep, plan migration on your timeline | No retirement announced; migration assistant to Fabric Data Warehouse exists |
| Power BI-centric organization, mostly SQL and low-code users | Fabric | One capacity and Direct Lake remove copy and refresh work |
| Heavy Spark, ML and streaming engineering, multi-cloud | Azure Databricks | Engine control, Unity Catalog, same platform on AWS and GCP |
| Lakehouse in Databricks with Power BI consumers | Both | Mirror or shortcut Unity Catalog tables into OneLake and serve with Direct Lake |

### Streaming on Azure

Event Hubs is a partitioned log; a throughput unit (TU) on Standard gives 1 MB/s or 1,000 events/s ingress and 2 MB/s or 4,096 events/s egress, with up to 40 TUs per namespace.
Premium uses processing units (1 to 16, roughly 5 to 10 MB/s ingress each) and Dedicated uses capacity units.
Kafka clients connect to the Kafka endpoint on every tier except Basic, and Capture writes the stream to ADLS or Blob storage as files (a separate charge on Standard, included on Premium and Dedicated).
Downstream, Stream Analytics runs SQL with windows priced by streaming units, while Spark Structured Streaming on Databricks or Fabric and Fabric Real-Time Intelligence cover heavier processing.
Comparative streaming semantics are in [Managed Streaming Services](../09-Stream-Processing/12-Managed-Streaming-Services.md).

### Governance after Purview's data governance retirement

Microsoft is consolidating data governance into Fabric: new Purview data governance accounts can no longer be created and existing ones stay in maintenance mode through 2027-11-12, while Purview's data security and compliance capabilities continue.
For designs started now, plan catalog, lineage and access on Fabric (OneLake security and the Fabric catalog experiences) or on Unity Catalog when Azure Databricks is the centre, and treat Purview Unified Catalog as a migration source.
The vendor-neutral view of catalogs is in [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md).

### A reference platform

```mermaid
flowchart LR
    SRC[(SQL Server, Azure SQL, SaaS)] -->|Data Factory or mirroring| BRONZE
    EV[Apps and devices] --> EH[Event Hubs]
    EH -->|Capture or Spark streaming| BRONZE
    subgraph SG1["Lake: ADLS Gen2 or OneLake"]
        BRONZE[(Bronze Delta)] --> SILVER[(Silver Delta)] --> GOLD[(Gold Delta)]
    end
    SPARK[Azure Databricks or Fabric Spark] --> SILVER
    SQLT[dbt or Fabric Warehouse T-SQL] --> GOLD
    GOLD -->|Direct Lake| PBI[Power BI]
    GOLD --> ML[Azure Machine Learning]
    ORCH[Data Factory pipelines or Airflow jobs] -.-> SPARK
    ORCH -.-> SQLT
```

Design notes:

- Keep tables in Delta so Fabric, Azure Databricks and Synapse Spark read the same files; that keeps the platform choice reversible.
- Isolate heavy engineering workloads on their own Fabric capacity or in Databricks so Power BI users are not throttled.
- Use Entra ID groups for ADLS ACLs and workspace roles; per-user ACL entries hit the 32-entry limit quickly.

## Worked examples

### Example 1: sizing Event Hubs Standard

Peak load: 25 MB/s and 20,000 events/s in, two consumer groups reading everything (60 MB/s out including headroom).
Using the Standard TU definition and the US East rate on 2026-12-06:

```python
import math

HOURS = 730
ingress_mb, ingress_events, egress_mb = 25, 20_000, 60   # peak MB/s, events/s, MB/s (two consumer groups)
tu = max(math.ceil(ingress_mb / 1), math.ceil(ingress_events / 1000), math.ceil(egress_mb / 2))
print(f"Event Hubs Standard TUs needed: ingress {ingress_mb}, events {math.ceil(ingress_events/1000)}, "
      f"egress {math.ceil(egress_mb/2)} -> {tu} TUs (limit 40)")
print(f"  throughput cost ${tu * 0.03 * HOURS:,.2f}/month, plus Capture ${tu * 73:,.2f}/month if enabled")

```

```text
Event Hubs Standard TUs needed: ingress 25, events 20, egress 30 -> 30 TUs (limit 40)
  throughput cost $657.00/month, plus Capture $2,190.00/month if enabled
```

Egress, not ingress, sets the TU count here, because each consumer group reads the full stream.
At 30 of the 40-TU limit there is little growth headroom, and Capture on Standard costs more than the throughput itself, so Premium (with Capture included) or a Spark job writing Delta directly deserves a price check.
The figure covers throughput units only; the pricing page lists further charges, such as ingress events, that a full estimate must add.

### Example 2: pricing a Data Factory pipeline

An hourly pipeline runs 50 activities, and a nightly copy moves 2 TB at 32 DIUs for 90 minutes:

```python
runs_per_day = 24 * 50
diu_hours_per_day = 32 * 1.5
orchestration = runs_per_day * 30 / 1000 * 1.00
copy = diu_hours_per_day * 30 * 0.25
print(f"Data Factory: orchestration ${orchestration:,.2f}/month, copy ${copy:,.2f}/month")
```

```text
Data Factory: orchestration $36.00/month, copy $360.00/month
```

Copy throughput (DIU-hours) dominates, so tuning the copy (parallelism, compression, incremental loads instead of full copies) matters far more than trimming activities.
Data flows, at a minimum of 8 vCores, are the usual surprise on ADF bills when used for small transformations that SQL or Spark could run more cheaply.

### Example 3: Fabric capacity contention

A company moves to a single F64 capacity: Power BI for 2,000 users, nightly Spark notebooks and an Eventstream ingest share it.
During month-end, a large Spark backfill consumes most of the capacity; smoothing spreads its usage, but interactive Power BI queries start to be throttled.

- Root cause: one capacity is one shared pool of CUs.
- Options: a separate capacity for engineering workloads, scheduling backfills outside reporting peaks, or moving heavy Spark to Azure Databricks and serving the results through shortcuts or mirroring.
- The general lesson matches warehouses everywhere: isolate interactive BI compute from batch compute ([Cloud Cost Optimization](07-Cloud-Cost-Optimization.md)).

## Pitfalls

- Creating a storage account without the hierarchical namespace for a lake, then paying copy-and-delete costs for every directory rename.
- Assigning ADLS ACLs to individual users and hitting the 32-entry limit; use groups.
- Putting all Fabric workloads on one capacity and letting engineering jobs throttle executives' dashboards.
- Starting new governance designs on Purview Unified Catalog after its retirement announcement.
- Assuming Synapse is retired and migrating in a hurry; Microsoft states no retirement date, so migrate for value, not fear.
- Using Data Factory data flows for small transformations and paying the 8-vCore minimum.
- Sizing Event Hubs on ingress alone and forgetting that every consumer group multiplies egress.
- Treating OneLake shortcuts as free: cross-cloud shortcuts still incur the source cloud's egress charges.

## Interview questions

> [!question]- cloud-azure-hns | Why does a lake on Azure need ADLS Gen2 with the hierarchical namespace?
> It makes directories real, so renames, moves and deletes of directories are atomic metadata operations instead of copy-and-delete of every object.
> It also enables POSIX-like ACLs per directory and file.

> [!question]- cloud-azure-onelake | What is OneLake and what do shortcuts add?
> OneLake is the single logical lake per Fabric tenant, storing tables as Delta Parquet for every Fabric engine.
> Shortcuts reference data in ADLS, S3, GCS and other stores so it can be queried without copying it in.

> [!question]- cloud-azure-capacity | How is Microsoft Fabric billed, and what is the operational risk of that model?
> By capacity units on an F SKU, pay-as-you-go per second or reserved, shared by every workload on the capacity.
> One heavy workload can consume the shared capacity and throttle interactive users, so isolate engineering and BI capacities.

> [!question]- cloud-azure-synapse-status | A stakeholder says Synapse is retired and must be replaced now. How do you respond?
> Microsoft states no retirement of Azure Synapse Analytics and no migration deadline, while positioning Fabric for new innovation.
> Plan a migration for its benefits on your own timeline, using the Fabric migration tooling for dedicated SQL pools.

> [!question]- cloud-azure-eventhubs-sizing | How do you size Event Hubs Standard throughput units?
> Take the maximum of ingress MB/s, ingress thousands of events/s, and egress MB/s divided by 2, because one TU gives 1 MB/s or 1,000 events/s in and 2 MB/s out.
> Each consumer group adds egress, so fan-out often sets the count.

> [!question]- cloud-azure-databricks-or-fabric | When do you centre an Azure platform on Azure Databricks rather than Fabric?
> When the work is engineering-heavy Spark, ML and streaming, needs engine control, or must be portable across clouds.
> Fabric fits Power BI-centric, SQL and low-code organizations; the two combine through shortcuts or mirroring into OneLake.

> [!question]- cloud-azure-purview | What changed for Microsoft Purview's data governance features?
> Purview Unified Catalog and classic data governance are being retired: no new accounts, maintenance through 2027-11-12, with governance consolidating in Fabric.
> Purview's data security and compliance capabilities are not affected.

## Further reading

- Microsoft Learn, [OneLake overview](https://learn.microsoft.com/en-us/fabric/onelake/onelake-overview) and [OneLake shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts).
- Microsoft Learn, [Fabric licenses and capacities](https://learn.microsoft.com/en-us/fabric/enterprise/licenses).
- Microsoft Learn, [Data Lake Storage hierarchical namespace](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-namespace).
- Microsoft Learn, [Event Hubs tiers](https://learn.microsoft.com/en-us/azure/event-hubs/compare-tiers).
- [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md) - the table format under OneLake and Azure Databricks.
- [Lakehouse Architecture](../06-Data-Architecture/04-Lakehouse-Architecture.md) - the architecture Fabric and Databricks both implement.
