---
type: moc
prefix: cloud
title: Cloud Data Platforms
summary: The data services of AWS, Google Cloud and Azure, deep dives on Snowflake, Databricks and Redshift, and warehouse cost control; general cloud and BigQuery internals are linked.
---

# Cloud Data Platforms

The data services of AWS, Google Cloud and Azure, deep dives on Snowflake, Databricks and Redshift, and warehouse cost control; general cloud and BigQuery internals are linked.

## How to study this section

- Start with the cloud you use at work: [AWS Data Services](01-AWS-Data-Services.md), [Google Cloud Data Services](02-Google-Cloud-Data-Services.md) or [Azure Data Services](03-Azure-Data-Services.md); each is a lifecycle map that links The-Distinguished-Engineer for service internals, so read the other two only for comparison.
- Then read the deep dive for your warehouse: [Snowflake](04-Snowflake-Deep-Dive.md), [Databricks](05-Databricks-Deep-Dive.md) or [Amazon Redshift](06-Amazon-Redshift-Deep-Dive.md); read [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md) first, because the deep dives assume it.
- Finish with [Cloud Cost Optimization](07-Cloud-Cost-Optimization.md), which reuses the billing models of every other note.
- Pipelines track: one cloud map, one deep dive and the cost note, about 8 hours; platform track: all seven notes, about 18 hours.
- Every price, limit and product name here is dated; vendors rename and reprice services every year, so recheck the cited page before quoting a number in an interview or a design document.

## Concept map

```mermaid
flowchart LR
    AWS[AWS Data Services] --> RS[Amazon Redshift Deep Dive]
    AWS --> DBX[Databricks Deep Dive]
    GCP[Google Cloud Data Services] --> DBX
    AZ[Azure Data Services] --> DBX
    AWS --> SF[Snowflake Deep Dive]
    GCP --> SF
    AZ --> SF
    SF --> COST[Cloud Cost Optimization]
    DBX --> COST
    RS --> COST
    AWS --> COST
    GCP --> COST
    AZ --> COST
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [AWS Data Services](01-AWS-Data-Services.md) | concept | core | 3 | solid | [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) |
| 02 | [Google Cloud Data Services](02-Google-Cloud-Data-Services.md) | concept | core | 2.5 | solid | [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) |
| 03 | [Azure Data Services](03-Azure-Data-Services.md) | concept | core | 2.5 | solid | [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) |
| 04 | [Snowflake Deep Dive](04-Snowflake-Deep-Dive.md) | concept | advanced | 3 | solid | [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md) |
| 05 | [Databricks Deep Dive](05-Databricks-Deep-Dive.md) | concept | advanced | 3 | solid | [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md), [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md) |
| 06 | [Amazon Redshift Deep Dive](06-Amazon-Redshift-Deep-Dive.md) | concept | advanced | 2 | solid | [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md) |
| 07 | [Cloud Cost Optimization](07-Cloud-Cost-Optimization.md) | concept | core | 2 | solid | [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) |

7 notes, 7 solid, about 18 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Cloud fundamentals: regions, IAM, VPC and egress: [Chapter 02 Regions Zones and Static Stability](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_01_Cloud_Architecture_Principles/Chapter_02_Regions_Zones_and_Static_Stability.md); [Chapter 01 IAM Policy Evaluation Engine](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_01_IAM_Policy_Evaluation_Engine.md); [Chapter 03 VPC Networking Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_03_VPC_Networking_Internals.md); [Chapter 04 Network Egress Economics and Optimization](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_09_FinOps_and_Cloud_Economics/Chapter_04_Network_Egress_Economics_and_Optimization.md).
- BigQuery internals: Dremel, Capacitor, slots and pricing: [Chapter 13 BigQuery Dremel Capacitor and Slot Orchestration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_13_BigQuery_Dremel_Capacitor_and_Slot_Orchestration.md).
- Serverless event pipelines: Lambda and Cloud Run: [Chapter 05 Serverless Compute and Lambda Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_05_Serverless_Compute_and_Lambda_Internals.md); [Chapter 01 Capstone Resilient Serverless Event Pipeline](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_15_Capstones_Production_Systems/Chapter_01_Capstone_Resilient_Serverless_Event_Pipeline.md).
