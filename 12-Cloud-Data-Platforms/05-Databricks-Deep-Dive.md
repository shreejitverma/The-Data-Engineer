---
type: concept
track: [pipelines, platform]
tier: advanced
status: solid
prereqs: [spark-rdds-dataframes-and-datasets, delta-lake-deep-dive]
est_hours: 3
aliases: [Databricks, Unity Catalog, Photon, Lakeflow, DLT, Delta Live Tables, Lakeflow pipelines]
sources: [Databricks documentation - High-level architecture (updated 2026-10-29) https://docs.databricks.com/aws/en/getting-started/high-level-architecture, Databricks documentation - Compute (updated 2026-11-05) https://docs.databricks.com/aws/en/compute/, Databricks documentation - SQL warehouse types (updated 2026-11-18) https://docs.databricks.com/aws/en/compute/sql-warehouse/warehouse-types, Databricks documentation - SQL warehouse behavior https://docs.databricks.com/aws/en/compute/sql-warehouse/warehouse-behavior, Databricks documentation - Photon (updated 2026-09-11) https://docs.databricks.com/aws/en/compute/photon, Databricks documentation - Unity Catalog (updated 2026-09-11) https://docs.databricks.com/aws/en/data-governance/unity-catalog/, Databricks documentation - Row filters and column masks (updated 2026-11-06) https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/, Databricks documentation - Data lineage (updated 2026-12-02) https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage, Databricks documentation - Product name changes (updated 2026-12-03) https://docs.databricks.com/aws/en/resources/product-name-changes, Databricks documentation - Spark Declarative Pipelines on Lakeflow (updated 2026-10-22) https://docs.databricks.com/aws/en/ldp/, Databricks documentation - Expectations (updated 2026-11-13) https://docs.databricks.com/aws/en/ldp/expectations, Databricks documentation - Lakeflow Connect (updated 2026-11-30) https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/, Databricks documentation - Liquid clustering (updated 2026-12-01) https://docs.databricks.com/aws/en/delta/clustering, Databricks documentation - Predictive optimization (updated 2026-12-01) https://docs.databricks.com/aws/en/optimizations/predictive-optimization, Databricks documentation - Compute policies https://docs.databricks.com/aws/en/admin/clusters/policies, Databricks documentation - Billing system tables (updated 2026-11-20) https://docs.databricks.com/aws/en/admin/system-tables/billing, Databricks pricing https://www.databricks.com/product/pricing]
---

# Databricks Deep Dive

## TL;DR

- Databricks splits a control plane (web app, job scheduler, Unity Catalog services, in the Databricks account) from a compute plane: classic compute runs in your cloud account's network, serverless compute runs in Databricks' account.
- Compute comes as all-purpose clusters (interactive), jobs compute (one job, then terminated), SQL warehouses (Serverless, Pro, Classic) and serverless notebooks and jobs; all bill in DBUs, and jobs compute is much cheaper per DBU than all-purpose.
- Photon is a vectorized C++ engine that replaces JVM execution for supported SQL and DataFrame operators and Delta, Iceberg and Parquet writes; UDFs, RDD and Dataset APIs and stateful streaming fall back to Spark, and it is on by default for SQL warehouses and serverless.
- Unity Catalog governs everything in a metastore, catalog, schema, object hierarchy (tables, views, volumes, functions, models), with row filters, column masks, external locations, column-level lineage and system tables for billing and audit.
- As of 2026-12 the product formerly called Delta Live Tables is a "Lakeflow pipeline" built on Apache Spark Declarative Pipelines, Workflows are "Lakeflow Jobs", and ingestion connectors are "Lakeflow Connect".
- Table layout is increasingly automatic: liquid clustering (`CLUSTER BY`, or `CLUSTER BY AUTO`) replaces partitioning and Z-order, and predictive optimization runs `OPTIMIZE`, `VACUUM` and `ANALYZE` on Unity Catalog managed tables.

## Learning objectives

- Explain the control plane and compute plane, and choose among clusters, jobs compute and SQL warehouses.
- Explain Photon and its performance characteristics, including what does not benefit.
- Govern data with Unity Catalog: object model, grants, row filters, column masks and lineage.
- Build pipelines with Lakeflow pipelines (declarative) and Lakeflow Jobs.

## Core concepts

### What Databricks adds to Spark and Delta

Spark internals are in the batch-processing section ([Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md) onward) and the Delta table format in [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md).
Databricks is the managed platform around them: compute provisioning, a faster engine (Photon), a governance layer (Unity Catalog), declarative pipelines, a SQL warehouse product and automation of table maintenance.
This note covers those platform layers.

### Control plane and compute plane

```mermaid
flowchart LR
    subgraph Databricks account
        CP[Control plane: workspace UI, jobs scheduler, notebooks, Unity Catalog services]
        SCP[Serverless compute plane: serverless SQL, notebooks, jobs, pipelines]
    end
    subgraph Customer cloud account
        CCP[Classic compute plane: clusters in your VPC or VNet]
        STORE[(Cloud object storage: Delta and Iceberg tables)]
    end
    CP --> SCP
    CP --> CCP
    SCP --> STORE
    CCP --> STORE
```

- The control plane lives in the Databricks account.
- Classic compute runs inside each workspace's virtual network in the customer's cloud account, so you pay the cloud provider for VMs and Databricks for DBUs, and you control networking.
- Serverless compute runs in a serverless plane in the Databricks account, starts in seconds and bills in DBUs only, at the cost of less network and instance control.

### Compute options

| Compute | Lifecycle | Use for | Notes (checked 2026-12-06) |
| :--- | :--- | :--- | :--- |
| All-purpose compute | Long-lived, shared, interactive | Notebooks, exploration, development | Highest DBU rate ("starting at" $0.40 per DBU on the pricing page); auto-termination after 10 to 10,000 idle minutes |
| Jobs compute | Created for one job run, then terminated | Scheduled production pipelines | "Starting at" $0.15 per DBU, so production work belongs here |
| SQL warehouse, Serverless | Elastic, starts in 2 to 6 seconds | BI and SQL workloads | Intelligent Workload Management; auto-stop default 10 minutes |
| SQL warehouse, Pro and Classic | Clusters in your account, about 4 minutes to start | SQL where serverless is unavailable | Auto-stop default 45 minutes, minimum 10 |
| Serverless notebooks and jobs | Managed by Databricks | Most new workloads where available | DBU-only billing, Photon on by default |

Prices are the pricing page's "starting at" list rates, which vary by cloud, region and tier, so treat them as ratios rather than quotes.
The DBU is "a normalized unit of processing power"; consumption per hour depends on instance type and workload, and `system.billing.usage` records it per workload.

Pro and Classic warehouses scale by adding clusters when queries queue (2 to 6 minutes of estimated load adds one cluster, and so on) and remove them after 15 minutes of low load; Serverless warehouses use Intelligent Workload Management, which predicts each query's needs and starts it immediately if capacity exists.

### Photon

Photon is a C++ vectorized execution engine that replaces Spark's JVM execution for the operators it supports, while keeping Spark's APIs and planner.
It accelerates scans, filters, joins, aggregations, sorts, window functions and writes to Delta, Iceberg and Parquet, including `MERGE`, `UPDATE` and `DELETE`.
It does not run UDFs, RDD or Dataset API code, or stateful streaming; those parts of a plan fall back to the Spark engine.

Why it is faster: columnar batches processed with SIMD-friendly loops avoid per-row JVM overhead and garbage collection, the same reasons as in [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md) and [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md).
Its cost: on classic compute, Photon instance types consume DBUs at a higher rate than the same instance type without Photon (the Photon documentation points to the pricing page for the rate), so it saves money only when the speed-up exceeds the extra DBUs.
Workloads dominated by Python UDFs, RDD code or tiny data see little or no benefit; SQL-heavy ELT on large Delta tables usually benefits most.
Photon is on by default for SQL warehouses and serverless compute, and the AWS documentation also enables it by default for new classic all-purpose, jobs and pipeline compute, so on classic compute the decision is whether to turn it off for workloads that do not benefit.

### Unity Catalog

Unity Catalog is the governance layer for all workspaces attached to a metastore:

```mermaid
flowchart TB
    MS[Metastore - one per region] --> CAT[Catalog]
    MS --> SC[Storage credentials]
    MS --> EL[External locations]
    MS --> SH[Shares and connections]
    CAT --> SCH[Schema]
    SCH --> T[Tables: managed or external]
    SCH --> V[Views and metric views]
    SCH --> VOL[Volumes: governed files]
    SCH --> F[Functions and registered models]
```

- **Managed tables** have their storage governed and managed by Unity Catalog, which enables predictive optimization and automatic layout; **external tables** are governed but their files live at locations you manage.
- **Storage credentials and external locations** wrap cloud IAM so users never hold bucket credentials.
- **Grants** follow the hierarchy (`USE CATALOG`, `USE SCHEMA`, `SELECT`, `MODIFY`), granted to groups.
- **Row filters and column masks** are SQL functions attached to tables with `SET ROW FILTER` and `SET MASK`; at scale Databricks recommends attribute-based policies.
- **Lineage** is captured automatically down to columns (`system.access.table_lineage`, `system.access.column_lineage`, retained about 395 days).
- **System tables** such as `system.billing.usage` (with `usage_quantity`, `sku_name` and `custom_tags`) and `system.billing.list_prices` make cost and audit data queryable.
- Unity Catalog also serves tables to external engines (including through Iceberg REST) and shares data with Delta Sharing ([Data Sharing and Multi-Tenancy](../06-Data-Architecture/13-Data-Sharing-and-Multi-Tenancy.md)).

Access-control design in general is in [Access Control and Row and Column Security](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md), and catalog protocols in [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md).

### Lakeflow: ingestion, pipelines and jobs

Databricks renamed its data engineering products under the Lakeflow name; the product-name-changes page (updated 2026-12-03) lists:

| Current name | Former names | Role |
| :--- | :--- | :--- |
| Lakeflow Connect | (new) | Managed connectors on serverless compute for database CDC, SaaS, files and streams |
| Lakeflow pipeline (Spark Declarative Pipelines on Lakeflow) | Delta Live Tables, DLT, Lakeflow Declarative Pipelines | Declarative pipelines of streaming tables and materialized views |
| Lakeflow Jobs | Databricks Workflows, Databricks Jobs | Orchestration of notebooks, SQL, pipelines, dbt and other tasks |

A Lakeflow pipeline declares datasets rather than steps: streaming tables (incremental, append-oriented processing) and materialized views (results kept up to date), with dependencies inferred from the queries.
The engine, now built on Apache Spark Declarative Pipelines, plans execution, retries, scaling and incremental refresh.
Expectations attach data-quality rules to datasets with three behaviors: record violations and keep rows (`EXPECT`), drop violating rows (`ON VIOLATION DROP ROW`), or fail the update (`ON VIOLATION FAIL UPDATE`).
The trade-off is the usual declarative one: less orchestration code and automatic incrementalization, less control over exactly when and how each step runs.
Lakeflow Jobs orchestrate everything else and can run dbt projects, so a team can use dbt for SQL models and pipelines for streaming ingestion ([Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md)).

### Table layout and maintenance

- **Liquid clustering.**
  `CLUSTER BY (col1, col2)` (up to four keys) clusters data incrementally and lets you change keys without rewriting the table; it is incompatible with partitioning and Z-order, and `OPTIMIZE FULL` reclusters existing data after a key change.
  `CLUSTER BY AUTO` lets Databricks choose keys from the query workload, on Unity Catalog managed tables with predictive optimization.
- **Predictive optimization** runs `OPTIMIZE`, `VACUUM`, `ANALYZE` and index refresh on Unity Catalog managed tables using serverless jobs compute, with history in `system.storage.predictive_optimization_operations_history`; it is enabled by default.
- **Deletion vectors** make `DELETE`, `UPDATE` and `MERGE` mark rows instead of rewriting files, and `OPTIMIZE` or `REORG ... APPLY (PURGE)` later rewrites them.

The format-level mechanics (clustering, deletion vectors, `VACUUM` and time travel) are in the Delta Lake deep dive; the platform's contribution is running maintenance automatically so small-file and layout problems ([Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md)) do not need hand-scheduled jobs.

### Cost controls

- Run production work on jobs compute or serverless jobs, never on all-purpose clusters.
- **Compute policies** restrict instance types, sizes, auto-termination and required tags, and can cap DBUs per hour.
- **Auto-termination** on all-purpose clusters (10 to 10,000 minutes) and auto-stop on SQL warehouses bound idle cost.
- **Spot instances** for classic workers; on AWS the first instance (the driver) is always on-demand.
- **Tags and system tables**: custom tags flow to `system.billing.usage`, and serverless usage policies (Public Preview) tag serverless spend for attribution, though they do not cap it.

## Worked examples

### Example 1: what compute type and idle settings do to a bill

Indicative arithmetic with the pricing page's "starting at" rates on 2026-12-06 ($0.15 per DBU for jobs, $0.40 for all-purpose); DBU consumption per run and per idle hour are assumptions.

```python
JOBS, ALL_PURPOSE = 0.15, 0.40
dbus_per_run, runs = 120, 30           # assumed DBUs per nightly run, runs per month
print(f"jobs compute:        ${dbus_per_run*runs*JOBS:8.2f}/month in DBUs")
print(f"all-purpose compute: ${dbus_per_run*runs*ALL_PURPOSE:8.2f}/month in DBUs")
print(f"ratio: {ALL_PURPOSE/JOBS:.2f}x")
idle_rate = 12                         # assumed DBU per hour for an interactive cluster
for minutes in (120, 30, 10):
    dbu = idle_rate * minutes / 60 * 22
    print(f"idle tail with {minutes:3d}-minute auto-termination, 22 workdays: {dbu:6.0f} DBU = ${dbu*ALL_PURPOSE:7.2f}")
```

```text
jobs compute:        $  540.00/month in DBUs
all-purpose compute: $ 1440.00/month in DBUs
ratio: 2.67x
idle tail with 120-minute auto-termination, 22 workdays:    528 DBU = $ 211.20
idle tail with  30-minute auto-termination, 22 workdays:    132 DBU = $  52.80
idle tail with  10-minute auto-termination, 22 workdays:     44 DBU = $  17.60
```

The same pipeline run on an all-purpose cluster costs 2.67 times the DBUs it would on jobs compute at these list rates, before VM costs.
A developer cluster left to time out after two hours every evening burns 528 DBUs a month doing nothing; a compute policy that enforces short auto-termination fixes it for everyone.

### Example 2: a declarative pipeline with expectations (illustrative)

Illustrative Databricks SQL for a Lakeflow pipeline, not executed here.

```sql
CREATE OR REFRESH STREAMING TABLE bronze_orders
AS SELECT * FROM STREAM read_files('/Volumes/raw/shop/orders/', format => 'json');

CREATE OR REFRESH STREAMING TABLE silver_orders (
  CONSTRAINT valid_id EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_amount EXPECT (amount > 0),
  CONSTRAINT known_status EXPECT (status IN ('placed', 'completed', 'returned')) ON VIOLATION FAIL UPDATE
)
CLUSTER BY (order_date)
AS SELECT order_id, customer_id, CAST(ordered_at AS DATE) AS order_date, status, amount
FROM STREAM bronze_orders;

CREATE OR REFRESH MATERIALIZED VIEW gold_daily_revenue
AS SELECT order_date, SUM(amount) AS revenue
FROM silver_orders
GROUP BY order_date;
```

Rows without an `order_id` are dropped and counted, non-positive amounts are kept but recorded as violations, and an unknown status stops the update, which is the right severity ladder for keys, suspicious values and contract breaks.
The pipeline infers the order bronze, silver, gold from the queries, processes new files incrementally, and keeps the materialized view current.

### Example 3: Unity Catalog grants and row-level security (illustrative)

```sql
CREATE CATALOG IF NOT EXISTS finance;
CREATE SCHEMA IF NOT EXISTS finance.marts;

GRANT USE CATALOG ON CATALOG finance TO `analysts`;
GRANT USE SCHEMA ON SCHEMA finance.marts TO `analysts`;
GRANT SELECT ON TABLE finance.marts.orders TO `analysts`;

CREATE OR REPLACE FUNCTION finance.marts.region_filter(region STRING)
RETURN is_account_group_member('finance_admins') OR region = 'EU';

ALTER TABLE finance.marts.orders SET ROW FILTER finance.marts.region_filter ON (region);

CREATE OR REPLACE FUNCTION finance.marts.mask_email(email STRING)
RETURN CASE WHEN is_account_group_member('pii_readers') THEN email ELSE '***' END;

ALTER TABLE finance.marts.orders ALTER COLUMN customer_email SET MASK finance.marts.mask_email;
```

Analysts see only EU rows and masked emails; finance admins see everything; the policies travel with the table to every workspace and engine that reads it through Unity Catalog.
For hundreds of tables, attribute-based policies on tags scale better than per-table functions.

## Pitfalls

- Running scheduled production jobs on all-purpose clusters at the interactive DBU rate.
- Leaving all-purpose clusters with long auto-termination and no compute policy.
- Leaving Photon on for UDF-heavy Python jobs on classic compute and paying for more DBUs per hour with no speed-up.
- Creating external tables by default and losing predictive optimization and automatic layout, which apply to managed tables.
- Combining liquid clustering with old partitioning habits; the two are incompatible on one table.
- Granting to individual users instead of groups, which makes audits and offboarding painful.
- Searching documentation for "Delta Live Tables" or "Workflows" and missing current pages; the products are Lakeflow pipelines and Lakeflow Jobs.
- Treating serverless usage policies as budgets; they attribute spend but do not cap it.

## Interview questions

> [!question]- cloud-databricks-planes | What runs in the Databricks control plane and what runs in the compute plane?
> The control plane (UI, scheduler, Unity Catalog services) runs in the Databricks account.
> Classic compute runs in the customer's cloud network, while serverless compute runs in a Databricks-managed serverless plane.

> [!question]- cloud-databricks-compute-choice | Why should production pipelines not run on all-purpose clusters?
> All-purpose compute is billed at a much higher DBU rate than jobs compute and stays up between runs.
> Jobs compute or serverless jobs start per run, terminate after it, and isolate failures.

> [!question]- cloud-databricks-photon | When does Photon not help?
> When the work is UDFs, RDD or Dataset API code, stateful streaming or small data, because those fall back to Spark or gain little.
> On classic compute Photon consumes more DBUs per hour, so measure cost per run, not just runtime.

> [!question]- cloud-databricks-uc-model | Describe Unity Catalog's object hierarchy.
> A metastore holds catalogs, catalogs hold schemas, and schemas hold tables, views, volumes, functions and models.
> Storage credentials, external locations, connections and shares sit at the metastore level.

> [!question]- cloud-databricks-managed-vs-external | Managed or external tables in Unity Catalog?
> Managed tables let Unity Catalog manage storage and enable predictive optimization and automatic layout features.
> External tables suit files that other systems must write at known paths, at the cost of managing their storage yourself.

> [!question]- cloud-databricks-lakeflow | What are Lakeflow Connect, Lakeflow pipelines and Lakeflow Jobs?
> Connect is managed ingestion connectors, pipelines are the declarative framework formerly called Delta Live Tables, and Jobs is the orchestrator formerly called Workflows.
> Pipelines declare streaming tables and materialized views with expectations, while Jobs schedule any task including pipelines and dbt.

> [!question]- cloud-databricks-expectations | How do you choose the action for a Lakeflow pipeline expectation?
> Fail the update for contract breaks that make output wrong, drop rows for records that are unusable, and only record violations for suspicious but valid data.
> Every expectation is counted, so even kept violations are visible in pipeline metrics.

> [!question]- cloud-databricks-liquid-clustering | What does liquid clustering replace and why?
> It replaces Hive-style partitioning and Z-order with incremental clustering on up to four keys that can change without rewriting the table.
> `CLUSTER BY AUTO` lets the platform choose keys from the workload on managed tables.

## Further reading

- Databricks documentation, [High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture).
- Databricks documentation, [Photon](https://docs.databricks.com/aws/en/compute/photon).
- Databricks documentation, [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/).
- Databricks documentation, [Spark Declarative Pipelines on Lakeflow](https://docs.databricks.com/aws/en/ldp/) and [Product name changes](https://docs.databricks.com/aws/en/resources/product-name-changes).
- Alexander Behm et al., "Photon: A Fast Query Engine for Lakehouse Systems", SIGMOD 2022.
- Michael Armbrust et al., "Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics", CIDR 2021.
