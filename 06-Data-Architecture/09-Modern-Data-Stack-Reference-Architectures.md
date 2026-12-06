---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-warehouse-architecture, lakehouse-architecture]
est_hours: 1.5
aliases: [Modern data stack, MDS, Reference architecture, Build vs buy]
sources: [Reis and Housley - Fundamentals of Data Engineering ch. 3 and ch. 4 (O'Reilly 2022), Fivetran press release - agreement to acquire Census (2025-05-01), Snowflake documentation - Dynamic tables https://docs.snowflake.com/en/user-guide/dynamic-tables-about, Examples executed on DuckDB v2.0.1]
---

# Modern Data Stack Reference Architectures

## TL;DR

- A reference architecture names the layers every analytical platform needs (ingestion, storage, transformation, orchestration, serving, governance, plus observability across them) and shows a sensible default for each at a given scale.
- A startup should run the smallest stack that works: managed ingestion, one cloud warehouse, SQL transformations in dbt, a scheduler and a BI tool, operated by one or two people.
- A mid-size company adds change data capture, an object-store or lakehouse tier for raw and ML data, a real orchestrator, a catalog, data tests and observability, and often reverse ETL and a semantic layer.
- An enterprise adds domains, multiple engines over open tables with one catalog of record, a streaming platform, centralized governance and cost attribution.
- Every boundary between layers is a failure boundary: put a contract or check, an idempotent write and a publish gate there, so a failure stops at the boundary instead of reaching consumers.
- Buy what is undifferentiated and expensive to maintain (connectors, warehouse operations); build what encodes your business or where vendor cost grows faster than value; always price the exit.

## Learning objectives

- Draw a reference architecture for a startup, a mid-size company and an enterprise, and justify what each adds.
- Explain the role of each layer: ingestion, storage, transformation, orchestration, serving and governance.
- Identify integration points and failure boundaries, and the control that belongs at each.
- Evaluate build versus buy for each layer with an explicit total-cost-of-ownership model.

## Core concepts

### What "modern data stack" means

The term emerged in the late 2010s for a set of cloud services that replaced on-premises ETL servers and appliances: managed connectors loading raw data into a cloud warehouse (ELT rather than ETL), SQL transformations versioned in git, and BI on top.
Its defining traits are cloud-native elastic services, separation of storage and compute, SQL-first transformation, and best-of-breed tools connected through the warehouse.
The category map and the roles that operate it are covered in [Roles, Teams and the Modern Data Stack](../01-Foundations/02-Roles-Teams-and-the-Modern-Data-Stack.md); this note is about assembling the layers into architectures.
The stack has consolidated since: vendors now span several layers, for example Fivetran agreed to acquire the reverse ETL vendor Census in May 2025, and warehouses now offer ingestion, incremental transformation and open table formats themselves.

### The layers

| Layer | Job | Typical choices | Key design question |
| :--- | :--- | :--- | :--- |
| Ingestion | Move data from sources into storage reliably | Managed ELT connectors, CDC with Debezium and Kafka Connect, event collection SDKs, file drops | Full or incremental, batch or CDC, who handles schema drift |
| Storage | Hold raw and modeled data durably and cheaply | Cloud warehouse, object storage with an open table format, or both | One copy or two, open or proprietary format |
| Transformation | Turn raw data into tested, modeled tables | dbt or SQLMesh on the warehouse, Spark for large or non-SQL work, warehouse incremental features | SQL or code, batch or incremental, where tests run |
| Orchestration | Run work in the right order, retry, backfill, alert | Airflow, Dagster, Prefect, or the transformation tool's scheduler | Task-based or asset-based, how backfills work |
| Serving | Deliver data to people and systems | BI tools, semantic layer, reverse ETL, APIs, feature stores, data sharing | One definition of each metric, latency per consumer |
| Governance | Control who can see what, and know what exists | Catalog, lineage, access policies, classification, retention | Where policies are enforced, who owns each dataset |
| Observability (cross-cutting) | Detect wrong, late or missing data | Data tests, freshness and volume monitors, lineage-aware alerting | What is checked at each boundary, who is paged |

Links to the deep dives: [Managed ELT and Connector Frameworks](../07-Ingestion-and-Integration/07-Managed-ELT-and-Connector-Frameworks.md), [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md), [dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md), [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md), [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md).

### Reference architecture 1: startup

Context: under about 100 employees, one to three data people, sources are a product database and a handful of SaaS tools, consumers are founders, product and finance, data under a few TB.

```mermaid
flowchart LR
    S1[Product Postgres] --> EL[Managed ELT connectors]
    S2[Stripe, HubSpot, ads platforms] --> EL
    S3[Product events SDK] --> EL
    EL --> WH[Cloud warehouse: raw schemas]
    WH --> DBT[dbt: staging, marts, tests]
    DBT --> WH2[Warehouse: marts]
    WH2 --> BI[BI tool]
    SCH[dbt scheduler or a simple orchestrator] -. runs .-> DBT
```

Choices and reasons:

- **Buy ingestion.**
  Writing and maintaining SaaS connectors is undifferentiated work a small team cannot afford.
- **One warehouse, no lake.**
  Data is structured and small, and one engine means one security model and one bill.
- **dbt for everything after load.**
  Version control, tests and documentation from day one cost little and prevent the "SQL in the BI tool" trap.
- **No streaming, no catalog product, no reverse ETL yet.**
  Each adds a system to operate before there is a need; dbt docs serve as the catalog.

What it costs: vendor bills scale with volume (rows synced, credits), and the warehouse holds the only copy of everything.
The exit plan is cheap because data is small: keep raw schemas and dbt code, and either could be moved.

### Reference architecture 2: mid-size company

Context: a few hundred to a few thousand employees, a central data team of 5 to 30 with some embedded analysts, dozens of sources including high-volume operational databases, ML in production, data in the tens to hundreds of TB.

```mermaid
flowchart LR
    DB[Operational databases] --> CDC[CDC: Debezium and Kafka]
    SaaS[SaaS tools] --> ELT[Managed ELT]
    EV[Events] --> K[Kafka or a managed stream]
    CDC --> LH[Object storage with open tables: bronze]
    K --> LH
    ELT --> WH[Cloud warehouse]
    LH --> SPK[Spark jobs: silver]
    SPK --> LH2[Silver and gold open tables]
    LH2 --> WH
    WH --> DBT[dbt marts and tests]
    DBT --> SEM[Semantic layer]
    SEM --> BI[BI]
    DBT --> RETL[Reverse ETL to CRM and marketing]
    LH2 --> ML[ML training and features]
    ORC[Orchestrator: Airflow or Dagster] -. schedules and backfills .-> SPK
    ORC -.-> DBT
    CAT[Catalog, lineage, access policies] -. governs .-> LH2
    CAT -.-> WH
    OBS[Data observability] -. monitors .-> DBT
```

What it adds and why:

- **CDC** because full extracts of large operational tables no longer finish in the batch window and miss deletes; see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).
- **An object-store tier with open tables** for raw history, high-volume events and ML, read by the warehouse rather than copied into it; see [Lakehouse Architecture](04-Lakehouse-Architecture.md).
- **A real orchestrator** because dependencies now cross tools (Spark, dbt, reverse ETL, ML) and backfills must be routine.
- **Catalog, lineage and access policies** because no single person knows every dataset any more.
- **Observability and contracts** because silent breakage now affects many consumers.
- **Semantic layer and reverse ETL** because metrics must agree across tools and operational teams want warehouse data in their own systems; see [Reverse ETL and Operational Analytics](10-Reverse-ETL-and-Operational-Analytics.md).

### Reference architecture 3: enterprise

Context: many business units or domains, regulated data, several clouds or regions, hundreds of data producers, thousands of consumers.

```mermaid
flowchart TB
    subgraph Domains[Domain teams own data products]
        D1[Domain A pipelines]
        D2[Domain B pipelines]
        D3[Domain C pipelines]
    end
    subgraph Platform[Shared self-serve platform]
        ING[Ingestion services: CDC, connectors, streaming platform]
        STO[Object storage per region with open table formats]
        CAT[One catalog of record per table: access policies, lineage, classification]
        ENG[Engines: Spark, SQL warehouse, Trino, streaming, ML]
        ORC[Orchestration and CI templates]
        OBS[Observability, FinOps and cost attribution]
    end
    subgraph Serve[Serving]
        BI[BI and semantic layer]
        SH[Data sharing with partners]
        APP[Operational apps and reverse ETL]
        MLS[ML platform and feature store]
    end
    Domains --> Platform
    Platform --> Serve
```

What changes at this scale:

- **Ownership moves to domains** on a shared platform, the pattern described in [Data Mesh](07-Data-Mesh.md).
- **Open tables and one catalog of record** let several engines and business units share data without copies, and keep engine choice reversible.
- **Governance is centralized in policy and decentralized in execution**: classification, residency, retention and access rules are enforced by the platform everywhere.
- **Streaming is a platform service** rather than a project.
- **Cost attribution** by domain, workload and product becomes a first-class requirement; see [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).
- **External sharing and clean rooms** replace file exports to partners; see [Data Sharing and Multi Tenancy](13-Data-Sharing-and-Multi-Tenancy.md).

### Integration points and failure boundaries

Each arrow in the diagrams is an integration point, and each is where failures cross from one system to the next.
A failure boundary is an integration point designed so that a failure on one side does not silently corrupt the other.

| Boundary | Typical failure | Control at the boundary |
| :--- | :--- | :--- |
| Source to ingestion | Schema change, API rate limit, deleted rows missed | Schema contracts, CDC instead of snapshots, alerts on connector errors |
| Ingestion to raw storage | Duplicates on retry, partial loads | Idempotent writes keyed on source ids or offsets, atomic commits |
| Raw to modeled | Bad data propagating into many models | Tests on staging models, quarantine of invalid rows, write-audit-publish |
| Orchestrator to everything | Scheduler down, missed runs, overlapping runs | Idempotent, interval-based tasks that can be rerun or backfilled |
| Modeled to serving | Metric definitions diverging across tools | One semantic layer or metrics layer, tested definitions |
| Serving to operational systems | Wrong data written into a CRM, rate-limit storms | Diff-based syncs, row-level validation, dry runs, kill switch |
| Any layer to governance | Policy enforced in one engine but bypassed in another | Policies in the catalog, storage access only through vended credentials |

The principle is from [Data Architecture Principles](01-Data-Architecture-Principles.md): loose coupling through explicit interfaces, and planning for failure by making every write idempotent and every publish gated; see [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md).

### Build versus buy

| Factor | Favors buying | Favors building |
| :--- | :--- | :--- |
| Differentiation | Commodity capability (SaaS connectors, warehouse operations) | Encodes your business or is a competitive advantage |
| Cost curve | Vendor price is below your fully loaded maintenance cost | Vendor price scales with volume faster than value |
| Team | Small team, no operations capacity | Strong platform team that already runs similar systems |
| Time to value | Needed this quarter | Long horizon, stable requirements |
| Exit cost | Data and logic stay portable (open formats, SQL in git) | Vendor holds data or logic in a proprietary form |
| Compliance | Vendor has the certifications you need | Data cannot leave your accounts or regions |

The most common mistake is to compare a vendor's invoice with the build cost of version one, ignoring maintenance: connectors break when APIs change, upgrades need testing, and on-call is a real cost.
The second is to ignore the exit: a tool that stores your transformation logic in a proprietary UI is a one-way door, whatever its price.

## Worked examples

### Example 1: build versus buy for 20 connectors

A team needs 20 SaaS and database connectors.
The inputs below are assumptions to vary, not vendor quotes: 10 engineer-days to build each connector, 1.5 days per connector per month to maintain it, a fully loaded engineer cost of 1,000 USD per day, and a managed service at 6,000 USD per month plus 2 days per month of administration.
Run in the `duckdb` CLI (v2.0.1):

```sql
CREATE TABLE a AS SELECT
  20   AS connectors,
  10   AS build_days_per_connector,
  1.5  AS maint_days_per_connector_month,
  1000 AS engineer_cost_per_day,
  6000 AS vendor_cost_per_month,
  2    AS vendor_admin_days_per_month;

SELECT horizon_months,
       connectors * build_days_per_connector * engineer_cost_per_day
         + horizon_months * connectors * maint_days_per_connector_month * engineer_cost_per_day AS build_usd,
       horizon_months * (vendor_cost_per_month + vendor_admin_days_per_month * engineer_cost_per_day) AS buy_usd,
       connectors * build_days_per_connector
         + horizon_months * connectors * maint_days_per_connector_month AS build_engineer_days
FROM a, (SELECT unnest([12, 36]) AS horizon_months)
ORDER BY horizon_months;
```

| horizon_months | build_usd | buy_usd | build_engineer_days |
| ---: | ---: | ---: | ---: |
| 12 | 560000.0 | 96000 | 560.0 |
| 36 | 1280000.0 | 288000 | 1280.0 |

```sql
SELECT ROUND((connectors * build_days_per_connector * engineer_cost_per_day
        + 36 * connectors * maint_days_per_connector_month * engineer_cost_per_day) / 36.0
        - vendor_admin_days_per_month * engineer_cost_per_day) AS breakeven_vendor_usd_per_month
FROM a;
```

| breakeven_vendor_usd_per_month |
| ---: |
| 33556.0 |

Maintenance dominates: 1.5 days per connector per month across 20 connectors is 30 engineer-days a month, about one and a half engineers doing nothing but keeping connectors alive.
Under these assumptions buying wins until the vendor charges about 33,600 USD per month, so the decision is robust to large price changes.
It flips when volume-based pricing grows with data (a high-volume CDC feed can cost far more than a SaaS connector), when maintenance is lower than assumed because sources rarely change, or when the team already runs a connector framework; the model makes those conversations concrete.

### Example 2: choosing a reference architecture

A 60-person B2B SaaS company has a Postgres product database (300 GB), Salesforce, Stripe and a product analytics SDK.
Two analysts and one data engineer serve leadership dashboards and a weekly churn model built in Python.

- The startup architecture fits: managed ELT for Salesforce, Stripe and the SDK, and either managed ELT or a CDC-based managed connector for Postgres.
- One cloud warehouse holds raw and modeled data; dbt builds staging and marts with tests; the dbt scheduler runs hourly.
- The churn model reads a mart from the warehouse through its Python client; at this size an export is cheaper than a lakehouse.
- Deferred, with a trigger for each: CDC infrastructure when Postgres full syncs exceed the window, an orchestrator when non-dbt steps appear, reverse ETL when sales asks for scores in Salesforce.

### Example 3: tracing a failure across boundaries

A Monday revenue dashboard shows a 30% drop.

- The serving boundary is fine: the semantic layer metric definition has not changed.
- The modeled boundary should have caught it: a volume test on the orders staging model would have failed, but only a not-null test existed.
- The cause is at ingestion: the CRM connector started skipping a renamed field on Friday, so orders lost their region and were dropped by an inner join in the mart.
- Fixes, one per boundary: a schema-change alert at ingestion, a row-count reconciliation between staging and source, and a left join with an explicit "unknown region" member in the mart so missing dimensions are visible rather than silently filtered.

## Pitfalls

- Copying an enterprise reference architecture into a startup, so three engineers operate Kafka, Spark, a catalog and two orchestrators for 200 GB of data.
- Staying on the startup architecture after the triggers have fired, so full syncs miss their window and every pipeline lives in the BI tool.
- Treating the warehouse as the integration bus for operational systems without rate limits or validation on reverse ETL.
- Comparing vendor price with build cost of version one, ignoring years of maintenance and on-call.
- Buying tools whose logic lives only in a proprietary UI, which makes leaving a migration project.
- Leaving boundaries unguarded: no contracts at ingestion, no tests between raw and modeled, no publish gate before serving.
- Adding a tool per problem without an owner for each, until nobody understands the whole stack.

## Interview questions

> [!question]- arch-mds-layers | Name the layers of a reference data architecture and the job of each.
> Ingestion moves data in, storage holds it, transformation models it, orchestration runs and backfills the work, serving delivers it, and governance controls access and knowledge of what exists.
> Observability cuts across all of them to detect wrong, late or missing data.

> [!question]- arch-mds-startup | What is the right data stack for a 50-person startup, and what do you deliberately leave out?
> Managed ELT, one cloud warehouse, dbt with tests, a simple scheduler and a BI tool.
> Leave out streaming, a lake, a catalog product and reverse ETL until a concrete trigger appears.

> [!question]- arch-mds-midsize-triggers | What triggers the move from a startup stack to a mid-size stack?
> Full extracts that no longer fit the window or miss deletes, high-volume events or ML that need cheap raw storage, dependencies that cross tools, and too many datasets for anyone to know.
> Each trigger justifies one addition: CDC, an object-store tier, an orchestrator, a catalog.

> [!question]- arch-mds-failure-boundary | What is a failure boundary and what belongs at one?
> An integration point designed so a failure on one side cannot silently corrupt the other.
> It needs a contract or check, an idempotent write and a gate before publication.

> [!question]- arch-mds-build-buy | How do you decide build versus buy for a layer?
> Compare total cost over a multi-year horizon including maintenance and on-call, weigh differentiation and team capacity, and price the exit.
> Buy commodity capabilities; build what encodes the business or where vendor cost scales faster than value.

> [!question]- arch-mds-connector-maintenance | Why do build-versus-buy analyses for connectors usually favor buying?
> Maintenance dominates: APIs change, schemas drift and incidents recur for every connector.
> At a day or two per connector per month, twenty connectors consume one to two engineers indefinitely.

> [!question]- arch-mds-enterprise | What does an enterprise reference architecture add over a mid-size one?
> Domain ownership on a shared self-serve platform, open tables with one catalog of record read by several engines, streaming as a platform service, policy-based governance and cost attribution.
> External data sharing replaces file exports.

## Further reading

- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapters 3 and 4 - architecture principles and choosing technologies, including build versus buy.
- [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) - presenting a reference architecture in a design interview.
- [Data Engineering Tools Landscape](../19-Resources/09-Data-Engineering-Tools-Landscape.md) - tools per layer.
- [Case Study: Warehouse Migration to the Cloud](../17-System-Design/10-Case-Study-Warehouse-Migration-to-the-Cloud.md) - moving between reference architectures.
