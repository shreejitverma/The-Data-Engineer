---
type: concept
track: [analytics, pipelines]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 1
aliases: [AE, Analytics engineer, ADLC, ELT]
sources: [Claire Carroll - What is analytics engineering? dbt Labs blog 2019-03-26 https://www.getdbt.com/blog/what-is-analytics-engineering, dbt Labs - What should a data analytics workflow look like (ADLC) 2025-04-02 https://www.getdbt.com/blog/what-should-a-data-analytics-workflow-look-like, Tristan Handy - The Analytics Development Lifecycle whitepaper https://www.getdbt.com/resources/the-analytics-development-lifecycle, dbt documentation - dbt licensing (checked 2026-12-06) https://docs.getdbt.com/docs/dbt-licensing, dbt Labs blog - dbt v2 is GA 2026-09-16 https://docs.getdbt.com/blog/dbt-v2-is-ga, Fivetran press release - Fivetran and dbt Labs complete merger 2026-06-01, Reis and Housley - Fundamentals of Data Engineering ch. 8]
---

# Analytics Engineering Overview

## TL;DR

- Analytics engineering applies software engineering practice (version control, code review, tests, CI and deployment environments) to the SQL that turns raw warehouse data into trusted, documented models.
- The role exists because ELT moved transformation into the warehouse, where it is written in SQL by people close to the business, and that SQL needs the same discipline as application code.
- The analytics engineer owns the layer between raw loaded data and the people who consume it: staging, business logic, marts, metric definitions and their tests.
- The Analytics Development Lifecycle (ADLC) from dbt Labs names eight stages: plan, develop, test, deploy, operate, observe, discover and analyze.
- The core toolchain is a cloud warehouse or lakehouse, a managed loader, a transformation framework (dbt, SQLMesh or Dataform), an orchestrator, a semantic layer and BI.
- The hard problems are not SQL syntax: they are grain, metric consistency, change management and knowing when a model is wrong.

## Learning objectives

- Define analytics engineering and place it between data engineering and analysis.
- Explain ELT, why transformation moved into the warehouse, and what that move costs.
- Describe the analytics development lifecycle stage by stage, with the artifact each stage produces.
- Identify the core tools and practices, and say which problem each one solves.

## Core concepts

### Why a separate discipline appeared

Before about 2015, transformation lived in ETL tools (Informatica, SSIS, Talend) or in Hadoop jobs owned by engineers.
Analysts received finished tables, and every change to business logic went through an engineering queue.
Two shifts broke that model.

1. Cloud warehouses (Redshift from 2012, then BigQuery and Snowflake, which separated storage from compute) made it cheap to land raw data first and transform later with elastic compute.
2. Managed connectors (Fivetran, Stitch, later Airbyte) turned extraction and loading into a commodity, so most companies stopped writing their own loaders for SaaS sources.

Once raw data sat in the warehouse and transformation was plain SQL, the people who understood the business could write the transformations themselves.
What they lacked was engineering discipline: SQL lived in BI tools, in scheduled queries and in notebooks, untested and duplicated.
Claire Carroll's 2019 dbt Labs post named the role that fills that gap: analytics engineers "provide clean data sets to end users", and the role "bridges the gap between data engineering and analysis".

### ETL versus ELT

```mermaid
flowchart LR
    subgraph ETL
        S1[Sources] --> T1[Transform on an ETL server] --> W1[Warehouse holds only modeled data]
    end
    subgraph ELT
        S2[Sources] --> L2[Load raw as-is] --> W2[Warehouse holds raw and modeled data]
        W2 --> T2[Transform in SQL inside the warehouse] --> W2
    end
```

| Aspect | ETL | ELT |
| :--- | :--- | :--- |
| Where transformation runs | A separate engine before load | The warehouse or lakehouse engine after load |
| Raw data retained | Usually not | Yes, so models can be rebuilt from history |
| Language | Tool-specific GUI or code | SQL, sometimes Python |
| Who changes logic | Engineers | Analytics engineers and analysts |
| Reprocessing after a logic change | Re-extract from sources | Rebuild from raw tables already loaded |
| Main cost | Engineering time and ETL licences | Warehouse compute and storage |

ELT wins on agility because a logic change is a pull request and a rebuild, not a re-extraction.
It costs warehouse compute: every rebuild is billed, so careless full rebuilds of large models are a real line item (see [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md)).
It also puts raw, possibly sensitive data in the warehouse, which moves PII controls into the warehouse (see [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md)).
ETL still makes sense when data must be filtered or anonymized before it may land, or when the target cannot run heavy transformations.
Most real platforms are hybrid: streaming or Spark jobs clean and conform high-volume data, then ELT models build the business layer on top.

### Where the analytics engineer sits

```mermaid
flowchart LR
    DE[Data engineer: ingestion, platform, infrastructure, streaming] --> RAW[(Raw and staged data)]
    RAW --> AE[Analytics engineer: models, tests, docs, metrics]
    AE --> MARTS[(Marts and semantic layer)]
    MARTS --> DA[Analyst and data scientist: questions, analysis, experiments]
    MARTS --> BI[BI, reverse ETL, ML features]
```

| Role | Owns | Typical outputs |
| :--- | :--- | :--- |
| Data engineer | Ingestion, storage, compute platform, orchestration, streaming, reliability of pipelines | Connectors, CDC pipelines, lake and warehouse infrastructure, platform tooling |
| Analytics engineer | Transformation from raw to business-ready, metric definitions, model tests and documentation | dbt or SQLMesh projects, marts, semantic models, data tests |
| Data analyst | Answering business questions with data | Analyses, dashboards, recommendations |

The boundaries blur by company size.
In a ten-person data team one person may do all three; at scale, platform data engineers provide the paved road (ingestion, CI templates, warehouse governance) and analytics engineers work inside domain teams.
The [Roles, Teams and the Modern Data Stack](../01-Foundations/02-Roles-Teams-and-the-Modern-Data-Stack.md) note covers team topologies.

### The Analytics Development Lifecycle

dbt Labs published the ADLC (a whitepaper by Tristan Handy, summarised in an April 2025 post) as the analytics analogue of the software development lifecycle.
It is a loop, not a waterfall: insight from analysis feeds the next plan.

```mermaid
flowchart LR
    P[Plan] --> D[Develop] --> T[Test] --> DP[Deploy] --> O[Operate] --> OB[Observe] --> DI[Discover] --> A[Analyze] --> P
```

| Stage | Question it answers | Concrete artifact |
| :--- | :--- | :--- |
| Plan | What do stakeholders need, and what breaks downstream if we change this? | Requirements, grain and metric definitions, impact analysis from lineage |
| Develop | How do we express the logic? | Version-controlled SQL models in a branch |
| Test | Is the logic right and is the data sound? | Unit tests, data tests, contracts, CI build |
| Deploy | How does the change reach production safely? | Merged pull request, automated deployment job |
| Operate | Is the system running? | Scheduled jobs, on-call runbooks, incident process |
| Observe | Is the data fresh and correct right now? | Freshness checks, anomaly alerts, test results over time |
| Discover | Can users find the right asset? | Catalog, documentation site, certified models |
| Analyze | What does the data say? | Dashboards, analyses, decisions that feed the next plan |

The value of naming the stages is that each has an owner and a tool, and gaps become visible: many teams develop and deploy well but have no "observe" stage, so they learn about broken data from executives.

### Practices that define the discipline

- **Everything as code.**
  Models, tests, documentation and metric definitions live in Git and change through pull requests.
- **Modularity.**
  Logic is written once in a model and referenced, never copied into the next query; [dbt Fundamentals](02-dbt-Fundamentals.md) shows how `ref` builds the dependency graph.
- **Layering.**
  Source-conformed staging models feed business-conformed marts; see [dbt Project Structure and Best Practices](05-dbt-Project-Structure-and-Best-Practices.md).
- **Testing.**
  Assertions on data (uniqueness, not null, referential integrity) and on logic (unit tests with fixed inputs); see [dbt Testing and Documentation](04-dbt-Testing-and-Documentation.md).
- **Environments.**
  Each developer and each CI run builds into its own schema, so production is only changed by a deployment.
- **Documentation and lineage.**
  Descriptions sit next to code and generate a browsable catalog with a DAG.
- **One definition per metric.**
  Revenue is defined once, in a semantic layer or a governed mart, not in each dashboard; see [Semantic Layer and Metrics](06-Semantic-Layer-and-Metrics.md).

### The toolchain

| Layer | Problem it solves | Examples |
| :--- | :--- | :--- |
| Storage and compute | Cheap storage, elastic SQL compute | Snowflake, BigQuery, Databricks SQL, Redshift, DuckDB for local work |
| Extract and load | Commodity connectors for SaaS and databases | Fivetran, Airbyte, dlt, cloud-native CDC; see [Managed ELT and Connector Frameworks](../07-Ingestion-and-Integration/07-Managed-ELT-and-Connector-Frameworks.md) |
| Transformation framework | Dependency graph, materialization, tests, environments | dbt, SQLMesh, Dataform; see [SQLMesh and Transformation Alternatives](07-SQLMesh-and-Transformation-Alternatives.md) |
| Orchestration | Run order across tools, retries, schedules | Airflow, Dagster, dbt platform jobs; see [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |
| Semantic layer | One definition per metric across consumers | dbt Semantic Layer (MetricFlow), Cube, LookML |
| BI and activation | Consumption | Looker, Tableau, Power BI, Superset; reverse ETL |
| Quality and observability | Detect bad data before consumers do | dbt tests, Great Expectations, observability platforms; see [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) |

### State of the tooling in late 2026

Vendor facts move fast in this space, so date them.

- dbt Labs and Fivetran completed an all-stock merger on 2026-06-01 (announced 2025-10-13), putting the most common loader and the most common transformation framework in one company.
- The Rust-based dbt Fusion engine reached general availability on 2026-09-16 under the name dbt, as dbt v2.
  dbt v2 is proprietary but free to use, `dbt-oss` is the Apache 2.0 distribution of the v2 engine, and dbt Core v1 remains Apache 2.0 and supported (dbt licensing page, checked 2026-12-06).
- dbt v2 adds parse-time validation and SQL static analysis, which catches column and type errors before a query reaches the warehouse; [dbt Fundamentals](02-dbt-Fundamentals.md) covers what changes for a project.

The practical point for an interview: know the concepts (DAG, materializations, tests, environments, metric governance) independently of any one tool, because the vendor map changes every year.

### What makes the job hard

- **Grain.**
  Every model must have a stated grain (one row per what?), and most metric bugs are a join that silently changed it; [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) is the foundation.
- **Definitions.**
  "Active user" or "revenue" have several defensible definitions; the work is getting one agreed and encoded.
- **Change management.**
  A renamed column in a mart breaks dashboards nobody told you about; contracts, versions and lineage exist for this.
- **Silent wrongness.**
  A model that runs green but double-counts is worse than one that fails, which is why tests assert properties of the data, not just that SQL executed.
- **Cost.**
  Every model runs on metered compute, so materialization and incremental strategy are cost decisions as well as latency decisions.

## Worked examples

### Example 1: from ad hoc SQL to a modeled asset

A finance analyst has a 200-line query in a BI tool that computes monthly net revenue, with the refund logic copied into three other dashboards.
The analytics engineering treatment, stage by stage:

1. **Plan.**
   Agree the definition with finance: net revenue is completed order value minus refunds, recognised on order date, in USD at the daily rate.
   State the grain of the output: one row per order.
2. **Develop.**
   Split the query into staging models (`stg_shop__orders`, `stg_shop__refunds`, `stg_fx__rates`), an intermediate model that converts currency, and a mart `fct_orders` with a `net_amount_usd` column.
3. **Test.**
   Add `unique` and `not_null` on `order_id`, a `relationships` test from orders to customers, and a unit test that a fully refunded order nets to zero.
4. **Deploy.**
   Open a pull request; CI builds only the changed models and their children in a throwaway schema and runs the tests; a reviewer approves; the merge triggers the production job.
5. **Operate and observe.**
   The production job runs hourly; a freshness check on the orders source alerts if the loader stalls.
6. **Discover.**
   The mart and its columns are documented and appear in the catalog, so the next analyst finds `fct_orders` instead of writing a new query.
7. **Analyze.**
   The four dashboards now select from `fct_orders`, or better, from a `net_revenue` metric in the semantic layer, so they cannot disagree.

### Example 2: deciding ETL or ELT for a source

A healthcare company ingests clinical events containing patient identifiers.
Policy forbids raw identifiers in the analytics warehouse.

- Pure ELT would land identifiers in the warehouse and violates policy, even if a staging model hashes them later.
- The right design tokenizes or hashes identifiers in the ingestion layer (ETL for that one concern), lands the de-identified data, and does everything else as ELT in SQL.

The general rule: transform before load only for what must never land (privacy, contractual restrictions, volume reduction you cannot afford to store), and transform after load for business logic, which changes often.

### Example 3: sizing the job in a mid-size company

Consider a company with 40 source systems, three business domains (finance, growth, product) and a few hundred models.
A defensible split of ownership:

- Platform data engineers own ingestion, the warehouse, orchestration and the CI templates every project reuses.
- One analytics engineer or more per domain owns that domain's marts, tests and metric definitions.
- Analysts and data scientists consume marts and contribute models through pull requests that the domain's analytics engineer reviews.

The number of analytics engineers follows the number of distinct domains and definitions to govern, not data volume, because volume is the platform's problem and definitions are the analytics engineer's.

## Pitfalls

- Treating analytics engineering as "writing dbt models" and skipping planning, so the team ships tidy SQL that encodes the wrong definition.
- Letting business logic leak back into BI tools, which recreates the metric drift the discipline was meant to remove.
- Landing raw PII in the warehouse because "ELT means load everything", without a masking or tokenization plan.
- Rebuilding every model in full on every run because it is simple, then discovering the warehouse bill.
- No observe stage: tests run in CI but nothing checks freshness or volume in production.
- Copying a model to change one column instead of referencing it, which forks the logic.
- Choosing tools before agreeing on layering, naming and ownership; the tool will not supply the conventions.
- Binding interview answers to one vendor's feature names, which date quickly.

## Interview questions

> [!question]- ae-overview-definition | What is analytics engineering, in one sentence, and why did it emerge?
> It is the practice of building tested, documented, version-controlled data models that turn raw warehouse data into trusted datasets for analysis.
> It emerged when cloud warehouses and managed loaders made ELT cheap, which moved transformation into SQL written close to the business and created a need for engineering discipline around that SQL.

> [!question]- ae-overview-elt-tradeoff | What does ELT buy you over ETL, and what does it cost?
> It buys agility: raw data is retained, so a logic change is a code change and a rebuild rather than a re-extraction.
> It costs warehouse compute on every rebuild and puts raw, possibly sensitive data inside the warehouse.

> [!question]- ae-overview-when-etl | When would you still transform before loading?
> When data must not land in raw form, such as identifiers that policy forbids in the warehouse, or when volume reduction before landing is required for cost.
> Keep that pre-load step narrow and do business logic after load, where it changes cheaply.

> [!question]- ae-overview-role-boundary | How do the data engineer, analytics engineer and analyst roles divide the work?
> Data engineers own ingestion, storage, compute and pipeline reliability.
> Analytics engineers own transformation from raw to business-ready models, their tests, documentation and metric definitions.
> Analysts own answering business questions with those models.

> [!question]- ae-overview-adlc | Name the ADLC stages and the stage most teams neglect.
> Plan, develop, test, deploy, operate, observe, discover and analyze.
> Observe is most often missing: tests run in CI, but nothing watches freshness and volume in production, so consumers find the breakage first.

> [!question]- ae-overview-silent-wrongness | Why is a model that runs successfully but double-counts worse than one that fails?
> A failure is visible and stops downstream use, while a silent error flows into decisions.
> That is why analytics engineering asserts properties of the output data (uniqueness at the stated grain, referential integrity) instead of trusting that SQL executed.

> [!question]- ae-overview-metric-drift | Four dashboards show four different revenue numbers. What is the analytics engineering fix?
> Agree one definition with the owner, encode it once in a governed model or semantic-layer metric, and point every dashboard at it.
> Fixing each dashboard's SQL separately leaves four copies that will drift again.

> [!question]- ae-overview-vendor-state | What changed in the dbt ecosystem in 2026 that an interviewer might probe?
> Fivetran and dbt Labs completed their merger on 2026-06-01, and the Rust Fusion engine became generally available as dbt v2 on 2026-09-16.
> dbt v2 is free but proprietary, while dbt-oss and dbt Core v1 are Apache 2.0, so licensing is now a selection criterion.

## Further reading

- Claire Carroll, [What is analytics engineering?](https://www.getdbt.com/blog/what-is-analytics-engineering), dbt Labs, 2019 - the post that named the role.
- dbt Labs, [The Analytics Development Lifecycle](https://www.getdbt.com/resources/the-analytics-development-lifecycle) - the ADLC whitepaper.
- dbt Labs, [dbt licensing](https://docs.getdbt.com/docs/dbt-licensing) - current licence of dbt v2, dbt-oss and dbt Core v1.
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering*, ch. 8 (queries, modeling and transformation).
- [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) - the upstream lifecycle this one plugs into.
- [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) - where the transformation layer sits in a full platform.
