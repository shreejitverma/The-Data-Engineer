---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 1.5
aliases: [Modern data stack, MDS, Data team topologies]
sources: [Reis and Housley - Fundamentals of Data Engineering (O'Reilly 2022) ch. 1, Skelton and Pais - Team Topologies (IT Revolution 2019), Zhamak Dehghani - How to Move Beyond a Monolithic Data Lake to a Distributed Data Mesh (martinfowler.com 2019), Michael Kaminsky - The Analytics Engineer (2019), dbt Labs - What is analytics engineering https://www.getdbt.com/what-is-analytics-engineering, Fivetran press release - Fivetran signs agreement to acquire Census (2025-05-01), Fivetran press release - Fivetran and dbt Labs complete merger (2026-06-01) https://www.fivetran.com/press/fivetran-dbt-labs-complete-merger-to-create-the-data-infrastructure-for-trusted-ai-agents]
---

# Roles, Teams and the Modern Data Stack

## TL;DR

- Data roles are best separated by what each is accountable for: data engineers for reliable data movement and platforms, analytics engineers for tested business logic, platform engineers for the shared infrastructure, ML engineers for models in production, and analysts for answers and decisions.
- The modern data stack is a set of categories, not a product list: ingestion, storage and compute, transformation, orchestration, BI and semantic layer, reverse ETL, quality and observability, and catalog and governance.
- Each category exists because one specific job became cheap enough to buy as a managed service once cloud warehouses separated storage from compute.
- Vendors are consolidating categories back together (Fivetran bought Census in 2025 and merged with dbt Labs in June 2026), so design around categories and interfaces, not around one vendor's boundaries.
- Team topology is a trade-off between consistency (centralized), domain context (embedded) and both at a coordination cost (hub-and-spoke); most organizations move through all three as they grow.

## Learning objectives

- Distinguish data engineer, analytics engineer, platform engineer, ML engineer and data analyst responsibilities.
- Map the modern data stack categories to representative tools and explain why the category exists.
- Explain centralized, embedded and hub-and-spoke team topologies and their trade-offs.
- Identify the upstream and downstream stakeholders of a data team.

## Core concepts

### Roles by accountability, not by tool

Job titles vary between companies, and the same person may hold two roles in a small team.
The stable way to tell roles apart is to ask what each is paged for and what each would be blamed for.

| Role | Accountable for | Typical outputs | Main tools | Breaks when |
| :--- | :--- | :--- | :--- | :--- |
| Data engineer | Moving and preparing data reliably at scale | Ingestion and processing pipelines, raw and cleaned datasets, SLAs | Python, SQL, Spark, Kafka, Airflow or Dagster, table formats | A source changes, volume grows, a job fails silently |
| Analytics engineer | Business logic as tested, documented models | Fact and dimension tables, metric definitions, tests and docs | SQL, dbt or SQLMesh, the warehouse, a semantic layer | A metric means two things in two dashboards |
| Data platform engineer | Shared infrastructure that other data roles build on | Compute and storage platform, CI/CD, access control, cost guardrails | Terraform, Kubernetes, cloud IAM, warehouse administration | A team cannot self-serve, costs run away, a permission leaks |
| ML engineer | Models in production and their data dependencies | Training pipelines, feature pipelines, model serving and monitoring | Python, feature stores, MLflow-style registries, serving frameworks | Training and serving data diverge, a model drifts |
| Data analyst | Answers and decisions for the business | Analyses, dashboards, recommendations | SQL, BI tools, spreadsheets, notebooks | The question was the wrong one, or the data was |
| Data scientist | Inference, experiments and prediction | Experiment readouts, models, causal analyses | Python or R, statistics and ML libraries | The experiment design or the training data is flawed |

The analytics engineer is the youngest of these roles.
Michael Kaminsky described it in January 2019 and dbt Labs popularized it the same year, as the person who applies software engineering practice (version control, tests, code review, modularity) to the SQL that defines business metrics.
It exists because cloud warehouses made it practical to transform data with SQL inside the warehouse, which moved business logic out of data engineers' Python jobs and into a layer that analysts could own.

Reis and Housley add a useful split inside data engineering itself: type A engineers (abstraction) assemble managed tools and keep the architecture simple, while type B engineers (build) write custom systems where off-the-shelf tools do not scale or fit.
Early-stage companies need mostly type A work; companies whose data is the product need type B.

### Upstream and downstream stakeholders

A data team sits between producers it does not control and consumers it must satisfy.

```mermaid
flowchart LR
    subgraph Upstream
      SWE[Application engineers]
      SaaS[SaaS and vendor owners]
      Ops[Operations and finance systems]
    end
    subgraph Data team
      DE[Data engineering]
      AE[Analytics engineering]
      PE[Data platform]
    end
    subgraph Downstream
      AN[Analysts and BI users]
      DS[Data scientists and ML engineers]
      APP[Operational teams via reverse ETL]
      EXEC[Executives and regulators]
    end
    SWE -->|events and database changes| DE
    SaaS -->|APIs and exports| DE
    Ops -->|files and ledgers| DE
    DE --> AE
    PE -.platform.-> DE
    PE -.platform.-> AE
    AE --> AN
    AE --> APP
    DE --> DS
    AN --> EXEC
```

Upstream stakeholders change schemas, deploy on their own schedule and usually do not know a pipeline reads their tables.
The tools for managing them are [data contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md), schema-change review in their CI, and an agreed channel for announcing breaking changes.
Downstream stakeholders care about correctness, freshness and definitions.
The tools for managing them are [SLAs and SLOs](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md), a catalog with owners, and a semantic layer so a metric has one definition.
Security, legal and finance are stakeholders of every data team even when they consume nothing: they own access rules, retention, privacy obligations and the bill.

### The modern data stack as categories

The phrase "modern data stack" took hold in the late 2010s for a cloud-native, mostly managed and mostly SQL-centric architecture.
The enabling change was the cloud warehouse that separates storage from compute: loading raw data became cheap, so transformation moved after loading (ELT instead of ETL), and each remaining job could be bought as a service.

| Category | Problem it solves | Representative tools | Vault home |
| :--- | :--- | :--- | :--- |
| Ingestion and ELT | Hundreds of SaaS APIs and databases each need a maintained connector | Fivetran, Airbyte, dlt, Debezium for CDC | [Managed ELT and Connector Frameworks](../07-Ingestion-and-Integration/07-Managed-ELT-and-Connector-Frameworks.md) |
| Storage and compute | Elastic, separately scaled storage and query compute | Snowflake, BigQuery, Redshift, Databricks, Iceberg or Delta on object storage | [Lakehouse Architecture](../06-Data-Architecture/04-Lakehouse-Architecture.md) |
| Transformation | Business logic as versioned, tested SQL with dependency graphs | dbt, SQLMesh | [dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md) |
| Orchestration | Run jobs in dependency order with retries, backfills and alerts | Airflow, Dagster, Prefect | [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |
| BI and semantic layer | One definition of each metric, served to many tools | Looker, Tableau, Power BI, Superset, the dbt semantic layer, Cube | [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md) |
| Reverse ETL | Push modeled data into operational tools | Hightouch, Census (now part of Fivetran) | [Reverse ETL and Operational Analytics](../06-Data-Architecture/10-Reverse-ETL-and-Operational-Analytics.md) |
| Quality and observability | Detect broken, late or anomalous data before consumers do | dbt tests, Great Expectations, Soda, Monte Carlo | [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) |
| Catalog and governance | Find data, know its owner and lineage, control access | DataHub, OpenMetadata, Unity Catalog, Atlan | [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md) |
| Streaming | Sub-minute freshness and event-driven use cases | Kafka, Flink, Spark Structured Streaming, managed equivalents | [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) |

Three forces now reshape this map.
First, consolidation: Fivetran signed an agreement to acquire Census on 1 May 2025, and Fivetran and dbt Labs completed an all-stock merger on 1 June 2026, so ingestion, transformation and activation can come from one vendor.
Second, platforms such as Snowflake and Databricks absorb adjacent categories (ingestion connectors, notebooks, catalogs, ML), which trades vendor count for lock-in.
Third, open table formats let several engines share one copy of the data, which weakens the warehouse as the single center of the stack.
The practical consequence is to design around categories and their interfaces (SQL, Parquet and Iceberg, OpenLineage, standard APIs) so that replacing a vendor is a migration of one layer, not a rewrite.
[Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) shows complete assemblies and [Data Engineering Tools Landscape](../19-Resources/09-Data-Engineering-Tools-Landscape.md) lists tools per category.

### Team topologies

Where data people sit in the organization decides who they talk to every day, which decides what they get right.

```mermaid
flowchart TB
    subgraph Centralized
      C[Central data team] --> CA[Domain A]
      C --> CB[Domain B]
      C --> CC[Domain C]
    end
    subgraph Embedded
      EA[Domain A with its own data people]
      EB[Domain B with its own data people]
    end
    subgraph Hub and spoke
      H[Central platform and standards hub] --- SA[Domain A data people]
      H --- SB[Domain B data people]
      H --- SC[Domain C data people]
    end
```

| Topology | Strengths | Weaknesses | Fits when |
| :--- | :--- | :--- | :--- |
| Centralized | Consistent tooling, definitions and standards; easy to share knowledge and hire | A ticket queue far from domain context; becomes the bottleneck as demand grows | Small company, or a young data function establishing its foundations |
| Embedded (decentralized) | Deep domain knowledge, fast iteration, clear priorities set by the domain | Duplicated pipelines, divergent metric definitions, isolated engineers with weak career paths | Domains with very different data needs and strong local engineering |
| Hub-and-spoke (federated) | A central platform and standards with domain-aligned practitioners; consistency and context together | Dual reporting lines and the coordination cost of keeping hub and spokes aligned | Mid-size and large organizations; the usual end state |

Team Topologies (Skelton and Pais, 2019) gives the vocabulary for the hub: a platform team provides self-service capabilities that stream-aligned (domain) teams consume, and an enabling team coaches them on practices.
[Data Mesh](../06-Data-Architecture/07-Data-Mesh.md), introduced by Zhamak Dehghani in 2019, is the most decentralized form: domains own their data as products, on a self-serve platform, under federated governance.
It only works when domains have the engineering capacity to own data products, which is why many organizations adopt hub-and-spoke without calling it a mesh.

The hidden variable in every topology is ownership of definitions.
Whichever shape you pick, each important metric and dataset needs exactly one named owner, or the organization ends up with three revenue numbers.

## Worked examples

### Example 1: routing requests to the right role

A 300-person company has one of each role, and the following requests arrive in one week.
Routing them by accountability, not by who knows the tool, avoids both bottlenecks and gaps.

| Request | Owner | Why |
| :--- | :--- | :--- |
| "The Salesforce sync has been failing since the API version changed" | Data engineer | Source connectivity and ingestion reliability |
| "Finance and sales report different Q3 revenue" | Analytics engineer, with the metric's business owner | One metric, two definitions; the fix is a single tested model and a semantic-layer definition |
| "Our warehouse bill doubled this month" | Data platform engineer | Cost guardrails, workload attribution and warehouse sizing are platform concerns |
| "The churn model's offline AUC is great but production predictions are poor" | ML engineer, with the data engineer | Classic training-serving skew; the feature pipeline and the serving path must use the same logic |
| "Why did sign-ups drop on Tuesday?" | Data analyst | A question about the business, answered with existing data |
| "We need a new event for the checkout redesign" | Application engineers, with the data engineer reviewing the contract | Generation belongs upstream; the data team defines what it needs and how it will be validated |

The common failure is that every one of these lands on the data engineer because "it is data".
A team that routes by accountability can also see which role it is missing: if most tickets are definitional, hire an analytics engineer before a second data engineer.

### Example 2: choosing a topology as a company grows

A fintech company has a central data team of four engineers serving product, risk and marketing.
Ticket lead time has grown to three weeks, and the risk team has started building its own pipelines on a separate cloud account.

Reasoning through the options:

1. Staying centralized and hiring two more engineers shortens the queue briefly, but the work stays far from domain context and demand will grow again.
2. Fully embedding engineers in each domain fixes context, but risk would keep its separate stack, so regulators would see two lineage stories and finance would see two customer counts.
3. Hub-and-spoke keeps the central team as a platform hub that owns ingestion frameworks, the warehouse, CI/CD, access control and the core customer and account models, while one or two data people sit in each domain and own that domain's models and dashboards on the shared platform.

Option 3 fits: it fixes the lead time, folds risk's shadow pipelines back onto governed infrastructure, and keeps shared entities consistent.
Its cost is real and should be named in the proposal: domain data people report to domain leads but follow hub standards, so the hub needs explicit standards (naming, testing, review) and a regular forum, or the spokes drift into the embedded model's duplication.

### Example 3: a minimal stack for a 20-person startup

A startup with one data person, product data in PostgreSQL and a handful of SaaS tools needs weekly board metrics and a product dashboard.

- Ingestion: a managed connector for the SaaS tools and a scheduled incremental load from a PostgreSQL read replica, so the one engineer maintains no connector code.
- Storage and compute: one cloud warehouse with auto-suspend, because idle compute is the largest avoidable cost at this size.
- Transformation: dbt models with tests in Git, because the metric definitions are the asset that must survive the first hire's departure.
- Orchestration: the transformation tool's scheduler or a single cron-triggered job, because a full Airflow deployment is more infrastructure than the team can operate.
- Serving: one BI tool.

What it deliberately skips is as important: no streaming, no separate catalog, no reverse ETL and no observability product until a consumer needs them.
This is the type A, assemble-don't-build posture, and the categories it skipped are where the second and third hires will add capacity.

## Pitfalls

- Defining roles by tools ("the dbt person"), which breaks as soon as the tool changes and hides accountability gaps.
- Letting every data-related request default to the data engineer, which turns the role into a help desk and starves platform work.
- Buying one tool per category on day one, so a small team spends its time operating vendors instead of delivering data.
- Treating a vendor's product boundary as an architectural boundary, then discovering after an acquisition or price change that the interfaces were proprietary.
- Adopting data mesh vocabulary without domain engineering capacity or a self-serve platform, which produces decentralized chaos with new names.
- Embedding analysts or engineers in domains with no central standards, which yields duplicated pipelines and conflicting metrics.
- Leaving metric and dataset ownership implicit, so disagreements are resolved by whoever argues longest.
- Forgetting non-consuming stakeholders (security, legal, finance) until an audit, a privacy request or an invoice arrives.

## Interview questions

> [!question]- found-roles-de-vs-ae | What is the difference between a data engineer and an analytics engineer?
> The data engineer is accountable for moving and preparing data reliably at scale, including the pipelines and platforms.
> The analytics engineer is accountable for business logic expressed as tested, documented models and metrics, usually in SQL on the warehouse.

> [!question]- found-roles-ae-why | Why did the analytics engineer role appear around 2019?
> Cloud warehouses made it cheap to load raw data and transform it with SQL in place (ELT).
> That moved business logic into SQL that analysts could own, and tools like dbt brought software practices to it, so a role formed around that layer.

> [!question]- found-roles-mds-why-categories | Why should you design around modern data stack categories rather than specific vendors?
> Vendors merge, expand and reprice; Fivetran bought Census in 2025 and merged with dbt Labs in 2026.
> Designing to category interfaces such as SQL, open table formats and lineage standards keeps a vendor swap a one-layer migration.

> [!question]- found-roles-elt-enabler | What technical change made the modern data stack possible?
> Cloud warehouses that separate storage from compute and scale them independently.
> Loading raw data became cheap, so transformation moved after loading and each remaining job could be bought as a managed service.

> [!question]- found-roles-topologies | Compare centralized, embedded and hub-and-spoke data teams in one line each.
> Centralized gives consistency but becomes a bottleneck far from domain context.
> Embedded gives domain context but duplicates pipelines and diverges on definitions.
> Hub-and-spoke combines a central platform and standards with domain practitioners, at the cost of coordination and dual reporting.

> [!question]- found-roles-mesh-precondition | What must be true before data mesh can work?
> Domains must have the engineering capacity to own data products, and a self-serve platform plus federated governance must exist.
> Without them, decentralization produces duplicated, ungoverned pipelines.

> [!question]- found-roles-stakeholders | Who are a data team's upstream and downstream stakeholders?
> Upstream are producers such as application engineers, SaaS owners and operational systems, managed with contracts and change review.
> Downstream are analysts, data scientists, operational teams and executives, managed with SLAs, ownership and shared definitions; security, legal and finance are stakeholders of both.

> [!question]- found-roles-type-a-b | What are type A and type B data engineers?
> Type A (abstraction) engineers assemble managed tools and keep architecture simple.
> Type B (build) engineers write custom systems where off-the-shelf tools do not scale or fit, which matters most where data is the product.

> [!question]- found-roles-metric-conflict | Finance and sales report different revenue. Whose problem is it and what is the fix?
> It is a definition problem owned by the analytics engineer together with the metric's business owner.
> The fix is one named, tested model and a single semantic-layer definition, with the losing definitions deprecated.

## Further reading

- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapter 1 - roles, type A and type B engineers, and stakeholders.
- Matthew Skelton and Manuel Pais, *Team Topologies* (IT Revolution, 2019) - stream-aligned, platform and enabling teams.
- Zhamak Dehghani, "How to Move Beyond a Monolithic Data Lake to a Distributed Data Mesh" (martinfowler.com, 2019) - the original data mesh essay.
- dbt Labs, [What is analytics engineering?](https://www.getdbt.com/what-is-analytics-engineering) - the role as its main promoter defines it.
- [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) and [Data Engineering Tools Landscape](../19-Resources/09-Data-Engineering-Tools-Landscape.md) - complete stacks and tools per category.
- [Behavioral Interviews for Data Engineers](../18-Interview-Prep/08-Behavioral-Interviews-for-Data-Engineers.md) - stakeholder and ownership stories interviewers probe.

## Related in the library

- [TDE: Socio-Technical API Ownership, Conway's Law and Domain Boundary Antipatterns](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/22-API-Governance-at-Organizational-Scale/Socio-Technical-API-Ownership-Conways-Law-and-Domain-Boundary-Antipatterns.md) - Conway's law and ownership boundaries, the general theory behind data team topologies.
- [TDE: Engineering Leadership](https://github.com/shreejitverma/The-Distinguished-Engineer/tree/main/09-Engineering-Leadership) - technical writing, RFCs and code review practice for leading a data team.
