---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 2
aliases: [DE lifecycle, Data lifecycle, Undercurrents]
sources: [Reis and Housley - Fundamentals of Data Engineering (O'Reilly 2022) ch. 1-2, Joe Reis - The Data Engineering Lifecycle and Undercurrents 4 Years Later (2026-07-27) https://joereis.substack.com/p/the-data-engineering-lifecycle-and, Kleppmann - Designing Data-Intensive Applications ch. 1 and ch. 10-12, DuckDB documentation - Parquet export and hive partitioning https://duckdb.org/docs/stable/data/partitioning/partitioned_writes, Examples executed on DuckDB v2.0.1]
---

# Data Engineering Lifecycle

## TL;DR

- Data engineering is building and running the systems that take raw data from where it is produced to where people and programs can use it, reliably and at an acceptable cost.
- The lifecycle has five stages: generation, storage, ingestion, transformation and serving; storage is not a step in a line but the layer every other stage reads from and writes to.
- Six undercurrents cut across every stage: security, data management, DataOps, data architecture, orchestration and software engineering.
- The data engineer usually does not own generation (the source team does) or the final use (analysts, scientists, applications do), so most failures are contract failures at those two boundaries.
- A useful pipeline review walks each stage and asks who owns it, what its contract is, how it fails and what it costs.

## Learning objectives

- Describe the five lifecycle stages: generation, ingestion, storage, transformation and serving.
- Explain the undercurrents: security, data management, DataOps, architecture, orchestration and software engineering.
- Place a concrete pipeline onto the lifecycle and name the owner of each stage.
- Contrast data engineering with data science, analytics engineering and software engineering.

## Core concepts

### Why a lifecycle model at all

Tools change every few years: Hadoop gave way to cloud warehouses, which are now sharing the field with lakehouses on open table formats.
The questions a pipeline must answer do not change: where does the data come from, how does it move, where does it rest, how is it reshaped and who consumes it.
A lifecycle model gives those questions fixed names so a design review, an incident post-mortem or an interview answer can walk them in order and notice the stage nobody thought about.
The model used here comes from Reis and Housley's *Fundamentals of Data Engineering* (2022), which has become the common vocabulary in interviews and job descriptions.

```mermaid
flowchart LR
    G[Generation: source systems] --> I[Ingestion]
    I --> T[Transformation]
    T --> S[Serving]
    S --> A[Analytics and BI]
    S --> M[Machine learning]
    S --> R[Reverse ETL and applications]
    I -.writes.-> ST[(Storage)]
    T -.reads and writes.-> ST
    S -.reads.-> ST
    U[Undercurrents: security, data management, DataOps, architecture, orchestration, software engineering] -.apply to every stage.-> T
```

### Generation: source systems

Generation is where data is born: an OLTP database behind an application, a SaaS API, an event stream from mobile clients, IoT sensors, log files or a partner's daily file drop.
The data engineer rarely owns these systems, yet inherits all of their properties.
The properties that matter are:

- **Shape and schema.**
  Fixed relational schema, schemaless JSON, or files whose columns drift without warning.
- **Change pattern.**
  Append-only events, mutable rows that are updated in place, or hard deletes that leave no trace.
- **Rate and volume.**
  Rows per second, bytes per day, burstiness, and growth rate.
- **Access path.**
  Can you read the database's change log, must you poll an API with rate limits, or does someone push files to you?
- **Guarantees.**
  Ordering, duplicates, late arrivals and how the source signals deletes.

The most expensive mistake at this stage is assuming the source is stable.
A [data contract](../13-Data-Quality-and-Observability/04-Data-Contracts.md) turns those assumptions into an agreement the source team can break only deliberately.

### Ingestion

Ingestion moves data from sources into the data platform.
It is usually the most failure-prone stage because it crosses an ownership and network boundary.
The design choices are batch versus streaming, push versus pull, full versus incremental loads, and whether to capture changes from a database log ([Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md)).
Each choice trades freshness against cost and complexity; [Ingestion Patterns](../07-Ingestion-and-Integration/01-Ingestion-Patterns.md) owns the detail.
Two properties matter more than the tool: ingestion must be idempotent so a retry does not duplicate data ([Delivery Semantics and Idempotency](11-Delivery-Semantics-and-Idempotency.md)), and it should land data close to raw so later bugs can be fixed by replaying from it.

### Storage

Storage underlies every other stage, which is why the diagram draws it as a layer rather than a box in the line.
The decisions are the storage system (object storage, a warehouse, an OLTP or NoSQL database, a log such as Kafka), the format (row or columnar, open or proprietary), the layout (partitioning, clustering, file sizes) and the temperature (hot, warm, archive).
Storage choices set the cost floor of the whole platform: a well-partitioned Parquet table on object storage can be scanned for a fraction of the bytes of a poorly laid-out one.
[Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) and [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) own these topics.

### Transformation

Transformation turns raw data into something with business meaning: typed, deduplicated, joined, conformed to shared keys and aggregated.
It is where most business logic lives, so it is also where most silent errors live.
Typical layers are cleaning (types, nulls, deduplication), modeling (facts and dimensions, or entity tables) and aggregation (metrics).
The [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md) names those layers bronze, silver and gold.
Transformation is increasingly owned by analytics engineers writing SQL in dbt or SQLMesh, while data engineers own the engines and the frameworks it runs on; see [Analytics Engineering Overview](../11-Analytics-Engineering/01-Analytics-Engineering-Overview.md).

### Serving

Serving is the reason the pipeline exists.
The three classic consumers are:

- **Analytics.**
  Dashboards, ad hoc SQL and semantic-layer metrics, where the contract is correctness and freshness.
- **Machine learning.**
  Training sets and online features, where the contract adds point-in-time correctness so a model never trains on information from the future; see [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md).
- **Reverse ETL and applications.**
  Pushing modeled data back into operational tools such as a CRM, where the contract is the target system's API and rate limits; see [Reverse ETL and Operational Analytics](../06-Data-Architecture/10-Reverse-ETL-and-Operational-Analytics.md).

A dataset nobody queries is a cost with no return.
Usage metrics on served tables are the cheapest way to find pipelines to delete.

### The undercurrents

Undercurrents are concerns that are not a stage but apply to every stage.
A design that handles them in one stage only has a gap in the others.

| Undercurrent | What it means in each stage | Home note |
| :--- | :--- | :--- |
| Security | Least-privilege credentials for ingestion, encryption at rest in storage, column masking in serving | [Access Control and Row and Column Security](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md) |
| Data management | Governance, catalog, lineage, quality, retention and privacy across the whole flow | [Data Governance Fundamentals](../14-Governance-and-Security/01-Data-Governance-Fundamentals.md) |
| DataOps | Automated tests, CI/CD, monitoring and incident response for pipelines and data | [DataOps Principles](../15-DataOps-and-Infrastructure/01-DataOps-Principles.md) |
| Data architecture | The deliberate trade-offs that shape the whole platform, made reversible where possible | [Data Architecture Principles](../06-Data-Architecture/01-Data-Architecture-Principles.md) |
| Orchestration | Scheduling and dependency management that run the stages in the right order, with retries and backfills | [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |
| Software engineering | Version control, testing, code review, packaging and infrastructure as code for pipeline code | [Software Engineering for Data Engineers](../15-DataOps-and-Infrastructure/07-Software-Engineering-for-Data-Engineers.md) |

In a 2026 retrospective, Reis kept the five stages and six undercurrents unchanged and floated FinOps (cost management) as a possible seventh undercurrent, because cost now cuts across every stage the way security does.
Treat cost as a first-class review question even though the original list does not name it; [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) covers the mechanics.

### Data engineering and its neighbours

The roles overlap, so the useful distinction is what each one is accountable for.

| Discipline | Accountable for | Primary output |
| :--- | :--- | :--- |
| Software engineering | The application and its operational database | Features, services and the source data as a by-product |
| Data engineering | Moving, storing and preparing data reliably at scale | Pipelines, platforms, raw and cleaned datasets with SLAs |
| Analytics engineering | Business logic in tested, documented models | Modeled tables and metrics that analysts trust |
| Data science and ML | Inference, prediction and experiments | Models, analyses and decisions |

Data engineering sits between the first and the last two: upstream of it, data is a side effect of running a product; downstream, data is an input to decisions.
[Roles, Teams and the Modern Data Stack](02-Roles-Teams-and-the-Modern-Data-Stack.md) covers the roles and team shapes in detail.

## Worked examples

### Example 1: one pipeline, every stage, executed

A small order pipeline in DuckDB v2.0.1 shows what each stage does and where the decisions sit.
The source is an export from an orders table that is updated in place, so it contains several versions of some orders and one exact duplicate (order 1004).

```csv
order_id,customer_id,status,amount,updated_at
1001,c1,placed,40.00,2026-03-01 09:15:00
1002,c2,placed,25.50,2026-03-01 10:02:00
1001,c1,paid,40.00,2026-03-01 09:20:00
1003,c1,placed,12.00,2026-03-01 23:58:00
1002,c2,cancelled,25.50,2026-03-02 08:00:00
1004,c3,paid,99.90,2026-03-02 11:30:00
1003,c1,paid,12.00,2026-03-02 00:03:00
1004,c3,paid,99.90,2026-03-02 11:30:00
```

**Ingestion** lands the file with explicit types and two lineage columns, and changes nothing else:

```sql
CREATE TABLE raw_orders AS
SELECT *, 'orders_export.csv' AS _source_file, TIMESTAMP '2026-03-02 12:00:00' AS _ingested_at
FROM read_csv('orders_export.csv', header = true,
              columns = {'order_id':'INTEGER','customer_id':'VARCHAR','status':'VARCHAR',
                         'amount':'DECIMAL(10,2)','updated_at':'TIMESTAMP'});
SELECT count(*) AS raw_rows, count(DISTINCT order_id) AS distinct_orders FROM raw_orders;
```

| raw_rows | distinct_orders |
| ---: | ---: |
| 8 | 4 |

Eight rows describe four orders, which is normal for a mutable source and must not be "fixed" during ingestion: the raw history is what lets you rebuild later.

**Storage** writes the raw layer as Parquet, partitioned by load date, so each run can be replaced or replayed independently:

```sql
COPY (SELECT *, CAST(_ingested_at AS DATE) AS load_date FROM raw_orders)
TO 'raw_orders' (FORMAT parquet, PARTITION_BY (load_date), OVERWRITE_OR_IGNORE);
SELECT regexp_replace(file, '^.*raw_orders/', 'raw_orders/') AS file FROM glob('raw_orders/*/*.parquet');
```

| file |
| :--- |
| raw_orders/load_date=2026-03-02/data_0.parquet |

**Transformation** keeps the latest version of each order and then runs a quality gate before anything is served:

```sql
CREATE TABLE orders_current AS
SELECT order_id, customer_id, status, amount, updated_at
FROM read_parquet('raw_orders/*/*.parquet', hive_partitioning = true)
QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1;
SELECT * FROM orders_current ORDER BY order_id;
```

| order_id | customer_id | status | amount | updated_at |
| ---: | :--- | :--- | ---: | :--- |
| 1001 | c1 | paid | 40.00 | 2026-03-01 09:20:00 |
| 1002 | c2 | cancelled | 25.50 | 2026-03-02 08:00:00 |
| 1003 | c1 | paid | 12.00 | 2026-03-02 00:03:00 |
| 1004 | c3 | paid | 99.90 | 2026-03-02 11:30:00 |

```sql
SELECT count(*) AS rows, count(*) - count(DISTINCT order_id) AS duplicate_keys,
       count(*) FILTER (WHERE amount < 0) AS negative_amounts
FROM orders_current;
```

| rows | duplicate_keys | negative_amounts |
| ---: | ---: | ---: |
| 4 | 0 | 0 |

The two rows for order 1004 tie on `updated_at`, which is safe here only because they are identical; with real data the tiebreaker must be a unique column such as a log sequence number, as [Window Functions](../02-SQL/07-Window-Functions.md) explains.

**Serving** answers two different consumers from the same model:

```sql
-- Analytics: daily paid revenue
SELECT CAST(updated_at AS DATE) AS day, count(*) AS paid_orders, sum(amount) AS paid_revenue
FROM orders_current WHERE status = 'paid'
GROUP BY ALL ORDER BY day;
```

| day | paid_orders | paid_revenue |
| :--- | ---: | ---: |
| 2026-03-01 | 1 | 40.00 |
| 2026-03-02 | 2 | 111.90 |

```sql
-- Reverse ETL: customer attributes pushed to a CRM
SELECT customer_id, count(*) FILTER (WHERE status = 'paid') AS paid_orders,
       coalesce(sum(amount) FILTER (WHERE status = 'paid'), 0) AS lifetime_value
FROM orders_current GROUP BY customer_id ORDER BY customer_id;
```

| customer_id | paid_orders | lifetime_value |
| :--- | ---: | ---: |
| c1 | 2 | 52.00 |
| c2 | 0 | 0.00 |
| c3 | 1 | 99.90 |

Order 1003 was placed at 23:58 on 1 March and paid at 00:03 on 2 March, and this model counts it on 2 March because it dates revenue by the last update.
That is a business definition hiding inside a transformation: finance may want the payment date, marketing the order date.
Deciding it is not the data engineer's call, but making it explicit, named and tested is.
The whole script ran twice with identical output.

### Example 2: mapping a production pipeline and its owners

A ride-hailing company wants hourly driver-supply metrics on a dashboard and a feature for a pricing model.

| Stage | Concrete choice | Owner | Contract or risk |
| :--- | :--- | :--- | :--- |
| Generation | Driver app emits location and status events; trips live in PostgreSQL | Mobile and trips teams | Event schema and trip-table columns can change in an app release |
| Ingestion | Events via a Kafka topic; trips via CDC from the PostgreSQL write-ahead log | Data platform team | At-least-once delivery, so downstream must deduplicate |
| Storage | Iceberg tables on object storage, partitioned by event date | Data platform team | Small files from streaming writes need compaction |
| Transformation | Streaming job sessionizes driver status; dbt builds hourly supply facts | Data engineers for the streaming job, analytics engineers for dbt | Late events change past hours, so hourly facts must be rebuildable |
| Serving | BI dashboard on the warehouse; online feature store for pricing | Analytics team; ML platform team | Dashboard tolerates minutes of delay, the feature store does not tolerate future leakage |

Walking the undercurrents finds the gaps: driver location is personal data (security and data management), the dbt models need tests in CI (DataOps), the CDC and streaming jobs must be scheduled and backfilled together (orchestration), and the choice of Iceberg is an architecture decision that should be recorded with its alternatives.
The two boundaries the data team does not own, the app's event schema and the pricing model's freshness need, are where a data contract and an SLO belong.

## Pitfalls

- Treating ingestion as a copy job and cleaning data on the way in, which destroys the raw history you need to fix later bugs by replay.
- Owning a pipeline end to end without owning, or at least contracting, its source, so a schema change upstream becomes your incident.
- Building transformation before asking who will consume the output and how fresh it must be, which produces tables nobody serves.
- Treating the undercurrents as a later phase: security, testing and lineage are far cheaper to design in than to retrofit.
- Hiding business definitions (which date a sale belongs to, what counts as an active user) inside transformation code with no name, owner or test.
- Picking tools first and fitting the lifecycle around them, instead of deriving tool choices from each stage's requirements.
- Forgetting the end of the lifecycle: datasets that are no longer used still cost storage and compute and still carry privacy risk.

## Interview questions

> [!question]- found-lifecycle-stages | Name the stages of the data engineering lifecycle and say why storage is drawn differently.
> Generation, storage, ingestion, transformation and serving.
> Storage is not a step data passes through once; ingestion writes to it, transformation reads and writes it, and serving reads from it, so it underlies all the others.

> [!question]- found-lifecycle-undercurrents | What are the undercurrents, and why are they not stages?
> Security, data management, DataOps, data architecture, orchestration and software engineering.
> Each applies to every stage at once, so treating one as a step would leave the other stages without it.

> [!question]- found-lifecycle-raw-landing | Why should ingestion land data close to raw instead of cleaning it on the way in?
> Raw data is the only input from which you can rebuild after a transformation bug or a changed business rule.
> Cleaning during ingestion bakes today's assumptions into the only copy and makes replay impossible.

> [!question]- found-lifecycle-ownership | Which lifecycle stages does a data engineer usually not own, and what follows from that?
> Generation belongs to source-system teams and final use belongs to consumers.
> Most pipeline incidents are therefore contract failures at those boundaries, which is why data contracts and SLOs sit there.

> [!question]- found-lifecycle-de-vs-ae | How does data engineering differ from analytics engineering?
> Data engineering is accountable for moving, storing and preparing data reliably at scale and for the platform that does it.
> Analytics engineering is accountable for business logic expressed as tested, documented models on top of that platform.

> [!question]- found-lifecycle-serving-ml | What does serving data to machine learning require beyond serving it to dashboards?
> Point-in-time correctness, so each training example sees only data that existed at its timestamp.
> It may also need low-latency online access to the same feature values used in training.

> [!question]- found-lifecycle-business-definition | A revenue table counts an order placed at 23:58 and paid at 00:03 on the second day. Is that a bug?
> It is a business definition, not necessarily a bug.
> The engineer's job is to make the dating rule explicit, named and tested, and to have the metric owner choose it.

> [!question]- found-lifecycle-cost | Cost is not in the original undercurrent list. Where does it enter the lifecycle?
> Every stage: ingestion frequency, storage layout and retention, transformation compute and serving query patterns all drive spend.
> Reis has floated FinOps as a seventh undercurrent for that reason, so cost belongs in every stage review.

## Further reading

- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapters 1 and 2 - the source of the lifecycle and undercurrents vocabulary.
- Joe Reis, [The Data Engineering Lifecycle and Undercurrents, 4 Years Later](https://joereis.substack.com/p/the-data-engineering-lifecycle-and) (2026) - the author's own review of what held up and what he would add.
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 1 on reliability, scalability and maintainability, and chapters 10 to 12 on batch, streaming and derived data.
- [Data Architecture Principles](../06-Data-Architecture/01-Data-Architecture-Principles.md) - how lifecycle decisions become architecture.
- [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) - the lifecycle used as an interview answer structure.

## Related in the library

- [TDE: MLOps Pipelines SageMaker vs Vertex AI](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_04_MLOps_Pipelines_SageMaker_vs_Vertex_AI.md) - what happens after the serving stage hands data to model training.
- [TDE: Feature Stores and Real-Time Data Serving](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_05_Feature_Stores_and_Real_Time_Data_Serving.md) - the online-serving end of the lifecycle for ML.
