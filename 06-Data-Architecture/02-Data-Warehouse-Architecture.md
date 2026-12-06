---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [dimensional-modeling, oltp-vs-olap-and-htap]
est_hours: 2
aliases: [EDW, Enterprise data warehouse, Cloud data warehouse, Workload isolation]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1, Inmon - Building the Data Warehouse 4th ed., Snowflake documentation - Multi-cluster warehouses https://docs.snowflake.com/en/user-guide/warehouses-multicluster, Snowflake documentation - Overview of warehouses https://docs.snowflake.com/en/user-guide/warehouses-overview, Snowflake documentation - Warehouse considerations https://docs.snowflake.com/en/user-guide/warehouses-considerations, BigQuery documentation - Understand slots https://docs.cloud.google.com/bigquery/docs/slots, Amazon Redshift documentation - Concurrency scaling https://docs.aws.amazon.com/redshift/latest/dg/concurrency-scaling.html, Armbrust et al. - Lakehouse (CIDR 2021), Examples executed on DuckDB v2.0.1]
---

# Data Warehouse Architecture

## TL;DR

- A data warehouse is a subject-oriented, integrated, time-variant store built for analytical queries, fed from operational systems and separated from them so analytics never slows the business.
- The classic flow is sources, landing, staging, an integrated core model, then consumer-shaped marts; each layer has one job and one owner.
- Cloud warehouses separate storage from compute: data lives once in cheap shared storage and many independently sized compute clusters read it.
- Separation enables workload isolation (one cluster per workload) and elastic concurrency (add clusters when queries queue), both billed by the second or by slot.
- Scale up for one slow, heavy query; scale out for many concurrent queries that queue.
- Warehouse-only architectures struggle with unstructured data, direct ML access, very large raw history and engine lock-in, which is what lakes and lakehouses address.

## Learning objectives

- Explain the classic warehouse architecture from source extraction through staging and integration to marts.
- Explain separation of storage and compute in cloud warehouses and what it changes operationally.
- Describe workload isolation and concurrency scaling in Snowflake, BigQuery and Redshift.
- Identify the limits of warehouse-only architectures and when to add a lake or lakehouse.

## Core concepts

### Why a separate analytical store exists

Operational databases are optimized for many small reads and writes on current state; analytical questions scan millions of rows across years of history and join many subjects.
Running both on one system makes each worse, and the operational schema is shaped by application needs rather than business questions; see [OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md).
Bill Inmon's classic definition names the four properties that follow from this:

- **Subject-oriented**, organized around business subjects (customer, order, product), not applications.
- **Integrated**, with conflicting codes, units and keys from different sources reconciled into one model.
- **Time-variant**, keeping history so questions can be asked "as of" any past date.
- **Non-volatile**, loaded and read, not updated in place by transactions.

### The classic layered architecture

```mermaid
flowchart LR
    S1[ERP] --> L[Landing: raw extracts]
    S2[CRM] --> L
    S3[Web app DB] --> L
    L --> ST[Staging: typed, cleaned, one model per source table]
    ST --> C[Core: integrated model, conformed dimensions, facts, history]
    C --> M1[Finance mart]
    C --> M2[Sales mart]
    C --> M3[Product mart]
    M1 --> BI[BI and reporting]
    M2 --> BI
    M3 --> BI
```

| Layer | Job | Typical contents | Who reads it |
| :--- | :--- | :--- | :--- |
| Landing | Keep exactly what the source sent, for replay and audit | Raw extracts, often all strings or semi-structured | Pipelines only |
| Staging | Make each source usable: types, names, deduplication, standardized codes | One cleaned model per source table | Core model builders |
| Core (integration) | Integrate sources into one business model with history | Conformed dimensions, fact tables, or a normalized or Data Vault model | Mart builders, power analysts |
| Marts | Shape data for one audience or process | Star schemas, aggregates, wide tables | BI tools, analysts |

The core layer is where the two classic schools differ.
Inmon builds a normalized enterprise model first and derives dimensional marts from it; Kimball builds conformed dimensional models directly, process by process, tied together by a bus matrix.
[Enterprise Data Warehouse Design](../04-Data-Modeling/07-Enterprise-Data-Warehouse-Design.md) compares the two, [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) covers star schemas and [Data Vault](../04-Data-Modeling/08-Data-Vault.md) covers the hub-link-satellite alternative for the core.
Modern ELT keeps the same layers but runs the transformations inside the warehouse with SQL, usually in dbt, rather than in an external ETL server.

### From appliances to separated storage and compute

First-generation warehouses (Teradata, Netezza, early Redshift) coupled storage and compute in one cluster.
Data was distributed across nodes by a key, each node scanned its own slice, and adding capacity meant adding nodes and redistributing data.
That coupling had three costs: you paid for peak compute to hold all your data, you could not give a heavy ETL job its own hardware, and resizing was a long, risky operation.

Cloud warehouses split the system into three tiers:

```mermaid
flowchart TB
    subgraph Services[Cloud services layer]
        Q[Query parsing and optimization]
        MD[Metadata, statistics, transactions]
        SEC[Access control]
    end
    subgraph Compute[Independent compute clusters]
        W1[ELT cluster]
        W2[BI cluster, multi-cluster]
        W3[Data science cluster]
    end
    subgraph Storage[Shared storage on object store]
        T[Columnar micro-partitions or blocks]
    end
    Services --> Compute
    W1 --> T
    W2 --> T
    W3 --> T
```

- **Storage** sits on the cloud object store in a proprietary columnar format, paid per TB per month and shared by every cluster.
- **Compute** is stateless clusters (Snowflake virtual warehouses, BigQuery slots, Redshift RA3 nodes and serverless workgroups) with local caches that read the shared storage.
- **Services** hold metadata, statistics and transactions, so any cluster sees a consistent snapshot.

Redshift RA3 is a partial case: compute nodes still exist as a cluster, but data lives in Redshift Managed Storage, so compute can be resized without moving data.
How each engine then executes a query is covered in [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md).

### Workload isolation

Because compute is stateless, each workload can have its own cluster on the same data:

- The ELT warehouse can be large and run for two hours a night.
- The BI warehouse can be medium and stay up during business hours.
- The data science warehouse can be sized per experiment and suspended when idle.

A runaway notebook query no longer slows the CFO's dashboard, and the cost of each workload becomes visible on its own meter.
The cost is more objects to govern: each cluster needs a size, a suspend policy, a resource monitor and an owner.

In Snowflake, compute is billed per second with a 60-second minimum each time a warehouse starts, and Gen1 standard warehouses consume 1, 2, 4, 8 and 16 credits per hour for X-Small through X-Large, doubling per size (Snowflake documentation, December 2026).
Snowflake's guidance is to set auto-suspend low, for example 5 or 10 minutes or less, but not below the gaps in your workload, or the warehouse will thrash between suspend and resume.

### Concurrency scaling: scale up versus scale out

Two different problems look alike from a dashboard:

- **One query is slow** because it scans and joins a lot of data.
  More compute per query helps, so scale up to a bigger cluster.
- **Many queries are queued** because a fixed cluster can only run so many at once.
  A bigger cluster helps a little; more clusters help a lot, so scale out.

| Engine | Scale-out mechanism (as of December 2026) |
| :--- | :--- |
| Snowflake | Multi-cluster warehouses (Enterprise Edition and above) add clusters of the same size when queries queue; the Standard policy favours starting clusters, and the Economy policy starts one only if it estimates enough load to keep it busy for at least 6 minutes. The maximum cluster count depends on warehouse size, from 300 for X-Small to Medium down to 10 for 4X-Large and larger. |
| BigQuery | Queries run on slots, virtual compute units that BigQuery allocates; on-demand pricing charges per TiB processed with a per-project concurrent slot limit, while capacity pricing buys baseline and autoscaled slots through reservations that can be assigned per project or workload. |
| Redshift | Concurrency scaling routes eligible queued queries from a WLM queue to transient extra clusters, charged only while they run; the number of such clusters defaults to one and is controlled by `max_concurrency_scaling_clusters`. |

### Limits of a warehouse-only architecture

The warehouse is the best tool for governed SQL over structured data, and many companies never need more.
The limits appear with specific workloads:

- **Unstructured and semi-structured data at scale.**
  Images, audio, documents and very large raw logs are expensive or impossible to store and process inside the warehouse.
- **Direct ML and Python access.**
  Training jobs want to read files in parallel with their own engines; exporting through a SQL interface is slow and creates copies, a point the Lakehouse paper (Armbrust et al., CIDR 2021) makes about two-tier architectures.
- **Cost of very large history.**
  Keeping years of raw events in warehouse storage plus the compute to reprocess them can exceed what object storage and an open engine would cost.
- **Lock-in.**
  Data in a proprietary storage format can only be read by that vendor's engine, so changing engines means migrating the data, a one-way door; see [Data Architecture Principles](01-Data-Architecture-Principles.md).
- **Sub-second freshness.**
  Warehouses are moving toward continuous ingestion, but event-time stream processing and millisecond serving belong to other systems; see [Batch vs Streaming Decision Framework](12-Batch-vs-Streaming-Decision-Framework.md).

The responses are the [data lake](03-Data-Lake-Architecture.md), the two-tier lake plus warehouse, and the [lakehouse](04-Lakehouse-Architecture.md); modern warehouses also read open table formats such as Iceberg directly, which narrows the gap from the other side.

## Worked examples

### Example 1: the layers in miniature

Run in the `duckdb` CLI (v2.0.1).
Schemas stand in for layers; in a real warehouse they are separate schemas or databases with separate grants.

```sql
CREATE SCHEMA landing; CREATE SCHEMA staging; CREATE SCHEMA core; CREATE SCHEMA mart;
CREATE TABLE landing.orders_raw AS SELECT * FROM (VALUES
  ('1001', 'C1', '2026-11-01', '120.50', 'shipped'),
  ('1002', 'C2', '2026-11-01', '80.00',  'SHIPPED'),
  ('1003', 'C1', '2026-11-02', '45.25',  'cancelled'),
  ('1002', 'C2', '2026-11-01', '80.00',  'SHIPPED'),
  ('1004', 'C3', '2026-11-02', '200.00', 'shipped')
) t(order_id, customer_id, order_date, amount, status);
CREATE TABLE landing.customers_raw AS SELECT * FROM (VALUES
  ('C1', 'Ada', 'uk'), ('C2', 'Grace', 'US'), ('C3', 'Linus', 'fi')
) t(customer_id, name, country);

-- staging: typed, deduplicated, standardized
CREATE VIEW staging.stg_orders AS
SELECT DISTINCT CAST(order_id AS INTEGER) AS order_id, customer_id,
       CAST(order_date AS DATE) AS order_date,
       CAST(amount AS DECIMAL(12,2)) AS amount, lower(status) AS status
FROM landing.orders_raw;
CREATE VIEW staging.stg_customers AS
SELECT customer_id, name, upper(country) AS country FROM landing.customers_raw;

-- core: conformed dimension and fact with surrogate keys
CREATE TABLE core.dim_customer AS
SELECT row_number() OVER (ORDER BY customer_id) AS customer_sk, customer_id, name, country
FROM staging.stg_customers;
CREATE TABLE core.fct_orders AS
SELECT o.order_id, c.customer_sk, o.order_date, o.amount, o.status
FROM staging.stg_orders o JOIN core.dim_customer c USING (customer_id);

-- mart: shaped for one consumer
CREATE VIEW mart.daily_sales_by_country AS
SELECT f.order_date, d.country, COUNT(*) AS orders, SUM(f.amount) AS revenue
FROM core.fct_orders f JOIN core.dim_customer d USING (customer_sk)
WHERE f.status = 'shipped'
GROUP BY f.order_date, d.country;

SELECT 'landing.orders_raw' AS layer_table, COUNT(*) AS row_count FROM landing.orders_raw
UNION ALL SELECT 'staging.stg_orders', COUNT(*) FROM staging.stg_orders
UNION ALL SELECT 'core.fct_orders', COUNT(*) FROM core.fct_orders
UNION ALL SELECT 'mart.daily_sales_by_country', COUNT(*) FROM mart.daily_sales_by_country;
```

| layer_table | row_count |
| :--- | ---: |
| landing.orders_raw | 5 |
| staging.stg_orders | 4 |
| core.fct_orders | 4 |
| mart.daily_sales_by_country | 3 |

```sql
SELECT * FROM mart.daily_sales_by_country ORDER BY order_date, country;
```

| order_date | country | orders | revenue |
| :--- | :--- | ---: | ---: |
| 2026-11-01 | UK | 1 | 120.50 |
| 2026-11-01 | US | 1 | 80.00 |
| 2026-11-02 | FI | 1 | 200.00 |

The duplicate extract row for order 1002 survives in landing, because landing must reproduce what the source sent, and disappears in staging.
The inconsistent `SHIPPED` and `shipped` codes are standardized once in staging, so no mart has to repeat that logic.
The mart applies a business rule (only shipped orders count as sales) that belongs to one audience, which is why it lives in the mart and not in the core.
Row counts per layer are also the first reconciliation check: a drop from landing to staging must be explained by deduplication or rejection, never by accident.

### Example 2: what workload isolation does to cost

Three workloads share data: a nightly ELT run, business-hours BI and ad hoc data science.
Using Snowflake's published rates of 4 credits per hour for Medium, 8 for Large and 16 for X-Large, compare one shared X-Large warehouse kept up 14 hours a day with one auto-suspending warehouse per workload.
The busy hours are assumptions for the example, and option B adds 10% for time spent idle before auto-suspend.

```sql
CREATE TABLE workload AS SELECT * FROM (VALUES
  ('elt',      'L', 8, 2.0),
  ('bi',       'M', 4, 10.0),
  ('data_sci', 'M', 4, 3.0)
) t(workload, size, credits_per_hour, busy_hours_per_day);

SELECT 'A: one shared X-Large, 14 h/day' AS design, 16 * 14.0 AS credits_per_day
UNION ALL
SELECT 'B: one warehouse per workload', ROUND(SUM(credits_per_hour * busy_hours_per_day) * 1.10, 1)
FROM workload;
```

| design | credits_per_day |
| :--- | ---: |
| A: one shared X-Large, 14 h/day | 224.0 |
| B: one warehouse per workload | 74.8 |

The saving comes from two places: each workload runs on a size that fits it, and nothing runs while its workload is idle.
Isolation is not automatically cheaper; if all three workloads were busy all day on the same size, separate warehouses would cost the same as one big one and add governance overhead.
The real gain that survives in every case is predictability, because one workload can no longer starve another.

### Example 3: diagnosing slow dashboards

A BI warehouse is slow every Monday between 09:00 and 10:00.
The query history shows that individual queries run in 2 to 4 seconds of execution time but spend 20 to 40 seconds queued.

- Execution time is fine, so a bigger warehouse is the wrong lever; it would make each query a little faster and the bill twice as large.
- Queue time is the problem, so the fix is to scale out: a multi-cluster warehouse with a maximum of 3 clusters in Snowflake, more autoscaled slots on the BI reservation in BigQuery, or concurrency scaling on the BI queue in Redshift.
- The Monday peak is short, so a policy that adds clusters only under sustained load, such as Snowflake's Economy policy, trades a little queueing for fewer cluster starts.
- A longer-term fix is to cut the load: cache the Monday dashboards with result caching or pre-aggregated tables.

### Example 4: deciding whether a warehouse alone is enough

A retailer has 3 TB of structured sales and inventory data, 40 analysts and one data scientist who trains weekly forecasting models on aggregated tables.
A warehouse alone is the right answer: the ML work reads small aggregates, nothing is unstructured, and one engine is simpler to secure and operate.
The same retailer adding product image search and clickstream at 2 TB per day changes the answer: images and raw clickstream belong in object storage, and the curated tables both teams need should be in an open table format both engines can read; see [Lakehouse Architecture](04-Lakehouse-Architecture.md).

## Pitfalls

- Letting BI tools or analysts read the landing or staging layer, so cleaning logic gets duplicated in dashboards.
- Putting audience-specific business rules into the core layer, so every other consumer inherits them.
- Sizing up a warehouse to fix queueing, which raises cost without removing the queue.
- Leaving auto-suspend off, or setting it shorter than the gaps between queries so the warehouse thrashes between suspend and resume.
- Running ELT and BI on one cluster, so the nightly load slows the morning dashboards whenever it overruns.
- Assuming storage and compute separation makes the warehouse free when idle; services, storage and minimum billing increments still cost money.
- Treating the warehouse as the only copy of raw data, so reprocessing years of history means paying warehouse compute for work object storage could do more cheaply.

## Interview questions

> [!question]- arch-dw-four-properties | What are Inmon's four defining properties of a data warehouse, and why does each matter?
> Subject-oriented, integrated, time-variant and non-volatile.
> They separate analytics from application schemas, reconcile sources into one model, keep history for "as of" questions, and make loads predictable instead of transactional.

> [!question]- arch-dw-layers | Why does a warehouse keep a landing layer separate from staging?
> Landing preserves exactly what the source delivered, so you can replay and audit loads.
> Staging is where cleaning happens, and a bug there must be fixable by rerunning from landing, not by re-extracting from a source that may have changed.

> [!question]- arch-dw-separation | What does separating storage from compute change for a data platform?
> Storage is paid once and shared, while compute clusters are sized, started and stopped independently.
> That enables per-workload isolation, elastic concurrency and per-second billing, at the cost of more compute objects to govern.

> [!question]- arch-dw-scale-up-out | Dashboards are slow; queries show 3 seconds of execution and 30 seconds of queue time. What do you change?
> Scale out, not up: add clusters or slots for concurrency, such as a multi-cluster warehouse.
> A bigger cluster would barely help because execution time is not the bottleneck.

> [!question]- arch-dw-economy-policy | When would you pick Snowflake's Economy scaling policy over Standard?
> When short queueing is acceptable and credits matter more than latency.
> Economy starts an extra cluster only if it estimates enough load to keep it busy for at least 6 minutes, so short spikes queue instead of starting clusters.

> [!question]- arch-dw-limits | Name three workloads that push a company beyond a warehouse-only architecture.
> Unstructured data such as images and documents, ML training that needs parallel file access from its own engines, and very large raw history that is cheaper on object storage.
> Lock-in to a proprietary storage format is the fourth, strategic reason.

> [!question]- arch-dw-mart-rule | A rule says "revenue excludes cancelled orders." Where does it belong?
> In the mart or semantic layer for the audience that defines revenue that way, with the status kept in the core fact.
> Baking it into the core would hide cancelled orders from consumers who need them, such as operations.

> [!question]- arch-dw-isolation-cost | Is workload isolation always cheaper than one large shared warehouse?
> No.
> It saves money when workloads have different sizes or idle periods; if every workload is busy all day on the same size, cost is similar and you only gain predictability and attribution.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd edition (Wiley, 2013), chapter 1 - the business case and the layered architecture.
- W. H. Inmon, *Building the Data Warehouse*, 4th edition (Wiley, 2005) - the original definition and the corporate information factory.
- Dageville et al., "The Snowflake Elastic Data Warehouse", SIGMOD 2016 - the separated storage and compute design.
- Snowflake documentation, [Multi-cluster warehouses](https://docs.snowflake.com/en/user-guide/warehouses-multicluster) and [Warehouse considerations](https://docs.snowflake.com/en/user-guide/warehouses-considerations).
- BigQuery documentation, [Understand slots](https://docs.cloud.google.com/bigquery/docs/slots).
- Amazon Redshift documentation, [Concurrency scaling](https://docs.aws.amazon.com/redshift/latest/dg/concurrency-scaling.html).
- [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md) and [Amazon Redshift Deep Dive](../12-Cloud-Data-Platforms/06-Amazon-Redshift-Deep-Dive.md) for platform specifics.
