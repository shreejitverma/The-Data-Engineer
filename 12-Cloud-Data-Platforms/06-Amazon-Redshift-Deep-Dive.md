---
type: concept
track: [pipelines, platform]
tier: advanced
status: solid
prereqs: [mpp-warehouse-query-execution]
est_hours: 2
aliases: [Redshift, RA3, Redshift Serverless, Redshift Spectrum, DISTKEY, SORTKEY, WLM]
sources: [Amazon Redshift Management Guide - Clusters and node types https://docs.aws.amazon.com/redshift/latest/mgmt/working-with-clusters.html, Amazon Redshift document history (DC2 no longer available 2026-11-02) https://docs.aws.amazon.com/redshift/latest/mgmt/document-history.html, Amazon Redshift Serverless capacity https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-capacity.html, Amazon Redshift Serverless billing https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-billing.html, Amazon Redshift pricing (checked 2026-12-06) https://aws.amazon.com/redshift/pricing/, Amazon Redshift Database Developer Guide - Choosing distribution and sort keys https://docs.aws.amazon.com/redshift/latest/dg/c_choosing_dist_sort.html, Amazon Redshift - Sorting data https://docs.aws.amazon.com/redshift/latest/dg/t_Sorting_data.html, Amazon Redshift - Spectrum overview https://docs.aws.amazon.com/redshift/latest/dg/c-spectrum-overview.html, Amazon Redshift - Data sharing overview https://docs.aws.amazon.com/redshift/latest/dg/datashare-overview.html, Amazon Redshift - Implementing workload management https://docs.aws.amazon.com/redshift/latest/dg/cm-c-implementing-workload-management.html, Amazon Redshift - Query priority https://docs.aws.amazon.com/redshift/latest/dg/query-priority.html, Amazon Redshift - Concurrency scaling https://docs.aws.amazon.com/redshift/latest/dg/concurrency-scaling.html, Amazon Redshift - VACUUM https://docs.aws.amazon.com/redshift/latest/dg/r_VACUUM_command.html, Amazon Redshift - Zero-ETL integrations https://docs.aws.amazon.com/redshift/latest/mgmt/zero-etl-using.html, Amazon Redshift - Streaming ingestion https://docs.aws.amazon.com/redshift/latest/dg/materialized-view-streaming-ingestion.html, Calculations executed with Python]
---

# Amazon Redshift Deep Dive

## TL;DR

- Redshift is a shared-nothing MPP warehouse: tables are spread across slices on compute nodes, and a join or aggregation is fast when the rows it needs are already on the same slice.
- Current provisioned clusters are RA3 or the Graviton-based RG family, both with Redshift Managed Storage (compute and storage billed separately, data offloaded to S3); DC2 node types are no longer available (2026-11-02).
- Redshift Serverless bills RPU-hours (1 RPU = 16 GB memory) per second with a 60-second minimum, from a base capacity of 4 to 512 RPUs (default 128), with optional AI-driven scaling toward a price-performance target.
- Distribution (AUTO, EVEN, KEY, ALL) decides data movement at query time and sort keys decide block skipping; AWS now recommends AUTO for both, with automatic table optimization adjusting them from observed queries.
- Automatic WLM with query priorities, short query acceleration and concurrency scaling (one free hour per day accrued, up to 30) handle mixed workloads; automatic vacuum and analyze run in the background.
- Spectrum queries S3 through external tables, data sharing gives other clusters live read (and now write) access without copies, and zero-ETL integrations replicate Aurora, RDS, DynamoDB and several SaaS sources into Redshift.

## Learning objectives

- Explain RA3 and RG nodes, managed storage and Redshift Serverless, and when to use each.
- Choose distribution styles and sort keys from query patterns and read their effect in `EXPLAIN`.
- Use Redshift Spectrum, data sharing and zero-ETL integrations.
- Tune workload management, concurrency scaling, vacuum and analyze.

## Core concepts

### Architecture

```mermaid
flowchart TB
    CLIENT[SQL clients and BI] --> LEADER[Leader node: parse, plan, compile, coordinate]
    LEADER --> CN1[Compute node 1: slices 1 and 2]
    LEADER --> CN2[Compute node 2: slices 3 and 4]
    CN1 <-->|redistribution and broadcast| CN2
    CN1 --> RMS[(Redshift Managed Storage on S3)]
    CN2 --> RMS
    CN1 -->|Spectrum or built-in lake engine| S3[(S3 data lake)]
    CN2 --> S3
```

A leader node plans queries and compiles them into code executed in parallel by compute nodes, each split into slices that own a share of every table.
The shared MPP concepts (distribution, shuffles, spilling) are in [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md); this note covers Redshift's choices.

| Option | Shape (checked 2026-12-06) | Use when |
| :--- | :--- | :--- |
| RA3 (`ra3.large`, `ra3.xlplus`, `ra3.4xlarge`, `ra3.16xlarge`) | Managed storage; per-node storage limits from 1 TB (single-node `ra3.large`) to 128 TB (`ra3.4xlarge` and `ra3.16xlarge`); `ra3.16xlarge` has 16 slices | Steady, predictable workloads where reserved capacity is cheapest |
| RG (`rg.large` to `rg.12xlarge`) | Graviton-based, managed storage, data lake query engine built into the cluster | New provisioned clusters; AWS recommends "RG or RA3" |
| Serverless | RPU-hours, base capacity 4 to 512 RPUs (default 128; up to 1,024 in five regions), Express configuration at a fixed 64-RPU base | Spiky or intermittent workloads, teams that do not want to manage clusters |
| DC2 | No longer available (document history, 2026-11-02) | Migrate to RA3, RG or Serverless |

Managed storage is what separated Redshift's compute from storage: data lives in S3-backed storage with hot blocks cached on local SSDs, so you size nodes for compute and pay for storage separately.

### Distribution and sort keys in operation

Why co-location, broadcast and redistribution cost what they do, what the four distribution styles mean, how a skewed key throttles a cluster, what the `DS_*` labels in `EXPLAIN` say, and how zone maps prune blocks are covered in [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md), with a worked skew example.
The Redshift-specific operating rules (AWS documentation, checked 2026-12-06):

- `DISTSTYLE AUTO` is the default: Redshift starts small tables as `ALL`, may switch a growing table to `KEY` using the primary key (or a column of a composite primary key), and falls back to `EVEN` when no column suits; AWS notes that small dimensions gain little from `ALL`.
- `SORTKEY AUTO` is the recommended default; automatic table optimization (ATO) watches the workload and applies sort and distribution keys to `AUTO` tables, with changes landing within hours.
- Explicit keys still make sense for the few largest tables whose join and filter patterns are known: co-locate the biggest fact with its biggest dimension, and lead the compound sort key with the date column most queries filter on.
- Compound sort keys (the default kind) suit tables with regular inserts, updates and deletes; interleaved keys (up to 8 columns) make `VACUUM REINDEX` much slower and are not used by concurrency scaling, so they rarely pay now.
- One plan label is Redshift-specific and worth memorizing beyond the general ones: `DS_DIST_ALL_INNER` means the outer table is `ALL`, so the whole inner table is sent to a single slice and the join runs serially; `ALL` belongs on the inner (dimension) side only.
- Changing the keys of a large table (`ALTER TABLE ... ALTER DISTKEY`, `ALTER SORTKEY`) redistributes or re-sorts its data, so plan key changes like a backfill rather than a metadata tweak.

### Loading and unloading

- `COPY` from S3 loads in parallel across slices: uncompressed CSV and Parquet or ORC files of 128 MB or more are split automatically, and files that cannot be split (JSON, gzip CSV) should be 1 MB to 1 GB compressed, in a count that is a multiple of the number of slices.
- `UNLOAD` writes in parallel (one or more files per slice, 6.2 GB maximum each by default) to CSV, JSON or Parquet, with `PARTITION BY`.
- Avoid single-row `INSERT` loops; batch through staging tables and `MERGE`.

### Workload management

| Feature | What it does | Notes (checked 2026-12-06) |
| :--- | :--- | :--- |
| Automatic WLM | Redshift sets concurrency and memory per queue | AWS recommends it "in most cases"; up to 8 queues |
| Query priority | `HIGHEST` to `LOWEST` per queue, `CRITICAL` for superusers | Automatic WLM only |
| Query monitoring rules | Log, abort, change priority or hop queries matching predicates | Up to 25 rules, evaluated every 10 seconds |
| Short query acceleration | Runs predicted-short queries in a dedicated space | On by default |
| Concurrency scaling | Adds transient clusters when queues build | One free hour per cluster per day, accruing to 30; RG or RA3 only |
| Manual WLM | You set slots and memory per queue | At most 50 slots in total across all user-defined queues, 15 or fewer recommended |

Design WLM around workload classes: ELT in a lower-priority queue, BI dashboards at higher priority with short query acceleration, and query monitoring rules aborting runaway ad hoc queries.
On Serverless, the levers are base capacity, maximum capacity and usage limits rather than queues.

### Maintenance: vacuum and analyze

Deletes and updates leave dead rows and unsorted regions.
Redshift runs `VACUUM DELETE ONLY` and sorting automatically in the background, and auto analyze keeps statistics fresh (on by default).
Manual `VACUUM` (FULL by default, or `SORT ONLY`, `DELETE ONLY`, `REINDEX`, `RECLUSTER`, with a default threshold that skips tables already 95% sorted) is still useful after large deletes or backfills, ideally outside peak hours.

### Lake, sharing and integration features

- **Spectrum and the lake engine.**
  External schemas over the Glue Data Catalog, Athena catalog or a Hive metastore let Redshift join S3 data with local tables; RA3 uses a separate Spectrum fleet billed per TB scanned (10 MB minimum per query), while RG and Serverless use a built-in engine with no separate data-lake charge.
- **Data sharing.**
  Producers share live tables with other clusters and workgroups across accounts and regions without copying; consumers pay for their own compute, and writes through data shares are supported between RG, RA3 and Serverless warehouses ([Data Sharing and Multi-Tenancy](../06-Data-Architecture/13-Data-Sharing-and-Multi-Tenancy.md)).
- **Zero-ETL integrations.**
  Managed replication from Aurora MySQL and PostgreSQL, RDS (MySQL, PostgreSQL, Oracle), DynamoDB, self-managed databases and SaaS sources such as Salesforce, SAP, ServiceNow and Zendesk, with no extra Redshift fee; they replace a CDC pipeline for those sources ([Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md)).
- **Streaming ingestion.**
  Materialized views read Kinesis Data Streams, MSK or Kafka directly, with exactly-once processing per record.
- **Materialized views with auto refresh** (interval 60 to 86,400 seconds, default 300) precompute aggregates for dashboards.
- **Python UDFs** reach end of support after 2026-06-30; use SQL or Lambda UDFs.

## Worked examples

### Example 1: concurrency scaling credits versus a BI peak

Each provisioned cluster earns one free hour of concurrency scaling per day, accruing up to 30 hours; scaling beyond the free balance is billed.
Assume a BI peak on each of 22 workdays needs 2 extra clusters for 1.5 hours.

```python
free_balance, billed = 0.0, 0.0
for day in range(30):
    free_balance = min(30.0, free_balance + 1.0)
    used = 2 * 1.5 if day % 7 not in (5, 6) else 0.0
    covered = min(free_balance, used)
    free_balance -= covered
    billed += used - covered
workdays = sum(1 for d in range(30) if d % 7 not in (5, 6))
print(f"workdays={workdays} scaling cluster-hours used={workdays * 3.0:.1f} billed={billed:.1f} free balance left={free_balance:.1f}")
```

```text
workdays=22 scaling cluster-hours used=66.0 billed=36.0 free balance left=0.0
```

The free credits cover 30 of 66 scaling cluster-hours; 36 are billed at the cluster's rate.
Options: accept it (often cheaper than a permanently larger cluster that idles outside the peak), shave the peak with materialized views and result caching, cap it with a concurrency-scaling usage limit, or move the BI workload to Serverless.
Usage limits can log, emit a metric or disable the feature for the rest of the period, so the cap is a policy choice, not just a budget alarm.

### Example 2: pricing a Serverless workload

At the pricing page's example rate of $0.375 per RPU-hour (us-east-1, 2026-12-06), for an assumed day of 2 hours of ELT at 128 RPUs and 6 hours of BI at 32 RPUs:

```python
RATE, DAYS = 0.375, 30
pattern = [(128, 2.0), (32, 6.0)]
daily = sum(rpu * hours * RATE for rpu, hours in pattern)
print(f"daily ${daily:,.2f}, monthly ${daily * DAYS:,.2f}")
always_on_128 = 128 * 24 * RATE * DAYS
print(f"same 128 RPU busy 24 hours a day: ${always_on_128:,.2f}/month")
pings = 24 * 12 * DAYS
print(f"monitoring ping every 5 minutes at 8 RPU: {pings} queries x 60 s minimum = ${pings * 8 * (60/3600) * RATE:,.2f}/month")
```

```text
daily $168.00, monthly $5,040.00
same 128 RPU busy 24 hours a day: $34,560.00/month
monitoring ping every 5 minutes at 8 RPU: 8640 queries x 60 s minimum = $432.00/month
```

Serverless costs a seventh of an always-busy equivalent when the warehouse is idle two thirds of the day, which is its whole argument.
The last line is the trap, under the assumption that each ping wakes an idle workgroup and pays the 60-second minimum: a health check every five minutes keeps the meter running all month.
A provisioned RA3 or RG cluster with reserved pricing wins once the warehouse is busy most hours of the day.

### Example 3: table design for a star schema (illustrative)

Illustrative Redshift DDL, not executed here.

```sql
CREATE TABLE dim_customer (
    customer_id BIGINT NOT NULL,
    segment     VARCHAR(32),
    country     CHAR(2)
)
DISTSTYLE KEY DISTKEY (customer_id)
SORTKEY (customer_id);

CREATE TABLE dim_product (
    product_id BIGINT NOT NULL,
    category   VARCHAR(64)
)
DISTSTYLE ALL;

CREATE TABLE fct_orders (
    order_id    BIGINT NOT NULL,
    customer_id BIGINT NOT NULL,
    product_id  BIGINT NOT NULL,
    order_date  DATE NOT NULL,
    amount      DECIMAL(18, 2)
)
DISTSTYLE KEY DISTKEY (customer_id)
COMPOUND SORTKEY (order_date, customer_id);
```

The fact and the large customer dimension share `customer_id` for `DS_DIST_NONE` joins, the small product dimension is `ALL` for `DS_DIST_ALL_NONE`, and the fact is sorted by date for zone-map pruning of the usual date filters.
If query patterns are not known yet, start with `AUTO` everywhere and let automatic table optimization learn from the workload; check `EXPLAIN` for `DS_BCAST_INNER` and `DS_DIST_BOTH` on the heaviest queries.

## Pitfalls

- Choosing a distribution key with few distinct values or one dominant value, which concentrates data and work on a few slices.
- Using `ALL` for large or frequently updated dimensions, multiplying storage and load time by the node count.
- Joining large tables on columns that are not their distribution keys and accepting `DS_BCAST_INNER` or `DS_DIST_BOTH` on every query.
- Choosing interleaved sort keys by habit; they slow vacuum and block concurrency scaling.
- Loading with single-row inserts or one huge unsplittable file instead of parallel `COPY`.
- Running ELT and BI in the same WLM queue at the same priority.
- Keeping a Serverless workgroup awake with frequent trivial queries.
- Leaving DC2 clusters or Python UDFs in migration plans; DC2 is no longer available and Python UDFs lost support after 2026-06-30.
- Paying Spectrum per-TB charges for heavy repeated lake queries that would be cheaper as local tables or on Serverless.

## Interview questions

> [!question]- cloud-redshift-dist-choice | How do you choose distribution styles for a star schema?
> Distribute the largest fact and the large dimension it joins most on the same key, make small dimensions ALL or leave them AUTO, and keep EVEN for tables with no dominant join.
> Then confirm in EXPLAIN that heavy joins show DS_DIST_NONE or DS_DIST_ALL_NONE.

> [!question]- cloud-redshift-auto-dist | What does DISTSTYLE AUTO actually do?
> It starts small tables as ALL, may switch a growing table to KEY on its primary key, and falls back to EVEN when no column suits.
> Automatic table optimization keeps adjusting AUTO tables from the observed workload, so explicit keys are for the few largest, well-understood tables.

> [!question]- cloud-redshift-concurrency-scaling | How is concurrency scaling billed, and how do you keep it in check?
> Each cluster earns one free hour per day, accruing up to 30 hours, and scaling beyond the balance is billed.
> Cap it with a usage limit, reduce peaks with materialized views and caching, or move spiky BI to Serverless.

> [!question]- cloud-redshift-sort-keys | Compound or interleaved sort key?
> Compound for almost everything, especially tables with regular changes and filters on leading columns; AWS recommends SORTKEY AUTO by default.
> Interleaved keys slow VACUUM REINDEX and prevent concurrency scaling on those tables.

> [!question]- cloud-redshift-ra3 | What changed with RA3 and managed storage?
> Compute and storage scale and bill separately, with data in S3-backed managed storage and hot blocks cached locally.
> Before that, DC2 and DS2 tied storage to node count, so storage growth forced compute growth.

> [!question]- cloud-redshift-serverless-fit | When is Redshift Serverless cheaper than a provisioned cluster?
> When the warehouse is idle much of the day, because RPU-hours are billed only while queries run.
> For warehouses busy most hours, reserved provisioned capacity is cheaper, and frequent trivial queries can keep Serverless billing all day.

> [!question]- cloud-redshift-wlm | How would you configure WLM for ELT and BI on one cluster?
> Automatic WLM with BI at higher priority and short query acceleration on, ELT at lower priority, and query monitoring rules to abort runaway queries.
> Add concurrency scaling for BI peaks, which earns one free hour per day.

> [!question]- cloud-redshift-zero-etl | What does a zero-ETL integration replace?
> A self-built CDC pipeline from Aurora, RDS, DynamoDB or supported SaaS sources into Redshift.
> Replication is managed with no extra Redshift fee, but you accept its supported sources and its latency.

## Further reading

- AWS documentation, [Choosing distribution and sort keys](https://docs.aws.amazon.com/redshift/latest/dg/c_choosing_dist_sort.html).
- [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md) - distribution, redistribution labels and zone-map pruning across engines.
- AWS documentation, [Redshift Serverless capacity](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-capacity.html).
- AWS documentation, [Implementing workload management](https://docs.aws.amazon.com/redshift/latest/dg/cm-c-implementing-workload-management.html).
- Nikos Armenatzoglou et al., "Amazon Redshift Re-invented", SIGMOD 2022 - managed storage, AQUA, and the move to serverless.
- [AWS Data Services](01-AWS-Data-Services.md) - where Redshift fits among Athena, EMR and Glue.
- [Cloud Cost Optimization](07-Cloud-Cost-Optimization.md) - usage limits and reserved capacity decisions.

## Related in the library

- [The-Data-Scientist archive: AWS notebook](https://github.com/shreejitverma/The-Data-Scientist/blob/main/90-Archive/17-Big-Data-and-Cloud/AWS/aws.ipynb) - legacy Redshift `COPY`, `VACUUM`, compression, sort and distribution snippets, optional practice only.
