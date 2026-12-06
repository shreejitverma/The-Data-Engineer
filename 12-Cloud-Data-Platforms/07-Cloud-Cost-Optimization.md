---
type: concept
track: [pipelines, platform]
tier: core
status: solid
prereqs: [modern-data-stack-reference-architectures]
est_hours: 2
aliases: [FinOps, Data platform cost, Warehouse cost control, Chargeback]
sources: [BigQuery - Control costs best practices https://docs.cloud.google.com/bigquery/docs/best-practices-costs, BigQuery - Custom quotas https://docs.cloud.google.com/bigquery/docs/custom-quotas, BigQuery - INFORMATION_SCHEMA.JOBS https://docs.cloud.google.com/bigquery/docs/information-schema-jobs, BigQuery pricing (checked 2026-12-06) https://cloud.google.com/bigquery/pricing, Amazon S3 storage classes https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-class-intro.html, Amazon S3 lifecycle transition considerations https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-transition-general-considerations.html, Amazon S3 Intelligent-Tiering https://docs.aws.amazon.com/AmazonS3/latest/userguide/intelligent-tiering-overview.html, AWS Price List API AmazonS3 us-east-1 (published 2026-11-29), Snowflake - Resource monitors https://docs.snowflake.com/en/user-guide/resource-monitors, Snowflake - Budgets https://docs.snowflake.com/en/user-guide/budgets, Snowflake - Warehouse considerations https://docs.snowflake.com/en/user-guide/warehouses-considerations, Databricks - Compute policies https://docs.databricks.com/aws/en/admin/clusters/policies, Databricks - Billing system tables https://docs.databricks.com/aws/en/admin/system-tables/billing, Amazon Redshift - Usage limits https://docs.aws.amazon.com/redshift/latest/APIReference/API_CreateUsageLimit.html, Amazon EC2 Spot interruption notices https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-instance-termination-notices.html, Amazon EMR instance fleets https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-instance-fleet.html, AWS Data Exports and CUR 2.0 https://docs.aws.amazon.com/cur/latest/userguide/what-is-data-exports.html, AWS Data Exports - Understanding export delivery https://docs.aws.amazon.com/cur/latest/userguide/dataexports-export-delivery.html, AWS cost allocation tags https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/activating-tags.html, Calculations executed with Python]
---

# Cloud Cost Optimization

## TL;DR

- Data platform bills follow a few shapes: bytes scanned (BigQuery on-demand, Athena, Spectrum), capacity-time (Snowflake credits, Databricks DBUs, Redshift RPU-hours, Glue DPU-hours, BigQuery slots) and storage per GB-month; optimization means making the billed unit track useful work.
- Most waste is idle or unbounded compute: warehouses that never suspend, interactive clusters running production jobs, and queries that scan everything because a partition filter is missing.
- Attribute before optimizing: tag or separate compute per team and workload, and use the platforms' own usage views (Snowflake `QUERY_ATTRIBUTION_HISTORY`, BigQuery `INFORMATION_SCHEMA.JOBS`, Databricks `system.billing.usage`, AWS CUR 2.0) for chargeback.
- Estimate query cost before running it: BigQuery dry runs report bytes, `maximum_bytes_billed` makes an over-limit query fail without charge, and Athena workgroups cap data scanned.
- Storage tiering (S3 lifecycle rules, BigQuery long-term storage, transient tables in Snowflake) cuts growing-lake bills by large factors, but archive classes have minimum durations, minimum object sizes and retrieval delays that break live tables if applied blindly.
- Guardrails turn policy into enforcement: Snowflake resource monitors and budgets, BigQuery custom quotas, Redshift usage limits, Databricks compute policies.

## Learning objectives

- Attribute data platform costs to teams and workloads with tags, separate compute and usage views.
- Reduce storage cost with tiering, lifecycle rules and retention settings, without breaking tables.
- Reduce compute cost with right-sizing, autoscaling, auto-suspend and spot capacity.
- Estimate and cap query cost before running it.

## Core concepts

### What the FinOps foundations cover, and what this note adds

Billing models, unit-cost allocation, commitment discounts (Savings Plans and committed-use discounts), spot economics and egress are covered in depth in The-Distinguished-Engineer's FinOps volume, linked at the end.
In two sentences: tag everything and allocate shared cost with an explicit rule, and buy commitments only for the stable baseline measured over months, leaving peaks on demand or spot.
This note adds what those chapters leave out: the cost mechanics of warehouses and lakehouses, where a single query, a suspend setting or a lifecycle rule moves the bill more than any discount.

### The billing shapes of data platforms

| Shape | Examples (details in each platform note) | What drives cost | Main lever |
| :--- | :--- | :--- | :--- |
| Bytes scanned | BigQuery on-demand ($6.25 per TiB), Athena ($5 per TB), Redshift Spectrum on RA3 | Data read after pruning | Partitioning, clustering, column selection, byte caps |
| Credit or unit time | Snowflake credits per warehouse-hour, Databricks DBUs, Glue DPU-hours, Redshift Serverless RPU-hours | Time compute is up, times its size | Auto-suspend, right-sizing, workload isolation |
| Reserved capacity | BigQuery editions slots, Redshift provisioned nodes, Fabric capacity units | Capacity purchased, used or not | Size to the measured baseline, autoscale the peak |
| Serverless features | Snowpipe, Automatic Clustering, serverless tasks, predictive optimization | Volume processed in the background | Monitor separately; warehouse monitors miss them |
| Storage | Object storage per GB-month, warehouse storage, Time Travel and Fail-safe bytes | Bytes retained, class, versions kept | Tiering, retention, snapshot expiry, compaction |

Platform specifics live in [Snowflake Deep Dive](04-Snowflake-Deep-Dive.md), [Databricks Deep Dive](05-Databricks-Deep-Dive.md), [Amazon Redshift Deep Dive](06-Amazon-Redshift-Deep-Dive.md), [AWS Data Services](01-AWS-Data-Services.md), [Google Cloud Data Services](02-Google-Cloud-Data-Services.md) and [Azure Data Services](03-Azure-Data-Services.md).

### Attribution: who spent it

Optimization without attribution turns into a central team nagging everyone.
The data-platform version of tagging:

- **Separate compute per workload class and team.**
  One Snowflake warehouse per team and purpose (`finance_elt`, `finance_bi`), one BigQuery reservation or project per workload, Databricks clusters and jobs with required tags; the compute boundary is the cheapest attribution.
- **Query-level attribution where compute is shared.**
  Snowflake `QUERY_ATTRIBUTION_HISTORY` attributes credits to queries (excluding idle time, which `WAREHOUSE_METERING_HISTORY` exposes per warehouse); BigQuery `INFORMATION_SCHEMA.JOBS` gives `total_bytes_billed` and `total_slot_ms` per job with 180 days of history; Databricks `system.billing.usage` carries `custom_tags` and `usage_metadata`.
- **Query tags.**
  dbt and orchestrators can set query tags or labels (model name, job, team), so warehouse spend rolls up to the models that caused it.
- **Cloud bills.**
  AWS cost allocation tags must be activated in the billing console before they appear (up to 24 hours each for tag discovery and activation); CUR 2.0 through Data Exports is the detailed bill, refreshed each time AWS updates the source billing data, at least once a day.

Idle time is the part query-level attribution hides: a warehouse that runs 8 hours to serve 40 minutes of queries shows 40 minutes of query credits and 7 hours 20 minutes of unattributed idle, and that idle is usually the biggest saving.

### Compute levers

- **Suspend idle compute.**
  Snowflake bills per second with a 60-second minimum per resume and defaults to a 600-second auto-suspend; Databricks all-purpose compute auto-terminates after 10 to 10,000 idle minutes and serverless SQL warehouses auto-stop after 10 minutes by default.
  The Snowflake note's Example 2 shows a sparse BI warehouse billing 34.6 credits at the default setting and 10.0 at 60 seconds for the same queries.
- **Right-size.**
  Bigger is faster only for queries that parallelize; check whether queries are slow (scale up) or queued (scale out with multi-cluster or autoscaling), and size down until spilling or queueing appears.
- **Use the cheap compute type for production.**
  Databricks jobs compute lists at a fraction of all-purpose compute per DBU, and Glue Flex trades start-up latency for a lower DPU-hour rate.
- **Isolate workloads.**
  ELT and BI on separate warehouses or reservations means each is sized for its own shape and neither queues behind the other.
- **Spot for fault-tolerant Spark.**
  Spot discounts reach up to 90% with a two-minute interruption notice; keep drivers and primary nodes on demand, use EMR instance fleets with the price-capacity-optimized allocation strategy (the default from EMR 6.10.0), and accept retries of lost tasks ([Spark Deployment and Operations](../08-Batch-Processing/08-Spark-Deployment-and-Operations.md)).
- **Make pipelines incremental.**
  Rebuilding a 5-billion-row model every hour is a cost decision; incremental models and microbatches ([dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md)) are usually the largest single compute saving in a dbt project.

### Estimating query cost before running it

| Platform | Before running | Hard cap |
| :--- | :--- | :--- |
| BigQuery | Dry run (`bq query --dry_run`, or the console estimate) reports bytes processed, an upper bound | `maximum_bytes_billed`: an over-limit query fails without charge; custom quotas per project (default 200 TiB per day) and per user |
| Athena | `EXPLAIN` and partition design; bytes scanned shown after execution | Workgroup per-query and per-workgroup data usage limits |
| Snowflake | `EXPLAIN` and query profile partition counts on a sample run | `STATEMENT_TIMEOUT_IN_SECONDS` (default 172,800, two days), resource monitors |
| Databricks | Query profile on a sample | Compute policies capping size and DBUs per hour, SQL warehouse timeouts |
| Redshift | `EXPLAIN` for redistribution and scans | Query monitoring rules, usage limits for Spectrum and concurrency scaling |

On BigQuery on-demand, cost is bytes in the columns read after partition pruning: `SELECT *` reads every column, and `LIMIT` does not reduce bytes on non-clustered tables.
Every query bills at least 10 MB per table referenced and 10 MB per query.

### Storage levers

- **Lifecycle rules on object storage.**
  S3 classes trade storage price for retrieval cost and minimums: Standard-IA and One Zone-IA have a 30-day minimum duration and a 128 KB minimum billable size, Glacier Instant Retrieval 90 days and 128 KB, Glacier Flexible Retrieval 90 days and Deep Archive 180 days with 40 KB of metadata overhead per object; since September 2024 objects under 128 KB do not transition by default.
  Intelligent-Tiering moves objects between access tiers automatically for a monitoring fee ($0.0025 per 1,000 objects per month in us-east-1) with no retrieval charges, which suits data whose access pattern you cannot predict.
- **Never archive live table files.**
  An Iceberg or Delta table's current snapshot may reference old data files; moving them to Flexible Retrieval or Deep Archive makes queries fail until a restore completes.
  Expire snapshots and archive by partition at the table level (or use Intelligent-Tiering), not with prefix lifecycle rules on table directories.
- **Warehouse retention.**
  BigQuery moves partitions unchanged for 90 days to long-term storage automatically (half price for physical storage and for logical storage in the US multi-region, about 30% off for logical storage in regions such as us-central1); Snowflake charges for Time Travel and Fail-safe bytes, so transient tables for rebuildable data and shorter retention on staging schemas matter.
- **Compaction and snapshot expiry.**
  Small files cost requests and planning time, and unexpired snapshots keep deleted data billable ([Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md)).
- **Delete what nobody reads.**
  Access logs and query history show tables untouched for months; deprecate, then drop them ([Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md)).

### Guardrails

```mermaid
flowchart LR
    T[Tags and separate compute] --> A[Attribution views and CUR]
    A --> R[Review: top workloads, idle time, growth]
    R --> L[Levers: suspend, right-size, incremental, tiering]
    L --> G[Guardrails: monitors, quotas, policies, usage limits]
    G --> A
```

| Platform | Guardrail | What it enforces |
| :--- | :--- | :--- |
| Snowflake | Resource monitors | Credit quota per interval for warehouses, with notify, suspend and suspend-immediate actions |
| Snowflake | Budgets | Monthly limits with forecast alerts across warehouses and serverless features; can call procedures |
| BigQuery | Custom quotas and `maximum_bytes_billed` | Bytes per day per project or user; per-query byte ceiling |
| Redshift | Usage limits | Spectrum TB, concurrency scaling minutes, Serverless RPU-hours; log, alert or disable |
| Databricks | Compute policies | Allowed instance types, sizes, auto-termination, required tags, DBU-per-hour ceilings |

Guardrails should fail closed for runaway risks (a byte cap on scheduled queries) and alert for gradual growth (budgets), because a hard stop on a month-end finance job is also a cost.

## Worked examples

### Example 1: what a query will cost on BigQuery on-demand

A table holds three years of daily partitions, 200 GiB per day across 40 equally sized columns, priced at $6.25 per TiB (on-demand, checked 2026-12-06).

```python
PRICE_PER_TIB = 6.25
GIB_PER_DAY, DAYS, COLUMNS = 200, 3 * 365, 40

def cost(days_read: int, columns_read: int) -> tuple[float, float]:
    gib = GIB_PER_DAY * days_read * columns_read / COLUMNS
    return gib / 1024, gib / 1024 * PRICE_PER_TIB

cases = {
    "SELECT * over all history": (DAYS, COLUMNS),
    "4 columns, all history": (DAYS, 4),
    "4 columns, last 30 days (partition filter)": (30, 4),
    "4 columns, last 30 days, LIMIT 10 (LIMIT does not reduce bytes)": (30, 4),
}
for name, (d, c) in cases.items():
    tib, usd = cost(d, c)
    print(f"{name:66s} {tib:9.2f} TiB  ${usd:10.2f}")
print(f"dashboard refreshing the 30-day query every 15 minutes for a 30-day month: "
      f"${cost(30, 4)[1] * 4 * 24 * 30:,.2f}")
```

```text
SELECT * over all history                                             213.87 TiB  $   1336.67
4 columns, all history                                                 21.39 TiB  $    133.67
4 columns, last 30 days (partition filter)                              0.59 TiB  $      3.66
4 columns, last 30 days, LIMIT 10 (LIMIT does not reduce bytes)         0.59 TiB  $      3.66
dashboard refreshing the 30-day query every 15 minutes for a 30-day month: $10,546.88
```

Column selection cuts the cost tenfold and the partition filter another 36-fold; `LIMIT` changes nothing.
The last line is how a reasonable query becomes a large bill: a $3.66 query run 2,880 times a month.
BigQuery's result cache would serve unchanged repeats for free, but a table that loads every 15 minutes invalidates it, so the fixes are a pre-aggregated table, a longer refresh interval, or slots instead of on-demand for that workload.
A dry run before deploying the dashboard would have reported the bytes per refresh.

### Example 2: tiering a growing lake on S3

A lake receives 20 TB of new data a month and keeps everything.
Policy: Standard for 30 days, Standard-IA until 90 days, Glacier Instant Retrieval until a year, then Glacier Deep Archive; prices are us-east-1 list prices from the AWS Price List API (published 2026-11-29 and 2026-11-20); request, transition and retrieval charges are excluded.

```python
TB = 1000
NEW_TB_PER_MONTH, MONTHS = 20, 36

def standard_cost(gb):
    tiers = [(50 * TB, 0.023), (450 * TB, 0.022), (float("inf"), 0.021)]
    cost, left = 0.0, gb
    for size, price in tiers:
        take = min(left, size)
        cost += take * price
        left -= take
        if left <= 0:
            break
    return cost

def class_for_age(age_months):
    if age_months < 1:
        return "standard"
    if age_months < 3:
        return "ia"
    if age_months < 12:
        return "glacier_ir"
    return "deep_archive"

PRICE = {"ia": 0.0125, "glacier_ir": 0.004, "deep_archive": 0.00099}
total_std = total_lc = 0.0
for month in range(1, MONTHS + 1):
    cohorts = [month - m for m in range(1, month + 1)]
    gb_each = NEW_TB_PER_MONTH * TB
    all_std = standard_cost(gb_each * len(cohorts))
    by_class = {}
    for age in cohorts:
        c = class_for_age(age)
        by_class[c] = by_class.get(c, 0) + gb_each
    lc = standard_cost(by_class.get("standard", 0)) + sum(by_class.get(c, 0) * p for c, p in PRICE.items())
    total_std += all_std
    total_lc += lc
    if month in (1, 3, 12, 24, 36):
        print(f"month {month:2d}: stored {len(cohorts) * NEW_TB_PER_MONTH:4d} TB  all-Standard ${all_std:10,.2f}  lifecycle ${lc:10,.2f}")
print(f"36-month total: all-Standard ${total_std:,.2f}  lifecycle ${total_lc:,.2f}  saving {1 - total_lc / total_std:.1%}")
```

```text
month  1: stored   20 TB  all-Standard $    460.00  lifecycle $    460.00
month  3: stored   60 TB  all-Standard $  1,370.00  lifecycle $    960.00
month 12: stored  240 TB  all-Standard $  5,330.00  lifecycle $  1,680.00
month 24: stored  480 TB  all-Standard $ 10,610.00  lifecycle $  1,917.60
month 36: stored  720 TB  all-Standard $ 15,670.00  lifecycle $  2,155.20
36-month total: all-Standard $293,480.00  lifecycle $60,630.00  saving 79.3%
```

Storage cost falls by about four fifths over three years, because most bytes in a growing lake are old.
What the model leaves out decides whether the policy is safe:

- Glacier Instant Retrieval charges per GB retrieved, so a monthly full-history backfill could cost more than it saves; Deep Archive data is not readable at all until restored.
- Live Iceberg or Delta files must not be archived by a prefix rule; archive whole partitions that the table no longer needs, after expiring snapshots.
- Objects under 128 KB are billed as 128 KB in the IA and Glacier Instant Retrieval classes, so a lake of small files should be compacted before tiering.

### Example 3: a monthly chargeback query (illustrative)

Illustrative Snowflake SQL, not executed here, that splits a month's warehouse credits into query-attributed and idle per warehouse:

```sql
WITH metered AS (
  SELECT warehouse_name,
         SUM(credits_used_compute) AS compute_credits,
         SUM(credits_attributed_compute_queries) AS query_credits
  FROM snowflake.account_usage.warehouse_metering_history
  WHERE start_time >= DATEADD(month, -1, CURRENT_DATE)
  GROUP BY warehouse_name
)
SELECT warehouse_name,
       ROUND(compute_credits, 1) AS compute_credits,
       ROUND(query_credits, 1) AS query_credits,
       ROUND(compute_credits - query_credits, 1) AS idle_credits,
       ROUND(100 * (compute_credits - query_credits) / NULLIF(compute_credits, 0), 1) AS idle_pct
FROM metered
ORDER BY idle_credits DESC;
```

The output ranks warehouses by idle credits, which is the list to fix first (shorter auto-suspend, consolidation, smaller size); `QUERY_ATTRIBUTION_HISTORY` then splits the query credits by user, role or query tag for team chargeback.
The equivalent on Databricks groups `system.billing.usage` by `custom_tags` and joins `system.billing.list_prices`; on BigQuery it sums `total_slot_ms` or `total_bytes_billed` from `INFORMATION_SCHEMA.JOBS` by label.

## Pitfalls

- Optimizing before attributing, so effort goes to visible workloads rather than expensive ones.
- Reading query-attributed credits as the whole bill and missing idle warehouse time.
- Leaving default auto-suspend and auto-termination settings on sparse workloads.
- Scheduling dashboards to refresh far more often than the data changes.
- Relying on `LIMIT` to make BigQuery or Athena queries cheap.
- Applying prefix lifecycle rules to live table directories and breaking Iceberg or Delta tables.
- Tiering small-file data into classes with a 128 KB minimum billable size.
- Using warehouse resource monitors as the only guardrail while serverless features grow unmonitored.
- Buying commitments for peak usage instead of the measured baseline.
- Treating spot capacity as free: interruptions add retries and delay, which is fine for batch and wrong for latency-sensitive jobs.

## Interview questions

> [!question]- cloud-cost-billing-shapes | What are the main billing shapes of data platforms, and the main lever for each?
> Bytes scanned (pruning and column selection), compute time (suspend, right-size, isolate), reserved capacity (size to the baseline), serverless features (monitor separately) and storage (tiering and retention).
> Knowing the shape tells you which design choice moves the bill.

> [!question]- cloud-cost-idle | Query-level attribution says a warehouse used 40 credits but the bill says 200. Where did the rest go?
> Idle time: the warehouse was running without queries, which query attribution excludes.
> Shorter auto-suspend, consolidation of underused warehouses or a smaller size recover it.

> [!question]- cloud-cost-estimate-bq | How do you know what a BigQuery query will cost before running it, and how do you cap it?
> A dry run reports the bytes it would process, which times the on-demand rate gives an upper-bound cost.
> `maximum_bytes_billed` makes an over-limit query fail without charge, and custom quotas cap bytes per day per project or user.

> [!question]- cloud-cost-limit | Does adding LIMIT 10 reduce the cost of a BigQuery or Athena query?
> No, on non-clustered tables the engine still reads the selected columns of every partition in scope.
> Select fewer columns and filter on partition or clustering columns instead.

> [!question]- cloud-cost-lifecycle-tables | Why is a prefix lifecycle rule to Glacier dangerous on an Iceberg or Delta table directory?
> The current snapshot can still reference old data files, and archived files cannot be read without a restore, so queries fail.
> Expire snapshots and archive partitions at the table level, or use Intelligent-Tiering, which keeps objects readable.

> [!question]- cloud-cost-small-objects | Why can tiering a small-file lake to Standard-IA increase cost?
> Standard-IA and Glacier Instant Retrieval bill each object as at least 128 KB, and objects under 128 KB do not transition by default.
> Compact small files first, then tier.

> [!question]- cloud-cost-spot | How do you use spot capacity safely for Spark?
> Keep the driver and primary nodes on demand, run executors on diversified spot pools with a capacity-aware allocation strategy, and rely on task retries.
> Spot gives up to a 90% discount with a two-minute interruption notice, so keep latency-critical jobs off it.

> [!question]- cloud-cost-guardrails | Which guardrails would you set up on a new Snowflake or BigQuery account?
> Snowflake: resource monitors on warehouses, budgets for serverless features, short statement timeouts and auto-suspend on BI warehouses.
> BigQuery: `maximum_bytes_billed` on scheduled and BI queries, custom quotas per project and user, and separate reservations for ELT and BI.

## Further reading

- Google Cloud, [BigQuery cost control best practices](https://docs.cloud.google.com/bigquery/docs/best-practices-costs) and [custom quotas](https://docs.cloud.google.com/bigquery/docs/custom-quotas).
- AWS, [S3 storage classes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-class-intro.html) and [lifecycle transition considerations](https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-transition-general-considerations.html).
- Snowflake, [Resource monitors](https://docs.snowflake.com/en/user-guide/resource-monitors) and [Budgets](https://docs.snowflake.com/en/user-guide/budgets).
- Databricks, [Compute policies](https://docs.databricks.com/aws/en/admin/clusters/policies) and [billing system tables](https://docs.databricks.com/aws/en/admin/system-tables/billing).
- FinOps Foundation, [FinOps Framework](https://www.finops.org/framework/) - the organizational practice around these levers.
- [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) - sizing data volumes before pricing them.

## Related in the library

- [The-Distinguished-Engineer: Cloud Billing Models and Unit Cost Allocation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_09_FinOps_and_Cloud_Economics/Chapter_01_Cloud_Billing_Models_and_Unit_Cost_Allocation.md) - billing exports, tags and labels, shared-cost allocation and FOCUS.
- [The-Distinguished-Engineer: Commitment Discounts, Savings Plans vs CUDs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_09_FinOps_and_Cloud_Economics/Chapter_02_Commitment_Discounts_Savings_Plans_vs_CUDs.md) - sizing commitments to the baseline.
- [The-Distinguished-Engineer: Spot Economics and Interruption Handling](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_09_FinOps_and_Cloud_Economics/Chapter_03_Spot_Economics_and_Interruption_Handling.md) - spot pricing and interruption-tolerant design.
- [The-Distinguished-Engineer: FinOps Organizational Practices and Automation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_09_FinOps_and_Cloud_Economics/Chapter_06_FinOps_Organizational_Practices_and_Automation.md) - chargeback, showback and automation.
- [The-Quant-Prep: Non-Functional Design](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/16-Non-Functional-Design.md) - owned versus cloud capacity for a daily risk burst, applied in finance.
- [The-Quant-Prep: Pricing at Scale](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/06-Pricing-at-Scale.md) - cloud-burst sizing worked examples, applied in finance.
