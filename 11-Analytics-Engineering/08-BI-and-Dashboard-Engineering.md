---
type: concept
track: [analytics, pipelines]
tier: core
status: solid
prereqs: [dimensional-modeling]
est_hours: 1.5
aliases: [BI engineering, Dashboard performance, BI as code, Aggregate awareness, DirectQuery]
sources: [Microsoft Learn - Semantic model modes in the Power BI service (updated 2025-12-01) https://learn.microsoft.com/en-us/power-bi/connect-data/service-dataset-modes-understand, Microsoft Learn - Direct Lake overview (updated 2026-11-02) https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview, Microsoft Learn - Power BI Desktop projects PBIP (updated 2026-11-23) https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview, Looker documentation - Aggregate awareness https://docs.cloud.google.com/looker/docs/aggregate_awareness, Evidence repository https://github.com/evidence-dev/evidence, Lightdash repository https://github.com/lightdash/lightdash, Examples executed on DuckDB v2.0.1 (CLI and Python)]
---

# BI and Dashboard Engineering

## TL;DR

- A BI tool reaches data in one of three ways: live queries against the warehouse, an extract or import copied into the tool's own engine, or a cache in between; each trades freshness against speed, cost and concurrency.
- Dashboard performance is a data-modeling problem first: serve tiles from narrow, pre-aggregated tables at the grain the dashboard needs, keep the number of queries per page low, and let the BI tool route to aggregates (Looker aggregate awareness, Power BI aggregations).
- Pre-aggregation only works for additive measures; ratios must be stored as numerator and denominator, and distinct counts need their own rollup or a sketch.
- BI as code (LookML, Power BI projects in TMDL and PBIR, Evidence, Lightdash) puts dashboards and their definitions in Git, so they get review, diffs and CI like transformation code.
- Metric drift between dashboards comes from logic living in the BI layer; the fix is one governed definition (semantic layer or certified mart) and BI that reads it, plus monitoring that flags disagreements.

## Learning objectives

- Compare BI tools and their data access modes: live, extract or import, and cached.
- Design dashboards and their backing tables so they perform at scale.
- Manage BI as code with version control and CI.
- Detect and prevent metric drift between dashboards.

## Core concepts

### What BI engineering is responsible for

Analysts design what a dashboard shows; the data side owns whether it is fast, correct and consistent.
That means the tables a dashboard reads, the access mode, the caching and refresh schedule, the metric definitions it uses, and the deployment process for the dashboard itself.
A slow or contradictory dashboard is usually a modeling or governance failure that surfaces in the BI layer.

### Data access modes

```mermaid
flowchart LR
    W[(Warehouse or lakehouse)] -->|live query per interaction| L[Live connection]
    W -->|scheduled copy into BI engine| E[Extract or Import]
    W -->|query, then reuse result for TTL| C[Cache layer]
    W -->|engine reads lake files directly| D[Direct Lake style]
    L --> U[Users]
    E --> U
    C --> U
    D --> U
```

| Mode | Examples | Freshness | Interaction speed | Cost driver | Main risk |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Live | Looker, Tableau live connections, Power BI DirectQuery, Superset | Current | Depends on warehouse; every click is a query | Warehouse compute per interaction, concurrency | Slow pages and warehouse queueing under load |
| Extract or import | Tableau extracts (Hyper engine), Power BI Import (VertiPaq) | As of last refresh | Fast, in-memory or local columnar | Refresh compute and BI capacity memory | Stale data; refresh windows and model size limits |
| Cache | Looker result cache and PDTs, warehouse result caches, BI query caches | Bounded by TTL or trigger | Fast on hits | Misses still hit the warehouse | Serving stale or inconsistent results across tiles |
| Lake-direct | Power BI Direct Lake on Fabric | Near current after framing | Near import speed | Fabric capacity | Platform-specific guardrails |

Power BI makes the trade-off explicit, so it is a good reference (Microsoft Learn, updated 2025-12-01):

- Import loads the whole model into memory; VertiPaq compression of around 10x is typical, scheduled refresh is limited to 8 times a day on shared capacity and 48 on Premium, and a full refresh reloads every table.
- DirectQuery stores only metadata and sends native queries to the source on every interaction; DAX and Power Query are limited to what translates to the source dialect.
- Composite models mix modes per table; the recommended pattern is dimensions in Import or Dual, facts in DirectQuery, and hybrid tables combine imported history with a DirectQuery partition for recent data.
- Direct Lake (Fabric only) loads Delta table columns from OneLake into VertiPaq on demand; its "refresh" is framing, a metadata-only operation that takes seconds, and it is bounded by per-SKU guardrails (for example, 300 million rows per table on F2 to F32, 1.5 billion on F64, per the Direct Lake overview updated 2026-11-02).

Choosing: import or extract when data changes a few times a day and the model fits; live when freshness matters and the warehouse can absorb the concurrency; composite or lake-direct when facts are too large to import but dimensions are small.

### Why dashboards are slow

A dashboard page is many queries.
Twelve tiles, each with a filter set, issue at least twelve queries on load and more on every filter change, often concurrently from every viewer.
Typical causes, roughly in order of frequency:

1. Tiles query the most detailed fact table to draw monthly lines.
2. Each tile re-joins the same large tables with slightly different SQL, so nothing is reused.
3. Filters on high-cardinality columns force full scans because the table is not clustered or partitioned on them.
4. The page fans out queries faster than the warehouse's concurrency limit, so they queue.
5. Calculated fields in the BI tool push expensive expressions into every query.

### Designing for performance

- **Serve from the right grain.**
  Build rollup tables (daily by region and product, for example) for dashboard tiles, and leave the detailed fact for drill-through.
  A daily rollup is often thousands of rows where the fact is billions.
- **Store additive components, not ratios.**
  Store `revenue` and `orders`, compute AOV as `SUM(revenue) / SUM(orders)` at query time; [Semantic Layer and Metrics](06-Semantic-Layer-and-Metrics.md) shows why averaging stored ratios is wrong.
- **Treat distinct counts specially.**
  Distinct users cannot be summed across days; build one rollup per reporting grain, or store a mergeable sketch such as HyperLogLog where approximate answers are acceptable.
- **Let the tool route to aggregates.**
  Looker aggregate awareness picks the smallest `aggregate_table` (persisted as a PDT) that can answer a query; it supports sum, count, min, max and average measures, can derive coarser timeframes from finer ones, and falls back to the base table for distinct counts and other measure types.
  Power BI user-defined aggregations do the same for Import aggregation tables over DirectQuery facts.
- **Cluster and partition for the filters people use.**
  Date first, then the most common filter; see [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md).
- **Limit queries per page.**
  Fewer, denser tiles; load secondary tabs lazily; avoid "one query per KPI card" designs where one query could return all KPIs.
- **Isolate BI compute.**
  Give dashboards their own warehouse or pool, sized for concurrency rather than single-query speed, so ELT jobs do not queue behind viewers and vice versa (see [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md)).
- **Refresh rollups with the pipeline.**
  Build rollups as dbt models downstream of the facts so a dashboard is never fresher in one tile than another.

### BI as code

Dashboards built by clicking are hard to review, diff, test or restore.
The trend is to store BI definitions as text in Git:

| Tool | What is in Git | Notes |
| :--- | :--- | :--- |
| Looker | LookML views, explores, dashboards | Git-native; development mode per user; validator in CI |
| Power BI | Power BI Project (`.pbip`) folders: semantic model in TMDL, report definitions as JSON (PBIR) | Deploy through Fabric Git integration or APIs; some report files are undocumented and unsupported for external edits (Microsoft Learn, updated 2026-11-23) |
| Tableau | `.twb` workbooks are XML | Diffable but verbose; most teams use server APIs for deployment |
| Lightdash | Metrics and dimensions in dbt YAML `meta`, charts in its app | Open source; reads the dbt project directly |
| Evidence | Markdown pages with SQL blocks, built into a static site | Open source (MIT); reports reviewed like documentation |
| Superset | Dashboards exported as YAML bundles | Import and export through CLI and API |

What BI as code enables: pull-request review of metric and layout changes, CI checks (LookML validator, broken field references after a dbt rename), promotion through environments, and recovery of a deleted dashboard from history.
The cost: BI authors need Git skills, and some tools' formats are verbose or partially undocumented, so diffs are noisy.

### Metric drift

Metric drift is two dashboards showing different values for what users believe is the same metric.
Root causes:

- The metric is defined separately in each dashboard (calculated fields, custom SQL).
- Dashboards read different tables (a rollup and the fact, or an old copy).
- Different filters are baked in silently (test accounts, refunds, time zones).
- Different freshness: one tile from an extract refreshed at 06:00, another live.

Prevention, in order of leverage:

1. One definition per metric in a semantic layer or governed mart (see [Semantic Layer and Metrics](06-Semantic-Layer-and-Metrics.md)).
2. Certified datasets and dashboards, with uncertified content visibly labelled.
3. BI code review that rejects calculated fields redefining a certified metric.
4. Lineage from dashboards to models, so a model change shows which dashboards it affects (dbt exposures or the BI tool's own lineage).
5. A reconciliation check: compute the headline metrics from the governed source daily and compare with what key dashboards display, alerting on differences.

## Worked examples

### Example 1: a tile against the fact table and against a rollup

A 20-million-row sales fact and a daily-by-region rollup, built in DuckDB v2.0.1:

```sql
SELECT setseed(0.42);
CREATE OR REPLACE TABLE fct_sales AS
SELECT i AS sale_id,
       DATE '2025-01-01' + CAST(floor(random() * 365) AS INTEGER) AS sale_date,
       (['north','south','east','west'])[1 + CAST(floor(random() * 4) AS INTEGER)] AS region,
       CAST(floor(random() * 1000) AS INTEGER) AS product_id,
       round(random() * 200, 2) AS amount,
       CAST(floor(random() * 2000000) AS INTEGER) AS customer_id
FROM range(20000000) t(i);

CREATE OR REPLACE TABLE agg_sales_daily_region AS
SELECT sale_date, region, SUM(amount) AS revenue, COUNT(*) AS orders
FROM fct_sales GROUP BY ALL;
```

| fact_rows | rollup_rows |
| ---: | ---: |
| 20000000 | 1460 |

The tile shows monthly revenue and AOV by region.
Against the fact it is `SUM(amount)` and `SUM(amount) / COUNT(*)`; against the rollup it is `SUM(revenue)` and `SUM(revenue) / SUM(orders)`.
A Python script ran each query 20 times after a warm-up on a 12-thread laptop and compared the results:

```python
import statistics
import time

import duckdb

con = duckdb.connect("bi.duckdb", read_only=True)
queries = {
    "fact": "SELECT date_trunc('month', sale_date) AS m, region, SUM(amount) AS revenue, SUM(amount) / COUNT(*) AS aov FROM fct_sales GROUP BY ALL",
    "rollup": "SELECT date_trunc('month', sale_date) AS m, region, SUM(revenue) AS revenue, SUM(revenue) / SUM(orders) AS aov FROM agg_sales_daily_region GROUP BY ALL",
}
results = {}
for name, sql in queries.items():
    con.execute(sql).fetchall()  # warm-up
    times = []
    for _ in range(20):
        t0 = time.perf_counter()
        rows = con.execute(sql).fetchall()
        times.append((time.perf_counter() - t0) * 1000)
    results[name] = sorted(rows)
    print(f"{name:6s} rows={len(rows)} median_ms={statistics.median(times):.2f} p90_ms={sorted(times)[17]:.2f}")

same = all(
    a[0] == b[0] and a[1] == b[1] and abs(a[2] - b[2]) < 1e-6 * abs(a[2]) and abs(a[3] - b[3]) < 1e-9 * abs(a[3])
    for a, b in zip(results["fact"], results["rollup"])
)
print("results identical within float tolerance:", same)
print("threads:", con.execute("SELECT current_setting('threads')").fetchone()[0], "duckdb:", duckdb.__version__)
```

Two runs printed:

```text
fact   rows=48 median_ms=1551.72 p90_ms=1857.75
rollup rows=48 median_ms=3.29 p90_ms=53.05
results identical within float tolerance: True

fact   rows=48 median_ms=1201.78 p90_ms=1478.64
rollup rows=48 median_ms=8.76 p90_ms=134.69
results identical within float tolerance: True
```

The rollup answers the same 48 rows more than a hundred times faster at the median, with identical results because AOV is computed from summed components.
Absolute times are noisy on a shared laptop; the ratio is the point.
On a warehouse billed by bytes scanned or compute time, the same ratio applies to cost, multiplied by every viewer and every filter click.

### Example 2: choosing an access mode

A sales operations dashboard: 300 viewers, peak 9:00 to 10:00, data loaded hourly, a 2-billion-row order-line fact, a 50,000-row customer dimension.

- Import of the full fact is out: it exceeds what a reasonable model holds in memory and an hourly full refresh would be expensive.
- Pure DirectQuery on the fact sends every viewer's every click to the warehouse at peak; with a dozen tiles per page that is thousands of concurrent queries in the busy hour.
- A good design: an hourly dbt rollup at day, region, product-category grain (millions of rows) imported or aggregate-aware; the customer dimension in Import or Dual; drill-through to order lines as DirectQuery with a mandatory date filter.

The design moves almost all interactive load onto a small in-memory model and keeps the warehouse for rare detail queries.

### Example 3: diagnosing drift

Finance's dashboard shows March revenue of 4.12M and the CEO dashboard shows 4.31M.
A systematic diagnosis:

1. Compare the SQL each dashboard issues (BI query logs or warehouse query history), not the definitions people describe.
2. Finance's query reads `fct_orders` and filters `status <> 'refunded'`; the CEO tile reads an old extract of `orders_daily`, which includes refunds and was last refreshed before late March adjustments.
3. Two causes: a different definition (refunds) and different freshness.
4. Fix: define `net_revenue` once, point both dashboards at it, retire the extract, and add a daily check that the CEO tile's value matches the governed metric.

## Pitfalls

- Pointing dashboards at the most detailed fact table and adding warehouse compute when they are slow.
- Storing averages, rates or distinct counts in rollups and letting BI tools re-aggregate them.
- Mixing extracts and live sources on one page, so tiles disagree because they were refreshed at different times.
- Putting business logic in BI calculated fields, which recreates drift and hides logic from lineage.
- Sharing one warehouse between ELT and BI, so morning loads slow dashboards and dashboard spikes slow loads.
- Treating dashboards as disposable: no version control, no owner, no deprecation, hundreds of stale dashboards nobody trusts.
- Assuming BI as code is all-or-nothing; even storing semantic models in Git while reports stay in the tool removes most drift risk.
- Ignoring BI tool limits (refresh counts, model size, concurrency) until the busiest morning of the quarter.

## Interview questions

> [!question]- ae-bi-access-modes | Compare live, extract and cached access for a BI tool.
> Live queries the warehouse on every interaction: always fresh, but speed and cost depend on the warehouse and concurrency.
> Extract or import copies data into the BI engine: fast but only as fresh as the last refresh and bounded by memory.
> A cache reuses query results for a time-to-live: fast on hits, stale within the TTL, and misses still hit the warehouse.

> [!question]- ae-bi-slow-dashboard | A dashboard takes 40 seconds to load. Where do you look first?
> At the queries it issues: how many per page, which tables they scan and at what grain.
> The usual fix is a rollup at the dashboard's grain with clustering on common filters, not a bigger warehouse.

> [!question]- ae-bi-preagg-ratios | Why must a rollup store revenue and order count rather than average order value?
> AOV is non-additive, so averaging stored AOVs across days or regions weights groups incorrectly.
> Storing the additive components lets any grain compute the correct ratio as sum over sum.

> [!question]- ae-bi-aggregate-awareness | What does Looker aggregate awareness do, and what can it not serve?
> It routes each query to the smallest persisted aggregate table that can answer it, deriving coarser timeframes from finer ones.
> It cannot serve distinct counts from an aggregate (other than exact matches or approximate options) and falls back to the base table for unsupported measure types.

> [!question]- ae-bi-composite | When is a Power BI composite model the right choice?
> When the fact is too large or too fresh to import but dimensions are small.
> Put dimensions in Import or Dual and the fact in DirectQuery, so slicers are in memory and fact queries are single native joins.

> [!question]- ae-bi-as-code | What does BI as code give you, and what does it cost?
> Review, diffs, CI validation, environment promotion and recovery for dashboards and their definitions.
> It costs Git skills for BI authors and noisy diffs where a tool's format is verbose or partly undocumented.

> [!question]- ae-bi-metric-drift | Two dashboards disagree on revenue. List the root causes to check.
> Different definitions, different source tables, different hidden filters, and different freshness.
> Compare the actual SQL each issues, then fix by pointing both at one governed definition and adding a reconciliation check.

> [!question]- ae-bi-workload-isolation | Why give BI its own warehouse or compute pool?
> Dashboard load is bursty and concurrency-bound while ELT is throughput-bound, so sharing compute lets each slow the other.
> Separate pools let you size BI for concurrency and ELT for throughput and attribute cost to each.

## Further reading

- Microsoft Learn, [Semantic model modes in the Power BI service](https://learn.microsoft.com/en-us/power-bi/connect-data/service-dataset-modes-understand) and [Direct Lake overview](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview).
- Microsoft Learn, [Power BI Desktop projects](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview) - PBIP, TMDL and Git.
- Looker documentation, [Aggregate awareness](https://docs.cloud.google.com/looker/docs/aggregate_awareness).
- Evidence, [repository](https://github.com/evidence-dev/evidence); Lightdash, [repository](https://github.com/lightdash/lightdash).
- [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) and [Wide Tables and One Big Table](../04-Data-Modeling/09-Wide-Tables-and-One-Big-Table.md) - the table shapes BI reads best.
- [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md) - when dashboards need sub-second answers on fresh event data.

## Related in the library

- [The-Data-Scientist: Dashboards and Data Apps](https://github.com/shreejitverma/The-Data-Scientist/blob/main/05-EDA-and-Visualization/08-Dashboards-and-Data-Apps.md) - dashboard design and code-based data apps; this note covers the engineering behind BI: access modes, performance, BI as code and metric drift.
