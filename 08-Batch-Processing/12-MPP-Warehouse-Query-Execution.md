---
type: concept
track: [pipelines, platform, ml]
tier: advanced
status: solid
prereqs: [query-processing-and-optimizers, row-stores-vs-column-stores]
est_hours: 2
aliases: [MPP, Massively parallel processing, Shared-nothing, Data distribution, Query profile, Micro-partition pruning]
sources: [DeWitt and Gray - Parallel Database Systems The Future of High Performance Database Systems CACM 1992, Dageville et al. - The Snowflake Elastic Data Warehouse SIGMOD 2016, Gupta et al. - Amazon Redshift and the Case for Simpler Data Warehouses SIGMOD 2015, Melnik et al. - Dremel Interactive Analysis of Web-Scale Datasets VLDB 2010, Snowflake docs - Micro-partitions and data clustering https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions, Snowflake docs - Using persisted query results https://docs.snowflake.com/en/user-guide/querying-persisted-results, Snowflake docs - Monitor query activity with Query Profile https://docs.snowflake.com/en/user-guide/ui-snowsight-activity, Amazon Redshift docs - Distribution styles https://docs.aws.amazon.com/redshift/latest/dg/c_choosing_dist_sort.html, Amazon Redshift docs - Evaluating the query plan https://docs.aws.amazon.com/redshift/latest/dg/c_data_redistribution.html, Examples executed on DuckDB v2.0.1 as a single-node stand-in]
---

# MPP Warehouse Query Execution

## TL;DR

- An MPP (massively parallel processing) warehouse splits every table across many workers and runs each query as parallel fragments that exchange data only where the plan needs to co-locate rows: joins, aggregations and sorts.
- Performance is decided by three questions: how much data the scan reads after pruning, how much data moves between workers, and whether intermediate state fits in memory or spills.
- Redshift makes data placement explicit (distribution styles and sort keys on a fixed cluster); Snowflake and BigQuery separate storage from compute and rely on automatic layout, metadata pruning and elastic compute.
- Pruning works only when data storage order correlates with filter columns: min and max metadata per micro-partition, block or row group skips nothing on randomly ordered data.
- Diagnose from the query profile, in order: partitions scanned versus total, bytes spilled (local, then remote), the operator with most time, exploding joins, and data shuffled or broadcast.

## Learning objectives

- Explain massively parallel processing, shared-nothing execution and data distribution.
- Describe how Snowflake, BigQuery and Redshift execute queries, and how their designs differ.
- Explain pruning, result caching and spilling in warehouses.
- Diagnose slow warehouse queries from query profiles.

## Core concepts

### From one node to many

An MPP warehouse is a parallel database in the sense DeWitt and Gray described in 1992: many nodes, each with its own CPU, memory and storage share, and a query optimizer that produces a plan whose operators run on all of them at once.
Each node runs the same operators on its slice of the data; exchange operators move rows between nodes when an operator needs all rows for a key in one place.
Columnar storage and vectorized execution happen inside each node (see [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) and [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md)); MPP adds distribution and data movement on top.

```mermaid
flowchart TB
    Q[SQL] --> L[Leader or cloud services: parse, optimize, plan fragments, cache lookup]
    L --> N1[Node or worker 1: scan, filter, partial aggregate]
    L --> N2[Node or worker 2]
    L --> N3[Node or worker 3]
    N1 <-->|redistribute or broadcast| N2
    N2 <-->|exchange| N3
    N1 --> F[Final aggregate, sort, limit]
    N2 --> F
    N3 --> F
    F --> L
    L --> R[Result, also stored for reuse]
```

The cost of a query is roughly scan cost plus exchange cost plus operator cost, all divided by parallelism, plus the time of the slowest worker.
That last term is why skew matters in warehouses exactly as it does in Spark (see [Spark Joins and Data Skew](05-Spark-Joins-and-Data-Skew.md)).

### Data distribution and joins

Every join or aggregation needs rows with equal keys on the same worker.
Warehouses get there in one of three ways.

| Strategy | What moves | Good when |
| :--- | :--- | :--- |
| Co-located | Nothing: both tables already distributed on the join key | Large fact joined to large dimension on the same key |
| Broadcast | The smaller input is copied to every worker | Small dimension, many workers |
| Redistribute (shuffle) | One or both inputs are hashed on the key and sent to the owning worker | Two large inputs not distributed on the join key |

The arithmetic decides the plan.
With 16 workers, a 1 TB fact table and a 2 GB dimension, broadcasting the dimension moves $2 \times 15 = 30$ GB, redistributing only the dimension to match a fact table already distributed on the key moves about $2 \times 15/16 = 1.9$ GB, and redistributing the fact table moves about $1000 \times 15/16 = 937.5$ GB.
Redshift exposes this choice in `EXPLAIN` as labels on each join step: `DS_DIST_NONE` and `DS_DIST_ALL_NONE` (no movement, good), `DS_DIST_INNER` (inner table redistributed), `DS_BCAST_INNER` (inner table broadcast) and `DS_DIST_BOTH` (both redistributed, usually the worst).

**Redshift distribution styles** make placement a table design decision:

- `AUTO` (the default) lets Redshift start small tables as `ALL` and move to `KEY` or `EVEN` as they grow.
- `EVEN` spreads rows round-robin across slices, for tables that are not joined or have no good key.
- `KEY` places rows by the hash of one column, so two tables distributed on their join key join without movement.
- `ALL` copies the table to every node, multiplying storage and load time, for slowly changing tables joined often.

A distribution key with few values or a dominant value concentrates rows on few slices, and every query on that table then runs at the speed of the busiest slice (Example 2).
Snowflake and BigQuery do not expose distribution keys: their storage is shared, so the engine decides at query time whether to broadcast or shuffle, and you influence it through data volume and clustering rather than placement.

### Separated storage and compute

Classic MPP (Teradata, early Redshift) stored each slice on the node that processes it, so resizing meant redistributing data and storage and compute scaled together.
Cloud warehouses split them.

- **Snowflake** keeps data in immutable micro-partitions in object storage, runs queries on virtual warehouses (independent compute clusters that cache recently read data on local disk), and puts optimization, metadata, transactions and the result cache in a shared cloud services layer.
  Different teams can run separate warehouses on the same data without contention, and resizing a warehouse changes compute without moving data.
- **Redshift** RA3 nodes and Redshift Serverless keep data in Redshift Managed Storage on S3 with local caching, while keeping the slice-based execution model and distribution styles.
- **BigQuery** executes Dremel-derived query trees on slots (units of compute) with a disaggregated in-memory shuffle tier and Capacitor columnar storage; The-Distinguished-Engineer covers it in depth in its [BigQuery, Dremel, Capacitor and slot orchestration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_13_BigQuery_Dremel_Capacitor_and_Slot_Orchestration.md) chapter and the [Dremel paper chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_10_Dremel_Interactive_Analysis.md).

Platform-level detail, such as warehouse sizing, credits, Redshift workload management and vacuum, lives in [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md), [Amazon Redshift Deep Dive](../12-Cloud-Data-Platforms/06-Amazon-Redshift-Deep-Dive.md) and [Google Cloud Data Services](../12-Cloud-Data-Platforms/02-Google-Cloud-Data-Services.md); this note stays on execution.

### Pruning: metadata decides what is read

All three warehouses keep small per-block statistics and skip blocks that cannot match a predicate.

| Engine | Unit | Metadata used for skipping |
| :--- | :--- | :--- |
| Snowflake | Micro-partition, 50 to 500 MB of uncompressed data, columns stored independently | Per-column value ranges and distinct counts |
| Redshift | 1 MB column blocks, ordered by the sort key | Zone maps: min and max per block |
| BigQuery | Partitions and clustered blocks | Partition boundaries and cluster key ranges |
| Parquet (lakehouse) | Row groups and pages | Min and max statistics, optional bloom filters |

The mechanism is identical and so is its weakness: if values of the filter column are spread randomly across blocks, every block's min-max range covers the predicate and nothing is skipped.
Snowflake's documentation names the symptom: when a filter above the table scan removes many rows but partitions scanned stays close to partitions total, the data's organization does not match the query.
The fixes are to load or rewrite data in an order correlated with common filters (time is the usual one), define clustering keys or sort keys, and filter directly on the stored column rather than on an expression of it.
Example 1 shows a roughly 150-fold difference in bytes read (337.5 MB against 2.2 MB) from the same data in two orders, using DuckDB and Parquet as a stand-in.
Snowflake measures how well a table is ordered for given columns with clustering depth, the average number of overlapping micro-partitions; smaller is better.

### Caches

Warehouses cache at three levels, and confusing them leads to wrong benchmarks.

- **Result cache.**
  Snowflake keeps a query's result for 24 hours, extended by each reuse up to 31 days, and returns it without executing when the query text matches exactly, the data has not changed and the query uses no non-reusable functions such as `RANDOM` or `UUID_STRING`; `USE_CACHED_RESULT` turns it off for a session.
  BigQuery and Redshift have equivalent result caching with their own rules.
- **Local data cache.**
  Compute nodes cache recently read table data on local SSD; Snowflake's profile reports "Percentage scanned from cache", and a suspended or resized warehouse loses it.
- **Metadata.**
  `COUNT(*)`, `MIN` and `MAX` on whole tables can often be answered from metadata alone.

Benchmark with the result cache disabled and report whether the data cache was warm.

### Spilling and memory

Joins, aggregations and sorts build state in memory; when it does not fit, warehouses spill.
Snowflake's profile shows "Bytes spilled to local storage" and then "Bytes spilled to remote storage" (object storage), and its documentation treats remote spilling as the severe case; Redshift marks such steps as disk-based in its query summary views.
Spilling means the query's working set exceeded the compute it ran on, and the remedies are the same everywhere: reduce rows before the expensive operator, fix exploding joins, or run on larger compute.

### Reading a query profile

```mermaid
flowchart TD
    P[Slow query: open the profile] --> A{Partitions scanned close to total?}
    A -->|yes, and filters are selective| A1[Pruning failure: cluster or sort by the filter column, filter on raw columns]
    A -->|no| B{Bytes spilled?}
    B -->|remote spill| B1[Working set too big: reduce rows earlier or use larger compute]
    B -->|no| C{Join output far larger than its inputs?}
    C -->|yes| C1[Exploding join: missing or wrong join keys, many-to-many]
    C -->|no| D{Large broadcast or redistribution?}
    D -->|yes| D1[Data movement: co-locate keys, pre-aggregate, choose distribution]
    D -->|no| E{One worker much slower than others?}
    E -->|yes| E1[Skew: hot keys, bad distribution key]
    E -->|no| F[Compute bound: queueing, warehouse size, concurrency]
```

Snowflake's documentation lists the common problems to look for: exploding joins (a join producing orders of magnitude more rows than it consumes), `UNION` where `UNION ALL` suffices (an extra duplicate-removing aggregate), queries too large for memory (spilling), and inefficient pruning.
Two more come from the platform rather than the query: time spent queued because the warehouse or slot reservation is saturated, and compilation time on very large generated SQL.

## Worked examples

Warehouse services cannot be run locally, so Examples 1 and 2 use DuckDB v2.0.1 on Parquet to demonstrate the same mechanisms with real output; Example 3 is a fully reasoned profile diagnosis.
The data is the 50-million-row events file from [Single-Node Engines: DuckDB and Polars](10-Single-Node-Engines-DuckDB-and-Polars.md), with one-million-row row groups standing in for micro-partitions.

### Example 1: the same filter on two physical orders

`events.parquet` is ordered by `event_id`, so `user_id` values are spread randomly; `events_sorted.parquet` holds the same rows written with `ORDER BY user_id, ts`.

```sql
EXPLAIN ANALYZE SELECT count(*), sum(amount) FROM 'events.parquet'        WHERE user_id = 123456;
EXPLAIN ANALYZE SELECT count(*), sum(amount) FROM 'events_sorted.parquet' WHERE user_id = 123456;
```

| File order | Row groups scanned | Data read | Total time | Matching rows |
| :--- | ---: | ---: | ---: | ---: |
| By `event_id` (random for `user_id`) | 50 / 50 | 337.5 MB | 1.14 s | 58 |
| By `user_id, ts` | 1 / 50 | 2.2 MB | 0.106 s | 58 |

Both queries return the same 58 rows, but the unsorted file forces a read of every row group's `user_id` and `amount` columns because every block's min-max range includes 123456.
Sorted, one row group's range contains the value and 49 are skipped.
This is micro-partition pruning and zone maps in miniature: "Partitions scanned 50 of 50" in a Snowflake profile is the first line of this table.

### Example 2: choosing a distribution key

Placing the same 50 million rows on 16 slices by hashing three candidate keys:

```sql
WITH placed AS (
  SELECT hash(country) % 16 AS key_country,
         hash(user_id) % 16 AS key_user,
         event_id % 16      AS even_rr
  FROM 'events.parquet'
), c AS (
  SELECT 'KEY(country)' AS distribution, key_country AS slice, count(*) AS n FROM placed GROUP BY ALL
  UNION ALL SELECT 'KEY(user_id)', key_user, count(*) FROM placed GROUP BY ALL
  UNION ALL SELECT 'EVEN', even_rr, count(*) FROM placed GROUP BY ALL
)
SELECT distribution,
       count(*) FILTER (WHERE n > 0) AS non_empty_slices,
       max(n) AS max_rows_per_slice,
       round(max(n) / (sum(n) / 16.0), 2) AS skew_max_over_mean
FROM c GROUP BY distribution ORDER BY distribution;
```

| distribution | non_empty_slices | max_rows_per_slice | skew_max_over_mean |
| :--- | ---: | ---: | ---: |
| EVEN | 16 | 3125000 | 1.0 |
| KEY(country) | 6 | 12500000 | 4.0 |
| KEY(user_id) | 16 | 3142548 | 1.01 |

Eight countries hashed into 16 slices left ten slices empty and put two countries on one slice, so every scan of a table distributed by `country` would run at a quarter of the cluster's speed.
`user_id` has a million values and spreads almost perfectly, and would also co-locate joins on `user_id`; `EVEN` is perfect for balance but co-locates nothing.
The rule follows: distribute on a high-cardinality key that is used in the largest joins, and never on a low-cardinality or skewed column.

### Example 3: diagnosing a profile (reasoned)

A nightly Snowflake query joins `orders` (2 billion rows, clustered by `order_date`) with `order_lines` and `customers`, filters to the last 7 days and aggregates by region; it slowed from 4 to 40 minutes.
The profile shows the following.

1. `TableScan orders`: partitions scanned 98,000 of 100,000.
   The filter is `WHERE TO_CHAR(order_ts, 'YYYY-MM-DD') >= ...`, an expression on a different column than the clustering key, so pruning cannot use `order_date` ranges.
   Rewriting it as `WHERE order_date >= CURRENT_DATE - 7` should bring scanned partitions to a few percent.
2. `Join orders to order_lines`: output 40 billion rows from inputs of 2 billion and 6 billion.
   The join uses `order_id` only, while `order_lines` is keyed by `(order_id, version)` after a recent change that kept history rows, so it fans out; joining on the current version restores a one-to-many join (the same failure pandas' `validate=` catches, see [DataFrame Libraries and Python Parallelism](11-DataFrame-Libraries-and-Python-Parallelism.md)).
3. "Bytes spilled to remote storage": 1.2 TB in the aggregate.
   This is a consequence of item 2, not a reason to resize the warehouse.

Fixing the predicate and the join key addresses scan, movement and spill at once; doubling the warehouse size first would have doubled the cost per hour and still read 98% of the table.

## Pitfalls

- Distributing a Redshift table on a low-cardinality or skewed column, so a few slices do all the work.
- Filtering on an expression of a column (`TO_CHAR(ts)`, `DATE(ts)` on a different column, casts) instead of on the stored clustering or sort column, defeating pruning.
- Loading data in random order and expecting clustering keys or zone maps to help without reclustering or re-sorting.
- Benchmarking with the result cache on, or with a warm local cache, and reporting the number as query performance.
- Answering spill by resizing compute before checking for exploding joins and missing filters.
- Using `DISTSTYLE ALL` on large, frequently updated tables, multiplying storage and load time by the node count.
- Using `UNION` where `UNION ALL` is meant, adding a full de-duplication.
- Ignoring queue time in the profile and tuning SQL when the warehouse is simply oversubscribed.

## Interview questions

> [!question]- batch-mpp-definition | What makes a warehouse MPP, and where does its cost come from?
> Tables are split across many nodes, and each query runs as parallel fragments on all of them, exchanging rows only to co-locate keys for joins, aggregations and sorts.
> Cost is scan after pruning, plus data movement, plus operator work, divided by parallelism and bounded by the slowest node.

> [!question]- batch-mpp-join-movement | With 16 nodes, a 1 TB fact table distributed on order_id and a 2 GB customer table, how should a join on customer_id move data?
> Broadcast the customer table: about $2 \times 15 = 30$ GB moved.
> Redistributing the fact table on `customer_id` would move about $1000 \times 15/16 = 937.5$ GB.

> [!question]- batch-mpp-redshift-labels | What do DS_DIST_NONE, DS_BCAST_INNER and DS_DIST_BOTH mean in a Redshift plan?
> `DS_DIST_NONE`: the join is co-located and nothing moves.
> `DS_BCAST_INNER`: the inner table is copied to every node.
> `DS_DIST_BOTH`: both tables are redistributed, usually because neither is distributed on the join key.

> [!question]- batch-mpp-dist-key | How do you choose a Redshift distribution key?
> A high-cardinality, evenly distributed column used in the largest or most frequent joins, so those joins co-locate.
> Avoid low-cardinality or skewed columns, use `ALL` only for small, slowly changing tables, and `EVEN` when no join key dominates.

> [!question]- batch-mpp-pruning-failure | A Snowflake profile shows partitions scanned 98,000 of 100,000 for a selective date filter. What are the likely causes?
> The data is not ordered by the filtered column, or the filter is on an expression or a different column than the one the table is clustered by.
> Filter on the clustering column directly, and recluster or reload data in an order correlated with the filter.

> [!question]- batch-mpp-result-cache | When does Snowflake return a query from its result cache?
> When the query text matches exactly, the underlying data and relevant settings have not changed, the query uses no non-reusable functions, and the role has the privileges, within 24 hours of last reuse and at most 31 days.
> Disable it with `USE_CACHED_RESULT` when benchmarking.

> [!question]- batch-mpp-remote-spill | What does "bytes spilled to remote storage" tell you, and what do you check before resizing the warehouse?
> Intermediate state exceeded memory and local disk, so it went to object storage, which is very slow.
> First check for exploding joins, missing filters and late aggregation, which shrink the working set for free.

> [!question]- batch-mpp-separation | What changes when a warehouse separates storage from compute?
> Compute can be resized, paused or multiplied per workload without moving data, and many clusters can read the same tables.
> Placement-based tuning such as distribution keys gives way to metadata pruning, clustering and caching on compute nodes.

## Further reading

- David DeWitt and Jim Gray, "Parallel Database Systems: The Future of High Performance Database Systems", CACM 35(6), 1992.
- Benoit Dageville et al., "The Snowflake Elastic Data Warehouse", SIGMOD 2016.
- Anurag Gupta et al., "Amazon Redshift and the Case for Simpler Data Warehouses", SIGMOD 2015.
- Sergey Melnik et al., "Dremel: Interactive Analysis of Web-Scale Datasets", VLDB 2010.
- Snowflake documentation, [Micro-partitions and data clustering](https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions), [Using persisted query results](https://docs.snowflake.com/en/user-guide/querying-persisted-results) and [Query Profile](https://docs.snowflake.com/en/user-guide/ui-snowsight-activity).
- Amazon Redshift documentation, [Distribution styles](https://docs.aws.amazon.com/redshift/latest/dg/c_choosing_dist_sort.html) and [Evaluating the query plan](https://docs.aws.amazon.com/redshift/latest/dg/c_data_redistribution.html).
- [Data Warehouse Architecture](../06-Data-Architecture/02-Data-Warehouse-Architecture.md) and [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md).

## Related in the library

- [The-Distinguished-Engineer: BigQuery, Dremel, Capacitor and Slot Orchestration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_13_BigQuery_Dremel_Capacitor_and_Slot_Orchestration.md) - BigQuery's shuffle tier, slots, pruning and skew failure modes.
- [The-Distinguished-Engineer: Dremel Interactive Analysis](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_10_Dremel_Interactive_Analysis.md) - the Dremel paper's serving tree and columnar nested storage.
