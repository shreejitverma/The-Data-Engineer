---
type: concept
track: [pipelines, platform, ml]
tier: advanced
status: solid
prereqs: [query-processing-and-optimizers]
est_hours: 2
aliases: [Trino, Presto, PrestoSQL, PrestoDB, Federated query, MPP SQL engine]
sources: [Sethi et al. - Presto SQL on Everything ICDE 2019, Trino 484 docs - Trino concepts https://trino.io/docs/current/overview/concepts.html, Trino 484 docs - Fault-tolerant execution https://trino.io/docs/current/admin/fault-tolerant-execution.html, Trino 484 docs - Resource management properties https://trino.io/docs/current/admin/properties-resource-management.html, Trino 484 docs - Spill to disk https://trino.io/docs/current/admin/spill.html, Trino 484 docs - Dynamic filtering https://trino.io/docs/current/admin/dynamic-filtering.html, Trino 484 docs - General and optimizer properties https://trino.io/docs/current/admin/properties-general.html, Examples executed on Trino 484 in the trinodb/trino Docker image with the built-in tpch catalog]
---

# Distributed Query Engines: Trino and Presto

## TL;DR

- Trino is a distributed SQL engine without its own storage: a coordinator plans queries and workers execute them, reading data through connectors (Hive, Iceberg, Delta Lake, PostgreSQL, Kafka and many more) and joining across them in one query.
- Execution is pipelined and in memory: all stages of a query run at once and stream pages between workers, which gives interactive latency but, by default, no mid-query recovery; a failed worker fails the query.
- Fault-tolerant execution (`retry-policy=TASK` with an exchange manager) spools intermediate data to object storage so long ETL queries survive failures, at the cost of extra I/O and latency; spill to disk is now documented as a legacy alternative.
- Memory is governed per query (`query.max-memory`, default 20 GB cluster-wide, and `query.max-memory-per-node`, default 30% of heap); exceeding a limit kills the query rather than degrading it.
- Trino and Spark SQL overlap; choose Trino for interactive and federated SQL over many sources and Spark for large ETL with complex code, retries and Python, with Trino FTE narrowing the gap for SQL-only batch.

## Learning objectives

- Explain Trino's coordinator and worker architecture and its pipelined execution model.
- Use connectors to query many sources, and know what federation costs.
- Tune memory, know spill and fault-tolerant execution, and pick between them.
- Compare Trino with Spark SQL for interactive and batch workloads.

## Core concepts

### Presto and Trino: one origin, two projects

Presto was built at Facebook from 2012 to run interactive SQL over its Hive warehouse without MapReduce's latency.
In 2019 its original creators continued development as PrestoSQL and Facebook's version became PrestoDB under the Linux Foundation's Presto Foundation; PrestoSQL was renamed Trino at the end of 2020.
The two share architecture and much SQL but have diverged in features and configuration; PrestoDB's newer native worker is written in C++ on Meta's Velox execution library.
This note uses Trino (version 484 at the time of writing) for examples; the concepts apply to both, the property names do not always.
Engines such as Amazon Athena and Starburst are built on these projects.

### Architecture

```mermaid
flowchart LR
    CL[Client: CLI, JDBC, BI tool, dbt] --> CO[Coordinator: parse, analyze, optimize, fragment, schedule]
    CO -->|metadata, splits| CON[Connectors: Hive, Iceberg, Delta, PostgreSQL, Kafka]
    CO -->|tasks| W1[Worker 1]
    CO -->|tasks| W2[Worker 2]
    CO -->|tasks| W3[Worker 3]
    W1 <-->|pages over HTTP exchanges| W2
    W2 <-->|pages| W3
    W1 -->|reads| S1[(Object storage)]
    W2 -->|reads| S2[(PostgreSQL)]
    W3 -->|reads| S1
    W1 -->|final results| CO
```

- **Coordinator.**
  Parses SQL, resolves names through connector metadata, runs the cost-based optimizer, cuts the plan into fragments (stages) at exchange boundaries, asks connectors for splits and assigns tasks to workers.
  It is a single point of failure for in-flight queries and a common bottleneck in very busy clusters.
- **Workers.**
  Run tasks; each task runs drivers, which are pipelines of operators over pages (columnar batches of rows), and exchange pages with other workers over HTTP.
- **Connectors.**
  A connector implements the service provider interface: metadata (schemas, tables, statistics), split enumeration, page sources and sinks, and optional pushdown of filters, projections, aggregations, joins and limits into the source.
  A catalog is a configured connector instance, so `postgres.public.orders` and `lake.sales.orders` can sit in one query.
- **Vocabulary.**
  A query is divided into stages; a stage runs as tasks on workers; tasks process splits (chunks of a source such as a Parquet file range); drivers and operators do the work; exchanges move data between stages.

### Pipelined execution and its consequence

Trino schedules all stages of a query together and streams pages from producers to consumers as soon as they exist, keeping intermediate results in memory.
That removes the barrier and the disk write that Spark puts at every shuffle, which is why short queries return in seconds.
It also means a single worker failure loses in-flight state with no stage output to restart from, so by default the whole query fails and must be resubmitted, and every operator's state must fit in the memory the query is allowed.
Those two facts drive the tuning and fault-tolerance options below.

### The optimizer and runtime filters

- **Cost-based join decisions.**
  `join-distribution-type` defaults to `AUTOMATIC`: Trino chooses between a replicated (broadcast) join and a partitioned (hash-distributed) join by cost, falling back to partitioned when statistics are missing.
  `optimizer.join-reordering-strategy` defaults to `AUTOMATIC` and reorders up to `optimizer.max-reordered-joins` (8) joins using statistics, falling back to eliminating cross joins only.
  Both depend on table statistics from the connector, so `ANALYZE` on Hive and Iceberg tables directly improves plans.
- **Dynamic filtering** (on by default) collects the join keys of the build side at runtime and pushes them into the probe side's scan, and for partitioned tables lets the coordinator skip splits, which is Trino's form of dynamic partition pruning.
  How much it saves depends on the connector: file-based connectors can skip row groups and partitions, while a connector that cannot apply the filter still reads everything (Example 2).
- **Pushdown into sources.**
  For JDBC sources, filters, projections, limits and sometimes aggregations and joins are pushed into the remote database's SQL, so a federated query does not drag whole tables across the network when it does not have to.

### Connectors and federation

Federation, querying several systems in one SQL statement, is Trino's signature feature and its biggest trap.
A join between a lake table and an operational PostgreSQL table works, but Trino reads the PostgreSQL side through JDBC with whatever predicates it can push down, from a database that was not sized for analytical scans.
Use federation for exploration, small dimension lookups and migrations; for production pipelines, ingest the operational data into the lakehouse first (see [Data Fabric and Data Virtualization](../06-Data-Architecture/08-Data-Fabric-and-Data-Virtualization.md) for the architectural trade-off).
Over table formats, Trino is a first-class reader and writer: the Iceberg and Delta Lake connectors support reads, writes, `MERGE` and table maintenance procedures, which makes Trino a common lakehouse SQL layer next to Spark (see [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md)).

### Memory

| Property (Trino 484) | Default | Meaning |
| :--- | :--- | :--- |
| `query.max-memory` | 20GB | User memory one query may use across the cluster; does not apply with `retry-policy=TASK` |
| `query.max-memory-per-node` | 30% of the JVM heap | User memory one query may use on one worker |
| `query.max-total-memory` | `query.max-memory` x 2 | Cluster-wide ceiling including revocable memory |
| `memory.heap-headroom-per-node` | 30% of the JVM heap | Heap reserved for allocations Trino does not track |

When a query exceeds a limit, Trino kills it with an error such as `Query exceeded distributed user memory limit` (Example 3) rather than slowing down, which protects other queries on the shared cluster.
The usual culprits are the same as in any engine: a large build side of a join (put the smaller table on the build side, or let statistics do it), high-cardinality aggregations, `ORDER BY` without `LIMIT` on huge results, and `array_agg` or window partitions over hot keys.
Resource groups add admission control and queueing per user or workload on top of these limits.

### Spill and fault-tolerant execution

**Spill to disk** lets joins, aggregations, `ORDER BY` and window operators offload revocable memory to local disks instead of failing.
The Trino 484 documentation calls it a legacy feature, warns that spilling queries can run orders of magnitude slower, and recommends fault-tolerant execution with the `TASK` retry policy instead.

**Fault-tolerant execution (FTE)** changes the execution model for chosen clusters.

| `retry-policy` | Behavior | Needs exchange manager | Recommended for |
| :--- | :--- | :--- | :--- |
| `NONE` (default) | Query fails if any task fails | No | Interactive clusters |
| `QUERY` | Re-run the whole query after a failure | Only for results over 32 MB (`exchange.deduplication-buffer-size`) | Many small queries |
| `TASK` | Re-run only failed tasks; intermediate data spooled to the exchange | Yes | Large batch and ETL queries |

With `TASK`, intermediate exchange data is written to an exchange manager on S3, GCS, Azure Blob Storage or HDFS (`exchange-manager.name=filesystem` and `exchange.base-directories`), tasks are retried up to `task-retry-attempts-per-task` (4) times, and the query is no longer bound by `query.max-memory`; tasks are sized by `fault-tolerant-execution-task-memory` (5GB initial estimate).
Only connectors that support it can be used (the docs list BigQuery, Delta Lake, Hive, Iceberg, MariaDB, MongoDB, MySQL, Oracle, PostgreSQL, Redshift and SQL Server), and the documentation recommends a dedicated FTE cluster rather than mixing ETL with short interactive queries.
FTE is Trino adopting Spark's idea of materialized stage boundaries: it buys recoverability and larger-than-memory execution with the same currency, extra I/O and latency.

### Trino or Spark SQL

| Concern | Trino | Spark SQL |
| :--- | :--- | :--- |
| Latency for short queries | Seconds; long-running cluster, pipelined stages | Higher; job and stage scheduling, shuffle files |
| Long batch jobs | Needs FTE (`TASK`) to survive failures | Stage retries and lineage by default |
| Memory pressure | Kills the query at limits, or legacy spill | Spills sorts, aggregations and joins routinely |
| Federation | Dozens of connectors in one query | Data sources per read; JDBC sources are slower |
| Code beyond SQL | SQL, plus UDF plugins in Java and SQL routines | Python, Scala, DataFrames, ML libraries |
| Concurrency | Many concurrent users on one shared cluster, resource groups | Typically one application per job; Spark Connect and Thrift server for sharing |
| Writes to table formats | Iceberg and Delta inserts, `MERGE`, maintenance | The reference writer for most table formats |

A common lakehouse split is Spark (or Flink) for ingestion and heavy transformation, Trino for analysts, BI and ad hoc exploration over the same Iceberg or Delta tables, and dbt models running on either (see [Lakehouse Architecture](../06-Data-Architecture/04-Lakehouse-Architecture.md)).

## Worked examples

All examples ran on Trino 484 in a single-node Docker container (`trinodb/trino:484`, coordinator and worker in one process) against the built-in `tpch` catalog at scale factor 1 (1.5 million orders, 150,000 customers).
Timings from a single local container are not representative of a cluster; the plans and row counts are exact.

```sql
SELECT n.name AS nation, count(*) AS orders, round(sum(o.totalprice), 2) AS revenue
FROM tpch.sf1.orders o
JOIN tpch.sf1.customer c ON o.custkey = c.custkey
JOIN tpch.sf1.nation n ON c.nationkey = n.nationkey
WHERE n.name = 'JAPAN'
GROUP BY n.name;
```

```text
 nation | orders |     revenue
 JAPAN  |  59405 | 8.99341847064E9
```

### Example 1: the distributed plan

`EXPLAIN (TYPE DISTRIBUTED)` on that query, trimmed to the structural lines:

```text
Trino version: 484
Fragment 0 [HASH]
    Output partitioning: SINGLE []
    Output[columnNames = [nation, orders, revenue]]
       └─ Aggregate[type = FINAL, keys = [name_5]]
          └─ LocalExchange[partitioning = HASH, arguments = [name_5::varchar(25)]]
             └─ RemoteSource[sourceFragmentIds = [1]]

Fragment 1 [tpch:orders:1500000]
    Output partitioning: HASH [name_5]
    Aggregate[type = INTERMEDIATE, keys = [name_5]]
    └─ InnerJoin[criteria = (custkey = custkey_1), distribution = REPLICATED]
       │   dynamicFilterAssignments = {custkey_1 -> #df_468}
       ├─ Aggregate[type = PARTIAL, keys = [custkey]]
       │  │   count_7 := count(*)
       │  │   sum_8 := sum(totalprice)
       │  └─ ScanFilter[table = tpch:sf1:orders, dynamicFilters = {custkey = #df_468}]
       └─ LocalExchange[partitioning = HASH, arguments = [custkey_1::bigint]]
          └─ RemoteSource[sourceFragmentIds = [2]]

Fragment 2 [SOURCE]
    Output partitioning: BROADCAST []
    InnerJoin[criteria = (nationkey = nationkey_4), distribution = REPLICATED]
    │   dynamicFilterAssignments = {nationkey_4 -> #df_470}
    ├─ ScanFilter[table = tpch:sf1:customer, dynamicFilters = {nationkey = #df_470}]
    └─ LocalExchange[partitioning = SINGLE]
       └─ RemoteSource[sourceFragmentIds = [3]]

Fragment 3 [SOURCE]
    Output partitioning: BROADCAST []
    ScanFilter[table = tpch:sf1:nation, filterPredicate = (name_5 = varchar(25) 'JAPAN')]
```

Read it bottom up.
Fragment 3 filters `nation` to Japan and broadcasts one row; fragment 2 joins it to `customer` and broadcasts the matching customers (`Output partitioning: BROADCAST`); fragment 1 scans `orders` and joins against that broadcast; fragment 0 combines per-nation aggregates.
Both joins are `REPLICATED` because statistics showed small build sides, and each registers a dynamic filter on the probe-side scan.
The optimizer also pushed a partial aggregation by `custkey` below the join, so the join probe received 382,050 partially aggregated rows instead of 1.5 million orders (the operator's output in the `EXPLAIN ANALYZE` run of Example 2).

### Example 2: EXPLAIN ANALYZE and what dynamic filtering actually did

```text
Queued: 13.27ms, Analysis: 36.56ms, Planning: 815.46ms, Execution: 5.53s, Finishing: 0.00ns
Fragment 2 [tpch:orders:1500000]
    CPU: 6.36s, Scheduled: 14.89s, ... Input: 1505948 rows (25.86MB); ... Output: 4 rows (112B)
    Peak Memory: 20.56MB, Tasks count: 1; per task: max: 21.49MB
    └─ InnerJoin[criteria = (custkey = custkey_1), distribution = REPLICATED]
       │   Left (probe) Input avg.: 95512.50 rows, Input std.dev.: 0.03%
       │   Right (build) Input avg.: 371.75 rows, Input std.dev.: 6.42%
       │  └─ ScanFilter[table = tpch:sf1:orders, dynamicFilters = {custkey = #df_510}]
       │         CPU: 5.18s (73.67%), ... Output: 1500000 rows (25.75MB)
       │         Input: 1500000 rows (25.75MB), Filtered: 0.00%, Splits: 4, ...
       │         Dynamic filters:
       │             - df_510, [ SortedRangeSet[type=bigint, ranges=5948, {[25], ..., [149984]}] ], collection time=6.22s
```

The dynamic filter on `custkey` was built (5,948 Japanese customers), but the `orders` scan still read and output all 1.5 million rows (`Filtered: 0.00%`): the `tpch` connector generates data on the fly and does not use dynamic filters to skip anything, so the reduction happened only at the join.
On the Hive, Iceberg or Delta connectors the same filter can prune partitions and row groups.
The lesson is to read `Input` and `Filtered` on the scan, not to assume a feature worked because it appears in the plan.
Also note `Input std.dev.` per operator: it is Trino's skew signal, the equivalent of comparing max and median task metrics in Spark.

### Example 3: forcing a partitioned join, and hitting a memory limit

```sql
SET SESSION join_distribution_type = 'PARTITIONED';
EXPLAIN SELECT count(*) FROM tpch.sf1.orders o JOIN tpch.sf1.customer c ON o.custkey = c.custkey;
```

```text
     └─ InnerJoin[criteria = (custkey = custkey_1), distribution = PARTITIONED]
     Output partitioning: HASH [custkey]
     Output partitioning: HASH [custkey_1]
```

Both inputs are now hash-partitioned on the join key, the Trino equivalent of a Spark shuffle join; it is the safe choice when the build side is too big to replicate to every worker, and the default when statistics are missing.

```sql
SET SESSION join_distribution_type = 'AUTOMATIC';
SET SESSION query_max_memory = '5MB';
SELECT custkey, count(*), array_agg(orderkey) FROM tpch.sf1.orders GROUP BY custkey ORDER BY 2 DESC LIMIT 3;
```

```text
Query 20261206_101608_00012_crquk failed: Query exceeded distributed user memory limit of 5MB
```

An aggregation holding 100,000 groups with arrays exceeded the deliberately tiny per-query limit, and Trino killed the query instead of degrading.
In production the limit protects the other users of the cluster; the fix is a smaller working set (pre-aggregate, filter, avoid `array_agg` over large groups), a larger limit for that workload's resource group, or FTE for batch.

## Pitfalls

- Running long ETL on an interactive Trino cluster with `retry-policy=NONE`, so one worker restart or spot loss fails hours of work.
- Turning on spill instead of FTE for large batch queries, against the current documentation's advice.
- Joining large tables across connectors (for example lake to PostgreSQL) in production pipelines and loading the operational database with analytical scans.
- Missing table statistics, so joins default to partitioned, join order is not optimized and memory estimates are wrong; run `ANALYZE` on lake tables.
- Assuming dynamic filtering prunes data without checking `Filtered` and `Input` on the scan in `EXPLAIN ANALYZE`.
- Mixing very short dashboard queries and heavy ETL on one cluster without resource groups.
- Copying Presto configuration into Trino or the reverse; the projects diverged and property names differ.
- Sizing workers without accounting for `memory.heap-headroom-per-node` and per-node query limits, then seeing queries killed well below the nominal heap.

## Interview questions

> [!question]- batch-trino-architecture | Describe Trino's architecture in three components.
> A coordinator parses, plans and schedules queries and tracks workers.
> Workers execute tasks, pipelines of operators over pages, and exchange data with each other over HTTP.
> Connectors provide metadata, splits and data access for each source, so one query can span several systems.

> [!question]- batch-trino-pipelined | What does pipelined execution buy Trino, and what does it cost?
> All stages run at once and stream pages in memory, so there is no shuffle barrier or disk write between stages and short queries return in seconds.
> The cost is that a worker failure loses in-flight state and fails the query, and all state must fit in memory unless fault-tolerant execution or spill is used.

> [!question]- batch-trino-fte | What do the QUERY and TASK retry policies do, and when do you use each?
> `QUERY` re-runs the whole query after a failure and suits many small queries.
> `TASK` re-runs only failed tasks by spooling intermediate data to an exchange manager on object storage, and suits large batch and ETL queries on a dedicated cluster.

> [!question]- batch-trino-memory-limit | A Trino query fails with "Query exceeded distributed user memory limit". What are your options?
> Reduce the working set: filter earlier, pre-aggregate, put the smaller table on the build side, avoid huge `array_agg` or window partitions.
> Raise the limit for that workload's resource group if the cluster can afford it.
> For batch, run it on an FTE cluster with `retry-policy=TASK`, where the query is not bound by `query.max-memory`.

> [!question]- batch-trino-dynamic-filtering | How does dynamic filtering work in Trino, and how do you check that it helped?
> Trino collects build-side join keys at runtime and pushes them into the probe-side scan, and the coordinator can skip splits or partitions.
> Check `EXPLAIN ANALYZE`: the scan's `Input` rows and `Filtered` percentage show whether the connector actually skipped data.

> [!question]- batch-trino-federation-risk | Why is federating a production pipeline across a lake and an OLTP database risky?
> Trino reads the database side through its connector with only the predicates it can push down, putting analytical scan load on a system sized for transactions and making the pipeline depend on its availability.
> Ingest the operational data into the lakehouse instead.

> [!question]- batch-trino-vs-spark | When would you choose Trino over Spark SQL, and the reverse?
> Trino for interactive, concurrent and federated SQL over many sources with low latency.
> Spark for large, long-running transformations, Python and DataFrame code, and workloads that rely on stage retries and spilling; Trino with FTE narrows the gap for SQL-only batch.

> [!question]- batch-trino-join-distribution | What are Trino's two join distribution types, and how is one chosen?
> Replicated (broadcast) sends the build side to every worker; partitioned hash-distributes both sides on the join key.
> With the default `AUTOMATIC`, the cost-based optimizer chooses using table statistics and falls back to partitioned when statistics are missing.

## Further reading

- Raghav Sethi et al., "Presto: SQL on Everything", ICDE 2019 - architecture, pipelined execution and connectors.
- Trino documentation, [Trino concepts](https://trino.io/docs/current/overview/concepts.html) - coordinator, workers, stages, tasks, splits and exchanges.
- Trino documentation, [Fault-tolerant execution](https://trino.io/docs/current/admin/fault-tolerant-execution.html) and [Spill to disk](https://trino.io/docs/current/admin/spill.html).
- Trino documentation, [Resource management properties](https://trino.io/docs/current/admin/properties-resource-management.html) and [Dynamic filtering](https://trino.io/docs/current/admin/dynamic-filtering.html).
- [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md) - the general optimizer and execution theory.
- [MPP Warehouse Query Execution](12-MPP-Warehouse-Query-Execution.md) - how warehouses with their own storage execute the same kind of plan.
