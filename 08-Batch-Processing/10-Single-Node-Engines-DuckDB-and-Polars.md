---
type: concept
track: [pipelines, platform, ml]
tier: core
status: solid
prereqs: [row-stores-vs-column-stores]
est_hours: 2
aliases: [DuckDB, Polars, Single-node analytics, Embedded OLAP, Out-of-core processing]
sources: [Raasveldt and Muehleisen - DuckDB an Embeddable Analytical Database SIGMOD 2019, Leis et al. - Morsel-Driven Parallelism SIGMOD 2014, DuckDB documentation - Configuration https://duckdb.org/docs/stable/configuration/overview, DuckDB documentation - Performance guide https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads, DuckDB documentation - Hive Partitioning https://duckdb.org/docs/stable/data/partitioning/hive_partitioning, DuckDB documentation - CSV auto detection https://duckdb.org/docs/stable/data/csv/auto_detection, Polars user guide - Lazy optimizations https://docs.pola.rs/user-guide/lazy/optimizations/, Polars user guide - Streaming https://docs.pola.rs/user-guide/concepts/streaming/, Examples executed on DuckDB v2.0.1 CLI and Polars 2.2.0 on a 12-core 36 GB laptop]
---

# Single-Node Engines: DuckDB and Polars

## TL;DR

- One modern machine has tens of cores, tens to hundreds of gigabytes of RAM and NVMe disks that read gigabytes per second, so most analytical datasets that teams call "big" fit a single node once you read only the columns and row groups a query needs.
- DuckDB (an embedded SQL database) and Polars (a DataFrame library) get there with the same ingredients: columnar vectorized execution, parallelism across all cores, pushdown of projections and filters into Parquet scans, and spilling to disk when memory runs out.
- DuckDB queries Parquet, CSV, JSON and remote files in place with SQL and no server; `EXPLAIN ANALYZE` shows exactly how many row groups and bytes it read.
- Polars' lazy API builds a query plan and optimizes it before running (predicate, projection and slice pushdown, common subplan elimination); its streaming engine processes data in batches to cap memory.
- Choose a cluster when the working set truly exceeds one machine, when many concurrent users need shared compute, or when the data already lives in a platform with its own engine; otherwise a single node is cheaper, faster to start and simpler to operate.

## Learning objectives

- Explain why single-node engines handle surprisingly large data, and where the limits are.
- Use DuckDB to query Parquet, CSV, partitioned directories and remote files, and read its plans.
- Use Polars lazy queries and explain what its query optimizer does.
- Decide with evidence when a single node beats a cluster.

## Core concepts

### Recap and scope

Columnar storage and why analytics prefers it are owned by [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md); vectorized and pipelined execution in general by [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md).
Using DuckDB from the shell over CSV, Parquet and remote files is covered in The-Distinguished-Engineer's [DuckDB from the Shell](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/09-Structured-Data-and-HTTP/DuckDB-from-the-Shell.md).
This note is the engine view a data engineer needs: why one node goes so far, what the two engines do internally, how to verify pruning and spilling, and how to decide against a cluster.

### Why one node goes further than expected

The arithmetic that matters is bytes actually read, not dataset size.

- **Columnar pruning.**
  A query touching 3 of 50 columns reads about 6% of a Parquet file.
- **Row-group pruning.**
  Parquet stores min and max statistics per row group (see [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md)), so a selective filter on a sorted or clustered column skips most of the file; Example 2 reads 2 of 50 row groups and 11.9 MB of an 802 MB file.
- **Compression.**
  Parquet with dictionary and run-length encoding is commonly several times smaller than the raw data, and engines operate on compressed or dictionary-encoded vectors where they can.
- **Hardware.**
  A laptop with 12 cores and NVMe storage scans hundreds of megabytes per second per core; a cloud VM with 64 to 192 vCPUs and hundreds of gigabytes of RAM is an ordinary instance type.
- **No distribution tax.**
  There is no shuffle over a network, no serialization between JVMs, no scheduler latency and no cluster start-up, so a query that would take minutes to schedule on a cluster finishes in seconds.

The limits are just as concrete: one machine's RAM bounds in-memory hash tables, one machine's disk bounds spilling, one network interface bounds reads from object storage, and one process serves one user well but is not a shared multi-tenant service.

### DuckDB internals in brief

```mermaid
flowchart LR
    SQL[SQL] --> P[Parser and binder]
    P --> O[Optimizer: filter and projection pushdown, join order, statistics]
    O --> PP[Physical plan split into pipelines]
    PP --> M[Morsels: row-group sized chunks]
    M --> T1[Thread 1: vectors of 2048 values through operators]
    M --> T2[Thread 2]
    M --> TN[Thread N]
    T1 --> S[Sink: hash table, sort, aggregate, result]
    T2 --> S
    TN --> S
    S -->|over memory_limit| D[Temp files in temp_directory]
```

- **Embedded.**
  DuckDB runs inside the calling process (CLI, Python, R, Java, Node), like SQLite but for analytics; there is no server to deploy, and the Python package can read pandas, Polars and Arrow objects in place.
- **Vectorized, push-based pipelines.**
  Operators process vectors of values (2048 by default) rather than single rows, which amortizes interpretation overhead and keeps loops friendly to CPU caches and SIMD.
- **Morsel-driven parallelism.**
  Each pipeline's input is divided into small chunks (morsels) that worker threads pull dynamically, so all cores stay busy even when partitions are uneven; this follows Leis et al.'s design.
- **Out-of-core operators.**
  Hash aggregation, hash joins and sorts can spill to `temp_directory` when they exceed `memory_limit`; not every operator can, as Example 4 shows.

Defaults that matter, read from `duckdb_settings()` in v2.0.1 on a 12-core, 36 GB laptop: `memory_limit` 28.7 GiB (80% of RAM), `threads` 12 (all cores), `temp_directory` `.tmp` for an in-memory database, `max_temp_directory_size` 90% of available disk, and `preserve_insertion_order` `true`.
DuckDB's performance guide suggests lowering `threads` or turning off `preserve_insertion_order` when a large query runs out of memory, since each thread holds its own buffers and order preservation keeps extra data.

**Formats and locations.**
DuckDB reads Parquet, CSV, JSON and its own database format; globs and lists of files; Hive-partitioned directories with partition filtering on paths; and, through the `httpfs` extension, HTTP(S) and S3-compatible object storage with range requests so that pruning still limits bytes transferred.
Its CSV reader samples the file to detect the dialect, header and column types, and `sniff_csv()` returns the detected settings as an explicit `read_csv(...)` call you can pin in production code.

### Polars internals in brief

- **Arrow memory, Rust engine.**
  Polars stores columns in the Apache Arrow memory format (see [Apache Arrow and In-Memory Columnar Data](../05-Storage-and-File-Formats/05-Apache-Arrow-and-In-Memory-Columnar-Data.md)) and executes expressions in parallel in Rust; Python only builds the expression tree.
- **Eager versus lazy.**
  `pl.read_parquet` and DataFrame methods run immediately; `pl.scan_parquet` and `LazyFrame` methods build a plan that runs on `collect()`.
  Lazy is the mode that matters for data engineering, because only a plan can be optimized.
- **The optimizer.**
  Polars' user guide lists predicate pushdown, projection pushdown, slice pushdown (`head` reaches the scan), common subplan elimination, expression simplification and constant folding, join ordering, type coercion and cardinality estimation for choosing a group-by strategy.
  `LazyFrame.explain()` prints the optimized plan and `explain(optimized=False)` the naive one, so you can see each rewrite (Example 5).
- **Engines.**
  `collect()` uses the in-memory engine by default; `collect(engine="streaming")` uses the streaming engine, which processes batches so datasets need not fit in memory and which the Polars guide describes as more performant than the in-memory engine; operations it does not support fall back to the in-memory engine automatically.

The two tools overlap heavily, so the choice is mostly interface: SQL in an embedded database with persistence, extensions and many readers (DuckDB) versus a typed expression API that composes well in Python code and tests (Polars).
They interoperate through Arrow without copies, so mixing them in one pipeline is normal.

### Single node or cluster

```mermaid
flowchart TD
    A[Bytes a query must read after pruning] -->|fits a large VM's RAM or local disk| B{Concurrency and sharing needs?}
    A -->|far beyond one machine| CL[Cluster engine: Spark, Trino, warehouse]
    B -->|one job or a few analysts| C{Where does the data live?}
    B -->|many concurrent users, governance| W[Warehouse or Trino over the lakehouse]
    C -->|files in object storage or local| SN[DuckDB or Polars on one node]
    C -->|inside a warehouse already| W
    SN --> R[Revisit when bytes read or concurrency grow]
```

A single node wins for pipelines whose pruned working set fits one machine, for CI tests and local development of SQL models, for embedded analytics inside an application, and for cheap batch jobs that would otherwise wait for a cluster to start.
A cluster wins when a single query must read or shuffle more than one machine can hold, when the job must survive node loss mid-run, or when many users and jobs share compute and governance.
The honest test is to measure: run the real query on the biggest reasonable instance with `EXPLAIN ANALYZE` and compare bytes read, peak memory and runtime with the cluster run.

## Worked examples

DuckDB examples ran in the v2.0.1 CLI and Polars examples with Polars 2.2.0, both on a 12-core laptop with 36 GB of RAM that was also running other jobs, so timings are indicative.
The dataset is generated locally by DuckDB: 50 million events with columns `event_id` (sequential), `ts`, `user_id` (one million distinct), `country` (eight values) and `amount`, written as one Parquet file with one-million-row row groups.

```sql
COPY (
  SELECT
    i AS event_id,
    TIMESTAMP '2026-01-01' + INTERVAL (i % 31536000) SECOND AS ts,
    (hash(i) % 1000000)::BIGINT AS user_id,
    ['US','IN','DE','BR','JP','GB','FR','CA'][(i % 8) + 1] AS country,
    round((hash(i * 7) % 10000) / 100.0, 2) AS amount
  FROM range(50000000) t(i)
) TO 'events.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000);
```

The file is 840,818,785 bytes (about 802 MiB) with 50 row groups.

### Example 1: a full aggregation over 50 million rows

```sql
SELECT country, count(*) AS events, round(sum(amount), 2) AS revenue
FROM 'events.parquet'
GROUP BY country ORDER BY country;
```

| country | events | revenue |
| :--- | ---: | ---: |
| BR | 6250000 | 312462891.27 |
| CA | 6250000 | 312378066.96 |
| DE | 6250000 | 312488405.55 |
| FR | 6250000 | 312520792.32 |
| GB | 6250000 | 312493978.31 |
| IN | 6250000 | 312396452.66 |
| JP | 6250000 | 312362596.07 |
| US | 6250000 | 312488603.98 |

```text
Run Time (s): real 0.893 user 0.522831 sys 0.108302
```

Fifty million rows aggregated in under a second, with no server and no cluster, because only two columns were read and twelve threads shared the row groups.

### Example 2: reading the plan to prove pruning

```sql
EXPLAIN ANALYZE
SELECT country, count(*) AS events, round(sum(amount), 2) AS revenue
FROM 'events.parquet'
WHERE event_id BETWEEN 10000000 AND 10999999
GROUP BY country;
```

```text
╭─ Summary ──────────╮
│ Total Time: 0.494s │
│ Data Read: 11.9 MB │
╰────────────────────╯
...
╭─ Table Scan ────────────┚┖────────────────────────╮
│ Function: PARQUET_SCAN                            │
│ Projections: country, amount                      │
│ Filters:                                          │
│ (event_id >= 10000000) AND (event_id <= 10999999) │
│ Total Files Read: 1                               │
│ Filename(s): events.parquet                       │
│ Row Groups Scanned: 2 / 50                        │
│ 1,000,000 rows                              1.85s │
╰───────────────────────────────────────────────────╯
```

The filter was pushed into the scan, only `country` and `amount` were projected for output, and the row-group statistics on `event_id` let DuckDB skip 48 of 50 row groups, reading 11.9 MB.
The same query filtering on an unsorted column would scan every row group, which is why sort order at write time is a performance decision (the zone-map discussion in [MPP Warehouse Query Execution](12-MPP-Warehouse-Query-Execution.md) uses this same file sorted two ways).
Operator times are summed across threads, which is why the scan reports more time than the query total.

### Example 3: partitioned directories and CSV dialect detection

Five million events written with `COPY ... TO 'by_country' (FORMAT parquet, PARTITION_BY (country))` produce eight directories such as `by_country/country=BR/data_0.parquet`.

```sql
EXPLAIN ANALYZE
SELECT count(*), round(sum(amount), 2)
FROM read_parquet('by_country/*/*.parquet', hive_partitioning = true)
WHERE country = 'JP';
```

```text
│ Total Time: 0.405s │
│ Data Read:  1.3 MB │
│ File Filters: country = 'JP'         │
│ Total Files Read: 1                  │
│ by_country/country=JP/data_0.parquet │
```

The partition predicate became a file filter, so seven of eight files were never opened.

A five-row semicolon-delimited CSV, sniffed:

```sql
SELECT Delimiter, HasHeader, Columns FROM sniff_csv('sample.csv');
```

| Delimiter | HasHeader | Columns |
| :--- | :--- | :--- |
| ; | true | [{'name': event_id, 'type': BIGINT}, {'name': ts, 'type': TIMESTAMP}, {'name': user_id, 'type': BIGINT}, {'name': country, 'type': VARCHAR}, {'name': amount, 'type': DOUBLE}] |

Its `Prompt` column returns the equivalent explicit call:

```sql
FROM read_csv('sample.csv', auto_detect=false, delim=';', quote='', escape='', new_line='\n', skip=0, comment='', header=true, columns={'event_id': 'BIGINT', 'ts': 'TIMESTAMP', 'user_id': 'BIGINT', 'country': 'VARCHAR', 'amount': 'DOUBLE'});
```

Pin that explicit form in pipelines, so a malformed future file fails instead of silently changing the inferred schema (see [File-Based Ingestion](../07-Ingestion-and-Integration/06-File-Based-Ingestion.md)).
Remote reads use the same functions with an `s3://` or `https://` path after loading `httpfs` and configuring credentials; that part is not run here.

### Example 4: memory limits, spilling and an operator that cannot spill

```sql
SET memory_limit = '256MB';
SELECT count(*) AS users, max(n) AS max_events, round(avg(total), 2) AS avg_total
FROM (SELECT user_id, count(*) AS n, sum(amount) AS total,
             list(event_id ORDER BY ts)[1] AS first_event
      FROM 'events.parquet' GROUP BY user_id);
```

```text
Out of Memory Error: could not allocate block of size 256.0 KiB (244.0 MiB/244.1 MiB used)

Possible solutions:
* Reducing the number of threads (SET threads=X)
* Disabling insertion-order preservation (SET preserve_insertion_order=false)
* Increasing the memory limit (SET memory_limit='...GB')
```

Without a memory limit the same query returns in 11.5 s:

| users | max_events | avg_total |
| ---: | ---: | ---: |
| 1000000 | 84 | 2499.59 |

With `memory_limit = '1GB'`, `threads = 4` and the `list` aggregate replaced by `min(ts)`, the aggregation completes in 21.3 s, and a full sort of all 50 million rows to a new Parquet file (`COPY (SELECT * FROM 'events.parquet' ORDER BY user_id, ts) TO ...`) completes in 138.8 s while the temp directory peaks at 2.25 GB.
Three lessons: per-thread buffers make tiny limits fail at twelve threads even for spillable work; some aggregates such as an ordered `list` keep state that does not spill well; and spilling turns an out-of-memory failure into a slower success, so the real fix for repeated spilling is a bigger machine or less data per query.

### Example 5: Polars lazy plan, naive versus optimized

```python
q = (pl.scan_parquet("events.parquet")
       .filter(pl.col("event_id").is_between(10_000_000, 10_999_999))
       .group_by("country")
       .agg(pl.len().alias("events"), pl.col("amount").sum().round(2).alias("revenue"))
       .sort("country"))
print(q.explain(optimized=False)); print(q.explain())
```

```text
--- naive plan
SORT BY [col("country")]
  AGGREGATE[maintain_order: false]
    [len().alias("events"), col("amount").sum().round().alias("revenue")] BY [col("country")]
    FROM
    FILTER col("event_id").is_between([10000000, 10999999])
    FROM
      Parquet SCAN [events.parquet]
      PROJECT */5 COLUMNS
      ESTIMATED ROWS: 50000000
--- optimized plan
SORT BY [col("country")]
  AGGREGATE[maintain_order: false]
    [len().alias("events"), col("amount").sum().round().alias("revenue")] BY [col("country")]
    FROM
    simple π 2/2 ["country", "amount"]
      Parquet SCAN [events.parquet]
      PROJECT 3/5 COLUMNS
      SELECTION: col("event_id").is_between([10000000, 10999999])
      ESTIMATED ROWS: 50000000
```

Projection pushdown reduced the scan from five columns to three, and predicate pushdown moved the `FILTER` node into the scan as `SELECTION`, where Polars can use Parquet statistics to skip row groups.
Both engines returned the same eight rows (125,000 events per country), checked with `out.equals(out2)`.

### Example 6: eager, lazy and streaming memory

The top `user_id` by JP revenue, each mode in a fresh process, two rounds, peak resident memory from `getrusage`:

```text
eager      10.63s peak RSS    1395 MiB  top user 315127 1220.62
lazy        2.86s peak RSS     607 MiB  top user 315127 1220.62
streaming   2.65s peak RSS     553 MiB  top user 315127 1220.62
eager       9.30s peak RSS    1298 MiB  top user 315127 1220.62
lazy        1.88s peak RSS     700 MiB  top user 315127 1220.62
streaming   1.90s peak RSS     592 MiB  top user 315127 1220.62
```

`read_parquet` materializes all five columns of 50 million rows before filtering; the lazy plans read three columns and filter during the scan, so they ran about four to five times faster with roughly half the peak memory.
The streaming engine used the least memory in both rounds.
The same answer from all three is the check that the optimization did not change semantics.

## Pitfalls

- Using eager `read_parquet` or `read_csv` in Polars, or `SELECT *` into pandas from DuckDB, and losing every pushdown the engine could have done.
- Writing Parquet unsorted and then filtering on that column, so row-group statistics prune nothing.
- Setting a tiny `memory_limit` with all threads, or relying on spill for operators that do not spill, and getting out-of-memory errors.
- Running many processes against one DuckDB database file for writes; DuckDB allows one writing process at a time, so concurrent writers need a different design (separate files, a table format, or a server).
- Relying on CSV auto-detection in production instead of pinning the sniffed schema.
- Benchmarking on a warm page cache once and calling the result a speedup; run several times and in fresh processes, as Example 6 does.
- Moving to a cluster because a dataset is "big" by file size without measuring bytes read after pruning.
- Treating a single node as a shared service for many analysts; concurrency and governance needs push toward a warehouse or Trino.

## Interview questions

> [!question]- batch-duckdb-why-single-node | Why can DuckDB or Polars on one machine handle datasets of hundreds of gigabytes?
> They read only the needed columns and row groups, operate on compressed columnar vectors across all cores, and spill when memory runs out.
> They also avoid a cluster's network shuffles, serialization and scheduling overhead.
> What matters is bytes read after pruning, not dataset size.

> [!question]- batch-duckdb-prove-pruning | How do you verify that a DuckDB query on Parquet skipped data?
> Run `EXPLAIN ANALYZE` and read the scan operator: pushed filters, projected columns, `Row Groups Scanned: k / n` and the summary's `Data Read`.

> [!question]- batch-duckdb-sort-for-pruning | A filter on user_id reads every row group of a Parquet file. What change at write time fixes it?
> Sort or cluster the data by `user_id` before writing, so each row group covers a narrow range and min and max statistics can exclude most row groups.

> [!question]- batch-duckdb-morsel | What is morsel-driven parallelism and why does it help on skewed inputs?
> Each pipeline's input is split into many small chunks that threads pull dynamically, instead of fixed partitions per thread.
> Fast threads take more morsels, so all cores stay busy even when some chunks are expensive.

> [!question]- batch-duckdb-polars-lazy | Why should data pipelines use Polars' lazy API rather than the eager one?
> Only a lazy plan can be optimized: predicate, projection and slice pushdown into the scan, common subplan elimination and expression simplification.
> Eager calls materialize every intermediate result in full.

> [!question]- batch-duckdb-oom-fixes | DuckDB fails with an out-of-memory error on a large aggregation. What do you try?
> Lower `threads` and set `preserve_insertion_order=false` to reduce buffered state, make sure a `temp_directory` with space exists, and check whether an aggregate such as an ordered `list` cannot spill.
> If it still spills heavily, use a bigger machine or reduce data per query.

> [!question]- batch-duckdb-vs-cluster | When does a cluster beat a single node?
> When a query's working set after pruning exceeds one machine's memory and disk, when the job must survive node failures mid-run, or when many concurrent users share compute and governance.

> [!question]- batch-duckdb-vs-polars | How do you choose between DuckDB and Polars?
> Mostly by interface: DuckDB for SQL, persistence, extensions and many file and remote readers, Polars for a typed expression API that composes in Python code.
> Both are columnar, vectorized and parallel, and they exchange data through Arrow, so they can be mixed.

## Further reading

- Mark Raasveldt and Hannes Muehleisen, "DuckDB: an Embeddable Analytical Database", SIGMOD 2019 demo.
- Viktor Leis et al., "Morsel-Driven Parallelism: A NUMA-Aware Query Evaluation Framework for the Many-Core Age", SIGMOD 2014.
- DuckDB documentation, [Configuration](https://duckdb.org/docs/stable/configuration/overview), [Tuning workloads](https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads), [Hive partitioning](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning) and [CSV auto detection](https://duckdb.org/docs/stable/data/csv/auto_detection).
- Polars user guide, [Lazy optimizations](https://docs.pola.rs/user-guide/lazy/optimizations/) and [Streaming](https://docs.pola.rs/user-guide/concepts/streaming/).
- [DataFrame Libraries and Python Parallelism](11-DataFrame-Libraries-and-Python-Parallelism.md) - pandas pitfalls, Dask and Ray, and choosing a library.

## Related in the library

- [The-Distinguished-Engineer: DuckDB from the Shell](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/09-Structured-Data-and-HTTP/DuckDB-from-the-Shell.md) - DuckDB over CSV, Parquet and remote files from the command line.
- [The-Distinguished-Engineer: When to Stop Using Text Tools](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/09-Structured-Data-and-HTTP/When-to-Stop-Using-Text-Tools.md) - the point at which awk and sort give way to a columnar engine.
- [The-Data-Scientist: Polars, DuckDB and Arrow](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/08-Polars-DuckDB-and-Arrow.md) - the analyst's introduction to the same engines and their APIs; this note covers internals, memory limits, spilling and when a single node beats a cluster.
