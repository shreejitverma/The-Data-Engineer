---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: []
est_hours: 2
aliases: [DBMS architecture, Query lifecycle, Buffer pool, Connection pooling]
sources: [Hellerstein Stonebraker and Hamilton - Architecture of a Database System (Foundations and Trends in Databases 2007), Petrov - Database Internals ch. 1 and 5, PostgreSQL 18 documentation - Overview of PostgreSQL Internals https://www.postgresql.org/docs/18/overview.html, PostgreSQL 18 release notes https://www.postgresql.org/docs/18/release-18.html, PostgreSQL source REL_18_STABLE src/backend/storage/buffer/README and freelist.c and heap/heapam.c, PgBouncer configuration https://www.pgbouncer.org/config.html, MySQL 8.4 Reference Manual - InnoDB Startup Options and System Variables https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html, Examples executed on PostgreSQL 18.7]
---

# How a Database Works

## TL;DR

- A SQL statement passes through five stages: parser (syntax), analyzer and rewriter (names, types, views), planner (choose a plan by cost), executor (run operators) and the storage engine (pages on disk and in memory).
- Data lives in fixed-size pages (8 KiB in PostgreSQL, 16 KiB in InnoDB); every read and write is a page operation, so cost is counted in pages touched, not rows.
- The buffer pool caches pages in shared memory; large sequential scans use a small ring of buffers so one analytical scan cannot evict the hot OLTP working set.
- PostgreSQL forks one OS process per connection, so connections are expensive and capped by `max_connections` (default 100); a fleet of pipeline workers can exhaust them.
- Connection poolers such as PgBouncer multiplex many client connections onto few server connections; transaction mode is the efficient one, and it breaks session state.
- For a data engineer the practical lessons are: extract with few, long, sequential reads from a replica, never hold transactions open, and size worker pools to the database rather than to the cluster.

## Learning objectives

- Trace a query through parser, rewriter, planner, executor and storage engine.
- Explain the buffer pool, pages and the role of the operating system page cache.
- Describe process models: process-per-connection, thread pools and connection pooling.
- Explain why connection pools such as PgBouncer exist and what transaction pooling breaks.

## Core concepts

### Why a database is built in layers

A database must answer declarative questions over data that does not fit in memory, for many clients at once, without losing committed work.
No single mechanism does all of that, so every relational engine since System R splits the work into layers with narrow interfaces.
The query layers turn text into a plan and run it; the storage layers turn "give me page 4711 of table orders" into memory accesses and disk I/O; the transaction layers (logging, locking, multi-version concurrency control) make the result correct under concurrency and crashes.
Hellerstein, Stonebraker and Hamilton's "Architecture of a Database System" is the canonical map of these layers, and every engine you will meet as a data engineer, from PostgreSQL to Snowflake, keeps the same shape.

```mermaid
flowchart TD
    C[Client: psql, JDBC, an extract job] -->|wire protocol| P[Process or thread for this connection]
    P --> PA[Parser: text to parse tree]
    PA --> AN[Analyzer: resolve names and types]
    AN --> RW[Rewriter: expand views and rules]
    RW --> PL[Planner: enumerate plans, pick lowest cost]
    PL --> EX[Executor: run the operator tree]
    EX --> AM[Access methods: heap, B-tree, others]
    AM --> BP[Buffer pool in shared memory]
    BP -->|miss| OS[OS page cache and storage]
    EX --> WAL[Write-ahead log for changes]
```

### Stage 1: parser

The parser checks grammar only and produces a parse tree.
It knows nothing about which tables exist, so `SELEC order_id FROM orders` fails here, while a misspelled table name passes.
Parsing is cheap (microseconds), which is why prepared statements save little on parsing and much more on planning.

### Stage 2: analyzer and rewriter

The analyzer (PostgreSQL calls it parse analysis) looks every name up in the system catalog: which table `orders` is, which columns exist, which function overload `sum(numeric)` resolves to, and which implicit casts apply.
Missing relations and type mismatches are reported here.
The rewriter then applies rules, the most important being view expansion: a query on a view is rewritten into a query on the view's base tables before the planner sees it.
That is why a view adds no runtime cost of its own, and why the planner can push your filter into the view's definition, as the worked example shows.

### Stage 3: planner (optimizer)

The planner turns the query tree into an executable plan by enumerating alternatives (scan methods, join orders, join algorithms, aggregation strategies) and choosing the one with the lowest estimated cost.
Cost estimates come from table statistics gathered by `ANALYZE`: row counts, distinct values, most common values and histograms.
This stage is where most performance problems originate, because a wrong row estimate produces a confidently wrong plan.
[Query Processing and Optimizers](04-Query-Processing-and-Optimizers.md) covers how optimizers enumerate and cost plans, and [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md) covers reading `EXPLAIN` output.

### Stage 4: executor

The executor runs the plan as a tree of operators: scans at the leaves, then filters, joins, aggregates, sorts and limits.
Classic row stores pull one row at a time up the tree (the Volcano iterator model); analytical engines pass batches of values (vectorized execution) or compile the plan to machine code.
The executor never touches disk directly: it asks an access method for the next tuple, and the access method asks the buffer manager for a page.

### Stage 5: storage engine, pages and the buffer pool

Tables and indexes are files divided into fixed-size pages: 8 KiB in PostgreSQL and 16 KiB by default in InnoDB (`innodb_page_size`, fixed when the instance is initialized).
A page holds a header, an array of line pointers and the tuples themselves, so a single row read always costs at least one page read.
The physical organisation of those pages is the subject of [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md) and [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md).

The buffer pool is an array of page-sized slots in shared memory (`shared_buffers` in PostgreSQL, `innodb_buffer_pool_size` in InnoDB).
Every page access goes through it:

1. Look the page up in a hash table of resident pages.
2. On a hit, pin it and return it.
3. On a miss, choose a victim slot with a replacement policy (clock sweep in PostgreSQL, a midpoint-insertion LRU in InnoDB), write the victim back if it is dirty, then read the requested page into the slot.

Dirty pages are not written on commit.
Commit only forces the write-ahead log, and background processes (the checkpointer and background writer in PostgreSQL) flush dirty pages later.
The WAL mechanics are owned elsewhere in the library; see [Write-Ahead Log](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/03-Database-Internals/Write-Ahead-Log.md).

### The operating system page cache and double buffering

PostgreSQL reads through the operating system, so a buffer-pool miss may still be served from the OS page cache without touching the device.
That is why PostgreSQL's recommended `shared_buffers` is a fraction of RAM and `effective_cache_size` tells the planner how much the OS is likely caching.
InnoDB in MySQL 8.4 defaults to `innodb_flush_method = O_DIRECT` on Unix where supported, bypassing the page cache and relying on its own buffer pool, so that pool is sized much larger, often most of the machine's memory.
The general mechanics of the page cache and `fsync` are in [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md).

### Ring buffers: how one scan is kept from flushing the cache

A naive LRU cache is destroyed by a single full-table scan: every page of a 500 GB table passes through, and the hot index pages the application needs are evicted.
PostgreSQL avoids this with buffer access strategies.
When a sequential scan reads a table larger than a quarter of `shared_buffers`, it reuses a small private ring of buffers (256 KiB at minimum in PostgreSQL 18, grown when needed to keep asynchronous reads in flight) instead of claiming new slots.
`VACUUM` and bulk writes such as `COPY` use rings too.
This is the database protecting itself from exactly the workload a nightly extract generates, and the worked example measures it.

PostgreSQL 18 also added an asynchronous I/O subsystem: with the default `io_method = worker`, a pool of I/O worker processes (three by default) issues reads ahead of the executor, which speeds up sequential and bitmap heap scans.

### Process models

How a server maps connections to execution contexts decides how many clients it can serve.

| Model | Used by | Cost per connection | Failure mode |
| :--- | :--- | :--- | :--- |
| Process per connection | PostgreSQL, Oracle dedicated server | An OS process with its own memory (several MB at least, plus `work_mem` per sort or hash node) | Hundreds of idle connections waste memory and contend on shared structures |
| Thread per connection | MySQL default, SQL Server workers | A thread and its stack | Context switching at thousands of connections |
| Thread pool | MySQL Enterprise thread pool, SQL Server schedulers, most cloud warehouses | A queue entry; a fixed pool of workers executes statements | Long statements can starve the pool |
| External pooler | PgBouncer, RDS Proxy, Odyssey, PgCat | A cheap client socket; the pooler holds few server connections | Session state does not survive transaction pooling |

PostgreSQL's postmaster forks a new backend process for each accepted connection, next to a fixed set of background processes: checkpointer, background writer, WAL writer, autovacuum launcher, logical replication launcher and, in PostgreSQL 18, I/O workers.
Because each backend is a process, `max_connections` (default 100) is a hard limit, and three slots are reserved for superusers by `superuser_reserved_connections`.
The full PostgreSQL process architecture, memory sizing and XID wraparound are covered in [PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md).

### Why connection poolers exist

Opening a PostgreSQL connection forks a process, authenticates and builds caches, which costs milliseconds; holding one idle costs memory.
Pipelines make this worse in ways application teams rarely see:

- An Airflow deployment with 64 worker slots, each opening its own connection per task, can consume most of a 100-connection budget before the application gets any.
- A Spark JDBC read with `numPartitions = 200` can open up to 200 concurrent connections, each running a range query.
- Serverless functions and Kubernetes autoscaling multiply connection pools by replica count.

A pooler sits between clients and the server and lends server connections out:

| PgBouncer `pool_mode` | Server connection is returned | Breaks |
| :--- | :--- | :--- |
| `session` (default) | When the client disconnects | Nothing, but saves little |
| `transaction` | When the transaction ends | Session state: `SET`, advisory locks, `LISTEN`, temporary tables, session-level prepared statements unless tracked |
| `statement` | When each statement ends | Multi-statement transactions are rejected |

PgBouncer can track protocol-level named prepared statements in transaction mode through `max_prepared_statements` (default 200 in current releases).
Pool sizing across workers, pods and PgBouncer is covered in depth in [Sizing Connection Pools Across Workers, Pods and PgBouncer Transaction Mode](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Sizing-Connection-Pools-Across-Workers-Pods-and-PgBouncer-Transaction-Mode.md).

> [!IMPORTANT]
> Logical replication slots, `COPY` streams used by CDC tools and long `REPEATABLE READ` snapshots taken for consistent extracts all need a real session.
> Point CDC and snapshot extractors at the database directly or through a session-mode pool, never through a transaction-mode pool.

### What this means for extraction and analytics on an OLTP database

The architecture explains the standard rules for pulling data out of an operational database:

- A full-table scan reads every page once; with the ring buffer it barely disturbs the cache, but it still consumes I/O bandwidth and, on PostgreSQL, holds a snapshot that prevents vacuum from removing dead rows for its whole duration.
- Many small paginated `LIMIT ... OFFSET` queries re-read the skipped rows each time; keyset pagination on an indexed column reads each page once.
- Analytical queries with large sorts and hash joins allocate `work_mem` per operator per process, so twenty concurrent dashboard queries can push the server into swap.
- A read replica isolates the primary from scan I/O but not from long snapshots if `hot_standby_feedback` is on, because the replica then asks the primary to keep old row versions.

These are the reasons analytics moves to a separate system; see [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md), and for extraction patterns [Database Replication for Analytics](../07-Ingestion-and-Integration/08-Database-Replication-for-Analytics.md) and [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).

## Worked examples

All examples ran on PostgreSQL 18.7 with `shared_buffers = 128MB`, on a table of 2,000,000 orders (130 MB heap, 16,667 pages; 43 MB primary key):

```sql
CREATE TABLE orders (
  order_id    bigint PRIMARY KEY,
  customer_id int NOT NULL,
  status      text NOT NULL,
  amount      numeric(10,2) NOT NULL,
  created_at  timestamptz NOT NULL
);
INSERT INTO orders
SELECT g, (g % 50000) + 1,
       (ARRAY['placed','shipped','delivered','returned'])[1 + (g % 4)],
       ((g::bigint * 7919) % 100000) / 100.0,
       timestamptz '2026-01-01' + (g % 300) * interval '1 day'
FROM generate_series(1, 2000000) g;
VACUUM ANALYZE orders;
CREATE VIEW shipped_orders AS
  SELECT order_id, customer_id, amount FROM orders WHERE status = 'shipped';
```

### Example 1: each stage rejects different mistakes

```sql
SELEC order_id FROM orders;
SELECT order_id FROM order_lines;
SELECT order_id FROM orders WHERE amount = 'cheap';
```

```text
ERROR:  syntax error at or near "SELEC"
ERROR:  relation "order_lines" does not exist
ERROR:  invalid input syntax for type numeric: "cheap"
```

The first error comes from the parser, which only knows grammar.
The second comes from parse analysis, which looks names up in the catalog.
The third also comes from analysis: the literal `'cheap'` is coerced to the column's type `numeric`, and the coercion fails before any row is read.

### Example 2: the rewriter expands a view before planning

```sql
EXPLAIN SELECT customer_id, amount FROM shipped_orders WHERE order_id = 42;
```

```text
 Index Scan using orders_pkey on orders  (cost=0.43..8.45 rows=1 width=10)
   Index Cond: (order_id = 42)
   Filter: (status = 'shipped'::text)
```

The plan never mentions the view.
The rewriter replaced `shipped_orders` with its definition, and the planner merged the view's `status` filter with the outer `order_id` predicate into a single index scan on the base table.

### Example 3: buffer hits, reads and the ring buffer

Run after a server restart, so `shared_buffers` is empty (the OS page cache is not):

```sql
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF)
SELECT amount FROM orders WHERE order_id = 1234567;   -- run twice
```

| Run | Buffers | Execution time |
| :--- | :--- | ---: |
| First | `shared hit=3 read=4` | 0.987 ms |
| Second | `shared hit=4` | 0.010 ms |

The warm lookup touches exactly four pages: three B-tree levels (root, internal, leaf) and one heap page.
`read` counts buffer-pool misses, which here were served by the OS page cache; a miss that goes to an SSD or network disk costs far more.
PostgreSQL 18 includes `BUFFERS` in `EXPLAIN ANALYZE` automatically; it is spelled out here for older versions.

Now a full scan of the 130 MB table, which is larger than a quarter of the 128 MB buffer pool:

```sql
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) SELECT count(*) FROM orders;

SELECT count(*) AS orders_buffers_cached
FROM pg_buffercache b JOIN pg_class c ON b.relfilenode = pg_relation_filenode(c.oid)
WHERE c.relname = 'orders';

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) SELECT count(*) FROM orders;
```

| Step | Result |
| :--- | :--- |
| First scan | `Parallel Seq Scan`, `shared hit=1 read=16666`, 521.000 ms |
| `orders` pages left in `shared_buffers` | 283 of 16,667 |
| Second scan | `shared hit=283 read=16384`, 224.015 ms |

The scan read all 16,667 pages but left only 283 of them (about 2.2 MB, spread across the leader and two parallel workers' rings) in the buffer pool.
The second scan still reported 16,384 reads, yet ran more than twice as fast, because those "reads" were OS page-cache hits.
This is the ring-buffer strategy at work: an extract that scans a large table does not evict the application's working set, and you should not expect a second full scan to be served from `shared_buffers`.

### Example 4: process per connection and connection exhaustion

```sql
SELECT backend_type, count(*) FROM pg_stat_activity GROUP BY backend_type ORDER BY backend_type;
```

| backend_type | count |
| :--- | ---: |
| autovacuum launcher | 1 |
| background writer | 1 |
| checkpointer | 1 |
| client backend | 1 |
| io worker | 3 |
| logical replication launcher | 1 |
| walwriter | 1 |

Each row is a separate OS process; `ps` lists them as `postgres: checkpointer`, `postgres: io worker 0` and so on.
To see exhaustion, the server was restarted with `max_connections = 6` and three non-superuser `etl` sessions ran `SELECT pg_sleep(6)`:

```text
$ psql -U etl -d postgres -c "select 1"
psql: error: connection to server on socket ".../.s.PGSQL.54331" failed:
FATAL:  remaining connection slots are reserved for roles with the SUPERUSER attribute
```

Three sessions plus `superuser_reserved_connections = 3` used all six slots, so the fourth ordinary client was refused.
At production scale the same message appears when a backfill fans out to more workers than the database has connections; the fix is a pool or a concurrency limit in the orchestrator, not a larger `max_connections`.

## Pitfalls

- Treating the database as row-addressed: cost is pages touched, so a query whose 4,000 rows are scattered over 3,886 pages touches about 80 times as many pages as one that reads them from 48 to 51 pages, as [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md) measures.
- Reading `read=` in `EXPLAIN BUFFERS` as disk I/O; on PostgreSQL it means a buffer-pool miss, which may be an OS page-cache hit.
- Giving every Airflow task, Spark partition or Kubernetes pod its own connection pool and multiplying them past `max_connections`.
- Running CDC, `COPY` streams or snapshot-consistent extracts through a transaction-mode pooler, which silently loses session state.
- Holding a transaction open across a long extract or an idle notebook session (`idle in transaction`), which blocks vacuum and bloats tables for everyone.
- Paginating extracts with `OFFSET`, which re-reads all skipped rows on every page; use keyset pagination on an indexed key.
- Assuming a view or CTE adds a materialization step; views are rewritten into the query, and since PostgreSQL 12 non-recursive CTEs referenced once are inlined unless marked `MATERIALIZED`.
- Running heavy analytical queries on the primary because "it has the freshest data"; each sort and hash node can allocate `work_mem` in every process.

## Interview questions

> [!question]- dbi-how-query-stages | Name the stages a SQL statement passes through in a relational database and what each one decides.
> Parser checks grammar and builds a parse tree.
> Analysis resolves tables, columns, types and functions against the catalog.
> The rewriter expands views and rules.
> The planner chooses join order, access paths and algorithms by estimated cost.
> The executor runs the operator tree, fetching pages through the buffer pool from the storage engine.

> [!question]- dbi-how-error-stage | A query fails with "relation does not exist" but another with a typo in SELECT fails with "syntax error". Why do they fail at different stages?
> The parser only knows grammar, so it catches the misspelled keyword.
> Table names are resolved later, during parse analysis against the catalog, so a missing table passes parsing and fails there.

> [!question]- dbi-how-page-unit | Why do database engineers count cost in pages rather than rows?
> Storage and the buffer pool move whole pages (8 KiB in PostgreSQL, 16 KiB in InnoDB), so reading one row costs a full page.
> Rows that share a page are almost free once the page is loaded, so locality decides cost.

> [!question]- dbi-how-ring-buffer | Why does a full scan of a large PostgreSQL table not wipe out the buffer pool?
> Sequential scans of tables larger than a quarter of `shared_buffers` use a small ring of reused buffers instead of claiming new slots.
> The scan's pages are recycled within the ring, so the hot working set of the OLTP workload stays cached.

> [!question]- dbi-how-read-not-disk | EXPLAIN shows `shared read=16384` but the query is fast. Is it doing disk I/O?
> Not necessarily.
> `read` means a PostgreSQL buffer-pool miss, and PostgreSQL reads through the OS, so the page may come from the OS page cache.
> Use `track_io_timing` or OS metrics to see actual device reads.

> [!question]- dbi-how-process-model | Why is a PostgreSQL connection expensive, and what limits how many you can have?
> Each connection is a forked OS process with its own memory and per-operator `work_mem`, and the postmaster must fork and authenticate it.
> `max_connections` caps the total, minus `superuser_reserved_connections` for administrators.

> [!question]- dbi-how-pooler-modes | What does PgBouncer transaction pooling buy you and what does it break?
> It lends a server connection only for the duration of a transaction, so thousands of clients share a few dozen backends.
> It breaks session state: `SET`, advisory locks, `LISTEN`, temporary tables and untracked prepared statements do not survive across transactions.

> [!question]- dbi-how-cdc-pooler | Why should a CDC connector or snapshot extractor not connect through a transaction-mode pooler?
> Replication slots, `COPY` streams and a `REPEATABLE READ` snapshot all live in one server session for the whole operation.
> A transaction-mode pooler may hand later statements to a different backend, so the snapshot and replication state are lost.

> [!question]- dbi-how-backfill-connections | A backfill with 300 parallel tasks fails with "too many clients". What do you change?
> Limit concurrency to what the database can serve, with an orchestrator pool or task concurrency cap and a pooler in front.
> Raising `max_connections` only moves the bottleneck into memory and lock contention, because every connection is a process.

> [!question]- dbi-how-long-snapshot | Why does a six-hour extract query on a PostgreSQL primary hurt the OLTP workload even if it reads few pages per second?
> It holds a snapshot for six hours, so vacuum cannot remove any row version that was updated or deleted after the snapshot was taken, anywhere in the database, because the snapshot might still need to see it.
> Tables bloat and index scans slow down until the extract finishes.

## Further reading

- Joseph M. Hellerstein, Michael Stonebraker and James Hamilton, "Architecture of a Database System", Foundations and Trends in Databases 1(2), 2007 - the standard map of process models, query processing and storage.
- Alex Petrov, Database Internals (O'Reilly, 2019), chapters 1 and 5 - storage engine anatomy and buffer management.
- PostgreSQL documentation, [Overview of PostgreSQL Internals](https://www.postgresql.org/docs/18/overview.html) - the parser, rewriter, planner and executor in PostgreSQL's own words.
- PostgreSQL source, [src/backend/storage/buffer/README](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/storage/buffer/README) - buffer replacement and ring strategies.
- PgBouncer documentation, [Configuration](https://www.pgbouncer.org/config.html) - pool modes and prepared statement tracking.
- [Query Processing and Optimizers](04-Query-Processing-and-Optimizers.md) - the planner and executor in depth.

## Related in the library

- [PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md) - process model, heap tuples, MVCC, vacuum, WAL and replication in depth.
- [MySQL and InnoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MySQL-and-InnoDB.md) - InnoDB buffer pool, redo log and doublewrite buffer.
- [DBMS complete reference](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/dbms_complete_reference.md) - DBMS theory and vocabulary.
- [Sizing Connection Pools Across Workers, Pods and PgBouncer Transaction Mode](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Sizing-Connection-Pools-Across-Workers-Pods-and-PgBouncer-Transaction-Mode.md) - pool sizing math.
- [Connection Pooling Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/13-Database-Access-and-Transactions-for-APIs/Connection-Pooling-Internals-QueuePool-AsyncAdaptedQueuePool-and-Pre-Ping.md) - client-side pools in SQLAlchemy.
- [Write-Ahead Log](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/03-Database-Internals/Write-Ahead-Log.md) - durability and crash recovery.
