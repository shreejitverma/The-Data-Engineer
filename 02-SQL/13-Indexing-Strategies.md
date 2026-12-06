---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [query-plans-and-optimization]
est_hours: 2.5
aliases: [Composite index, Covering index, Partial index, BRIN, GIN, ART index, Zone map]
sources: [PostgreSQL documentation - Index Types https://www.postgresql.org/docs/current/indexes-types.html, PostgreSQL documentation - Multicolumn Indexes https://www.postgresql.org/docs/current/indexes-multicolumn.html, PostgreSQL documentation - Index-Only Scans and Covering Indexes https://www.postgresql.org/docs/current/indexes-index-only-scans.html, PostgreSQL documentation - Partial Indexes https://www.postgresql.org/docs/current/indexes-partial.html, PostgreSQL documentation - BRIN Indexes https://www.postgresql.org/docs/current/brin.html, PostgreSQL documentation - CREATE INDEX https://www.postgresql.org/docs/current/sql-createindex.html, PostgreSQL 15 and 18 release notes https://www.postgresql.org/docs/release/18.0/, DuckDB documentation - Indexes https://duckdb.org/docs/stable/sql/indexes, DuckDB documentation - Indexing performance guide https://duckdb.org/docs/stable/guides/performance/indexing, MySQL 8.0 Reference Manual - Range Optimization (Skip Scan) https://dev.mysql.com/doc/refman/8.0/en/range-optimization.html, Examples executed on PostgreSQL 18.7 and DuckDB v2.0.1]
---

# Indexing Strategies

## TL;DR

- An index is a second, sorted copy of some columns that turns a full scan into a short search; it pays off for selective lookups and costs extra storage plus extra work on every insert, update and delete.
- A composite B-tree index is sorted by its first column, then its second, so it serves predicates on a leftmost prefix; put equality columns first and the range column last.
- Covering indexes (`INCLUDE`) avoid the table visit, partial indexes (`WHERE`) index only the rows queries ask for, and expression indexes make `f(col) = x` sargable.
- Pick the structure by access pattern: B-tree for equality, ranges and order; hash for equality only; GIN for "contains" over arrays, JSON and text; GiST for ranges, geometry and nearest-neighbour; BRIN for huge append-only tables whose values follow the physical order.
- Analytical engines rarely want secondary indexes: DuckDB, Snowflake, BigQuery and Parquet readers skip data through min-max zone maps, so sorting or clustering on the filter column is the columnar equivalent of an index.

## Learning objectives

- Explain how a B-tree index answers a query and the leftmost-prefix rule for composite indexes, including PostgreSQL 18 skip scan.
- Design covering, partial, expression and unique indexes for a given workload.
- Explain BRIN, GIN, GiST and hash indexes and when each fits.
- Quantify the write and storage cost of indexes and decide when not to index, including in columnar engines.

## Core concepts

### What an index buys and what it costs

Without an index, `WHERE customer_id = 42` reads every row of the table.
A B-tree index keeps `(customer_id, row pointer)` pairs sorted in a balanced tree, so the engine descends a few levels to the first match and reads only the matching entries; the storage-level mechanics are in [B-Tree Storage Engines](../03-Database-Internals/02-B-Tree-Storage-Engines.md).
The win is the difference between reading the whole table and reading a few pages, which is large only when the predicate is selective.
When a query returns a large fraction of the table, the random heap visits an index causes cost more than one sequential scan, and the planner correctly ignores the index.

Every index is maintained synchronously: each `INSERT` adds an entry to every index, each `DELETE` leaves one to clean up, and an `UPDATE` that changes an indexed column, or cannot stay on the same page, writes new entries in every index.
PostgreSQL avoids the index writes for updates that change no indexed column and fit on the same page (heap-only tuples, or HOT updates), which is one more reason not to index frequently updated columns.
The cost shows up as write amplification, write-ahead log volume, storage, cache pressure and vacuum work, measured in Example 7.

```mermaid
flowchart TD
    Q[Slow, frequent query] --> A{Row store or column store?}
    A -->|column store| Z[Sort or cluster on the filter column so zone maps prune; index only for point lookups or constraints]
    A -->|row store| S{Predicate selective, a few percent of rows or less?}
    S -->|no| N[No index: sequential scan is right; pre-aggregate or partition]
    S -->|yes| K{What kind of predicate?}
    K -->|equality and range on scalars| B[B-tree: equality columns first, range column last]
    K -->|contains over JSON, arrays or text| G[GIN]
    K -->|ranges overlap, geometry, nearest neighbour| GI[GiST]
    K -->|range on an append-only, physically ordered column| BR[BRIN]
    B --> R{Only a subset of rows queried?}
    R -->|yes| P[Partial index]
    R -->|no| C{Few extra columns read?}
    C -->|yes| I[Covering index with INCLUDE]
```

### Composite indexes and the leftmost-prefix rule

An index on `(account_id, traded_at)` is sorted by `account_id`, and by `traded_at` only within each `account_id`.
It can therefore seek directly for `account_id = 7`, for `account_id = 7 AND traded_at >= X`, and for `ORDER BY account_id, traded_at`.
It cannot seek directly for `traded_at >= X` alone, because matching entries are scattered across every `account_id`.
Rules that follow:

- Put columns compared with equality first and the one range or sort column last; after the first range column, later columns can only filter entries, not narrow the seek.
- Order equality columns so that the index serves the most queries; selectivity of the leading column matters less than whether queries constrain it.
- One composite index on `(a, b)` makes a separate index on `(a)` redundant, but not one on `(b)`.

PostgreSQL 18 added B-tree skip scan, which relaxes the rule when an unconstrained leading or middle column has few distinct values: the executor runs one search per distinct value of the skipped column, which Example 2 shows as `Index Searches: 52`.
With a high-cardinality leading column, the skip scan would need too many searches and the planner falls back to a sequential scan.
MySQL 8.0 has a similar skip-scan access method, but PostgreSQL 17 and earlier do not, and skip scan is always slower than a direct seek, so design for the leftmost prefix anyway.

### Covering, partial, expression and unique indexes

| Variant | PostgreSQL syntax | Solves | Cost or limit |
| :--- | :--- | :--- | :--- |
| Covering | `CREATE INDEX ON t (a, b) INCLUDE (c)` | the heap visit, by storing the columns the query reads; enables index-only scans | larger index; useless if the visibility map is not current, so vacuum matters; B-tree, GiST and SP-GiST only |
| Partial | `CREATE INDEX ON t (ts) WHERE status = 'open'` | indexing rows nobody queries | used only when the query's `WHERE` implies the index predicate |
| Expression | `CREATE INDEX ON t (lower(email))` | non-sargable `f(col) = x` predicates | the query must use the identical expression |
| Unique | `CREATE UNIQUE INDEX ON t (k)` | enforcing a key and giving the planner a uniqueness guarantee | `NULL`s are distinct by default; PostgreSQL 15 added `NULLS NOT DISTINCT` |

A partial index is the right tool for the queue-table pattern, where a pipeline polls a small set of `pending` or `open` rows out of a large history: the index stays tiny and hot (Example 4).
An expression index is the fix for case-insensitive lookups and for date bucketing when the query cannot be rewritten as a range.

### Other PostgreSQL index types

| Type | Structure | Good for | Not for |
| :--- | :--- | :--- | :--- |
| B-tree (default) | balanced sorted tree | `=`, `<`, `>`, `BETWEEN`, `IN`, `IS NULL`, prefix `LIKE 'abc%'`, `ORDER BY` | containment, suffix search |
| Hash | 32-bit hash per value | `=` only, on long values | ranges, sorting, multicolumn or unique indexes |
| GIN | inverted index: one entry per element | `@>` and `?` on `jsonb`, array overlap and containment, full-text search, trigram search with `pg_trgm` | point updates on hot rows (insertion is expensive); index-only scans |
| GiST | balanced tree of bounding predicates | range overlap, geometry, nearest-neighbour `ORDER BY ... <->`, exclusion constraints | plain equality on scalars |
| SP-GiST | space-partitioned trees (quadtrees, tries) | non-balanced data such as points and prefixes | general use |
| BRIN | min and max per block range | very large tables whose column values follow the physical row order, such as event time in an append-only table | randomly ordered columns, selective point lookups |

BRIN is the row-store cousin of a column store's zone map: it is lossy, so the executor rechecks every row in each matching block range, but the index is thousands of times smaller than a B-tree (Example 5).
It works only while the physical order matches the value order, which `UPDATE`s, out-of-order backfills and `CLUSTER`-less reloads destroy.
The default range is 128 pages, set with `WITH (pages_per_range = n)`, and new ranges are not summarized until vacuum runs unless `autosummarize` is on.

### Indexes in analytical engines

Column stores make a different trade-off.
Their scans are already fast and compressed, and their storage is immutable and batch-written, so per-row index maintenance is expensive and the payoff small.

- **Zone maps.**
  DuckDB keeps min and max per row group for every column automatically, Parquet keeps them per row group in the footer, and Snowflake keeps them per micro-partition; a scan skips any block whose range cannot match.
  They only prune when data is sorted or clustered on the filter column, which makes sort order the main physical-design decision; see [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) and [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md).
- **DuckDB ART indexes.**
  DuckDB builds an Adaptive Radix Tree for every `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` constraint and for explicit `CREATE INDEX`.
  Its documentation says ART speeds up point and very selective queries (below about 0.1 percent of rows), is used for index scans only when it covers a single column with no expression, does not help joins, aggregations or sorts, and slows loads; it recommends creating indexes after bulk loading, and only when needed (Example 8).
- **Cloud warehouses.**
  Snowflake standard tables, BigQuery and Redshift prune with clustering keys, sort keys and partitioning rather than B-tree secondary indexes; their specialised lookup features, such as Snowflake search optimization and BigQuery search indexes, are separate services with their own cost.
  See [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md) and [Amazon Redshift Deep Dive](../12-Cloud-Data-Platforms/06-Amazon-Redshift-Deep-Dive.md).

### When not to index

- The table is small enough that a scan takes milliseconds.
- The predicate returns more than a few percent of rows, or the column has few distinct values and no skew to exploit (a boolean, a five-value status), unless a partial index targets the rare value.
- The table is write-heavy staging or a landing zone that is read once by a full scan.
- The index duplicates the leftmost prefix of another index.
- The workload is analytical on a column store; sort or cluster instead.
- During a bulk load: drop secondary indexes, load, then rebuild, because one sorted build is far cheaper than millions of incremental inserts.

## Worked examples

PostgreSQL examples run on PostgreSQL 18.7 with `max_parallel_workers_per_gather = 0` to keep plans readable, on this table of 2,000,000 trades:

```sql
CREATE TABLE trades AS
SELECT i AS trade_id,
       1 + i % 50 AS account_id,
       TIMESTAMP '2026-01-01' + make_interval(secs => i * 15) AS traded_at,
       (ARRAY['AAPL','MSFT','NVDA','AMZN','GOOG'])[1 + i % 5] AS symbol,
       CASE WHEN i % 100 = 0 THEN 'open' ELSE 'filled' END AS status,
       (i % 1000) + 1 AS qty,
       'trader' || (i % 2000) || '@Example.com' AS trader_email
FROM generate_series(1, 2000000) AS i;
ALTER TABLE trades ADD PRIMARY KEY (trade_id);
VACUUM ANALYZE trades;
```

### Example 1: a composite index used through its prefix

```sql
CREATE INDEX trades_acct_ts ON trades (account_id, traded_at);

EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT COUNT(*) FROM trades
WHERE account_id = 7 AND traded_at >= TIMESTAMP '2026-03-01' AND traded_at < TIMESTAMP '2026-03-02';
```

```text
 Aggregate  (cost=11.15..11.16 rows=1 width=8) (actual rows=1.00 loops=1)
   ->  Index Only Scan using trades_acct_ts on trades  (cost=0.43..10.88 rows=109 width=0) (actual rows=115.00 loops=1)
         Index Cond: ((account_id = 7) AND (traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-03-02 00:00:00'::timestamp without time zone))
         Heap Fetches: 0
         Index Searches: 1
```

One descent to `(7, 2026-03-01)` and a forward scan of 115 entries; because the query reads only indexed columns and the table was just vacuumed, the scan never visits the table (`Heap Fetches: 0`).

### Example 2: the leftmost-prefix rule and skip scan

```sql
EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT COUNT(*) FROM trades
WHERE traded_at >= TIMESTAMP '2026-03-01' AND traded_at < TIMESTAMP '2026-03-02';
```

```text
 Aggregate  (cost=402.96..402.97 rows=1 width=8) (actual rows=1.00 loops=1)
   ->  Index Only Scan using trades_acct_ts on trades  (cost=0.43..389.05 rows=5566 width=0) (actual rows=5760.00 loops=1)
         Index Cond: ((traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-03-02 00:00:00'::timestamp without time zone))
         Heap Fetches: 0
         Index Searches: 52
```

The query does not constrain `account_id`, yet PostgreSQL 18 still used the index: with only 50 accounts it performed 52 searches, about one per distinct leading value.
Replacing the index with one on `(trade_id, traded_at)`, whose leading column has 2,000,000 distinct values, gives a different plan for the same query:

```text
 Aggregate  (cost=50685.81..50685.82 rows=1 width=8) (actual rows=1.00 loops=1)
   ->  Seq Scan on trades  (cost=0.00..50672.00 rows=5525 width=0) (actual rows=5760.00 loops=1)
         Filter: ((traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-03-02 00:00:00'::timestamp without time zone))
         Rows Removed by Filter: 1994240
```

Skip scan is a useful safety net for low-cardinality leading columns, not a reason to ignore column order.

### Example 3: covering index versus table visits

The query sums `qty` for one account and one month:

```sql
SELECT SUM(qty) FROM trades
WHERE account_id = 7 AND traded_at >= TIMESTAMP '2026-03-01' AND traded_at < TIMESTAMP '2026-04-01';
```

With `CREATE INDEX ... ON trades (account_id, traded_at) INCLUDE (qty)`:

```text
 Aggregate  (cost=152.28..152.29 rows=1 width=8) (actual rows=1.00 loops=1)
   ->  Index Only Scan using trades_acct_ts_incl on trades  (cost=0.43..143.89 rows=3354 width=4) (actual rows=3571.00 loops=1)
         Index Cond: ((account_id = 7) AND (traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-04-01 00:00:00'::timestamp without time zone))
         Heap Fetches: 0
         Index Searches: 1
```

With the plain `(account_id, traded_at)` index instead:

```text
 Aggregate  (cost=9289.80..9289.81 rows=1 width=8) (actual rows=1.00 loops=1)
   ->  Bitmap Heap Scan on trades  (cost=101.33..9280.99 rows=3522 width=4) (actual rows=3571.00 loops=1)
         Recheck Cond: ((account_id = 7) AND (traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-04-01 00:00:00'::timestamp without time zone))
         Heap Blocks: exact=1841
         ->  Bitmap Index Scan on trades_acct_ts  (cost=0.00..100.45 rows=3522 width=0) (actual rows=3571.00 loops=1)
               Index Cond: ((account_id = 7) AND (traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-04-01 00:00:00'::timestamp without time zone))
               Index Searches: 1
```

The rows of one account are spread across the table, so fetching `qty` from the heap touched 1,841 table pages for 3,571 rows; the covering index touched none, and the planner's cost estimate fell from 9,290 to 152.

### Example 4: a partial index for a small hot subset

One trade in a hundred is `open`.
A full index on `(status, traded_at)` against a partial index on `traded_at` for open trades only:

```sql
CREATE INDEX trades_status_full  ON trades (status, traded_at);
CREATE INDEX trades_open_partial ON trades (traded_at) WHERE status = 'open';
```

| index_name | size |
| :--- | ---: |
| trades_open_partial | 456 kB |
| trades_status_full | 60 MB |

`SELECT * FROM trades WHERE status = 'open' AND traded_at >= TIMESTAMP '2026-06-01'` uses the partial index:

```text
 Index Scan using trades_open_partial on trades
   Index Cond: (traded_at >= '2026-06-01 00:00:00'::timestamp without time zone)
```

The `status` condition disappeared from the index condition because the index predicate already guarantees it.
A query for `status = 'filled'` cannot use the partial index and used the full one.
The partial index is about 135 times smaller because it holds 20,000 entries instead of 2,000,000.

### Example 5: BRIN versus B-tree on an append-only timestamp

`traded_at` increases with the physical row order (`pg_stats.correlation` is 1), the ideal case for BRIN.

```sql
CREATE INDEX trades_ts_btree ON trades (traded_at);
CREATE INDEX trades_ts_brin  ON trades USING brin (traded_at);
```

| index_name | size |
| :--- | ---: |
| trades | 161 MB |
| trades_ts_brin | 24 kB |
| trades_ts_btree | 43 MB |

With only the BRIN index, the one-day query from Example 2 becomes:

```text
 Aggregate  (cost=18870.53..18870.54 rows=1 width=8) (actual rows=1.00 loops=1)
   Buffers: shared hit=86 read=47
   ->  Bitmap Heap Scan on trades  (cost=13.54..18855.44 rows=6038 width=0) (actual rows=5760.00 loops=1)
         Recheck Cond: ((traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-03-02 00:00:00'::timestamp without time zone))
         Rows Removed by Index Recheck: 6656
         Heap Blocks: lossy=128
         Buffers: shared hit=86 read=47
         ->  Bitmap Index Scan on trades_ts_brin  (cost=0.00..12.03 rows=12346 width=0) (actual rows=1280.00 loops=1)
               Index Cond: ((traded_at >= '2026-03-01 00:00:00'::timestamp without time zone) AND (traded_at < '2026-03-02 00:00:00'::timestamp without time zone))
               Index Searches: 1
               Buffers: shared hit=5
```

The planning lines are trimmed.
The BRIN index is about 1,800 times smaller than the B-tree; it pointed at one 128-page block range, and the recheck discarded the 6,656 rows in that range that fell outside the day.
For a column with no physical correlation, such as `qty` (correlation 0.0026), every block range spans almost the full value range and BRIN would skip nothing.

### Example 6: GIN for JSON containment

```sql
CREATE TABLE docs AS
SELECT i AS doc_id,
       jsonb_build_object('type', (ARRAY['click','view','buy'])[1 + i % 3],
                          'tags', jsonb_build_array('t' || (i % 50), 't' || (i % 7)),
                          'country', 'c' || (i % 40)) AS payload
FROM generate_series(1, 500000) AS i;
CREATE INDEX docs_payload_gin ON docs USING gin (payload jsonb_path_ops);

EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT COUNT(*) FROM docs WHERE payload @> '{"type": "buy", "tags": ["t13"]}';
```

```text
 Aggregate  (cost=1190.32..1190.33 rows=1 width=8) (actual rows=1.00 loops=1)
   ->  Bitmap Heap Scan on docs  (cost=56.04..1189.45 rows=350 width=0) (actual rows=3333.00 loops=1)
         Recheck Cond: (payload @> '{"tags": ["t13"], "type": "buy"}'::jsonb)
         Heap Blocks: exact=3333
         ->  Bitmap Index Scan on docs_payload_gin  (cost=0.00..55.95 rows=350 width=0) (actual rows=3333.00 loops=1)
               Index Cond: (payload @> '{"tags": ["t13"], "type": "buy"}'::jsonb)
```

The GIN index (3,976 kB for a 51 MB table) finds documents containing both components without parsing every document.
The estimate of 350 against 3,333 actual rows shows that the planner has weak statistics inside JSON documents, one more reason to promote hot JSON keys to typed columns, as discussed in [Strings, JSON and Semi-Structured Data](10-Strings-JSON-and-Semi-Structured-Data.md).

### Example 7: what indexes cost on load (PostgreSQL)

The script loads the first 1,000,000 trades into an empty six-column table that already has 0, 1, 3 or 5 secondary B-tree indexes, and measures the write-ahead log generated with `pg_current_wal_lsn()` before and after:

```sql
CREATE TABLE load_t (id bigint, account_id int, ts timestamp, symbol text, qty int, email text);
CREATE INDEX ON load_t (ts);                                                    -- 1 index
CREATE INDEX ON load_t (account_id, ts); CREATE INDEX ON load_t (email);        -- 3 indexes
CREATE INDEX ON load_t (symbol); CREATE INDEX ON load_t (qty);                  -- 5 indexes
CHECKPOINT;
SELECT pg_current_wal_lsn() AS start_lsn \gset
INSERT INTO load_t SELECT trade_id, account_id, traded_at, symbol, qty, trader_email
FROM trades WHERE trade_id <= 1000000;
SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), :'start_lsn');
```

| Secondary indexes | WAL written (MB) | Heap size (MB) | Index size (MB) | Load time, median of 3 (s) |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 114 | 89 | 0 | 6.8 |
| 1 | 178 | 89 | 21 | 9.3 |
| 3 | 334 | 89 | 61 | 25.3 |
| 5 | 462 | 89 | 75 | 54.5 |
| 0, then build all 5 after the load | 179 | 89 | 72 | 21.4 |

The WAL and size columns were identical on two runs.
The times come from a laptop shared with other work and varied by up to 50 percent between runs (from 39 to 60 seconds with five indexes), so read them as ratios, not as benchmarks.
Five indexes quadrupled the WAL, which is what replication, backups and change data capture must ship, and made the load about eight times slower.
Loading first and building the same five indexes afterwards wrote 61 percent less WAL and took less than half the time, because each index is built once from sorted data instead of being updated a million times in random order.

### Example 8: ART index versus zone maps in DuckDB

Run in the `duckdb` CLI v2.0.1 on 5,000,000 rows whose `user_id` is scattered across the table:

```sql
CREATE TABLE events AS
SELECT i AS event_id, (i * 2654435761) % 1000003 AS user_id, i % 7 AS kind
FROM range(1, 5000001) t(i);

EXPLAIN ANALYZE SELECT * FROM events WHERE user_id = 4242;   -- no index
CREATE INDEX events_user_idx ON events (user_id);
EXPLAIN ANALYZE SELECT * FROM events WHERE user_id = 4242;   -- ART index

CREATE TABLE events_sorted AS SELECT * FROM events ORDER BY user_id, event_id;
EXPLAIN ANALYZE SELECT * FROM events_sorted WHERE user_id = 4242;   -- sorted, no index
```

The table-scan node of each plan, trimmed to the relevant lines:

| Table and index | Scan type | Row groups scanned | Rows |
| :--- | :--- | ---: | ---: |
| `events`, no index | Sequential Scan | 41 / 41 | 5 |
| `events`, ART on `user_id` | Index Scan | 0 / 41 | 5 |
| `events_sorted`, no index | Sequential Scan | 1 / 41 | 5 |

Unsorted and unindexed, the scan reads all 41 row groups because every group's min and max span almost all user ids.
The ART index turns the lookup into an index scan; plain `EXPLAIN` still printed `Sequential Scan` for this query, because DuckDB decides on the index scan at execution time, so check with `EXPLAIN ANALYZE`.
Sorting by `user_id` gets almost the same pruning with no index at all, and it also helps range predicates, which the ART index scan does not serve.

## Pitfalls

- Indexing every column "just in case", which multiplies write cost and WAL volume while most indexes are never used; check `pg_stat_user_indexes.idx_scan` and drop unused ones.
- Putting the range column before the equality column in a composite index, which forces a scan of the whole range for every equality value.
- Creating `(a)` and `(a, b)` side by side; the second makes the first redundant.
- Indexing a low-cardinality column such as a status flag with a full index instead of a partial index on the rare value.
- Writing `lower(email) = ...` against an index on `email`, or `email = ...` against an index on `lower(email)`; the expression must match exactly.
- Expecting index-only scans on a table that is rarely vacuumed; without a current visibility map every row still visits the heap.
- Using BRIN on a column whose physical order has been scrambled by updates or out-of-order backfills, which turns it into an expensive full scan.
- Loading millions of rows into a table with its secondary indexes in place instead of dropping and rebuilding them, or, in DuckDB, defining a primary key before a bulk load.
- Adding secondary indexes to a column store to fix a slow filter instead of sorting or clustering the data.
- Assuming a `UNIQUE` index blocks duplicate rows that contain `NULL` in a key column; by default each `NULL` is distinct.

## Interview questions

> [!question]- sql-idx-leftmost-prefix | Which of these can use an index on (a, b, c) for a direct seek: WHERE a = 1, WHERE b = 2, WHERE a = 1 AND c = 3?
> `a = 1` can, and so can `a = 1 AND c = 3`; before PostgreSQL 18 only the `a` part narrows the seek and `c` is checked on each entry.
> PostgreSQL 18 skip scan can also seek on `c` by running one search per distinct `b` within `a = 1` when `b` has few distinct values.
> `b = 2` alone cannot seek, because `b` is sorted only within each value of `a`; PostgreSQL 18 skip scan can still use the index if `a` has few distinct values.

> [!question]- sql-idx-column-order | How do you order columns in a composite index for WHERE account_id = ? AND traded_at BETWEEN ? AND ?
> `(account_id, traded_at)`: equality columns first, the range column last.
> The seek then lands on the first matching timestamp of that account and reads a contiguous run of entries.

> [!question]- sql-idx-covering | What does a covering index buy and what does it cost?
> It stores every column the query reads, so PostgreSQL can answer with an index-only scan and skip the table pages.
> It costs a larger index and more write work, and it only pays off when the visibility map is current, which needs regular vacuum.

> [!question]- sql-idx-partial | When is a partial index the right choice?
> When queries target a small, well-defined subset, such as `status = 'open'` rows in a large history table.
> The index holds only those rows, so it is small, cheap to maintain and stays in cache; queries must imply its `WHERE` predicate to use it.

> [!question]- sql-idx-brin | When does a BRIN index beat a B-tree, and when is it useless?
> It wins on very large append-only tables whose column order follows the physical order, such as event time, where it is thousands of times smaller.
> It is useless when values are randomly placed, because every block range then covers the whole value range and nothing is skipped.

> [!question]- sql-idx-gin | Which index type serves jsonb @> containment or array overlap queries, and why not a B-tree?
> GIN, an inverted index with one entry per element or key-value pair.
> A B-tree orders whole values, so it cannot find rows whose document merely contains a component.

> [!question]- sql-idx-write-cost | Why do pipelines drop secondary indexes before a bulk load and rebuild them afterwards?
> Each inserted row must update every index, scattering random writes and extra WAL across all of them.
> Building an index once from sorted data after the load is much cheaper than maintaining it row by row.

> [!question]- sql-idx-column-store | Why do DuckDB, Snowflake and BigQuery rely on zone maps and clustering rather than secondary indexes?
> Their scans are fast and compressed and their storage is batch-written, so per-row index maintenance is expensive and rarely pays off.
> Min-max statistics per block skip data cheaply when the table is sorted or clustered on the filter column.

> [!question]- sql-idx-hot-update | Why is indexing a frequently updated column expensive in PostgreSQL beyond the index write itself?
> An update that changes an indexed column cannot be a heap-only tuple (HOT) update, so it writes new entries in every index of the table.
> Keeping hot, frequently updated columns unindexed lets PostgreSQL update the row without touching any index.

> [!question]- sql-idx-unique-nulls | Does a UNIQUE index on (email) stop two rows with NULL email?
> No, by default each `NULL` is distinct, so many `NULL` rows are allowed.
> PostgreSQL 15 and later accept `UNIQUE NULLS NOT DISTINCT` to treat them as equal.

## Further reading

- PostgreSQL documentation, [Indexes](https://www.postgresql.org/docs/current/indexes.html) - types, multicolumn, partial, expression and index-only scans.
- DuckDB documentation, [Indexes](https://duckdb.org/docs/stable/sql/indexes) and the [Indexing performance guide](https://duckdb.org/docs/stable/guides/performance/indexing) - zone maps, ART and when not to index.
- Markus Winand, [Use The Index, Luke](https://use-the-index-luke.com/) - the clearest practical treatment of B-tree index design.
- [B-Tree Storage Engines](../03-Database-Internals/02-B-Tree-Storage-Engines.md) - pages, splits and the storage mechanics beneath every index.
- Practice drills: the archived [Improving Query Performance in SQL Server](../90-Archive/DataCamp-SQL/Improving-Query-Performance-in-SQL-Server) course.

## Related in the library

- [Indexing and Access Paths](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Indexing-and-Access-Paths.md) - B-tree, LSM and hash access paths and secondary indexes in sharded systems.
- [Transactions and indexes](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/04-transactions-indexes.md) - clustered B+tree indexes and composite-order questions.
- [MySQL and InnoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MySQL-and-InnoDB.md) - clustered primary keys and secondary-index lookups in InnoDB.
- [Enterprise Databases: DB2, Sybase and Oracle](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/06-Interview-Prep/04-Market-Risk-Quartz-Python/04-Enterprise-Databases-DB2-Sybase-Oracle.md) - interview-depth B-tree, leftmost-prefix and covering-index questions.
