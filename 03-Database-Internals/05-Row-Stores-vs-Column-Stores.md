---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [how-a-database-works]
est_hours: 2
aliases: [Columnar storage, Column store, Row store, Late materialization, PAX]
sources: [Abadi Madden and Hachem - Column-Stores vs Row-Stores How Different Are They Really (SIGMOD 2008), Stonebraker et al. - C-Store A Column-oriented DBMS (VLDB 2005), Ailamaki et al. - Weaving Relations for Cache Performance (VLDB 2001), Abadi et al. - The Design and Implementation of Modern Column-Oriented Database Systems (Foundations and Trends in Databases 2013), Dageville et al. - The Snowflake Elastic Data Warehouse (SIGMOD 2016), DuckDB 2.0 documentation - Storage https://duckdb.org/docs/2.0/internals/storage.html, Microsoft Learn - Columnstore indexes overview https://learn.microsoft.com/en-us/sql/relational-databases/indexes/columnstore-indexes-overview, Snowflake documentation - Micro-partitions and data clustering https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions, Examples executed on DuckDB v2.0.1 and SQLite 3.54.0]
---

# Row Stores vs Column Stores

## TL;DR

- A row store keeps all columns of a row together, so reading or writing one whole row is one page; a column store keeps each column together, so reading one column of a billion rows touches only that column.
- Column stores win analytics through three multiplying effects: reading only the needed columns, compressing similar adjacent values 5 to 10 times better, and skipping blocks with min/max metadata.
- Lightweight encodings (run-length, dictionary, bit-packing, frame of reference, FSST for strings, ALP for floats) can be evaluated without full decompression, which is as important as the space saved.
- Late materialization keeps data in columns as long as possible and stitches full rows together only for the rows that survive filters and limits.
- Updates are expensive because one logical row is spread over many compressed blocks; engines buffer changes in a row-oriented delta store or mark deletes in a bitmap and merge later.
- Measured here on the same 6,000,000 rows: DuckDB stored them in 49 MB versus 550 MB in SQLite and aggregated them about 45 times cheaper in CPU, while SQLite returned a single row by key more than 20 times cheaper.

## Learning objectives

- Compare row and columnar layouts for OLTP and OLAP access patterns.
- Explain columnar compression, encoding and late materialization.
- Quantify I/O savings of columnar scans with a worked estimate.
- Explain why updates are expensive in column stores and how engines cope.

## Core concepts

### Two ways to lay out a table

A table is two-dimensional, storage is one-dimensional, so every engine must choose which dimension is contiguous.

```mermaid
flowchart TB
    subgraph T[Logical table]
        R1["1 | 2026-01-01 | view | 9.99"]
        R2["2 | 2026-01-01 | click | 0.00"]
        R3["3 | 2026-01-02 | view | 4.50"]
    end
    subgraph ROW[Row store page: N-ary storage model]
        P1["1, 2026-01-01, view, 9.99 | 2, 2026-01-01, click, 0.00 | 3, 2026-01-02, view, 4.50"]
    end
    subgraph COL[Column store: one segment per column]
        C1["id: 1, 2, 3"]
        C2["day: 2026-01-01, 2026-01-01, 2026-01-02"]
        C3["type: view, click, view"]
        C4["amount: 9.99, 0.00, 4.50"]
    end
    T --> ROW
    T --> COL
```

- **Row store (N-ary storage model)**: PostgreSQL heap, InnoDB, SQL Server rowstore, SQLite, and row-oriented files such as CSV, JSON lines and Avro.
  Inserting, updating or fetching a whole row touches one page.
  Reading one column still reads every column on the page.
- **Column store (decomposition storage model)**: each column is a separate sequence of values, stored in segments or blocks.
  Fetching one column reads only that column; reconstructing a row needs one access per column.
- **Hybrid (PAX)**: rows are split into horizontal groups (row groups, micro-partitions, stripes) and each group is stored column by column.
  Almost every modern analytical format and engine is PAX: Parquet row groups, ORC stripes, Snowflake micro-partitions, DuckDB row groups of 122,880 rows, SQL Server rowgroups of up to 1,048,576 rows.
  The row group bounds the work to reassemble a row and gives a natural unit for min/max metadata and parallelism.

The file-format side of this story (Parquet's pages, footers and nested encoding) is in [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md), and the in-memory side is in [Apache Arrow and In-Memory Columnar Data](../05-Storage-and-File-Formats/05-Apache-Arrow-and-In-Memory-Columnar-Data.md).
This note is about why engines that own their storage choose one layout or the other and what each costs.

### Why columns win analytics

Analytical queries read few columns of many rows: "revenue by country by day" touches three columns of a 100-column fact table.
Three effects multiply:

1. **Projection**: only referenced columns are read, so I/O falls by the fraction of columns used.
2. **Compression**: a column holds values of one type and similar distribution, often sorted or clustered, so it compresses far better than interleaved rows.
3. **Skipping**: per-block min/max statistics (zone maps) let the engine skip blocks that cannot match a predicate, which works well when data is sorted or clustered on the filtered column.

The CPU side compounds the I/O side: a column is a dense array of one type, which is what vectorized execution and SIMD want, as covered in [Query Processing and Optimizers](04-Query-Processing-and-Optimizers.md).
Abadi, Madden and Hachem showed in 2008 that you cannot get these gains by merely storing a row store's data vertically partitioned; compression on columns, late materialization and block iteration in the executor account for most of the difference.

### Why rows win transactions

An OLTP request inserts an order, updates a balance or fetches a customer by key.
In a row store that is one page; in a column store it is one block per column, each of which may need decompressing and recompressing.
Row stores also make indexes cheap to maintain (one tuple id per row) and support fine-grained locking and MVCC on whole rows.
This is the basis of the workload split in [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md).

### Lightweight encodings

Column stores use encodings that exploit a column's structure and can often be processed without decompressing, in contrast to general-purpose codecs such as Zstandard or Snappy (covered in [Compression Codecs](../05-Storage-and-File-Formats/06-Compression-Codecs.md)), which treat data as opaque bytes.

| Encoding | Idea | Best for | Can operate on encoded data |
| :--- | :--- | :--- | :--- |
| Constant | One value for the whole segment | Columns with a single value in a block | Yes, trivially |
| Run-length (RLE) | Store (value, run length) pairs | Sorted or low-cardinality columns | Yes: `SUM` is value times length |
| Dictionary | Store distinct values once, replace values with small integer codes | Low to medium cardinality strings | Yes: compare codes, group by codes |
| Bit-packing | Store integers in the minimum number of bits | Small integers, dictionary codes | Yes, with SIMD unpacking |
| Frame of reference and delta | Store a base plus small offsets or differences | Increasing ids, timestamps | Partly |
| FSST | Replace frequent substrings with 1-byte codes via a static symbol table | URLs, emails, JSON strings | Random access to single strings |
| ALP | Encode decimals stored as doubles as integers plus an exponent | Prices, measurements | Fast decode into vectors |

Encodings compose: dictionary codes are bit-packed, and a sorted dictionary column is run-length encoded.
The choice is made per column per block from the data, which is why sort order is a storage decision: sorting a table by a low-cardinality column first turns it into long runs.

### Late materialization

A query that filters on one column and returns five others has two strategies:

- **Early materialization**: build full rows as soon as columns are read, then filter.
  Simple, but every column is read and decoded for rows that will be thrown away.
- **Late materialization**: evaluate predicates on the filter columns alone, producing a selection vector or row-id list, then fetch the other columns only for surviving positions.

Late materialization pays off when filters or `LIMIT` are selective and the output columns are wide.
Its cost is the positional join to fetch the remaining columns, which can be random access if survivors are scattered.
Engines decide per query; DuckDB, for example, rewrites top-N queries into a scan of the sort columns plus a semi-join on row ids, which the worked example shows.

### Why updates are expensive and how engines cope

One logical row in a column store lives in as many compressed blocks as the table has columns.
Updating it in place would mean decompressing, modifying and recompressing every block, and an insert in the middle would shift positions in all of them.
Engines therefore avoid in-place modification:

| Technique | How it works | Who uses it | Cost |
| :--- | :--- | :--- | :--- |
| Delta store plus tuple mover | New and updated rows go to a row-oriented store; a background process compresses them into columnar groups later | SQL Server columnstore (deltastore, 1,048,576-row rowgroups), C-Store and Vertica (WOS and ROS) | Queries must read both stores and merge |
| Delete bitmap | Deleted rows are marked in a bitmap; an update is a delete plus an insert | SQL Server, DuckDB, Iceberg and Delta deletion vectors | Space is reclaimed only on rebuild or compaction |
| Copy-on-write of immutable files | Any change rewrites the affected immutable files or micro-partitions | Snowflake, Iceberg and Delta copy-on-write mode | A one-row update rewrites a whole file |
| Merge-on-read with sorted parts | Writes create new sorted parts; background merges combine them, and engines apply versions or deletes during merge | ClickHouse MergeTree, LSM-based column stores | Duplicates or stale versions visible until merged unless queries deduplicate |

The data-engineering consequences are direct.
Row-by-row `UPDATE` or `MERGE` from a CDC stream into a warehouse or lakehouse table is the most expensive thing you can do to a column store; batch changes, partition or cluster so a batch touches few files, and compact regularly.
These patterns reappear in [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md), [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) and [Real-Time OLAP Engines](10-Real-Time-OLAP-Engines.md).

### A worked I/O estimate

A fact table has 1,000,000,000 rows and 100 columns averaging 8 bytes.
A dashboard query reads 3 columns and filters to one month of 24 on a sorted date column.
Assume a 4x column compression ratio and 2 GB/s of sequential read bandwidth (the estimate is reproducible with the script in the worked examples):

| Layout and optimization | Bytes read | Time at 2 GB/s | Reduction |
| :--- | ---: | ---: | ---: |
| Row store, full rows | 800.0 GB | 400.0 s | 1x |
| Column store, 3 columns | 24.0 GB | 12.0 s | 33x |
| Plus compression 4x | 6.0 GB | 3.0 s | 133x |
| Plus zone-map pruning to 1 of 24 months | 0.2 GB | 0.1 s | 3,200x |

Each factor depends on a design decision: the 33x on narrow queries, the 4x on encodings that fit the data, and the 24x on the table being sorted or clustered by date.
Remove the sort order and the last line disappears, which is why clustering keys matter as much as the columnar format.

## Worked examples

### Example 1: what DuckDB chose for each column

DuckDB v2.0.1, a persistent database file with 6,000,000 synthetic clickstream events:

```sql
CREATE TABLE events AS
SELECT
  i AS event_id,                                                     -- unique, increasing
  TIMESTAMP '2026-01-01' + to_seconds(i // 10) AS event_time,         -- sorted, 10 events per second
  (i * 2654435761) % 100000 AS user_id,                               -- 100k distinct, scattered
  ['view','click','add_to_cart','purchase'][1 + (i % 4)::INT] AS event_type,  -- 4 distinct values
  'DE' AS country,                                                    -- one value
  round(((i * 7919) % 100000) / 100.0, 2)::DOUBLE AS price,           -- 2-decimal doubles
  'https://shop.example.com/product/' || ((i * 31) % 5000) AS url     -- 5k distinct strings
FROM range(0, 6000000) t(i);
CHECKPOINT;

SELECT column_name, string_agg(DISTINCT compression, ', ' ORDER BY compression) AS compression,
       count(*) AS segments
FROM pragma_storage_info('events')
WHERE segment_type <> 'VALIDITY'
GROUP BY column_name, column_id ORDER BY column_id;
```

| column_name | compression | segments |
| :--- | :--- | ---: |
| event_id | BitPacking | 49 |
| event_time | RLE | 49 |
| user_id | BitPacking | 97 |
| event_type | DICT_FSST | 49 |
| country | DICT_FSST | 49 |
| price | ALP | 97 |
| url | DICT_FSST | 49 |

The sorted timestamp with ten equal values per second became run-length encoded.
Integers were bit-packed (with a frame of reference, so increasing ids need few bits per value).
All three strings used DICT_FSST, the dictionary-plus-FSST string encoding that the DuckDB 2.0 storage format enables by default.
The two-decimal prices, stored as `DOUBLE`, were compressed with ALP, which recovers their decimal structure.
49 segments per column is 6,000,000 rows divided into DuckDB's 122,880-row row groups.

The database file is 49,033,216 bytes, about 8.2 bytes per row for seven columns whose raw width is over 80 bytes per row.

### Example 2: the same data in a row store

The same 6,000,000 rows copied into SQLite 3.54.0 (`event_id INTEGER PRIMARY KEY`, so rows are stored in a B-tree keyed by id) produced a 550,424,576-byte file, 11.2 times larger.
Two queries ran three times each on both engines, on the same laptop with warm caches:

```sql
SELECT event_type, count(*) AS n, round(avg(price), 4) AS avg_price
FROM events GROUP BY event_type ORDER BY event_type;

SELECT * FROM events WHERE event_id = 4242424;
```

| event_type | n | avg_price |
| :--- | ---: | ---: |
| add_to_cart | 1500000 | 500.0 |
| click | 1500000 | 500.01 |
| purchase | 1500000 | 499.99 |
| view | 1500000 | 499.98 |

Both engines returned the same aggregate and the same single row.

| Query | SQLite 3.54.0 CPU (user + sys) | DuckDB v2.0.1 CPU (user + sys, 4 threads) | DuckDB wall clock |
| :--- | ---: | ---: | ---: |
| Aggregate over all rows | 2.46 to 2.84 s | 0.059 to 0.068 s | 0.013 to 0.036 s |
| Point lookup by primary key | 0.00009 to 0.00014 s | 0.0027 to 0.0032 s | 0.003 to 0.006 s |

CPU time is reported because the machine was shared with other jobs and SQLite's wall-clock times (17 to 27 s) were inflated by contention; treat all numbers as one machine's measurements, not a benchmark.
The shape of the result is the point: the column store aggregated 6,000,000 rows about 45 times more cheaply, and the row store returned one row by key 20 to 35 times more cheaply, because it reads one B-tree path to one leaf holding the whole row.

### Example 3: late materialization in a top-N query

```sql
EXPLAIN ANALYZE SELECT * FROM events ORDER BY price DESC, event_id LIMIT 5;
```

The plan, trimmed to the operators that matter:

```text
Hash Join  Join Type: SEMI  Conditions: rowid = rowid                       5 rows
  Table Scan events  Projections: event_id, event_time, user_id,
                     event_type, country, price, url
                     Dynamic Filters  Row Groups Scanned: 4 / 49            5 rows
  Top N  Top: 5  Order By: price DESC, event_id ASC                         5 rows
    Table Scan events  Projections: event_id, price
                       Filters: optional: Dynamic Filter (price)
                       Row Groups Scanned: 49 / 49                          6,000,000 rows
```

DuckDB first scans only `event_id` and `price` for all 6,000,000 rows to find the top five, then fetches all seven columns only for those five row ids, touching 4 of 49 row groups.
The wide `url` and other columns are read for five rows instead of six million.

### Example 4: the I/O estimate as code

```python
rows = 1_000_000_000
cols, width = 100, 8                 # 100 columns of 8 bytes on average
used_cols = 3                        # the query touches 3 columns
compression = 4                      # assumed column compression ratio
months_kept, months_total = 1, 24    # predicate on a sorted date column keeps 1 of 24 months
scan_gbps = 2.0                      # assumed sequential read bandwidth, GB/s
row_store = rows * cols * width
col_store = rows * used_cols * width
col_comp = col_store / compression
col_pruned = col_comp * months_kept / months_total
for name, b in [("row store, full rows", row_store), ("column store, 3 columns", col_store),
                ("+ compression 4x", col_comp), ("+ zone-map pruning to 1 of 24 months", col_pruned)]:
    print(f"| {name} | {b/1e9:,.1f} GB | {b/1e9/scan_gbps:,.1f} s | {row_store/b:,.0f}x |")
```

It prints the table in the Core concepts section; change the assumptions to match your own table.

## Pitfalls

- Running `SELECT *` against a column store; it reads every column and defeats the main advantage.
- Streaming single-row `UPDATE`, `DELETE` or `MERGE` statements into a warehouse or lakehouse table, which rewrites files or grows delta stores and delete bitmaps until queries slow down.
- Expecting zone maps to prune on a column the data is not sorted or clustered by; min and max then overlap in every block.
- Loading data in tiny batches, which produces many small row groups or files with poor compression and too much metadata.
- Comparing compressed sizes across engines without checking column types; a timestamp stored as a string loses RLE, delta and bit-packing.
- Assuming a column store is good at point lookups; most lack secondary indexes and must find the block via zone maps, then decode it.
- Treating a row-oriented export (CSV or JSON) as an analytical format; convert to Parquet or a columnar table at the first landing step, see [Row-Oriented Formats: CSV, JSON and Avro](../05-Storage-and-File-Formats/02-Row-Oriented-Formats-CSV-JSON-and-Avro.md).

## Interview questions

> [!question]- dbi-colstore-why-analytics | Name the three effects that make column stores fast for analytics and what each depends on.
> Projection reads only referenced columns, which depends on queries being narrow.
> Compression is far better on single-type, similar values, which depends on encodings fitting the data and on sort order.
> Block skipping with min/max metadata depends on the data being sorted or clustered on the filtered column.

> [!question]- dbi-colstore-why-oltp | Why are row stores better for OLTP?
> A whole row lives on one page, so an insert, update or point read touches one page and one index entry.
> In a column store the same operation touches one compressed block per column.

> [!question]- dbi-colstore-pax | What is the PAX layout and why do nearly all analytical formats use it?
> Rows are split into horizontal groups and each group is stored column by column, as in Parquet row groups or Snowflake micro-partitions.
> It keeps columnar scans while bounding row reconstruction, metadata and parallel work to one group.

> [!question]- dbi-colstore-encodings | Why are lightweight encodings such as RLE and dictionary preferred over only using a general codec like Zstandard?
> They exploit column structure and can be evaluated directly on encoded data, for example aggregating runs or comparing dictionary codes.
> A general codec must decompress bytes before any processing, though engines often apply one on top.

> [!question]- dbi-colstore-sort-order | Why does sort order change how well a column compresses?
> Sorting groups equal and similar values together, which creates long runs for RLE and small deltas for frame-of-reference and bit-packing.
> It also tightens per-block min/max ranges so predicates skip more blocks.

> [!question]- dbi-colstore-late-mat | What is late materialization and when does it pay off?
> The engine evaluates filters, sorts or limits on the needed columns first and fetches the remaining columns only for surviving rows.
> It pays off when few rows survive and the output columns are wide.

> [!question]- dbi-colstore-updates | Why are updates expensive in a column store and what are two ways engines cope?
> One row is spread across a compressed block per column, so an in-place change means decompressing and rewriting each block.
> Engines buffer changes in a row-oriented delta store merged later, or mark deletes in a bitmap and insert new versions, or rewrite immutable files copy-on-write.

> [!question]- dbi-colstore-io-estimate | A 1-billion-row, 100-column table (8 bytes per column) is queried for 3 columns. Estimate bytes read in a row store versus a column store with 4x compression.
> Row store reads about 800 GB.
> Column store reads 24 GB of the three columns, about 6 GB after 4x compression, a 133x reduction before any block skipping.

> [!question]- dbi-colstore-cdc-merge | A team streams CDC updates one row at a time into a warehouse table and queries get slower each day. Why?
> Each small update creates delete markers and new small files or delta rows, so scans must merge more pieces and compression degrades.
> Batch the changes, cluster the table so a batch touches few files, and compact regularly.

## Further reading

- Daniel Abadi, Samuel Madden and Nabil Hachem, "Column-Stores vs. Row-Stores: How Different Are They Really?", SIGMOD 2008.
- Mike Stonebraker et al., "C-Store: A Column-oriented DBMS", VLDB 2005 - the write store and read store design.
- Anastassia Ailamaki et al., "Weaving Relations for Cache Performance", VLDB 2001 - the PAX layout.
- Daniel Abadi et al., "The Design and Implementation of Modern Column-Oriented Database Systems", Foundations and Trends in Databases 5(3), 2013 - a book-length survey.
- DuckDB documentation, [Storage](https://duckdb.org/docs/2.0/internals/storage.html) - compression methods and storage versions.
- Microsoft Learn, [Columnstore indexes overview](https://learn.microsoft.com/en-us/sql/relational-databases/indexes/columnstore-indexes-overview) - rowgroups, deltastore and the tuple mover.

## Related in the library

- [Dremel: Interactive Analysis of Web-Scale Datasets](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_10_Dremel_Interactive_Analysis.md) - column striping of nested records.
- [BigQuery, Dremel, Capacitor and Slot Orchestration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_13_BigQuery_Dremel_Capacitor_and_Slot_Orchestration.md) - Capacitor encoding and storage-side pruning.
- [Storage and Compute (The-Quant-Prep)](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/14-Storage-and-Compute.md) - applied in finance: row versus column layouts for a risk platform.
- [Tick Data Storage and Time-Series Databases (The-Quant-Prep)](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - applied in finance: columnar tick stores.
