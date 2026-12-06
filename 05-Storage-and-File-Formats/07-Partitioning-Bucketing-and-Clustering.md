---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [parquet-deep-dive]
est_hours: 2.5
aliases: [Hive partitioning, Bucketing, Z-order, Liquid clustering, Data skipping]
sources: [DuckDB documentation - Hive Partitioning and Partitioned Writes https://duckdb.org/docs/stable/data/partitioning/hive_partitioning, Apache Spark SQL configuration reference (Spark 4.3) https://spark.apache.org/docs/latest/configuration.html, Delta Lake docs - liquid clustering https://docs.delta.io/latest/delta-clustering.html, Delta Lake source OptimizeTableStrategy.scala (clustering curve hilbert) https://github.com/delta-io/delta/blob/master/spark/src/main/scala/org/apache/spark/sql/delta/commands/OptimizeTableStrategy.scala, Databricks docs - When to partition tables https://docs.databricks.com/aws/en/tables/partitions, Apache Iceberg Table Spec - Partitioning and Sorting https://iceberg.apache.org/spec/, Apache Iceberg Spark procedures - rewrite_data_files https://iceberg.apache.org/docs/latest/spark-procedures/, Examples executed on DuckDB v2.0.1 with TPC-H SF1 lineitem]
---

# Partitioning Bucketing and Clustering

## TL;DR

- Partitioning splits a table into directories (or metadata partitions) by a low-cardinality column so queries filtering on it skip whole partitions; it pays off only when partitions stay large (Databricks guidance: at least 1 GB each, and do not partition tables under 1 TB).
- Over-partitioning by a high-cardinality or fine-grained column turns a table into thousands of tiny files and moves cost from reading data to listing and opening files.
- Clustering (sorting) inside files makes per-row-group and per-file min/max statistics narrow, so engines skip data on columns that are not partition keys; on a sorted file a one-month filter read 1 of 49 row groups instead of 49.
- Z-order and Hilbert curves interleave several columns so filters on any of them skip data, at the cost of weaker skipping on each than a single-column sort.
- Bucketing hash-distributes rows into a fixed number of files by key so joins and aggregations on that key avoid a shuffle; it is rigid and engine-specific, and table-format features (Iceberg `bucket[N]`, storage-partitioned joins, liquid clustering) are replacing classic Hive bucketing.
- Choose layout from the query log: partition on the coarse filter every query has, cluster on the next most selective filters, and size files at 128 MB to 1 GB.

## Learning objectives

- Design Hive-style partitioning and avoid over-partitioning.
- Use bucketing to avoid shuffles in joins.
- Explain Z-ordering, Hilbert curves and liquid clustering for data skipping.
- Choose file sizes and partition granularity from query patterns.

## Core concepts

### Three ways to avoid reading data

```mermaid
flowchart TD
    Q[Query with filters] --> P{Filter on partition column?}
    P -->|yes| PP[Partition pruning: skip directories or partitions without opening files]
    P -->|no| FS[Must consider every file]
    PP --> S{Rows clustered by other filter columns?}
    FS --> S
    S -->|yes| DS[Data skipping: per-file stats in table metadata, then per-row-group min and max in Parquet footers]
    S -->|no| ALL[Read every row group of the remaining files]
    DS --> R[Read only matching row groups and needed columns]
```

- **Partition pruning** works on the directory or partition value, before any file is opened.
- **File skipping** uses per-file min and max statistics stored in table-format metadata (Iceberg manifests, Delta `add` stats, Hudi column stats index).
- **Row-group skipping** uses min and max in each Parquet footer, which is covered in [Parquet Deep Dive](03-Parquet-Deep-Dive.md).

Partitioning only helps on its own column; the other two only help if rows with similar values sit together, which is what clustering arranges.

### Hive-style partitioning

A Hive-style layout encodes partition values in paths, `orders/ship_year=1995/ship_month=6/data_0.parquet`, and engines turn a filter on `ship_year` and `ship_month` into a path filter.
The partition columns are usually not stored inside the files, so the path is the only copy of the value.

The cost is that every partition is at least one file per writer task, and on object storage at least one `LIST` call at planning time (see [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md)).
Granularity is therefore a trade-off between how much a filter can skip and how many files and listings exist:

- Partition by a column almost every query filters on, typically event date or ingestion date.
- Choose the grain so each partition holds hundreds of MB to several GB; Databricks' current guidance is no partitioning below 1 TB, at least 1 GB per partition, and liquid clustering instead of partitioning for 1 TB to 100 TB tables.
- Avoid high-cardinality partition columns (user id, order id, timestamp to the second) and avoid stacking several partition columns, which multiplies partition counts.
- Partition by the time the data arrives when late data is common, so each load writes one partition, or use a table format whose hidden partitioning derives partitions from the event timestamp.

Example 1 measures the same table partitioned by month (84 files, 1.7 MB average) and by day (2,526 files, 63 KB average): the daily layout is 11% larger in total and has 30 times more files to list and open.

### Hidden partitioning versus Hive partitioning

With Hive partitioning a query must filter on the derived partition column (`ship_month = 6`), not on the real column (`l_shipdate`), or pruning silently does not happen.
Example 2 shows DuckDB opening all 84 files when the filter is on `l_shipdate`, recovering only through row-group statistics.
Iceberg's hidden partitioning stores transforms such as `month(l_shipdate)` in table metadata and projects filters on `l_shipdate` onto partitions automatically, and lets the partition scheme evolve without rewriting data (see [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md)).

### Clustering: sort order within and across files

Sorting rows by a column before writing makes each row group and each file cover a narrow range of that column, so min and max statistics exclude most of them.
Example 3: TPC-H `lineitem` in its generated order (by `l_orderkey`) has every one of its 49 row groups spanning almost the full ship-date range, so a one-month filter reads all 49; the same data sorted by `l_shipdate` reads 1.
Sorting usually also improves compression (here a 148.9 MB file became 144.1 MB), because runs of similar values encode better.

Linear sort order favors its first column: data sorted by `(a, b)` skips well on `a` and barely at all on `b`.
That is the problem multi-dimensional curves address.

### Z-order and Hilbert curves

```mermaid
flowchart LR
    A[Column a value] --> N1[Normalize to rank or fixed range]
    B[Column b value] --> N2[Normalize to rank or fixed range]
    N1 --> I[Interleave bits: a0 b0 a1 b1 ... Z-order, or map to Hilbert curve position]
    N2 --> I
    I --> S[Sort rows by the curve position]
    S --> W[Write files: each covers a compact box in a, b space]
```

A Z-order (Morton) key interleaves the bits of each column's normalized value; sorting by it keeps rows close in all dimensions close on disk, so each file covers a compact box in the multi-column space and min/max skipping works on every clustered column.
A Hilbert curve does the same with better locality: consecutive positions on the curve are always adjacent cells, while Z-order has long jumps between quadrants, so Hilbert files tend to have tighter bounds.
Example 4 measures this on `l_partkey` and `l_suppkey`: with 733 row groups, a 1% range filter on the non-leading sort column reads all 733, while Z-order reads 45 or 64 depending on the column.

Implementations as of December 2026:

| System | Syntax | Curve | Notes |
| :--- | :--- | :--- | :--- |
| Delta Lake | `OPTIMIZE t ZORDER BY (a, b)` | Z-order | rewrites the selected data every run; columns are not stored as table metadata |
| Delta Lake liquid clustering | `CREATE TABLE ... CLUSTER BY (a, b)`, then `OPTIMIZE t` | Hilbert (`curve = "hilbert"` in `OptimizeTableStrategy.scala`) | up to 4 columns, incremental, keys changeable with `ALTER TABLE ... CLUSTER BY`; not combinable with partitioning or `ZORDER` (Delta 3.1 preview, 3.2 without flag) |
| Apache Iceberg | `CALL system.rewrite_data_files(..., strategy => 'sort', sort_order => 'zorder(a, b)')` | Z-order; `hilbert(a, b)` added for Spark 4.1 in Iceberg 1.12.0 | table sort order in metadata guides writers too |
| Apache Hudi | clustering table service with `hoodie.layout.optimize.strategy` | `LINEAR` (default), `ZORDER` or `HILBERT` (since 0.10.0) | runs as `replacecommit` |

The trade-offs: curve clustering costs a full sort of the rewritten data, each additional column weakens skipping on the others, and it does nothing for columns with very low cardinality (partition them instead) or for filters that are not ranges or equalities.

### Bucketing

Bucketing hash-partitions rows by a key into a fixed number of buckets, one file (per partition) per bucket, and records the bucket count and key in the table metadata.
When two tables are bucketed on the join key with compatible bucket counts, an engine can join bucket $i$ with bucket $i$ without shuffling either side; an aggregation on the key also skips the shuffle.

Costs and caveats:

- The bucket count is fixed at write time; changing it means rewriting the table, and a count sized for today's data is wrong in a year.
- Every writer must produce exactly the bucketed layout, so streaming and many small appends break it or multiply files (partitions times buckets times appends).
- Spark's `bucketBy` uses its own Murmur3-based hash and file naming, which Hive and other engines do not interpret the same way, so the benefit is often Spark-only.
- Skewed keys make one bucket much larger than the rest.

Spark settings (Spark 4.3 configuration reference): `spark.sql.sources.bucketing.enabled` (default `true`) enables bucketed reads, `spark.sql.bucketing.coalesceBucketsInJoin.enabled` (default `false`) allows joining tables whose bucket counts divide each other, and `spark.sql.sources.v2.bucketing.enabled` (default `true`, since 3.3.0) enables storage-partitioned joins on V2 sources such as Iceberg tables partitioned by `bucket[N]`.
That last mechanism is the modern replacement: an Iceberg table partitioned by `bucket(64, customer_id)` reports its layout to Spark, which can then skip the shuffle when joining two such tables.
[Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) covers the join strategies themselves.

### Choosing layout from query patterns

```mermaid
flowchart TD
    L[Collect filter and join columns from the query log] --> C1{Is there a coarse filter in nearly every query, such as date?}
    C1 -->|yes, table over about 1 TB and partitions over 1 GB| P[Partition by it at a grain that keeps partitions large]
    C1 -->|no or table small| NP[Do not partition]
    P --> C2{Other selective filter columns?}
    NP --> C2
    C2 -->|one dominant column| S[Sort by it]
    C2 -->|two to four columns| Z[Z-order, Hilbert or liquid clustering]
    C2 -->|joins on one large key| B[Bucket transform or storage-partitioned join]
    S --> F[Target files of 128 MB to 1 GB and compact regularly]
    Z --> F
    B --> F
```

File size targets follow the same logic: large enough that per-file overhead (listing, footer reads, task scheduling) is small relative to data, small enough to parallelize and to keep rewrite costs bounded.
Defaults reflect this: Iceberg `write.target-file-size-bytes` is 512 MB and Spark packs read splits up to `spark.sql.files.maxPartitionBytes` = 128 MB.
[Small Files and Compaction](08-Small-Files-and-Compaction.md) covers keeping files at those sizes.

## Worked examples

All examples ran on DuckDB v2.0.1 on the Apple M3 Pro machine used throughout this section, against TPC-H scale factor 1 `lineitem` (6,001,215 rows, generated with `CALL dbgen(sf = 1)`), written as zstd-compressed Parquet unless noted.
Row-group counts and file counts are deterministic; the `EXPLAIN ANALYZE` timings are indicative only.

### Example 1: month versus day partitions

```sql
COPY (SELECT *, year(l_shipdate) AS ship_year, month(l_shipdate) AS ship_month FROM src.lineitem)
  TO 'p_month' (FORMAT parquet, PARTITION_BY (ship_year, ship_month), COMPRESSION zstd);
COPY (SELECT *, l_shipdate AS ship_day FROM src.lineitem)
  TO 'p_day' (FORMAT parquet, PARTITION_BY (ship_day), COMPRESSION zstd);
SELECT 'month' AS layout, count(*) AS files, round(sum(size)/1e6, 1) AS total_mb,
       round(avg(size)/1e6, 3) AS avg_file_mb, round(min(size)/1e3, 1) AS min_file_kb
FROM read_blob('p_month/**/*.parquet')
UNION ALL
SELECT 'day', count(*), round(sum(size)/1e6, 1), round(avg(size)/1e6, 3), round(min(size)/1e3, 1)
FROM read_blob('p_day/**/*.parquet')
ORDER BY layout;
```

| layout | files | total_mb | avg_file_mb | min_file_kb |
| :--- | ---: | ---: | ---: | ---: |
| day | 2526 | 159.6 | 0.063 | 3.9 |
| month | 84 | 143.7 | 1.71 | 3.9 |

Even at 6 million rows, daily partitions produce 2,526 files averaging 63 KB, far below any sensible file size, and the per-file overhead (footer, schema, page headers) makes the table 11% larger.
At production scale a monthly grain may be right for this table; at 100 times the volume a daily grain might be.

### Example 2: pruning works only on the partition column

```sql
EXPLAIN ANALYZE
SELECT sum(l_extendedprice)
FROM read_parquet('p_month/**/*.parquet', hive_partitioning = true)
WHERE ship_year = 1995 AND ship_month = 6;
```

```text
File Filters: (ship_year = 1995)(ship_month = 6)
Scanning Files: 1/84
Data Read: 294.3 kB
75,292 rows
```

The same month expressed on the real column, `WHERE l_shipdate BETWEEN DATE '1995-06-01' AND DATE '1995-06-30'`:

```text
Total Files Read: 84
Row Groups Scanned: 1 / 84
Data Read: 1.6 MB
75,292 rows
```

The partition filter opened 1 file; the column filter opened all 84 to read their footers, and only row-group statistics saved it from reading the data.
On object storage those 83 extra footer reads are 83 extra requests per query, which is exactly what hidden partitioning prevents.

### Example 3: sorting makes min/max statistics selective

```sql
COPY (SELECT * FROM src.lineitem ORDER BY l_orderkey, l_linenumber)
  TO 'by_orderkey.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880);
COPY (SELECT * FROM src.lineitem ORDER BY l_shipdate, l_orderkey, l_linenumber)
  TO 'by_shipdate.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880);
SELECT file_name, count(*) AS row_groups,
       count(*) FILTER (WHERE stats_min_value <= '1995-06-30' AND stats_max_value >= '1995-06-01')
         AS row_groups_overlapping_june_1995
FROM parquet_metadata(['by_orderkey.parquet', 'by_shipdate.parquet'])
WHERE path_in_schema = 'l_shipdate'
GROUP BY file_name ORDER BY file_name;
```

| file_name | row_groups | row_groups_overlapping_june_1995 |
| :--- | ---: | ---: |
| by_orderkey.parquet | 49 | 49 |
| by_shipdate.parquet | 49 | 1 |

`EXPLAIN ANALYZE` of `SELECT sum(l_extendedprice) ... WHERE l_shipdate BETWEEN DATE '1995-06-01' AND DATE '1995-06-30'` confirmed it: `Row Groups Scanned: 49 / 49` and `Data Read: 30.7 MB` on the first file, `Row Groups Scanned: 1 / 49` and `Data Read: 693.1 kB` on the second, both returning 75,292 rows.
Same data, same codec, same row-group size; only the order differs, and the sorted file is also 3% smaller (144.1 MB versus 148.9 MB on disk, from `read_blob`).

### Example 4: linear sort versus Z-order on two columns

A Z-order key interleaving 16 bits of each column, computed in SQL:

```sql
CREATE MACRO zkey(x, y) AS
  list_sum([(((x >> i) & 1) << (2 * i)) | (((y >> i) & 1) << (2 * i + 1)) for i in range(16)]);
CREATE TEMP TABLE li AS
SELECT l_partkey, l_suppkey, l_extendedprice,
       zkey(((l_partkey - 1) * 65535 // 199999)::UBIGINT, ((l_suppkey - 1) * 65535 // 9999)::UBIGINT) AS z
FROM src.lineitem;
COPY (SELECT * EXCLUDE z FROM li ORDER BY l_partkey, l_suppkey) TO 'sort_part.parquet' (FORMAT parquet, ROW_GROUP_SIZE 8192);
COPY (SELECT * EXCLUDE z FROM li ORDER BY l_suppkey, l_partkey) TO 'sort_supp.parquet' (FORMAT parquet, ROW_GROUP_SIZE 8192);
COPY (SELECT * EXCLUDE z FROM li ORDER BY z, l_partkey, l_suppkey) TO 'zorder.parquet' (FORMAT parquet, ROW_GROUP_SIZE 8192);
```

Counting, from `parquet_metadata`, the row groups whose bounds overlap a 1% range on each column (`l_partkey` 100,000 to 102,000; `l_suppkey` 5,000 to 5,100):

| layout | row_groups | rg_partkey_1pct | rg_suppkey_1pct | rg_both |
| :--- | ---: | ---: | ---: | ---: |
| sort_part.parquet | 733 | 8 | 733 | 8 |
| sort_supp.parquet | 733 | 733 | 8 | 8 |
| zorder.parquet | 733 | 45 | 64 | 5 |

Row groups of 8,192 rows stand in for files here.
A linear sort is perfect on its leading column (8 of 733) and useless on the other (733 of 733); Z-order reads 6% to 9% of row groups for either column alone and 5 for both together.
With the default 122,880-row groups (49 of them) the same experiment gave 17 and 15 row groups for Z-order versus 1 and 49 for the sorts, which shows that curve clustering needs many units (files or row groups) to work with.

### Example 5: bucketed join in Spark (illustrative, not run)

Spark 4.x; shown without output because it needs a Spark session.

```python
(orders.write.bucketBy(64, "customer_id").sortBy("customer_id")
       .mode("overwrite").saveAsTable("sales.orders_bucketed"))
(customers.write.bucketBy(64, "customer_id").sortBy("customer_id")
       .mode("overwrite").saveAsTable("sales.customers_bucketed"))
joined = spark.table("sales.orders_bucketed").join(spark.table("sales.customers_bucketed"), "customer_id")
joined.explain()   # expect SortMergeJoin with no Exchange on either side
```

The physical plan shows no `Exchange` (shuffle) under the join when both sides have the same bucket count and key; with different counts, enable `spark.sql.bucketing.coalesceBucketsInJoin.enabled` or rewrite one side.

## Pitfalls

- Partitioning by a high-cardinality column, or by date and hour and country together, producing tiny files and millions of partitions.
- Filtering on the raw timestamp while the table is Hive-partitioned on a derived date column, so pruning never happens.
- Partitioning small tables at all; below roughly 1 TB a single sorted or clustered layout usually beats partitions.
- Expecting Z-order on five or more columns to help each of them; skipping weakens with every column added.
- Z-ordering or sorting once and never again, while new appends arrive unsorted and degrade skipping; schedule clustering on new data.
- Choosing a bucket count for today's volume and being stuck with it, or bucketing on a skewed key.
- Writing a partitioned table from many tasks without repartitioning by the partition columns first, so every task writes a small file into every partition.
- Using Spark `INSERT OVERWRITE` with the default `spark.sql.sources.partitionOverwriteMode = STATIC`, which deletes all partitions matching the static spec, when dynamic overwrite of only the written partitions was intended.

## Interview questions

> [!question]- stor-partition-overpartitioning | What goes wrong when a table is partitioned by date and hour and customer_id?
> The partition count explodes, so each partition holds a few tiny files.
> Planning lists millions of prefixes, every query opens far more files than needed, and writers produce small files; partition only on coarse columns and cluster on the rest.

> [!question]- stor-partition-grain | How do you choose partition granularity?
> Pick the coarse column nearly every query filters on, then the grain that keeps each partition large, ideally 1 GB or more with files of 128 MB to 1 GB.
> If even daily partitions would be small, partition monthly or not at all and rely on clustering.

> [!question]- stor-partition-hidden | Why might a filter on event_time not prune a table partitioned by event_date?
> In Hive-style tables pruning works only on the partition column itself, and the engine does not know `event_date` is derived from `event_time`.
> Filter on the partition column too, or use a table format with hidden partitioning that derives it.

> [!question]- stor-partition-sorting-skipping | Why does sorting data before writing Parquet speed up selective queries?
> Each row group and file then covers a narrow range of the sort column, so min and max statistics exclude most of them.
> On unsorted data every row group spans the whole range and nothing can be skipped.

> [!question]- stor-partition-zorder | When is Z-order or Hilbert clustering better than a plain sort?
> When queries filter on two to four columns with similar frequency.
> A linear sort skips well only on its leading column, while a space-filling curve gives reasonable skipping on each clustered column at the cost of weaker skipping on any single one.

> [!question]- stor-partition-hilbert-vs-z | Why do Hilbert curves usually cluster better than Z-order?
> Consecutive Hilbert positions are always adjacent cells, while Z-order makes long jumps between quadrants.
> So a run of Hilbert-ordered rows covers a more compact region and files get tighter min and max bounds.

> [!question]- stor-partition-bucketing | How does bucketing avoid a shuffle, and why is it less used today?
> Both tables are pre-hashed into the same number of buckets on the join key, so bucket i joins bucket i locally.
> The bucket count is fixed, writers must preserve the layout, and engines hash differently; table-format bucket transforms with storage-partitioned joins and clustering are more flexible.

> [!question]- stor-partition-liquid | What problem does Delta liquid clustering solve compared with partitioning plus ZORDER?
> Partition columns and Z-order columns are hard to change and Z-order rewrites everything each run.
> Liquid clustering stores clustering keys in table metadata, clusters new data incrementally with a Hilbert curve, and lets keys change without rewriting the table.

## Further reading

- DuckDB documentation, [Hive partitioning](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning) and [partitioned writes](https://duckdb.org/docs/stable/data/partitioning/partitioned_writes).
- Delta Lake, [liquid clustering](https://docs.delta.io/latest/delta-clustering.html); Databricks, [when to partition tables](https://docs.databricks.com/aws/en/tables/partitions).
- Apache Iceberg, [partition transforms and sort orders](https://iceberg.apache.org/spec/) and [`rewrite_data_files`](https://iceberg.apache.org/docs/latest/spark-procedures/).
- [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md) for in-memory partitioning, which is a different concept from storage partitioning.

## Related in the library

- [Tick Data Storage and Time-Series Databases](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - applied in finance: date partitions with rows sorted by symbol and time inside each partition.
