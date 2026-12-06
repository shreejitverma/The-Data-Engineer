---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [parquet-deep-dive]
est_hours: 1.5
aliases: [ORC, Optimized Row Columnar, File format comparison]
sources: [Apache ORC Specification v1 https://orc.apache.org/specification/ORCv1/, Apache ORC Java configuration https://orc.apache.org/docs/core-java-config.html, Apache Hive wiki - Hive Transactions https://cwiki.apache.org/confluence/display/Hive/Hive+Transactions, Apache Spark configuration reference (Spark 4.3) https://spark.apache.org/docs/latest/configuration.html, Delta Transaction Log Protocol https://github.com/delta-io/delta/blob/master/PROTOCOL.md, Apache Iceberg Table Spec https://iceberg.apache.org/spec/, Examples executed with DuckDB v2.0.1 and pyarrow 26.0.1 and polars 2.2.0 on TPC-H SF1 lineitem]
---

# ORC and Format Comparison

## TL;DR

- ORC (Optimized Row Columnar) is Parquet's sibling from the Hive world: stripes of rows (64 MB default), each with lightweight indexes every 10,000 rows, column streams and a stripe footer, plus a file footer and postscript at the end.
- ORC keeps statistics at file, stripe and row-group (10,000-row) level, supports optional Bloom filters, and is the only format Hive's full ACID tables support.
- On the same 6-million-row table, compressed Parquet and ORC were 3.6 to 6.2 times smaller than CSV and 10 to 17 times smaller than JSON Lines; the codec moved sizes far less than the choice between row and columnar formats.
- Parquet wins on ecosystem breadth (every engine, the default for Delta, Iceberg and Hudi); ORC remains strong where Hive, Trino-on-Hive or ORC-native ACID tables dominate.
- Benchmark formats fairly: same data, same sort order, comparable codecs and row-group sizes, cache state and threads stated, and queries that represent the real workload.

## Learning objectives

- Explain ORC stripes, indexes and ACID support in Hive.
- Compare Parquet, ORC, Avro, CSV and JSON on size, speed and features.
- Choose a format for a given engine and workload.
- Benchmark formats fairly.

## Core concepts

### Where ORC came from

ORC was built in 2013 at Hortonworks, as part of the effort to make Hive interactive, to replace RCFile; it became an Apache top-level project in 2015.
It and Parquet solved the same problem in parallel, with Hive and Presto on the ORC side and Impala and Spark on the Parquet side, and today most engines read both.

### File structure

```mermaid
flowchart TD
    F[ORC file] --> H[Header: ORC magic]
    F --> S1[Stripe 1, about 64 MB]
    F --> S2[Stripe 2]
    F --> T[Tail]
    S1 --> IX[Index streams: row index per column, optional Bloom filters]
    S1 --> DATA[Data streams per column: PRESENT, DATA, LENGTH, DICTIONARY_DATA ...]
    S1 --> SF[Stripe footer: stream list and column encodings]
    T --> META[Metadata: stripe-level column statistics]
    T --> FF[File footer: schema, stripe locations, file-level statistics, row index stride]
    T --> PS[Postscript: compression kind, footer length, version; never compressed]
    T --> L[Last byte: postscript length]
```

- **Stripes** hold whole rows and are independent units of reading, like Parquet row groups; `orc.stripe.size` defaults to 64 MB in ORC Java.
- **Streams**: each column is split into streams by role (a `PRESENT` stream for nulls only when nulls exist, `DATA`, `LENGTH` for strings, `DICTIONARY_DATA` and so on), each encoded and compressed separately.
- **Row index**: for every primitive column, one entry per 10,000 rows (`orc.row.index.stride`) with stream positions and min, max, sum, count and has-null statistics, which lets readers skip and seek inside a stripe; Parquet's equivalent is the optional page index.
- **Statistics at three levels**: file footer (whole file), metadata section (per stripe, for split elimination) and row index (per 10,000 rows).
- **Bloom filters**: optional per row group, for columns listed in `orc.bloom.filter.columns` (false-positive rate `orc.bloom.filter.fpp` default 0.01), checked after min/max passes.
- **Encodings**: integer run-length encoding v2 (`DIRECT_V2`), and dictionary encoding for strings (`DICTIONARY_V2`) used when the distinct-to-total ratio stays below `orc.dictionary.key.threshold` (0.8).
- **Compression**: everything except the postscript is compressed in chunks (`orc.compress.size` 256 KB), and ORC Java's default codec is `ZSTD`.

A reader reads the last 16 KB, finds the postscript length in the final byte, parses the postscript to learn the codec and footer length, then reads the footer and stripe statistics; the same "metadata at the end" design as Parquet, for the same reason: files are written once, sequentially.

### ORC and Parquet compared

| | Parquet | ORC |
| :--- | :--- | :--- |
| Unit of rows | row group (128 MB parquet-java default) | stripe (64 MB ORC Java default) |
| Inner skipping | optional page index | row index every 10,000 rows, always written |
| Statistics | per column chunk, optional per page | file, stripe and 10,000-row group; numeric sums too |
| Nested data | repetition and definition levels | lengths and present streams per nested column |
| Bloom filters | optional, split-block | optional, per row group |
| Codec default in its main writer | Spark: snappy | ORC Java and Spark ORC: zstd |
| ACID in Hive | no | yes, full ACID tables require ORC |
| Table-format support | Iceberg, Delta (Parquet only), Hudi | Iceberg, Hudi; not Delta |
| Ecosystem | everything: Spark, Trino, DuckDB, Polars, pandas, BigQuery, Snowflake, Databricks | Hive, Trino, Spark, Presto, Impala; fewer single-node tools |

The nested-data difference (levels versus lengths) is analyzed in The-Distinguished-Engineer's [Dremel chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_10_Dremel_Interactive_Analysis.md).

### ACID in Hive

Hive's transactional tables (`TBLPROPERTIES ('transactional' = 'true')`, Hive 0.14 and later, not reversible once set) implement inserts, updates and deletes on immutable files with a base-plus-deltas layout:

- A `base_N` directory holds the compacted state as of transaction N.
- Each write transaction adds a `delta_M_N` directory with the changed rows, each carrying an ORC row id (original transaction, bucket, row) so later deltas can delete or update it.
- Readers merge base and deltas on the fly; minor compaction merges deltas into one delta, major compaction rewrites base plus deltas into a new base.

Full ACID tables require ORC, because the design relies on ORC's row ids and integration.
It is the same merge-on-read idea that [Open Table Formats](09-Open-Table-Formats.md) generalized, but tied to Hive's metastore, locking and directory layout; new platforms use Iceberg, Delta or Hudi instead.

### Comparing the formats on one dataset

The measured comparison is in Example 1 and Example 2; the qualitative picture:

| Format | Layout | Schema | Splittable | Typical use |
| :--- | :--- | :--- | :--- | :--- |
| CSV | row, text | none | uncompressed yes (if no quoted newlines); gzip no | exchange with external systems |
| JSON Lines | row, text | self-describing per record | uncompressed yes; gzip no | logs, events, API dumps |
| Avro | row, binary | embedded writer schema | yes, sync markers | streams, CDC, record pipelines |
| Parquet | columnar, binary | in footer | yes, row groups | analytics, lakehouse tables |
| ORC | columnar, binary | in footer | yes, stripes | Hive-centric analytics, Hive ACID |
| Arrow IPC | columnar, in-memory layout | in stream header | by record batch | interchange and caches between processes |

### Choosing a format

```mermaid
flowchart TD
    A{Who reads it?} -->|external party, spreadsheet| CSV[CSV with a written contract]
    A -->|stream consumers, record at a time| AV[Avro or Protobuf with a registry]
    A -->|analytic engines| B{Table format or Hive ACID?}
    B -->|Delta| PQ1[Parquet: Delta requires it]
    B -->|Iceberg or Hudi| PQ2[Parquet by default; ORC if the estate is ORC-native]
    B -->|Hive full ACID tables| ORC[ORC]
    A -->|another process, short-lived| ARR[Arrow IPC]
```

In practice the decision is about engines more than bytes: if every engine you run reads Parquet well, Parquet's ubiquity wins; ORC is a sound choice where Hive and Trino over Hive tables are central or where existing ORC tables and tooling would make migration costly.

### Benchmarking formats fairly

Format benchmarks are easy to skew, often unintentionally:

- **Same rows in the same order.**
  Sort order changes compressed size and skipping more than most codec choices ([Partitioning Bucketing and Clustering](07-Partitioning-Bucketing-and-Clustering.md) measured 3% on size and 49 versus 1 row groups on skipping).
- **Comparable settings.**
  State the codec and level, row-group or stripe size, dictionary settings and writer library; Parquet from DuckDB and from pyarrow differ (Example 1).
- **Representative queries.**
  Full scans, single-column aggregates and selective filters favor different formats; test the queries you actually run.
- **Control the machine.**
  State threads, cache state (warm or cold), storage (local SSD or object store) and load; on a shared machine measure CPU time, and repeat runs and report medians.
- **Measure both directions.**
  Write cost matters for streaming and compaction, read cost for analytics.
- **Separate format from engine.**
  A fast reader for one format and a slow reader for another measures the libraries, not the formats; use the same engine where possible.

## Worked examples

All examples ran on the Apple M3 Pro machine used throughout this section, which was shared with other heavy jobs during the runs (load average above 200 on 12 cores); timings are therefore single-threaded CPU time (`time.process_time`), not wall-clock time.
The dataset is TPC-H scale factor 1 `lineitem` (6,001,215 rows, 16 columns) generated with DuckDB's `CALL dbgen(sf = 1)`.

### Example 1: size of the same table in every format

| Format and codec | Writer | MB | Relative to CSV |
| :--- | :--- | ---: | ---: |
| CSV | DuckDB | 773.0 | 1.000 |
| CSV, gzip | DuckDB | 224.7 | 0.291 |
| CSV, zstd | DuckDB | 237.4 | 0.307 |
| JSON Lines | DuckDB | 2190.8 | 2.834 |
| Avro, uncompressed | polars | 589.4 | 0.763 |
| Avro, snappy | polars | 320.2 | 0.414 |
| Avro, deflate | polars | 261.6 | 0.338 |
| Arrow IPC, uncompressed | pyarrow | 1037.0 | 1.342 |
| Arrow IPC, lz4 | pyarrow | 411.3 | 0.532 |
| Arrow IPC, zstd | pyarrow | 244.6 | 0.316 |
| ORC, uncompressed | pyarrow | 408.6 | 0.529 |
| ORC, snappy | pyarrow | 216.0 | 0.279 |
| ORC, zstd | pyarrow | 163.4 | 0.211 |
| ORC, zlib | pyarrow | 161.3 | 0.209 |
| Parquet, uncompressed | pyarrow | 366.5 | 0.474 |
| Parquet, snappy | pyarrow | 208.3 | 0.269 |
| Parquet, zstd | pyarrow | 162.3 | 0.210 |
| Parquet, uncompressed | DuckDB | 390.6 | 0.505 |
| Parquet, snappy | DuckDB | 205.5 | 0.266 |
| Parquet, lz4_raw | DuckDB | 208.9 | 0.270 |
| Parquet, gzip | DuckDB | 148.7 | 0.192 |
| Parquet, zstd (default level) | DuckDB | 148.9 | 0.193 |
| Parquet, zstd level 9 | DuckDB | 141.7 | 0.183 |
| Parquet, brotli | DuckDB | 125.5 | 0.162 |
| Arrow table in memory (`nbytes`) | pyarrow | 1048.9 | 1.357 |

Writers were DuckDB v2.0.1 `COPY` (its default 122,880-row groups and default compression level unless stated), pyarrow 26.0.1 (`pq.write_table`, `orc.write_table`, `feather.write_feather` with library defaults) and polars 2.2.0 (`write_avro`), all on rows in the same `dbgen` order.

- Format mattered more than codec: JSON Lines to Parquet with zstd is a factor of 14.7, while snappy to zstd within Parquet is a factor of 1.4.
- ORC and Parquet from the same library were within 1% of each other with zstd (163.4 versus 162.3 MB) and within 4% with snappy, so neither format is inherently smaller for this table.
- The writer mattered as much as the format: DuckDB's Parquet with zstd was 8% smaller than pyarrow's (148.9 versus 162.3 MB) because of different row-group sizes and encoding choices, which is exactly how unfair benchmarks happen.
- Arrow IPC uncompressed is essentially the in-memory size (1,037.0 versus 1,048.9 MB) because it is the memory layout written to disk; even with zstd it stayed 51% larger than pyarrow's Parquet with zstd, since it does no dictionary or delta encoding.
- Brotli gave the smallest file (125.5 MB), and zstd at level 9 sat between the default level and Brotli; [Compression Codecs](06-Compression-Codecs.md) shows what those ratios cost in CPU.

### Example 2: write and read cost per format

The sample is the first 1,000,000 rows of `lineitem` in `l_orderkey` order; each write ran twice and each read five times, and the minimum single-threaded CPU time is reported (the minimum is the least-disturbed run on a shared machine with mixed performance and efficiency cores).
Absolute numbers will differ on other machines; the ratios between rows are the result.

Engine scans with DuckDB, where the 4-aggregate query is `SELECT sum(l_extendedprice), sum(l_quantity), count(DISTINCT l_shipmode), max(l_comment)` and the 1-column query is `SELECT sum(l_extendedprice)`:

| Format and codec (DuckDB 2.0.1, 1 thread) | MB | write CPU s | 4-aggregate scan CPU s | 1-column sum CPU s |
| :--- | ---: | ---: | ---: | ---: |
| CSV | 127.89 | 0.865 | 0.491 | 0.347 |
| CSV gzip | 37.43 | 8.402 | 0.955 | 0.836 |
| CSV zstd | 39.47 | 1.983 | 0.908 | 0.680 |
| NDJSON | 364.14 | 1.453 | 0.720 | 0.433 |
| NDJSON gzip | 47.12 | 9.860 | 1.211 | 0.972 |
| Parquet uncompressed | 65.23 | 0.412 | 0.042 | 0.005 |
| Parquet snappy | 34.31 | 0.457 | 0.062 | 0.010 |
| Parquet lz4_raw | 34.88 | 0.540 | 0.049 | 0.006 |
| Parquet gzip | 24.82 | 3.815 | 0.128 | 0.023 |
| Parquet zstd | 24.85 | 0.605 | 0.093 | 0.015 |

Library reads into an Arrow table (pyarrow 26.0.1 for ORC, Parquet and Arrow IPC with `use_threads=False`; polars 2.2.0 with one thread for Avro), which measures decoding the file, not running a query:

| Format and codec | Library | MB | write CPU s | read all columns CPU s | read 1 column CPU s |
| :--- | :--- | ---: | ---: | ---: | ---: |
| ORC uncompressed | pyarrow | 68.09 | 0.548 | 0.167 | 0.018 |
| ORC snappy | pyarrow | 36.00 | 0.628 | 0.172 | 0.020 |
| ORC zstd | pyarrow | 27.23 | 0.700 | 0.208 | 0.019 |
| ORC zlib | pyarrow | 26.88 | 1.337 | 0.324 | 0.032 |
| Parquet none | pyarrow | 61.09 | 0.413 | 0.194 | 0.016 |
| Parquet snappy | pyarrow | 34.72 | 0.493 | 0.229 | 0.026 |
| Parquet zstd | pyarrow | 27.05 | 0.679 | 0.244 | 0.027 |
| Arrow IPC uncompressed | pyarrow | 172.81 | 0.035 | 0.027 | 0.003 |
| Arrow IPC lz4 | pyarrow | 68.53 | 0.234 | 0.053 | 0.003 |
| Arrow IPC zstd | pyarrow | 40.71 | 0.401 | 0.136 | 0.007 |
| Avro uncompressed | polars | 97.40 | 0.311 | 0.458 | 0.217 |
| Avro snappy | polars | 53.34 | 0.808 | 0.910 | 0.651 |
| Avro deflate | polars | 43.49 | 4.141 | 1.028 | 0.986 |

- Text formats are expensive to read even uncompressed: DuckDB spent 0.491 s scanning CSV and 0.720 s scanning JSON Lines, against 0.042 to 0.128 s for Parquet with any codec, because every value must be parsed from text.
- Projection is where columnar formats win most: summing one column cost 0.347 s on CSV and 0.005 to 0.023 s on Parquet, 15 to 69 times less, because Parquet reads only that column chunk while CSV must parse every line.
- Whole-file gzip was the costliest write in both families (8.4 s for CSV, 9.9 s for JSON Lines, 4.1 s for Avro deflate, 3.8 s for Parquet gzip); zstd wrote Parquet at 0.605 s with the same size as gzip (24.85 versus 24.82 MB).
- ORC and Parquet were close in pyarrow (zstd: 27.23 versus 27.05 MB; full read 0.208 versus 0.244 s CPU), so engine and ecosystem, not raw speed, should decide between them.
- Arrow IPC uncompressed was the cheapest to write and read (0.035 s and 0.027 s) and the largest on disk (172.81 MB), which is the trade it is designed for.
- Avro read slowest among binary formats here because polars decodes it row by row into columns; reading one Avro column (0.217 s uncompressed) still decodes whole records.
- Parquet with Brotli is missing from the timing table: one single-threaded write of the 1-million-row sample had not finished after 20 minutes of wall time on the loaded machine, and the run was stopped; its full-table size is in Example 1.

## Pitfalls

- Comparing formats written by different libraries with different defaults and attributing the difference to the format.
- Benchmarking on data sorted differently for each format, or on synthetic random data that compresses unlike real data.
- Choosing ORC for a Delta Lake table (Delta requires Parquet) or Parquet for Hive full ACID tables (which require ORC).
- Forgetting that ORC's row index is always present while Parquet's page index is optional, when comparing selective-query performance.
- Reporting wall-clock timings from a shared or throttled machine without saying so.
- Keeping data in CSV or JSON Lines past the landing zone because "it is only temporary".

## Interview questions

> [!question]- stor-orc-structure | Describe the structure of an ORC file.
> A header, a sequence of stripes (index streams, column data streams and a stripe footer each), then a tail with stripe statistics, the file footer and an uncompressed postscript whose length is the file's last byte.
> Readers start from the tail to locate stripes and statistics.

> [!question]- stor-orc-row-index | What does ORC's row index give a reader?
> Per-column statistics and stream positions for every 10,000 rows inside a stripe.
> Readers skip row groups whose min and max cannot match a predicate and seek directly to the ones that can.

> [!question]- stor-orc-acid | How does Hive implement ACID on immutable ORC files?
> A base directory plus delta directories per transaction, with ORC row ids so later deltas can delete or update earlier rows.
> Readers merge base and deltas, and minor or major compaction folds deltas back in.

> [!question]- stor-orc-vs-parquet | When would you pick ORC over Parquet today?
> When the estate is Hive-centric, uses Hive full ACID tables, or already has large ORC datasets and tooling.
> Otherwise Parquet's broader engine and table-format support usually wins, and Delta requires Parquet.

> [!question]- stor-orc-size-order | Rank CSV, JSON Lines, Avro and Parquet by size for a typical analytic table and explain why.
> JSON Lines is largest (keys repeated per record), then CSV (text numbers), then Avro (binary rows), then Parquet (columnar encoding plus compression).
> Columnar layout puts similar values together, which encodings and codecs exploit.

> [!question]- stor-orc-fair-benchmark | Name four things that make a file-format benchmark unfair.
> Different sort orders, different codecs or row-group sizes, different reader libraries, and unstated cache or machine load.
> Also unrepresentative queries, which favor whichever format suits that access pattern.

## Further reading

- [ORC specification v1](https://orc.apache.org/specification/ORCv1/) and [ORC Java configuration](https://orc.apache.org/docs/core-java-config.html).
- Apache Hive wiki, [Hive Transactions](https://cwiki.apache.org/confluence/display/Hive/Hive+Transactions).
- [Parquet Deep Dive](03-Parquet-Deep-Dive.md), [Row-Oriented Formats: CSV, JSON and Avro](02-Row-Oriented-Formats-CSV-JSON-and-Avro.md) and [Compression Codecs](06-Compression-Codecs.md).
- [Hadoop Ecosystem](../08-Batch-Processing/01-Hadoop-Ecosystem.md) for Hive and the Hadoop-era context.
