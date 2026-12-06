---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [row-stores-vs-column-stores]
est_hours: 3
aliases: [Parquet, Apache Parquet, Row group, Page index, Predicate pushdown]
sources: [Apache Parquet format specification (parquet-format README) https://github.com/apache/parquet-format/blob/master/README.md, Apache Parquet encodings https://github.com/apache/parquet-format/blob/master/Encodings.md, Apache Parquet page index https://github.com/apache/parquet-format/blob/master/PageIndex.md, Apache Parquet Bloom filter spec https://github.com/apache/parquet-format/blob/master/BloomFilter.md, parquet-java (parquet-hadoop) configuration README https://github.com/apache/parquet-java/blob/master/parquet-hadoop/README.md, PyArrow pyarrow.parquet.write_table documentation (26.0.1), DuckDB Parquet documentation https://duckdb.org/docs/stable/data/parquet/overview, Melnik et al. - Dremel - Interactive Analysis of Web-Scale Datasets - VLDB 2010, Examples executed on DuckDB v2.0.1 and pyarrow 26.0.1 with TPC-H SF1 lineitem]
---

# Parquet Deep Dive

## TL;DR

- A Parquet file is row groups (horizontal slices of rows), each holding one column chunk per column, each made of pages; a footer at the end holds the schema, every chunk's location, encodings and min/max statistics.
- Readers fetch the footer first, then read only the column chunks and row groups the query needs, skipping the rest by statistics; that projection and pushdown is why Parquet scans read a fraction of the bytes.
- Values are first encoded (dictionary with RLE and bit-packed indices, delta, byte-stream-split) and then compressed with a codec; encoding exploits the data type, compression exploits byte patterns.
- Statistics work only when values are clustered: sort or cluster on filter columns, or min/max spans every row group and nothing is skipped.
- Page indexes add per-page min/max for finer skipping, and Bloom filters answer "is this value possibly here" for high-cardinality equality filters that min/max cannot exclude.
- Nested data is flattened into leaf columns with repetition and definition levels (the Dremel encoding); row-group size trades scan efficiency against writer memory and parallelism.

## Learning objectives

- Explain row groups, column chunks, pages and the footer.
- Explain dictionary, RLE, bit-packing and delta encodings.
- Use statistics, page indexes and Bloom filters for predicate pushdown.
- Explain nested data encoding with repetition and definition levels and tune row-group size.

## Core concepts

### Why a hybrid columnar file

Pure column files (one file per column) make reading a few columns cheap but writing and reassembling rows expensive; pure row files make every query read every column.
Parquet (Twitter and Cloudera, 2013, based on Google's Dremel paper) is a hybrid: rows are cut into row groups, and inside a row group each column is stored contiguously.
A reader that needs 3 of 16 columns reads 3 column chunks per row group, and a writer buffers only one row group in memory at a time.
[Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) covers the general trade-off; this note is about the file.

### File layout

```mermaid
flowchart TD
    F[File] --> M1[Magic PAR1]
    F --> RG1[Row group 0: 122,880 rows]
    F --> RG2[Row group 1]
    F --> RGN[...]
    F --> IDX[Optional: column indexes, offset indexes, Bloom filters]
    F --> FT[Footer: FileMetaData in Thrift compact encoding]
    F --> L[4-byte footer length plus magic PAR1]
    RG1 --> CC1[Column chunk l_orderkey]
    RG1 --> CC2[Column chunk l_shipdate]
    CC2 --> DP[Dictionary page]
    CC2 --> P1[Data page 1: header, repetition levels, definition levels, encoded values]
    CC2 --> P2[Data page 2]
```

- **Row group**: a set of rows; the unit of parallelism (one task per row group or set of row groups) and of coarse skipping.
- **Column chunk**: all values of one column in one row group, contiguous on disk, with its own codec, encodings and statistics in the footer.
- **Page**: the unit of encoding and compression (about 1 MB by default in parquet-java and pyarrow); a column chunk may start with one dictionary page followed by data pages.
- **Footer**: the schema, the row groups, and per column chunk its byte offsets, sizes, encodings, codec and statistics (min, max, null count).
  The last 8 bytes are the footer length and the magic `PAR1`, so a reader seeks to the end, reads the length, then reads the footer.

On object storage this means at least two requests before any data: one for the tail and one for the footer (engines speculatively read the last 64 KB or more to make it one).
Footers grow with row groups times columns; very wide tables with many small row groups have footers of megabytes, which is one of the reasons small files hurt (see [Small Files and Compaction](08-Small-Files-and-Compaction.md)).

### Physical and logical types

Parquet has few physical types (`BOOLEAN`, `INT32`, `INT64`, `INT96` (deprecated timestamps), `FLOAT`, `DOUBLE`, `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY`) and annotates them with logical types: `STRING` on `BYTE_ARRAY`, `DATE` on `INT32`, `DECIMAL(p, s)` on `INT32`, `INT64` or fixed bytes, `TIMESTAMP` with a unit and UTC adjustment on `INT64`.
Example 1 shows DuckDB storing `DECIMAL(15,2)` as `INT64` and dates as `INT32`.
Type mapping is where interoperability bugs live: timestamp units and time-zone flags, decimals versus doubles, and unsigned integers that some readers do not support.

### Encodings, then compression

Each page's values are first encoded, then the encoded bytes are compressed by the column's codec.

| Encoding | How it works | Best for |
| :--- | :--- | :--- |
| `PLAIN` | values back to back; strings as length plus bytes | high-cardinality data with no structure |
| Dictionary (`PLAIN_DICTIONARY` in v1 naming, `RLE_DICTIONARY` in v2) | distinct values in a dictionary page; data pages hold indices encoded with the RLE and bit-packing hybrid | low to medium cardinality: status codes, dates, country |
| RLE and bit-packing hybrid | runs of equal values as (count, value); otherwise values packed into the minimum bit width | dictionary indices, repetition and definition levels, booleans |
| `DELTA_BINARY_PACKED` | first value, then differences, bit-packed per mini-block | sorted or slowly changing integers and timestamps |
| `DELTA_LENGTH_BYTE_ARRAY` | delta-encoded lengths, then concatenated bytes | strings of varying length |
| `DELTA_BYTE_ARRAY` | shared prefix length with the previous value, then the suffix | sorted strings, URLs, keys with common prefixes |
| `BYTE_STREAM_SPLIT` | scatter each value's bytes into separate streams (all first bytes, all second bytes, ...) | floating point and fixed-width numbers, combined with a codec |

Writers choose encodings; readers must support them all.
Dictionary encoding falls back to plain when the dictionary grows past a size limit, which is why a column can show both encodings across pages.
The codec (Snappy, gzip, LZ4, zstd, Brotli) then compresses the encoded page; [Compression Codecs](06-Compression-Codecs.md) compares them.
Example 2 measures the effect of encodings column by column.

### Statistics and predicate pushdown

```mermaid
flowchart LR
    Q[WHERE l_shipdate BETWEEN 1995-06-01 AND 1995-06-30] --> FT[Read footer]
    FT --> RGS{Row group min and max overlap the range?}
    RGS -->|no| SKIP[Skip row group]
    RGS -->|yes| PI{Page index present?}
    PI -->|yes| PG[Read only pages whose min and max overlap]
    PI -->|no| ALL[Read the whole column chunk]
    PG --> BF{Equality filter on a column with a Bloom filter?}
    ALL --> BF
    BF -->|definitely absent| SKIP
    BF -->|maybe present| READ[Decode and filter rows]
```

- **Row-group statistics** in the footer: min, max, null count (and optionally distinct count) per column chunk.
  They only skip when values are clustered; [Partitioning Bucketing and Clustering](07-Partitioning-Bucketing-and-Clustering.md) measures the same filter reading 1 of 49 row groups on a sorted file and 49 of 49 on an unsorted one.
- **Page index** (column index plus offset index, stored before the footer): per-page min/max and page locations, so a reader can skip pages inside a chunk.
  pyarrow writes it only with `write_page_index=True` (default `False` in 26.0.1); parquet-java uses it when reading by default (`parquet.filter.columnindex.enabled = true`).
- **Bloom filters**: a split-block Bloom filter per column chunk that answers "definitely not present" for a value; they help equality and `IN` filters on high-cardinality columns where min/max ranges are wide (user ids, UUIDs).
  DuckDB v2.0.1 wrote Bloom filters for its dictionary-encoded columns by default (Example 3); pyarrow writes them only when `bloom_filter_options` asks for them, and parquet-java only when `parquet.bloom.filter.enabled` (default `false`) is set.
- **Truncated statistics**: writers truncate long string min/max values, so statistics on long strings skip less than you expect.

Predicate pushdown is the reader's job: Spark (`spark.sql.parquet.filterPushdown`, default `true`), Trino, DuckDB and Polars all apply row-group statistics; page-index and Bloom-filter use varies by engine and version, so verify with the engine's plan or metrics rather than assuming.

### Nested data: repetition and definition levels

Parquet stores nested data (structs, lists, maps) as separate leaf columns and records the structure with two small integers per value, as in Dremel:

- **Definition level**: how many optional or repeated ancestors of the value are actually present, which distinguishes "the list is null", "the list is empty", "the element is null" and "the value is present".
- **Repetition level**: at which repeated ancestor a new value starts, which tells the reader where one row's list ends and the next begins.

Both are stored RLE and bit-packed and cost almost nothing when nesting is shallow, and each leaf column is still read and skipped independently.
Example 4 shows the levels pyarrow assigned to a `list<struct<sku, qty>>` column.
The full algorithm, including record assembly, is covered in The-Distinguished-Engineer's [Dremel chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_10_Dremel_Interactive_Analysis.md).

### Tuning row groups, pages and files

| Knob | Typical default | Larger means | Smaller means |
| :--- | :--- | :--- | :--- |
| Row group size | parquet-java `parquet.block.size` = 128 MB; pyarrow `row_group_size` = min(rows, 1,048,576 rows); DuckDB v2.0.1 wrote 122,880-row groups | better compression and sequential reads, fewer footer entries; more writer memory, fewer parallel tasks | finer skipping and more parallelism; bigger footers, worse compression |
| Page size | 1 MB (parquet-java `parquet.page.size`, pyarrow `data_page_size`) | better compression | finer page-index skipping |
| File size | engine and table-format targets (Iceberg 512 MB) | fewer files and requests | more parallel writers, smaller rewrites |
| Dictionary size limit | writer-specific | dictionary used for more columns | earlier fallback to plain |

Rules of thumb: row groups of 64 MB to 512 MB uncompressed for analytics on object storage, files a small multiple of the row group size, and sort by the most selective filter columns before writing.
Writers buffer a full row group per open file, so a job writing hundreds of partitions at once with 128 MB row groups needs gigabytes of memory; this is the usual cause of Parquet writer out-of-memory errors.

### Parquet format versions

"Parquet v2" means two unrelated things: the format version written in the footer (`1` or `2`) that gates newer logical types, and data page V2 headers that store levels uncompressed and outside the compressed values.
Tools also call their encoding presets v1 or v2: DuckDB's `PARQUET_VERSION V2` switches to delta and byte-stream-split encodings (Example 2).
Many readers still handle data page V2 inconsistently, so the safe default for shared lake data remains format 1 data pages with dictionary encoding, as Delta's protocol also recommends (`delta.parquet.format.version` default `1.0.0`).

## Worked examples

All examples ran on DuckDB v2.0.1 and pyarrow 26.0.1 on the Apple M3 Pro machine used throughout this section, against TPC-H scale factor 1 `lineitem` (6,001,215 rows).

### Example 1: read the footer before the data

```sql
SELECT created_by, num_rows, num_row_groups, format_version, footer_size
FROM parquet_file_metadata('lineitem_zstd.parquet');
```

| created_by | num_rows | num_row_groups | format_version | footer_size |
| :--- | ---: | ---: | ---: | ---: |
| DuckDB version v2.0.1 (build 8d78114e90) | 6001215 | 49 | 1 | 90613 |

```sql
SELECT path_in_schema AS col, type, encodings, compression,
       sum(total_compressed_size) AS compressed, sum(total_uncompressed_size) AS uncompressed,
       round(sum(total_uncompressed_size) / sum(total_compressed_size), 2) AS ratio,
       bool_or(dictionary_page_offset IS NOT NULL) AS has_dict
FROM parquet_metadata('lineitem_zstd.parquet')
GROUP BY ALL ORDER BY compressed DESC;
```

| col | type | encodings | compression | compressed | uncompressed | ratio | has_dict |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | :--- |
| l_comment | BYTE_ARRAY | PLAIN | ZSTD | 50924309 | 183003245 | 3.59 | false |
| l_extendedprice | INT64 | PLAIN | ZSTD | 21034439 | 48010847 | 2.28 | false |
| l_partkey | INT64 | PLAIN | ZSTD | 18105927 | 48010847 | 2.65 | false |
| l_suppkey | INT64 | PLAIN_DICTIONARY | ZSTD | 11690874 | 14449337 | 1.24 | true |
| l_receiptdate | INT32 | PLAIN_DICTIONARY | ZSTD | 9297721 | 9525679 | 1.02 | true |
| l_shipdate | INT32 | PLAIN_DICTIONARY | ZSTD | 9296010 | 9523031 | 1.02 | true |
| l_commitdate | INT32 | PLAIN_DICTIONARY | ZSTD | 9289898 | 9511731 | 1.02 | true |
| l_quantity | INT64 | PLAIN_DICTIONARY | ZSTD | 4536870 | 4546589 | 1.0 | true |
| l_discount | INT64 | PLAIN_DICTIONARY | ZSTD | 2626789 | 3030732 | 1.15 | true |
| l_tax | INT64 | PLAIN_DICTIONARY | ZSTD | 2427576 | 3029992 | 1.25 | true |
| l_shipmode | BYTE_ARRAY | PLAIN_DICTIONARY | ZSTD | 2219279 | 2279102 | 1.03 | true |
| l_orderkey | INT64 | PLAIN | ZSTD | 1935189 | 48010847 | 24.81 | false |
| l_shipinstruct | BYTE_ARRAY | PLAIN_DICTIONARY | ZSTD | 1530331 | 1529743 | 1.0 | true |
| l_linenumber | INT64 | PLAIN_DICTIONARY | ZSTD | 1007796 | 2278859 | 2.26 | true |
| l_returnflag | BYTE_ARRAY | PLAIN_DICTIONARY | ZSTD | 951576 | 1525803 | 1.6 | true |
| l_linestatus | BYTE_ARRAY | PLAIN_DICTIONARY | ZSTD | 538991 | 815703 | 1.51 | true |

"Uncompressed" here is after encoding and before the codec.
The dictionary columns are already tiny before compression (`l_shipdate`: 6 million dates in 9.5 MB, about 12.7 bits per value), so zstd adds almost nothing (ratio 1.02); dictionary indices are already dense.
The plain columns are where the codec works: the sorted `l_orderkey` compresses 24.8 times because consecutive values share their high bytes, while the comment text compresses 3.6 times.
A 90 KB footer describes 49 row groups times 16 columns.

### Example 2: what encodings buy, per column

Five columns written by DuckDB with its default (`V1`) and `PARQUET_VERSION V2` encoding presets, without and with zstd:

```sql
COPY t TO 'v1_none.parquet' (FORMAT parquet, COMPRESSION uncompressed);
COPY t TO 'v2_none.parquet' (FORMAT parquet, COMPRESSION uncompressed, PARQUET_VERSION V2);
COPY t TO 'v1_zstd.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY t TO 'v2_zstd.parquet' (FORMAT parquet, COMPRESSION zstd, PARQUET_VERSION V2);
```

| col | encoding (V1) | MB V1 none | MB V1 zstd | encoding (V2) | MB V2 none | MB V2 zstd |
| :--- | :--- | ---: | ---: | :--- | ---: | ---: |
| l_orderkey (sorted int64) | PLAIN | 48.01 | 1.94 | DELTA_BINARY_PACKED | 3.78 | 1.11 |
| l_extendedprice (double) | PLAIN | 48.01 | 25.66 | BYTE_STREAM_SPLIT | 48.01 | 31.15 |
| l_comment (text) | PLAIN | 183.0 | 50.92 | DELTA_LENGTH_BYTE_ARRAY | 164.04 | 46.78 |
| l_shipdate (date) | PLAIN_DICTIONARY | 9.52 | 9.3 | RLE_DICTIONARY | 9.52 | 9.3 |
| l_shipmode (7 values) | PLAIN_DICTIONARY | 2.28 | 2.22 | RLE_DICTIONARY | 2.28 | 2.22 |

- Delta encoding shrank the sorted keys 12.7 times before any codec, and still beat plain plus zstd after compression (1.11 versus 1.94 MB).
- `BYTE_STREAM_SPLIT` made this double column larger after zstd (31.15 versus 25.66 MB); these prices are derived from two-decimal values, whose byte patterns zstd already found, so the encoding that helps noisy sensor floats hurt here.
- Measure encodings on your data; the "best" one depends on its distribution, not its type.

### Example 3: Bloom filters catch what min/max cannot

DuckDB wrote Bloom filters for the dictionary-encoded columns (`l_shipdate`: 201,488 bytes in total; `l_shipmode`: 2,303 bytes), and none for the plain columns, and no page index:

```sql
SELECT row_group_id, bloom_filter_excludes
FROM parquet_bloom_probe('v1_zstd.parquet', 'l_shipmode', 'TELEPORT') WHERE row_group_id < 2;
-- and the same probe for 'AIR'
```

| probe | row_group_id | bloom_filter_excludes |
| :--- | ---: | :--- |
| AIR | 0 | false |
| AIR | 1 | false |
| TELEPORT | 0 | true |
| TELEPORT | 1 | true |

Every row group's `l_shipmode` range is `AIR` to `TRUCK`, and `'TELEPORT'` sorts inside that range, so min/max statistics cannot exclude any row group; the Bloom filter excludes all of them.
For a 7-value column dictionary-based pruning would also work, so the real payoff is on high-cardinality keys, where Bloom filters cost more bytes (configure their size with an expected distinct count and false-positive rate).

### Example 4: levels for nested data

```python
orders = pa.table({
    "order_id": [1, 2, 3],
    "lines": [[{"sku": "a", "qty": 1}, {"sku": "b", "qty": None}], [], None],
})
pq.write_table(orders, "nested.parquet")
```

```text
order_id               max_definition_level=1 max_repetition_level=0
lines.list.element.sku max_definition_level=4 max_repetition_level=1
lines.list.element.qty max_definition_level=4 max_repetition_level=1
```

The `lines` column became two leaf columns, `sku` and `qty`, each with definition levels up to 4 (optional `lines`, repeated `list`, optional `element`, optional leaf) and repetition levels up to 1 (one repeated ancestor).
Those levels are what let the reader tell order 2's empty list from order 3's null list and from the null `qty` in order 1.
Writing the same table with `write_page_index=True` added a column index and offset index for all three leaf columns, which `parquet_metadata` reports through `column_index_offset` and `offset_index_offset`.

## Pitfalls

- Writing unsorted data and expecting min/max pushdown to skip anything.
- Producing many tiny row groups (streaming writers, small files), which bloats footers and destroys compression.
- Writing hundreds of partitions at once from one task, so the writer holds a row-group buffer per open file and runs out of memory.
- Storing timestamps as `INT96` or with mismatched units and UTC flags, so another engine reads shifted times.
- Assuming every reader supports data page V2, delta encodings, Bloom filters or the page index; check each engine in the estate.
- Using `DOUBLE` for money because the writer made it easy; Parquet has exact decimals.
- Treating `total_uncompressed_size` as raw data size; it is after encoding.
- Turning on Bloom filters for low-cardinality columns, where dictionaries and min/max already do the job.

## Interview questions

> [!question]- stor-parquet-layout | Describe the physical layout of a Parquet file.
> Row groups of rows, each with one column chunk per column, each made of pages (an optional dictionary page then data pages).
> A footer at the end holds the schema and every chunk's offsets, encodings, codec and statistics, followed by the footer length and the magic bytes.

> [!question]- stor-parquet-footer-first | Why does a Parquet reader read the end of the file first?
> The footer, located through the last 8 bytes, says where every column chunk is and what its statistics are.
> The reader then fetches only the chunks and row groups the query needs.

> [!question]- stor-parquet-encoding-vs-compression | What is the difference between encoding and compression in Parquet?
> Encoding uses knowledge of the values, such as dictionaries, run lengths, bit widths and deltas, and is type-aware.
> Compression is a generic codec applied to the encoded page bytes, so a well-encoded column often compresses little more.

> [!question]- stor-parquet-dictionary | When does dictionary encoding help, and when does it stop?
> It helps low and medium cardinality columns, storing each distinct value once plus small bit-packed indices.
> When the dictionary exceeds the writer's size limit the writer falls back to plain encoding for the rest of the chunk.

> [!question]- stor-parquet-pushdown-sorted | A filter on event_date reads every row group even though statistics exist. Why?
> The data is not clustered by event_date, so each row group's min and max span almost the whole range.
> Sort or cluster by the filter column when writing, then statistics exclude most row groups.

> [!question]- stor-parquet-bloom | When do Parquet Bloom filters help where min/max statistics do not?
> For equality or IN filters on high-cardinality columns such as ids, where each row group's min and max span the searched value.
> The Bloom filter can say "definitely not here" and skip the row group.

> [!question]- stor-parquet-levels | What do repetition and definition levels encode?
> Definition levels say how many optional or repeated ancestors are present, distinguishing null list, empty list, null element and value.
> Repetition levels say at which repeated level a new value starts, so the reader can rebuild list boundaries.

> [!question]- stor-parquet-row-group-size | How do you choose a Parquet row-group size?
> Large enough for good compression and sequential reads, typically 64 MB to 512 MB uncompressed, small enough for parallelism and writer memory.
> Also consider skipping granularity: smaller groups skip more precisely but enlarge the footer.

> [!question]- stor-parquet-page-index | What does the page index add to row-group statistics?
> Per-page min and max plus page locations, stored together before the footer.
> A reader can skip pages inside a column chunk that the row-group statistics could not exclude.

## Further reading

- [Parquet format specification](https://github.com/apache/parquet-format/blob/master/README.md), [encodings](https://github.com/apache/parquet-format/blob/master/Encodings.md), [page index](https://github.com/apache/parquet-format/blob/master/PageIndex.md) and [Bloom filters](https://github.com/apache/parquet-format/blob/master/BloomFilter.md).
- Sergey Melnik et al., "Dremel: Interactive Analysis of Web-Scale Datasets", VLDB 2010 - the nested encoding.
- DuckDB, [Parquet overview](https://duckdb.org/docs/stable/data/parquet/overview) and the `parquet_metadata`, `parquet_schema` and `parquet_bloom_probe` functions.
- [ORC and Format Comparison](04-ORC-and-Format-Comparison.md) for measured sizes and speeds against other formats, and [Apache Arrow and In Memory Columnar Data](05-Apache-Arrow-and-In-Memory-Columnar-Data.md) for the in-memory counterpart.

## Related in the library

- [Dremel: Interactive Analysis](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_10_Dremel_Interactive_Analysis.md) - repetition and definition levels in depth, and levels versus lengths in Parquet, ORC and Arrow.
- [Tick Data Storage and Time-Series Databases](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - applied in finance: row-group pruning on tick data.
