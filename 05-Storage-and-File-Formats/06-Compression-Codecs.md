---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [computer-systems-for-data-engineers]
est_hours: 1.5
aliases: [Codecs, Snappy, LZ4, Zstandard, zstd, gzip, Brotli, Splittable compression]
sources: [Apache Parquet compression definitions https://github.com/apache/parquet-format/blob/master/Compression.md, RFC 1952 - GZIP file format https://www.rfc-editor.org/rfc/rfc1952, RFC 8878 - Zstandard Compression and the application/zstd Media Type https://www.rfc-editor.org/rfc/rfc8878, RFC 7932 - Brotli Compressed Data Format https://www.rfc-editor.org/rfc/rfc7932, Apache Iceberg configuration (write.parquet.compression-codec) https://iceberg.apache.org/docs/latest/configuration/, Delta Transaction Log Protocol - Table Properties https://github.com/delta-io/delta/blob/master/PROTOCOL.md, Apache Spark configuration reference (Spark 4.3) https://spark.apache.org/docs/latest/configuration.html, Apache ORC Java configuration https://orc.apache.org/docs/core-java-config.html, Examples executed with pyarrow 26.0.1 codecs and DuckDB v2.0.1 on TPC-H SF1 lineitem]
---

# Compression Codecs

## TL;DR

- Codecs trade compression ratio against compress and decompress speed; for analytics, decompression speed and ratio matter most, because data is written once and read many times.
- Snappy and LZ4 are fast with modest ratios; gzip (DEFLATE) compresses better but decompresses slowly; Zstandard (zstd) reaches gzip-class ratios with much faster compression and faster decompression, and has a wide range of levels; Brotli reaches high ratios at very slow high levels.
- In columnar formats the codec compresses already-encoded pages, so the codec matters less than the encoding and the sort order, and differences between codecs shrink.
- Splittability matters only for whole-file compression of row formats: a `.csv.gz` or `.json.gz` file must be read by one task, while Parquet, ORC and Avro compress internally per page, stripe or block and stay splittable with any codec.
- Practical defaults in 2026: zstd at a low level for Parquet and ORC (now the default in Iceberg, ORC and the Delta protocol), LZ4 or Snappy for hot latency-sensitive paths, higher zstd levels for cold data, and never one giant gzip file.

## Learning objectives

- Compare gzip, Snappy, LZ4, Zstandard and Brotli on ratio and speed.
- Explain splittable versus non-splittable compression.
- Choose codecs for hot, warm and cold data.
- Measure compression trade-offs on real data.

## Core concepts

### What a codec does and what it costs

All of these codecs are LZ77 descendants: they replace repeated byte sequences with back-references into a sliding window, and some then entropy-code the result (Huffman in DEFLATE and Brotli, finite-state entropy and Huffman in zstd).
Snappy and LZ4 skip expensive entropy coding and search, which is why they are fast and compress less.
The theory (entropy bounds, Huffman and arithmetic coding) is in The-Distinguished-Engineer's [Information and Coding](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/Computer-Science-Canon/Information-and-Coding.md), and command-line gzip, zstd and xz measurements are in its [Compression note](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/08-Coreutils-and-the-Userland/Compression-gzip-zstd-xz.md); this note is about choosing codecs inside data pipelines and file formats.

| Codec | Origin | Levels | Character |
| :--- | :--- | :--- | :--- |
| gzip (DEFLATE) | 1992, RFC 1951 and 1952 | 1 to 9, default 6 | good ratio, slow compression at high levels, slowish decompression |
| Snappy | Google, open-sourced 2011 | none | very fast, modest ratio |
| LZ4 | Yann Collet, 2011 | fast mode plus LZ4HC high-compression levels | very fast, especially decompression |
| Zstandard | Yann Collet at Facebook, 2016; RFC 8878 | negative fast levels through 22, default 3 | gzip-class or better ratio at much higher speed; dictionary training |
| Brotli | Google, 2015; RFC 7932 | 0 to 11 | high ratio at high levels with very slow compression; web-oriented static dictionary |
| bzip2, xz | Unix tools | 1 to 9 | high ratio, very slow; bzip2 is block-based and splittable in Hadoop |

The three numbers that matter are ratio (input bytes over output bytes), compression throughput and decompression throughput, all of which depend on the data; Example 1 measures them on CSV text and on binary doubles.

### Codecs inside columnar files

```mermaid
flowchart LR
    V[Column values] --> E[Encoding: dictionary, RLE, bit-packing, delta]
    E --> P[Encoded page bytes]
    P --> C[Codec: snappy, lz4_raw, zstd, gzip, brotli]
    C --> D[Bytes on disk]
    D -->|reader| DC[Decompress page] --> DE[Decode values]
```

Parquet and ORC compress each page or compression chunk independently after encoding.
Two consequences:

- **The codec sees easier data.**
  Dictionary-encoded and bit-packed columns are already dense, so codecs gain little on them (the dictionary columns in [Parquet Deep Dive](03-Parquet-Deep-Dive.md) compressed by a factor of 1.0 to 1.6), and the codec's work concentrates on plain-encoded columns such as free text and high-cardinality numbers.
- **Sorting helps more than a stronger codec.**
  Runs of similar values compress far better under any codec, which is why clustering a table often shrinks it more than switching from Snappy to zstd.

Parquet supports `UNCOMPRESSED`, `SNAPPY`, `GZIP`, `LZO`, `BROTLI`, `ZSTD` and `LZ4_RAW`; the older `LZ4` codec used Hadoop-specific framing that implementations disagreed on and is deprecated, so write `LZ4_RAW` when you want LZ4.

Defaults have moved to zstd:

| Writer or format | Default codec |
| :--- | :--- |
| Spark Parquet writer (`spark.sql.parquet.compression.codec`, Spark 4.3) | `snappy` |
| Spark ORC writer (`spark.sql.orc.compression.codec`, Spark 4.3) | `zstd` |
| Spark Avro writer (`spark.sql.avro.compression.codec`, Spark 4.3) | `snappy` |
| Iceberg Parquet (`write.parquet.compression-codec`) | `zstd` |
| Delta protocol (`delta.parquet.compression.codec` absent) | writers should default to `zstd` |
| ORC Java (`orc.compress`) | `ZSTD` |
| DuckDB v2.0.1 `COPY ... (FORMAT parquet)` | `snappy` (checked with `parquet_metadata`) |
| Hudi Parquet (`hoodie.parquet.compression.codec`) | `gzip` |

### Splittable versus non-splittable compression

```mermaid
flowchart TD
    F[A 10 GB file] --> Q{How is it compressed?}
    Q -->|whole-file gzip or zstd stream| N[Not splittable: one task must decompress from byte 0]
    Q -->|bzip2 blocks| B[Splittable in Hadoop: tasks seek to block boundaries]
    Q -->|Parquet pages, ORC chunks, Avro blocks| Y[Splittable: format metadata or sync markers give independent units]
    Q -->|uncompressed text| T[Splittable at line boundaries, if no quoted newlines]
```

A DEFLATE stream can only be decoded from its start, so a reader cannot begin in the middle of a `.csv.gz`; engines assign the whole file to one task, and a 10 GB gzip file becomes a single-threaded bottleneck no matter how many executors exist.
Container formats avoid this by compressing small independent units and recording where they are: Parquet pages inside column chunks, ORC compression chunks inside stripes, Avro blocks separated by sync markers.
For text landing data, prefer many moderately sized compressed files (for example 128 MB to 1 GB each) over one huge file, or convert to a columnar format at the first step.

### Choosing by temperature and access pattern

| Data | Priority | Choice |
| :--- | :--- | :--- |
| Hot: dashboards, interactive queries, streaming state | decompression speed, low CPU | LZ4 (`lz4_raw`) or Snappy, or zstd level 1 |
| Warm: most lake tables | balance of storage cost, scan speed and write speed | zstd at a low level (1 to 3) |
| Cold: archives, compliance retention, rarely read history | ratio | zstd at higher levels (9 to 19) or Brotli; compaction can recompress when data cools |
| Network and API payloads | ratio and universal support | gzip or zstd (Brotli for browsers) |
| Landing text from partners | splittability and compatibility | many moderately sized gzip or zstd files, converted quickly to Parquet |

Remember what the bill measures: storage charges follow ratio, compute charges follow CPU per byte scanned, and object-store request charges follow file count, which no codec changes.

## Worked examples

All examples ran on the Apple M3 Pro machine used throughout this section; codec speeds are single-threaded CPU time (`time.process_time`) because the machine was shared with heavy jobs, which keeps the numbers about the codec rather than the contention.

### Example 1: raw codec speed and ratio

pyarrow 26.0.1's codec bindings (`pa.Codec(name, compression_level=...)`) on two 16 MiB inputs: the first 16 MiB of `lineitem` as CSV text, and the first 16 MiB of `l_extendedprice` cast to `DOUBLE` as raw little-endian bytes.
Median of 5 runs (1 run for zstd 19 and Brotli 11).

| Codec | Level | CSV ratio | CSV compress MB/s | CSV decompress MB/s | Doubles ratio | Doubles compress MB/s | Doubles decompress MB/s |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| snappy | - | 2.07 | 510 | 1817 | 1.39 | 545 | 1179 |
| lz4 | - | 1.97 | 459 | 2540 | 1.41 | 570 | 2174 |
| zstd | 1 | 3.08 | 344 | 1123 | 1.32 | 498 | 885 |
| zstd | 3 | 3.24 | 180 | 672 | 1.87 | 186 | 1023 |
| zstd | 9 | 3.73 | 35 | 764 | 2.01 | 34 | 614 |
| zstd | 19 | 4.53 | 1 | 479 | 2.04 | 2 | 481 |
| gzip | 1 | 2.7 | 133 | 367 | 1.75 | 85 | 307 |
| gzip | 6 | 3.4 | 23 | 385 | 1.97 | 16 | 387 |
| gzip | 9 | 3.44 | 10 | 358 | 1.98 | 9 | 412 |
| brotli | 1 | 3.01 | 184 | 357 | 1.87 | 184 | 219 |
| brotli | 5 | 3.65 | 32 | 323 | 2.03 | 33 | 322 |
| brotli | 11 | 4.61 | 1 | 194 | 2.51 | 1 | 113 |

Each codec ran in interleaved rounds (7, or 3 for zstd 19 and Brotli 11) and the table reports the fastest round, because the machine was shared with heavy jobs and mixes performance and efficiency cores; treat speeds within a factor of about 1.5 of each other as ties.
The measurement loop, per codec and round:

```python
codec = pa.Codec("zstd", compression_level=3)          # or pa.Codec("snappy"), pa.Codec("gzip", compression_level=6), ...
buf = pa.py_buffer(data)                               # 16 MiB of CSV text or of raw float64 bytes
compressed = codec.compress(buf)
t = time.process_time(); codec.compress(buf); compress_s = time.process_time() - t
t = time.process_time(); codec.decompress(compressed, decompressed_size=len(data)); decompress_s = time.process_time() - t
ratio = len(data) / compressed.size
```

- On text, zstd level 3 came close to gzip level 6 on ratio (3.24 versus 3.40) while compressing 7.8 times faster (180 versus 23 MB/s) and decompressing 1.7 times faster (672 versus 385 MB/s); zstd level 9 beat gzip level 9 on ratio (3.73 versus 3.44) at 3.5 times its compression speed.
- zstd and Brotli at their top levels reached the best ratios (4.53 and 4.61 on text) at about 1 MB/s compression, acceptable only for data written once and kept for years.
- Snappy and LZ4 decompressed fastest (1,817 and 2,540 MB/s on text) with the lowest ratios (about 2), the classic hot-path trade.
- Raw doubles barely compress with fast codecs (ratios 1.3 to 1.4); stronger codecs found the repeated high bytes of these two-decimal prices and reached about 2, which is why byte-stream-split encodings exist for less regular floating-point data.
- zstd decompression should not depend much on level, so the spread between its rows (479 to 1,123 MB/s on text) is mostly measurement noise from the loaded machine; the gap to gzip (about 360 to 385 MB/s) held across every round.

### Example 2: the same codecs inside Parquet

The full `lineitem` table written by DuckDB v2.0.1 `COPY ... (FORMAT parquet, COMPRESSION ...)`, and the same codecs on a 1,000,000-row sample with single-threaded CPU times (minimum of repeated runs; scans are `SELECT sum(l_extendedprice), sum(l_quantity), count(DISTINCT l_shipmode), max(l_comment)` and `SELECT sum(l_extendedprice)`):

| Parquet codec | Full table MB | Ratio vs uncompressed Parquet | Sample write CPU s | Sample 4-aggregate scan CPU s | Sample 1-column scan CPU s |
| :--- | ---: | ---: | ---: | ---: | ---: |
| uncompressed | 390.6 | 1.00 | 0.412 | 0.042 | 0.005 |
| snappy | 205.5 | 1.90 | 0.457 | 0.062 | 0.010 |
| lz4_raw | 208.9 | 1.87 | 0.540 | 0.049 | 0.006 |
| gzip | 148.7 | 2.63 | 3.815 | 0.128 | 0.023 |
| zstd (default level) | 148.9 | 2.62 | 0.605 | 0.093 | 0.015 |
| zstd level 9 | 141.7 | 2.76 | - | - | - |
| brotli | 125.5 | 3.11 | not finished | - | - |

- Inside Parquet, gzip and zstd reached the same size (148.7 versus 148.9 MB), but gzip cost 6.3 times more CPU to write and scanned about 1.4 times slower; there is no reason left to write gzip Parquet.
- Snappy and LZ4 gave about 1.9 times over uncompressed (already encoded) Parquet and scanned fastest after no compression; zstd bought a further 28% reduction for 1.5 to 1.9 times their scan CPU.
- Brotli produced the smallest file (125.5 MB), but a single-threaded write of the 1-million-row sample had not finished after 20 minutes on the loaded machine and was stopped, which is the cold-data trade in one line.
- Compare the codec spread with [Parquet Deep Dive](03-Parquet-Deep-Dive.md), where sort order and encodings changed individual columns by factors of 10 or more.

### Example 3: a single gzip file is a single task (illustrative, not run)

Spark 4.x; shown without output because it needs a cluster.

```python
df = spark.read.option("header", True).csv("s3a://landing/partner/orders_2026-12-01.csv.gz")  # one 10 GB file
print(df.rdd.getNumPartitions())   # 1: gzip is not splittable, so one task reads the whole file
df.repartition(200).write.mode("overwrite").parquet("s3a://bronze/orders/day=2026-12-01/")
```

The fix upstream is to ask the producer for many smaller files or a columnar format; the fix downstream is to repartition immediately after the single-task read, accepting that the read itself stays serial.

## Pitfalls

- Choosing a codec from a generic benchmark instead of measuring on your own columns, where encodings already did most of the work.
- Accepting one huge `.gz` landing file and wondering why the job uses one core.
- Using gzip level 9 or Brotli 11 on data that is rewritten often, paying slow compression on every compaction.
- Writing Parquet with the deprecated `LZ4` codec, which some readers misinterpret; use `LZ4_RAW`.
- Switching codecs for a large table without rewriting it, then comparing sizes that mix old and new files.
- Expecting compression to fix a small-files problem; ratios get worse on small files, and request counts do not change.
- Optimizing ratio while scans are CPU-bound on decompression, which makes every query slower to save a little storage.

## Interview questions

> [!question]- stor-codec-tradeoff | Compare Snappy, gzip and zstd for a data lake.
> Snappy is very fast with a modest ratio, gzip compresses well but decompresses slowly, and zstd reaches gzip-class ratios with much faster compression and faster decompression.
> In Parquet on TPC-H lineitem, zstd and gzip gave the same size, but gzip cost 6.3 times more CPU to write.
> zstd at a low level is the usual default today, with Snappy or LZ4 where CPU per query matters most.

> [!question]- stor-codec-splittable | Why is a 10 GB gzip CSV file slow to process in Spark, and what fixes it?
> A gzip stream can only be decoded from the beginning, so the file is not splittable and one task reads it.
> Ask for many smaller files or a columnar format, or repartition right after the read.

> [!question]- stor-codec-parquet-splittable | Is a gzip-compressed Parquet file splittable?
> Yes.
> Parquet compresses each page independently and the footer records where row groups and pages are, so tasks read row groups in parallel regardless of codec.

> [!question]- stor-codec-encoding-first | Why do codec differences shrink inside Parquet?
> Encodings such as dictionary, RLE and delta have already removed most redundancy, so the codec sees dense bytes.
> The remaining gains come mostly from plain-encoded text and high-cardinality columns, and from sort order.

> [!question]- stor-codec-temperature | How would you choose codecs for hot, warm and cold data?
> Hot data favors decompression speed (LZ4, Snappy or zstd level 1), warm data a balance (zstd 1 to 3), cold data ratio (higher zstd levels or Brotli).
> Recompress during compaction when data moves from warm to cold.

> [!question]- stor-codec-lz4-raw | Why does Parquet have both LZ4 and LZ4_RAW codecs?
> The original LZ4 codec used Hadoop-specific framing that implementations interpreted differently, so files were not portable.
> LZ4_RAW is the plain LZ4 block format, and the old codec is deprecated.

> [!question]- stor-codec-measure | How do you benchmark codecs fairly?
> Use your real data and file format, measure ratio plus compression and decompression throughput separately, repeat runs and report medians.
> Control for threads, cache state and machine load, for example by measuring CPU time on a shared machine.

## Further reading

- [Parquet compression definitions](https://github.com/apache/parquet-format/blob/master/Compression.md).
- [RFC 8878 (Zstandard)](https://www.rfc-editor.org/rfc/rfc8878), [RFC 7932 (Brotli)](https://www.rfc-editor.org/rfc/rfc7932) and [RFC 1952 (gzip)](https://www.rfc-editor.org/rfc/rfc1952).
- [ORC and Format Comparison](04-ORC-and-Format-Comparison.md) for codec and format sizes on the same dataset.
- [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) for how storage, compute and request costs trade off.

## Related in the library

- [Compression: gzip, zstd and xz](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/08-Coreutils-and-the-Userland/Compression-gzip-zstd-xz.md) - command-line codecs with measured ratio and speed.
- [Information and Coding](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/Computer-Science-Canon/Information-and-Coding.md) - entropy and source-coding theory.
- [Storage and Compute](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/14-Storage-and-Compute.md) - applied in finance: compression of risk data layouts.
- [Tick Data Storage and Time-Series Databases](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - applied in finance: Gorilla-style float compression for ticks.
