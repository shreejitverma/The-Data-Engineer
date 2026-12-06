---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [parquet-deep-dive]
est_hours: 2
aliases: [Arrow, Apache Arrow, Arrow Flight, Flight SQL, ADBC, Zero-copy]
sources: [Apache Arrow Columnar Format specification https://arrow.apache.org/docs/format/Columnar.html, Apache Arrow Format Versioning and Stability https://arrow.apache.org/docs/format/Versioning.html, Apache Arrow Flight RPC https://arrow.apache.org/docs/format/Flight.html, Apache Arrow Flight SQL https://arrow.apache.org/docs/format/FlightSql.html, Apache Arrow ADBC repository README https://github.com/apache/arrow-adbc, Introducing ADBC (Arrow blog 2023-01-05) https://arrow.apache.org/blog/2023/01/05/introducing-arrow-adbc/, Apache Arrow PyCapsule Interface https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html, Apache Spark configuration reference (Spark 4.3) https://spark.apache.org/docs/latest/configuration.html, PySpark 4.3 user guide - Arrow in PySpark https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html, Examples executed with pyarrow 26.0.1 and pandas 3.1.2 and polars 2.2.0 and DuckDB 2.0.1]
---

# Apache Arrow and In Memory Columnar Data

## TL;DR

- Arrow is a language-independent specification for columnar data in memory: fixed buffers (validity bitmap, values, offsets) with a documented layout, so any library that follows it can read another's data without converting or copying it.
- Parquet is for storage (compressed, encoded, read once per query); Arrow is for processing and interchange (uncompressed, random-access, SIMD-friendly); engines read Parquet into Arrow and work on Arrow.
- Zero-copy works only when both sides use the same physical layout: numeric columns without nulls share buffers with NumPy, numeric columns move to Polars for free, but Polars copies strings into its own view layout and NumPy cannot hold Arrow nulls or decimals.
- Arrow IPC (Feather v2) is the on-disk and on-wire framing of Arrow buffers; Flight moves Arrow record batches over gRPC; Flight SQL is a SQL protocol on Flight; ADBC is a client API (like JDBC or ODBC) whose results are Arrow.
- The Arrow C Data Interface and the Python PyCapsule protocol (`__arrow_c_stream__`) are what let pandas, Polars, DuckDB, Spark, DataFusion and dozens of other tools exchange tables in-process.

## Learning objectives

- Explain the Arrow columnar memory format and zero-copy sharing.
- Distinguish Arrow from Parquet.
- Explain Arrow Flight, Flight SQL and ADBC for data transport.
- Use Arrow to move data between pandas, Polars, DuckDB and Spark.

## Core concepts

### The problem Arrow solves

Before Arrow, every pair of systems had its own conversion: Spark to pandas pickled rows through Python objects, JDBC drivers returned values one row and one cell at a time, and each database client library invented its own in-memory representation.
The Arrow project (started in 2016) set out to remove that serialization and conversion work by standardizing one columnar memory layout that every system could adopt.
The payoff is that a table produced by DuckDB can be handed to Polars, pandas, a Rust UDF or an ML library by passing pointers, and a database can stream query results to a client in the same layout the client computes on.
The NumPy-to-Arrow buffer mechanics from the Python side are covered in The-Distinguished-Engineer's [Numerical High-Performance Data Structures](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Chapter_28_NUMERICAL_HIGH-PERFORMANCE_DATA_STRUCTURES.md); this note covers the format and the data-engineering uses.

### The memory layout

```mermaid
flowchart LR
    subgraph RB[Record batch: schema plus equal-length columns]
      subgraph C1[int64 column: 7, null, 42, 3]
        V1[Validity bitmap: 1 bit per slot]
        D1[Values buffer: 8 bytes per slot, contiguous]
      end
      subgraph C2[utf8 column: ab, null, empty, xyz]
        V2[Validity bitmap]
        O2[Offsets buffer: int32, length n plus 1]
        B2[Data buffer: concatenated UTF-8 bytes]
      end
    end
```

- **Validity bitmap**: one bit per slot, least-significant bit first, 1 for valid; omitted entirely when a column has no nulls.
- **Fixed-width values**: one contiguous buffer, so slot $i$ is at byte $i \times$ width, which gives O(1) random access and lets CPUs process many values per SIMD instruction.
- **Variable-width binary and strings**: an offsets buffer of $n + 1$ integers and one data buffer; value $i$ is `data[offsets[i]:offsets[i+1]]`.
  `large_string` uses 64-bit offsets for columns over 2 GiB.
- **String view and list view** (format version 1.4): 16-byte view structs that inline short strings (up to 12 bytes) and point into data buffers for longer ones, which makes slicing and filtering strings cheaper; DuckDB and Polars use the same idea internally.
- **Nested types**: lists use offsets into a child array; structs are a set of child arrays; dictionary encoding stores indices plus a dictionary array; run-end encoding (format 1.3) stores run ends plus values.
- **Alignment**: buffers are recommended to be 8- or 64-byte aligned and padded, so vectorized code needs no special cases at buffer ends.

A record batch is a schema plus equal-length columns; a table is a list of record batches (chunks) per column.
The format is versioned separately from the libraries: format 1.0.0 (2020) promised long-term stability, and minor versions 1.1 to 1.5 only added types (256-bit decimals, month-day-nano intervals, run-end encoding, view types, 32- and 64-bit decimals) that old readers can detect and refuse.

### Arrow versus Parquet

| | Parquet | Arrow (in memory or IPC) |
| :--- | :--- | :--- |
| Purpose | durable storage, minimize bytes read from disk or network | computation and interchange, minimize CPU per value |
| Encoding | dictionary, RLE, bit-packing, delta, then a codec | plain buffers; optional dictionary and run-end arrays; IPC may add LZ4 or zstd per buffer |
| Random access | no; decode a page to reach a value | yes; O(1) per slot |
| Statistics and indexes | row-group and page min/max, Bloom filters | none |
| Typical size for lineitem (6,001,215 rows) | 148.9 MB with zstd (DuckDB) | see Example 4 |
| Read path | decompress, decode, materialize into Arrow | memory-map and use |

They are complements: engines scan Parquet into Arrow record batches, compute on Arrow, and write Parquet at the end.
Arrow IPC files are a good format for short-lived interchange or caches between processes; they are a poor long-term table format because they lack statistics, predicate pushdown and the encodings that make Parquet small.
[Parquet Deep Dive](03-Parquet-Deep-Dive.md) covers the storage side.

### Zero-copy: when it holds and when it does not

"Zero-copy" means the consumer uses the producer's buffers as-is.
It holds only if both sides agree on the physical layout:

| Handoff | Zero-copy? | Why |
| :--- | :--- | :--- |
| Arrow numeric column, no nulls, to NumPy | yes | same contiguous buffer |
| Arrow numeric column with nulls to NumPy | no | NumPy has no validity bitmap; needs a copy with NaN or a masked array |
| Arrow `decimal128` to NumPy | no | NumPy has no 128-bit decimal |
| Arrow to Polars, numeric | yes | Polars uses Arrow buffers |
| Arrow `string` to Polars | no | Polars stores strings as views and converts offsets-based strings |
| Arrow to pandas with `types_mapper=pd.ArrowDtype` | yes | pandas wraps the Arrow arrays |
| Arrow to DuckDB (`FROM arrow_table`) | scanned in place | DuckDB reads Arrow batches directly through the C Data Interface |
| DuckDB result to Arrow | one materialization | results are converted from DuckDB vectors to Arrow buffers |

Example 3 measures these on a 6-million-row table.

### Moving Arrow between processes and machines

```mermaid
flowchart LR
    subgraph InProcess[Same process]
      A1[DuckDB] <-->|C Data Interface, PyCapsule| A2[Polars, pandas, PyArrow, DataFusion]
    end
    subgraph Files[Between jobs]
      F1[Arrow IPC file or Feather v2] --> F2[memory-map and read]
    end
    subgraph Network[Between services]
      N1[Flight server] -->|gRPC streams of record batches| N2[Flight client]
      N3[ADBC driver] -->|Flight SQL or native protocol| N4[Database]
    end
```

- **C Data Interface and C Stream Interface**: small C structs (`ArrowSchema`, `ArrowArray`, `ArrowArrayStream`) that point at buffers, so two libraries in one process exchange data without sharing code.
  In Python the PyCapsule protocol exposes them as `__arrow_c_schema__`, `__arrow_c_array__` and `__arrow_c_stream__`; any object with `__arrow_c_stream__` (a PyArrow table, a Polars DataFrame, a DuckDB relation) can be consumed by any library that accepts the protocol.
- **IPC format**: a stream or file of FlatBuffers-encoded schema and record-batch messages followed by the raw buffers, optionally compressed with LZ4 or zstd per buffer; Feather v2 is the IPC file format.
- **Arrow Flight**: an RPC framework on gRPC whose methods (`GetFlightInfo`, `DoGet`, `DoPut`, `DoExchange`, `ListFlights` and others) move streams of record batches; a `FlightInfo` can list several endpoints so clients fetch partitions in parallel from different servers.
- **Flight SQL**: a protocol on Flight for executing SQL, preparing statements and reading catalog metadata, which a database implements on the server side (Dremio, InfluxDB 3 and others do).
- **ADBC**: a client API standard (introduced January 2023), with drivers for PostgreSQL, SQLite, Snowflake, BigQuery, Flight SQL and more, that returns Arrow and accepts Arrow for bulk ingest; it is to Arrow what JDBC and ODBC are to rows, and it wraps native protocols when a database does not speak Flight SQL.

### Arrow in Spark, pandas and Polars

- **Spark**: `toPandas()` and `createDataFrame(pandas_df)` move data between the JVM and Python as Arrow batches when `spark.sql.execution.arrow.pyspark.enabled` is on (it inherits `spark.sql.execution.arrow.enabled`, which defaults to `true` in the Spark 4.3 configuration reference), while pandas UDFs always use Arrow and need no setting; batches hold up to `spark.sql.execution.arrow.maxRecordsPerBatch` = 10,000 rows, and `spark.sql.execution.pythonUDF.arrow.enabled` (default `true`) applies Arrow to regular Python UDFs too.
- **pandas**: pandas 3's default string dtype is Arrow-backed when PyArrow is installed, and `pd.ArrowDtype` makes every column Arrow-backed, so conversion from Arrow is nearly free.
- **Polars**: built on Arrow memory; `pl.from_arrow` and `to_arrow` share numeric buffers.
- **DuckDB**: queries Arrow tables, datasets and record-batch readers in place, and returns Arrow with `.to_arrow_table()` or `.to_arrow_reader()` in the 2.x Python API.

[DataFrame Libraries and Python Parallelism](../08-Batch-Processing/11-DataFrame-Libraries-and-Python-Parallelism.md) and [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md) cover the engines themselves.

## Worked examples

All examples ran with pyarrow 26.0.1, pandas 3.1.2, polars 2.2.0 and DuckDB 2.0.1 on the Apple M3 Pro machine used throughout this section.
Timings are single-threaded CPU time (`time.process_time`, median of 3 runs) because the machine was shared with other heavy jobs; wall-clock numbers would have measured the contention, not the conversion.

### Example 1: the buffers of an int64 array

```python
a = pa.array([7, None, 42, 3], type=pa.int64())
validity, values = a.buffers()
format(validity.to_pybytes()[0], "08b")
np.frombuffer(values, dtype=np.int64)[:4].tolist()
```

```text
length 4 null_count 1
validity bitmap byte: 00001101 (LSB first: slots 0..3 = 1,0,1,1)
values buffer (little-endian int64): [7, 0, 42, 3]
```

The null slot still occupies 8 bytes in the values buffer (here 0, but its content is undefined); the validity bit is what makes it null.
That fixed stride is what gives O(1) access and vectorized arithmetic that ignores nulls until the end.

### Example 2: the buffers of a string array

```python
s = pa.array(["ab", None, "", "xyz"])
v, offsets, data = s.buffers()
print("offsets (int32):", np.frombuffer(offsets, dtype=np.int32)[:5].tolist())
print("data bytes:", data.to_pybytes()[:5])

sv = pa.array(["ab", None, "", "xyz", "a string longer than twelve bytes"], type=pa.string_view())
bufs = sv.buffers()
print("string_view buffers:", len(bufs), "| views buffer bytes:", bufs[1].size, "| data buffer bytes:", bufs[2].size)
```

```text
offsets (int32): [0, 2, 2, 2, 5]
data bytes: b'abxyz'
string_view buffers: 3 | views buffer bytes: 80 | data buffer bytes: 33
```

Value $i$ is `data[offsets[i]:offsets[i+1]]`: the null and the empty string both have zero length and are distinguished only by the validity bitmap.
The `string_view` array adds a fifth, 33-byte string: it has a 16-byte view per value (5 x 16 = 80 bytes), and only that string, the one longer than 12 bytes, goes to the data buffer; the shorter ones are inlined in their views.

### Example 3: what is and is not zero-copy

On `SELECT l_orderkey, l_extendedprice::DOUBLE, l_shipmode, l_comment FROM lineitem` (6,001,215 rows, 329 MB as Arrow); the output combines two runs of the demo script, with labels shortened:

```text
numpy view shares buffer: True
numpy zero-copy with nulls: ArrowInvalid Needed to copy 1 chunks with 1 nulls, but zero_copy_only was True
polars round trip shares price buffer: True
to_pandas (default dtypes):              0.068 s CPU, memory 377 MB
to_pandas (ArrowDtype):                  0.001 s CPU, memory 329 MB
pl.from_arrow (all four columns):        0.120 s CPU
pl.from_arrow numeric columns only:      0.0003 s CPU
pl.from_arrow string columns only:       0.1505 s CPU
to_pandas, then strings as Python objects: 1.0 s CPU
DuckDB scan of the Arrow table + group by: 0.128 s CPU
```

- The `l_extendedprice` NumPy view and the Polars round trip pointed at the same buffer address as the Arrow column: no bytes moved.
- In the first attempt the column was DuckDB's `DECIMAL(15,2)`, which arrives as Arrow `decimal128` and could not be viewed as NumPy at all (`Needed to copy 1 chunks with 0 nulls`); casting to `DOUBLE` in SQL made it zero-copy.
- Polars converted the two string columns in 0.15 s and the numeric ones in 0.3 ms: strings are where Polars copies, because it stores them as views.
- pandas 3's default dtypes kept strings Arrow-backed (0.068 s), `ArrowDtype` wrapped everything (0.001 s), and forcing Python object strings cost 1.0 s CPU, about 15 times the default.

### Example 4: Arrow IPC versus Parquet on disk

Sizes are for the full 16-column `lineitem` (6,001,215 rows); CPU times are for a 1,000,000-row sample, single-threaded, minimum of repeated runs, all with pyarrow 26.0.1 (`feather.write_feather` and `pq.write_table` with library defaults, reads with `use_threads=False`):

| Format | Full table MB | Sample write CPU s | Sample read all CPU s | Sample read 1 column CPU s |
| :--- | ---: | ---: | ---: | ---: |
| Arrow in memory (`Table.nbytes`) | 1048.9 | - | - | - |
| Arrow IPC, uncompressed | 1037.0 | 0.035 | 0.027 | 0.003 |
| Arrow IPC, lz4 | 411.3 | 0.234 | 0.053 | 0.003 |
| Arrow IPC, zstd | 244.6 | 0.401 | 0.136 | 0.007 |
| Parquet, uncompressed | 366.5 | 0.413 | 0.194 | 0.016 |
| Parquet, snappy | 208.3 | 0.493 | 0.229 | 0.026 |
| Parquet, zstd | 162.3 | 0.679 | 0.244 | 0.027 |

Uncompressed IPC is the memory layout on disk: within 1% of the in-memory size, written 12 times and read 7 times cheaper than uncompressed Parquet, which has to encode and decode.
Even uncompressed Parquet is 65% smaller than uncompressed IPC, because dictionary, RLE and bit-packing encodings shrink the data before any codec, and Parquet with zstd is a third smaller than IPC with zstd.
That is the division of labor in one table: Arrow IPC for fast handoff between processes, Parquet for anything stored and scanned repeatedly.
[ORC and Format Comparison](04-ORC-and-Format-Comparison.md) has the same measurements for every other format.

### Example 5: Arrow across a Spark boundary (illustrative, not run)

PySpark 4.x; shown without output because it needs a Spark session.

```python
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
pdf = spark.table("sales.orders").where("order_date >= '2026-11-01'").toPandas()   # Arrow batches from the JVM

import pyarrow.flight as fl
client = fl.FlightClient("grpc+tls://flight.example.internal:443")
info = client.get_flight_info(fl.FlightDescriptor.for_command(b"SELECT * FROM orders WHERE day = '2026-12-01'"))
table = fl.FlightStreamReader.read_all(client.do_get(info.endpoints[0].ticket))
```

## Pitfalls

- Assuming "Arrow-based" means zero-copy end to end; nulls, decimals, strings and chunked arrays often force copies (Example 3).
- Converting Arrow to pandas with Python object strings, which multiplies memory and CPU.
- Using Arrow IPC files as a long-term lake format; they have no statistics or pushdown and are much larger than Parquet.
- Hitting the 2 GiB limit of 32-bit offsets for huge string columns in one batch; use `large_string` or smaller batches.
- Calling `combine_chunks()` on huge tables "for convenience", which copies everything into contiguous buffers.
- Treating Flight SQL and ADBC as the same thing: one is a wire protocol a server implements, the other a client API that may or may not use it.
- Forgetting that Spark's Arrow path falls back silently to the slow row path when `spark.sql.execution.arrow.pyspark.fallback.enabled` is true and a type is unsupported.

## Interview questions

> [!question]- stor-arrow-what | What problem does Apache Arrow solve?
> It standardizes an in-memory columnar layout so systems exchange data by sharing buffers instead of serializing and converting.
> That removes conversion cost between engines, languages and client libraries.

> [!question]- stor-arrow-vs-parquet | How do Arrow and Parquet differ, and why do engines use both?
> Parquet is compressed and encoded for storage, with statistics for skipping, and must be decoded to use.
> Arrow is uncompressed, random-access and SIMD-friendly for computation.
> Engines read Parquet into Arrow, compute on Arrow and write Parquet.

> [!question]- stor-arrow-layout | How does Arrow represent a nullable string column?
> A validity bitmap with one bit per value, an offsets buffer of n plus 1 integers, and a data buffer with all bytes concatenated.
> Value i is the byte range from offsets[i] to offsets[i+1], and a null is marked only in the bitmap.

> [!question]- stor-arrow-zero-copy-limits | When does converting Arrow to NumPy or Polars require a copy?
> When layouts differ: NumPy cannot represent Arrow nulls or 128-bit decimals, and Polars stores strings as views.
> Numeric columns without nulls are shared as-is.

> [!question]- stor-arrow-flight | What is Arrow Flight, and why is it faster than JDBC or ODBC for analytics?
> A gRPC framework that streams Arrow record batches, possibly from several endpoints in parallel.
> There is no per-row serialization or conversion on either side, and results arrive in the layout the client computes on.

> [!question]- stor-arrow-adbc | How do ADBC and Flight SQL relate?
> Flight SQL is a wire protocol that a database server implements on top of Flight.
> ADBC is a client API that returns Arrow, with drivers that may use Flight SQL or wrap a database's native protocol.

> [!question]- stor-arrow-pandas-object | Why can converting a DataFrame to pandas be much slower than expected?
> Strings converted to Python objects require allocating one object per value.
> Arrow-backed string dtypes or `pd.ArrowDtype` keep the Arrow buffers and avoid that cost.

> [!question]- stor-arrow-capsule | What is the Arrow PyCapsule interface used for?
> It exposes the Arrow C Data and C Stream interfaces as Python dunder methods such as `__arrow_c_stream__`.
> Any library that implements it can consume tables from any other, such as DuckDB reading a Polars DataFrame, without depending on PyArrow.

## Further reading

- [Arrow columnar format specification](https://arrow.apache.org/docs/format/Columnar.html) and [format versioning](https://arrow.apache.org/docs/format/Versioning.html).
- [Arrow Flight RPC](https://arrow.apache.org/docs/format/Flight.html), [Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html) and [ADBC](https://arrow.apache.org/adbc/).
- [Arrow PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html).
- Daniel Abadi, Samuel Madden and Nabil Hachem, "Column-Stores vs. Row-Stores: How Different Are They Really?", SIGMOD 2008 - why columnar execution is fast.
- [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) for the storage-engine view.

## Related in the library

- [Numerical High-Performance Data Structures](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Chapter_28_NUMERICAL_HIGH-PERFORMANCE_DATA_STRUCTURES.md) - NumPy and PyArrow buffers and zero-copy from the Python side.
- [Storage and Compute](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/14-Storage-and-Compute.md) - applied in finance: Arrow as zero-copy interchange in a risk platform.
- [Tick Data Storage and Time-Series Databases](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - applied in finance: Arrow as the in-memory counterpart of Parquet tick stores.
- [The-Data-Scientist: Polars, DuckDB and Arrow](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/08-Polars-DuckDB-and-Arrow.md) - using Arrow-based libraries from Python; this note covers the format itself.
