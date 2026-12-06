---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-encoding-and-serialization]
est_hours: 2
aliases: [CSV, JSON Lines, NDJSON, Avro, Avro container file]
sources: [RFC 4180 - Common Format and MIME Type for CSV Files https://www.rfc-editor.org/rfc/rfc4180, JSON Lines https://jsonlines.org/, Apache Avro Specification - Object Container Files and Schema Resolution https://avro.apache.org/docs/++version++/specification/, DuckDB 2.0 documentation - CSV import https://duckdb.org/docs/2.0/data/csv/overview.html, Apache Spark configuration reference (Spark 4.3) https://spark.apache.org/docs/latest/configuration.html, Examples executed on DuckDB v2.0.1 and fastavro 1.14.0 and polars 2.2.0]
---

# Row-Oriented Formats: CSV, JSON and Avro

## TL;DR

- Row formats store each record's fields together, which suits writing one record at a time (logs, events, exports, message payloads) and reading whole records, and wastes I/O for analytics that read a few columns.
- CSV has no schema, no types and only a loose standard (RFC 4180), so every load is an act of inference: quoting, encodings, nulls, dates and late type changes must be pinned explicitly in production.
- JSON Lines (NDJSON) is one JSON value per line: self-describing, nested and splittable, but it repeats every key in every record and was the largest format measured here (2,190.8 MB for data that is 773.0 MB as CSV).
- Avro stores binary records with the writer's schema embedded in the file header, in compressed blocks separated by a 16-byte sync marker, so files are compact, typed, splittable and readable with an evolved reader schema.
- Use CSV and JSON at system boundaries you do not control, Avro for record-at-a-time pipelines and streams, and convert to Parquet for analytics as early as possible.

## Learning objectives

- Handle CSV quoting, escaping, encodings and type-inference pitfalls.
- Use JSON Lines for logs and events and know its costs.
- Write Avro schemas and explain container files and schema resolution.
- Choose a row format for ingestion and exchange.

## Core concepts

### Where row formats fit

```mermaid
flowchart LR
    S1[SaaS exports, partner files, spreadsheets] -->|CSV| L[Landing zone]
    S2[App logs, webhooks, API responses] -->|JSON Lines| L
    S3[Kafka topics, CDC streams] -->|Avro with a schema registry| L
    L -->|parse, type, validate| B[Bronze or staging tables]
    B -->|convert| P[Parquet or a table format for analytics]
```

Row formats are append-friendly: a writer can emit one record and flush, which columnar formats cannot do without buffering a row group.
They are also what external systems produce.
The data engineer's job is to make the boundary strict (explicit schemas, validation, rejects) and to leave row formats quickly.
Byte-level encoding concepts (text versus binary, varints, schemas versus self-description) are in [Data Encoding and Serialization](../01-Foundations/08-Data-Encoding-and-Serialization.md).

### CSV: the format with no format

RFC 4180 (2005) describes the common dialect: records separated by line breaks, fields separated by commas, fields containing commas, quotes or line breaks enclosed in double quotes, and embedded quotes doubled (`"said ""hi"""`).
In practice files vary in delimiter, quote and escape characters, line endings, header presence, encoding, null markers, decimal separators and date formats.
Quoting and shell-level edge cases are covered in The-Distinguished-Engineer's [CSV Quoting and Edge Cases](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/09-Structured-Data-and-HTTP/CSV-Quoting-and-Edge-Cases.md); the pipeline problems are these:

- **Type inference is a guess from a sample.**
  DuckDB samples 20,480 rows by default (`sample_size`); a non-numeric code in row 30,002 fails the load after the type was fixed as `BIGINT` (Example 2).
  Spark's `inferSchema` reads the data an extra time and has the same weakness on skewed files.
- **Ambiguous dates.**
  `03/04/2026` is March 4 in the US and April 3 almost everywhere else; DuckDB's sniffer chose day-first for the file in Example 1, and nothing in the file says which is right.
- **Leading zeros and identifiers.**
  ZIP codes, account numbers and phone numbers must stay strings; a reader that infers integers silently strips zeros.
- **Null markers.**
  Empty string, `NA`, `NULL`, `\N` and `-` all appear in the wild; until declared (`nullstr`), they keep a numeric column as text (Example 1).
- **Encoding.**
  A Latin-1 file read as UTF-8 fails or produces mojibake; DuckDB supports `utf-8`, `utf-16` and `latin-1` natively and other encodings through an extension or `iconv`.
- **Embedded newlines.**
  A quoted field with a line break makes "one line per record" false, which breaks `wc -l` counts, line-based splitting and naive parallel parsing.
- **Header drift.**
  Upstream reorders or renames columns; a positional loader then puts values in the wrong column without any error.

The cure is to stop inferring in production: declare column names and types, date format, null strings, encoding and quote rules, keep `strict_mode` on (the DuckDB default), and route bad rows to a rejects table (`store_rejects`) or fail loudly.
[File-Based Ingestion](../07-Ingestion-and-Integration/06-File-Based-Ingestion.md) covers landing, manifests and idempotent loads.

### JSON Lines

JSON Lines (also called NDJSON) is one valid JSON value per line, UTF-8, separated by `\n`.
It keeps JSON's strengths (self-describing, nested objects and arrays, universal tooling) and fixes the one that matters for big data: a file can be appended to, streamed, split at line boundaries and processed in parallel, unlike a single top-level JSON array.
TDE's [NDJSON streaming note](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/05-Pagination-Filtering-and-Query-Patterns/Streaming-Exports-and-NDJSON-for-Unbounded-Collections.md) covers its use in APIs and [jq streaming](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/09-Structured-Data-and-HTTP/jq-Streaming-Large-Inputs.md) the command-line side.

Costs to plan for:

- **Size.**
  Every record repeats every key, and numbers are text; Example 4 measures 2.8 times the size of CSV.
- **Weak types.**
  JSON numbers have no integer, decimal or timestamp distinction (most parsers read them as doubles, losing precision above $2^{53}$), and dates are strings.
- **Schema drift is invisible.**
  A field that changes from number to string, or a new nested key, is valid JSON; the reader discovers it at query time.
  Land raw JSON as-is (a `VARIANT` or JSON column), then extract typed columns in a later step, as [Strings JSON and Semi-Structured Data](../02-SQL/10-Strings-JSON-and-Semi-Structured-Data.md) shows.

### Avro

Avro (Apache, 2009, from the Hadoop project) is a binary row format whose records carry no field names or tags: the bytes are meaningful only with the schema they were written with.
That is a deliberate trade: payloads are compact, and the schema must always travel with the data, either in the file header (object container files) or by reference to a schema registry (Kafka messages).

A schema is JSON:

```json
{"type": "record", "name": "Customer", "namespace": "shop", "fields": [
  {"name": "id", "type": "int"},
  {"name": "name", "type": "string"},
  {"name": "email", "type": ["null", "string"], "default": null},
  {"name": "tier", "type": {"type": "enum", "name": "Tier", "symbols": ["FREE", "PRO", "ENTERPRISE"]}}]}
```

Primitive types are `null`, `boolean`, `int`, `long`, `float`, `double`, `bytes` and `string`; complex types are `record`, `enum`, `array`, `map`, `union` and `fixed`; logical types (`decimal`, `date`, `timestamp-millis`, `timestamp-micros`, `uuid` and others) annotate primitives.
Ints and longs are zig-zag varints, so small numbers take one byte.

### The Avro object container file

```mermaid
flowchart LR
    H[Header: magic Obj 0x01, metadata map with avro.schema and avro.codec, 16-byte sync marker] --> B1[Block: record count, byte size, compressed records, sync marker]
    B1 --> B2[Block: record count, byte size, compressed records, sync marker]
    B2 --> BN[...]
```

- The header starts with the four bytes `Obj` and `0x01`, then a metadata map whose required key `avro.schema` holds the writer schema as JSON and whose `avro.codec` names the block codec, then a random 16-byte sync marker.
- Each block holds a record count, the byte size of the (possibly compressed) data, the serialized records, and the sync marker again.
- Codecs: `null` and `deflate` are required; `snappy`, `bzip2`, `xz` and `zstandard` are optional in the specification.

The sync marker is what makes Avro files splittable: a reader that starts at an arbitrary byte offset scans forward to the next marker and begins decoding there, so a large Avro file can be processed by many tasks, compressed or not.
That property, plus the embedded schema, made Avro the standard landing format of the Hadoop era, and it remains the common choice for Kafka payloads and CDC streams (Debezium deployments commonly use the Avro converter with a schema registry).
[Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) covers the Kafka wire format.

### Schema resolution in one paragraph

A reader decodes with the writer schema from the file or registry and resolves it into its own reader schema: fields match by name, writer fields the reader lacks are skipped, reader fields the writer lacks take the reader's default (an error without one), and types may only widen (`int` to `long`, `float` or `double`, and so on).
That is what lets a consumer on schema v2 read files written with v1.
The rules, compatibility modes and failure cases are measured in [Schema Evolution and Compatibility](14-Schema-Evolution-and-Compatibility.md).

### Choosing a row format

| Need | Choose | Why |
| :--- | :--- | :--- |
| Exchange with spreadsheets, partners and legacy tools | CSV with a written contract (types, encoding, delimiter, null marker) | universal, but nothing enforces the contract |
| Logs, webhooks, API dumps, semi-structured events | JSON Lines, compressed | self-describing and nested; land raw, type later |
| Record-at-a-time pipelines, Kafka payloads, CDC | Avro with a schema registry | compact, typed, evolvable, splittable files |
| Cross-language RPC and service messages | Protobuf (covered in TDE) | tag-based evolution and generated code |
| Analytics on the data | Parquet, or a table format over Parquet | columnar; see [Parquet Deep Dive](03-Parquet-Deep-Dive.md) |

Compress text formats for storage and transfer, but remember gzip is not splittable: a single 10 GB `.csv.gz` is read by one task (see [Compression Codecs](06-Compression-Codecs.md)).

## Worked examples

All examples ran on the Apple M3 Pro machine used throughout this section; SQL on DuckDB v2.0.1, Python with fastavro 1.14.0.

### Example 1: what the CSV sniffer decides for you

`customers.csv`:

```text
id,zip,name,note,signup,amount
1,02139,"Smith, Ann","said ""hi""",03/04/2026,12.50
2,10001,Bob Lee,"line one
line two",04/05/2026,NA
3,94105,Zoë Ñúñez,plain,05/06/2026,7
```

```sql
SELECT Delimiter, Quote, Escape, HasHeader, Columns FROM sniff_csv('customers.csv');
```

| Delimiter | Quote | Escape | HasHeader | Columns |
| :--- | :--- | :--- | :--- | :--- |
| , | " | " | true | [{'name': id, 'type': BIGINT}, {'name': zip, 'type': VARCHAR}, {'name': name, 'type': VARCHAR}, {'name': note, 'type': VARCHAR}, {'name': signup, 'type': DATE}, {'name': amount, 'type': VARCHAR}] |

```sql
SELECT id, zip, name, note, signup, amount FROM read_csv('customers.csv') ORDER BY id;
```

| id | zip | name | note | signup | amount |
| ---: | :--- | :--- | :--- | :--- | :--- |
| 1 | 02139 | Smith, Ann | said "hi" | 2026-04-03 | 12.50 |
| 2 | 10001 | Bob Lee | line one\nline two | 2026-05-04 | NA |
| 3 | 94105 | Zoë Ñúñez | plain | 2026-06-05 | 7 |

The quoting was handled correctly, including the doubled quote and the embedded newline (shown here as `\n`), and the sniffer kept `zip` as text because of the leading zero.
Two decisions were silent: `signup` was read day-first (`03/04/2026` became April 3), and `amount` became `VARCHAR` because of `NA`.
Pinning the contract fixes both:

```sql
SELECT id, zip, signup, amount
FROM read_csv('customers.csv', types = {'zip': 'VARCHAR'}, dateformat = '%d/%m/%Y', nullstr = 'NA')
ORDER BY id;
```

| id | zip | signup | amount |
| ---: | :--- | :--- | ---: |
| 1 | 02139 | 2026-04-03 | 12.5 |
| 2 | 10001 | 2026-05-04 | NULL |
| 3 | 94105 | 2026-06-05 | 7.0 |

Whether `%d/%m/%Y` is right is a question for the data's producer, not for the parser; the point is to decide it explicitly.

### Example 2: a late value breaks inferred types

`codes.csv` has 30,000 integer codes and then `A17` in data line 30,001.

```sql
SELECT Columns FROM sniff_csv('codes.csv');      -- [{'name': code, 'type': BIGINT}]
SELECT count(*) FROM read_csv('codes.csv');      -- 30001
SELECT max(code) FROM read_csv('codes.csv');
```

```text
Conversion Error: CSV Error on Line: 30002
Original Line: A17
Error when converting column "code". Could not convert string "A17" to 'BIGINT'
Column code is being converted as type BIGINT
This type was auto-detected from the CSV file.
```

The 20,480-row sample never saw `A17`.
Note the trap: `count(*)` succeeded because it never converted the column, so a row-count check would pass while any real query fails; `sample_size = -1` (scan everything) inferred `VARCHAR` for all 30,001 rows.

### Example 3: the wrong encoding

The same customers file saved as Latin-1 fails with DuckDB's default UTF-8:

```text
Invalid Input Error: CSV Error on Line: 4
Invalid unicode (byte sequence mismatch) detected. This file is not utf-8 encoded.
```

With `encoding = 'latin-1'` the names read correctly (`Zoë Ñúñez`).
Failing is the good outcome; tools that substitute replacement characters corrupt names silently.

### Example 4: the same table in row formats

TPC-H SF1 `lineitem` (6,001,215 rows, 16 columns), sizes measured on disk:

| Format | MB | Size relative to CSV |
| :--- | ---: | ---: |
| CSV | 773.0 | 1.000 |
| CSV, gzip | 224.7 | 0.291 |
| CSV, zstd | 237.4 | 0.307 |
| JSON Lines | 2190.8 | 2.834 |
| Avro, uncompressed | 589.4 | 0.763 |
| Avro, snappy | 320.2 | 0.414 |
| Avro, deflate | 261.6 | 0.338 |
| Parquet, zstd (for comparison) | 148.9 | 0.193 |

CSV, JSON Lines and Parquet were written with DuckDB v2.0.1 `COPY`, Avro with polars 2.2.0 `write_avro`.
JSON Lines was 2.8 times the size of CSV because every record repeats all 16 keys; Avro's binary encoding without names was 24% smaller than CSV uncompressed and 66% smaller with deflate.
Whole-file gzip made CSV 3.4 times smaller but unsplittable, and Parquet with zstd was still 34% smaller than gzipped CSV while remaining splittable and columnar.
[ORC and Format Comparison](04-ORC-and-Format-Comparison.md) has the full table, including read and write costs.

### Example 5: inside an Avro container file

10,000 records written with fastavro 1.14.0, `codec="deflate"`, `sync_interval=64000`:

```text
fastavro 1.14.0 | file bytes: 31281
magic: b'Obj\x01'
metadata keys: ['avro.codec', 'avro.schema'] | codec: deflate
schema stored in file: {"type": "record", "name": "shop.Customer", "fields": [{"name": "id", "type": "int"}, {"name": "name", "type": "string"} ...
blocks: 2 | records per block: [5432, 4568] ...
sync marker occurrences in file: 3 (header + one after each block)
```

The file is self-describing (the full schema is in the header), the writer cut a new block roughly every 64 KB of uncompressed records, and the 16-byte sync marker appears three times: once in the header and once after each block.
A splitter that lands mid-file seeks to the next marker and decodes from there.
Resolution against an evolved reader schema behaved as the specification says: adding `email` with `"default": null` returned `email: None` for the old records, and adding it without a default failed with `SchemaResolutionError: No default value for field email in shop.Customer` (full matrix in [Schema Evolution and Compatibility](14-Schema-Evolution-and-Compatibility.md)).

## Pitfalls

- Letting production loads infer CSV types from a sample, so a late value or a new null marker breaks the job or, worse, coerces silently.
- Treating `03/04/2026` as unambiguous, or letting different loaders guess differently.
- Casting identifiers with leading zeros to integers.
- Validating loads with `count(*)`, which may never parse the columns that are broken.
- Splitting CSV by lines when quoted fields contain newlines.
- Storing JSON numbers that exceed $2^{53}$ (ids, nanosecond timestamps) and reading them as doubles.
- Landing JSON straight into typed tables and losing records when a field changes type upstream; land raw first.
- Writing Avro without a registry or embedded schema, which makes the bytes unreadable.
- Shipping one huge `.csv.gz` and wondering why only one task reads it.

## Interview questions

> [!question]- stor-rowfmt-csv-inference | Why is CSV type inference dangerous in production pipelines?
> It guesses types from a sample, so a value outside the sample, a new null marker or a different date format either fails the load or is silently coerced.
> Declare the schema, date format, null strings and encoding, and send bad rows to a rejects table.

> [!question]- stor-rowfmt-csv-newlines | Why can't you split a large CSV file on newline characters for parallel parsing?
> Quoted fields may contain line breaks, so a newline is not always a record boundary.
> Parsers must track quote state, which is why naive line-based splitting corrupts records.

> [!question]- stor-rowfmt-jsonl-vs-json | Why use JSON Lines instead of a JSON array for large exports?
> Each line is a complete record, so files can be appended, streamed, split and processed in parallel without parsing the whole document.
> A single array must be parsed as one value, which blocks streaming and splitting.

> [!question]- stor-rowfmt-json-cost | What are the main costs of JSON Lines as a storage format?
> It repeats every key in every record and stores numbers as text, so it is several times larger than CSV and far larger than Parquet.
> It also has weak types, so precision and schema drift problems surface only at read time.

> [!question]- stor-rowfmt-avro-container | Describe the layout of an Avro object container file.
> A header with the magic bytes, a metadata map holding the writer schema and codec, and a 16-byte sync marker.
> Then blocks, each with a record count, a byte size, the compressed records and the sync marker.

> [!question]- stor-rowfmt-avro-splittable | Why are Avro files splittable even when compressed?
> Compression is applied per block, and every block ends with the file's sync marker.
> A task starting at any offset scans to the next marker and decodes whole blocks from there.

> [!question]- stor-rowfmt-avro-no-names | Avro records contain no field names. How does a reader decode them?
> With the writer's schema, taken from the file header or from a schema registry by id.
> It then resolves that schema into its own reader schema by field name, using defaults for missing fields.

> [!question]- stor-rowfmt-choose | Which row format would you choose for a Kafka CDC stream, and why?
> Avro (or Protobuf) with a schema registry.
> Payloads are compact and typed, the registry enforces compatible evolution, and consumers can resolve old records with new schemas.

## Further reading

- [RFC 4180](https://www.rfc-editor.org/rfc/rfc4180) and [JSON Lines](https://jsonlines.org/).
- [Apache Avro specification](https://avro.apache.org/docs/++version++/specification/) - object container files and schema resolution.
- DuckDB, [CSV import](https://duckdb.org/docs/2.0/data/csv/overview.html) and its auto-detection and rejects options.
- Martin Kleppmann, "Designing Data-Intensive Applications", O'Reilly, 2017, chapter 4 - JSON, binary encodings and Avro.

## Related in the library

- [CSV Quoting and Edge Cases](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/09-Structured-Data-and-HTTP/CSV-Quoting-and-Edge-Cases.md) - quoting, escaping and encoding pitfalls in depth.
- [jq: Streaming Large Inputs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/09-Structured-Data-and-HTTP/jq-Streaming-Large-Inputs.md) - processing big JSON and JSON Lines on the command line.
- [Streaming Exports and NDJSON for Unbounded Collections](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/05-Pagination-Filtering-and-Query-Patterns/Streaming-Exports-and-NDJSON-for-Unbounded-Collections.md) - NDJSON in API design.
- [The-Data-Scientist: Reading and Writing Data Files](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/01-Reading-and-Writing-Data-Files.md) - pinning schemas when reading CSV and other files in pandas.
