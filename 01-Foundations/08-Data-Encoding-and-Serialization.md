---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 2
aliases: [Serialization, Encoding formats, Mojibake, Schema evolution basics]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 4, Apache Avro 1.12.0 Specification https://avro.apache.org/docs/1.12.0/specification/, Protocol Buffers Language Guide proto3 https://protobuf.dev/programming-guides/proto3/, Protocol Buffers Encoding https://protobuf.dev/programming-guides/encoding/, Apache Thrift IDL https://thrift.apache.org/docs/idl, Apache Thrift Compact Protocol specification https://github.com/apache/thrift/blob/master/doc/specs/thrift-compact-protocol.md, RFC 3629 - UTF-8 https://www.rfc-editor.org/rfc/rfc3629, RFC 8259 - JSON https://www.rfc-editor.org/rfc/rfc8259, Examples executed with CPython 3.14.6 and fastavro 1.14.0 and protobuf 7.36.2 and DuckDB v2.0.1]
---

# Data Encoding and Serialization

## TL;DR

- Bytes have no meaning without a declared encoding: text needs a character encoding (use UTF-8 everywhere and decode strictly), and binary records need the schema that wrote them.
- Mojibake (`cafÃ©`) is UTF-8 decoded as a legacy single-byte encoding; it is reversible only if you catch it before data is re-encoded or lossy-replaced.
- Binary schema formats are smaller and faster to parse than CSV and JSON, but the decisive benefit is a typed schema with defined evolution rules, not raw size: after gzip, CSV can be as small as Avro.
- Avro resolves a writer schema against a reader schema by field name and needs defaults for added fields; Protobuf and Thrift identify fields by number, so numbers must never be reused.
- Money and identifiers do not belong in binary floating point: `DOUBLE` sums are inexact and can differ between runs of the same query, and integers above $2^{53}$ lose precision in a double or in a JSON parser that uses one.
- Multi-byte numbers have a byte order; Protobuf fixed-width fields are little-endian, Avro decimals and network protocols are big-endian, and reading one as the other yields valid-looking garbage.

## Learning objectives

- Explain character encodings, UTF-8 and the bugs that mojibake causes in pipelines.
- Compare text and binary encodings for size, speed and schema support.
- Describe Protocol Buffers, Thrift and Avro and how each handles schema evolution.
- Explain endianness, fixed-point versus floating-point and decimal precision in data exchange.

## Core concepts

### Why encoding is a data engineering problem

Every hop in a pipeline is a boundary where an in-memory value becomes bytes and back: a database export, a Kafka message, a file in object storage, an API response.
Each boundary has to agree on three things: how characters map to bytes, how numbers are laid out, and which fields exist with which types.
When the two sides disagree, the failure is rarely a crash; it is a plausible wrong value that propagates into tables and dashboards.
File-level formats (CSV, JSON, Avro containers, Parquet) are covered in [Row-Oriented Formats: CSV, JSON and Avro](../05-Storage-and-File-Formats/02-Row-Oriented-Formats-CSV-JSON-and-Avro.md) and [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md); this note covers the record-level encoding underneath them.

### Characters, code points and UTF-8

Unicode assigns each character a code point (`é` is U+00E9); an encoding maps code points to bytes.
UTF-8 uses one byte for ASCII and up to four bytes for other code points (RFC 3629), so it is ASCII-compatible, compact for Latin text, and self-synchronising.
Python's text-versus-bytes model and codec machinery are covered in [The Unicode Paradigm Shift](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Volume_02_The_Python_3_Schism/Chapter_07_The_Unicode_Paradigm_Shift/Chapter_07_The_Unicode_Paradigm_Shift.md), and UTF-8 bugs in Unix text tools in [Unicode and UTF-8 in Text Tools](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/07-Regex-and-Text-Processing/Unicode-and-UTF-8-in-Text-Tools.md).

The pipeline failure modes are specific:

- **Mojibake.**
  UTF-8 bytes decoded as Windows-1252 or Latin-1 turn each multi-byte character into two or three wrong characters.
  If the garbled text is then stored as UTF-8, the damage is baked in, and a second round produces double mojibake.
- **Lossy replacement.**
  Decoding with `errors="replace"` or a loader's "ignore bad characters" option swaps undecodable bytes for U+FFFD; the original bytes are gone.
- **Byte-order marks.**
  A UTF-8 BOM (bytes `EF BB BF`) at the start of a CSV becomes part of the first column name, so a lookup for `order_id` fails.
- **Length semantics.**
  `VARCHAR(n)` counts bytes in some systems and characters in others, so a 10-character name with accents can fail to load into a 10-byte column.
- **Normalisation.**
  `é` can be one code point (U+00E9) or two (`e` plus U+0301); they render the same but compare unequal, which breaks joins on names unless both sides are normalised (NFC is the usual choice).

The rule is to decode at the edge with the encoding the producer declared, fail loudly on invalid bytes, quarantine the file, and keep only UTF-8 inside the platform.

### Text versus binary encodings

| Property | CSV | JSON | Avro | Protobuf | Thrift (compact) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Self-describing | header only | field names per record | schema in container file header | no | no |
| Types | none, all strings | string, number, bool, null | rich, with logical types | rich | rich |
| Field identity on the wire | position | name | position in writer schema | field number | field id delta |
| Schema required to read | no | no | writer schema | `.proto` for meaning | IDL for meaning |
| Evolution rules | none | none | reader-writer resolution | field numbers and defaults | field ids and requiredness |
| Typical home | exports, spreadsheets | APIs, logs | Kafka, Hadoop files | RPC, Kafka | RPC (older Hadoop and Meta stacks) |

Text formats win on debuggability and universal tooling; they lose on types (is `00123` a string or a number?), on parsing cost, and on the absence of any evolution contract.
Binary schema formats encode integers as variable-length bytes, omit field names, and carry a schema that both sides can check.
The size difference is real but smaller after compression than people expect, as Example 2 shows.

### How Avro, Protobuf and Thrift evolve

All three let producers and consumers upgrade independently, which is the property streaming pipelines depend on.
They differ in how a reader matches bytes to fields.

```mermaid
flowchart TD
    subgraph Avro
      AB[Bytes: values in writer field order, no tags] --> AR[Resolve writer schema against reader schema by field name]
      AR --> AO[Missing in writer: reader default or error]
      AR --> AX[Missing in reader: skipped]
    end
    subgraph Protobuf and Thrift
      PB[Bytes: tag = field number plus wire type, then value] --> PR[Match field number to reader definition]
      PR --> PU[Unknown number: kept as unknown field]
      PR --> PM[Absent number: type default]
    end
```

**Avro.**
The binary encoding has no tags at all: values follow the writer schema's field order, with `int` and `long` written as zig-zag varints.
The reader must therefore have the exact writer schema, which is why Avro files embed it in the header and Kafka deployments use a schema registry ([Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md)).
Resolution follows the Avro specification: a writer field missing from the reader is ignored; a reader field missing from the writer takes its default, and without a default an error is signalled; `int` promotes to `long`, `float` or `double`, `long` to `float` or `double`, `float` to `double`, and `string` and `bytes` to each other.
Renames are expressed with `aliases` on the reader side.

**Protocol Buffers.**
Each field on the wire carries a tag, `(field_number << 3) | wire_type`, encoded as a varint, followed by the value.
Readers ignore field names entirely, so renaming a field is wire-compatible, and an unknown field number is preserved on parse and re-serialisation in proto3.
The language guide is explicit that field numbers must never be reused, and deleted numbers and names should be `reserved`.
Some type changes are wire-compatible (`int32`, `uint32`, `int64`, `uint64` and `bool`; `string` and `bytes` if the bytes are valid UTF-8), but `sint32` and `sint64` are not compatible with the other integer types because of zig-zag encoding.
The wire format and evolution invariants are covered in depth in [Protobuf Wire Format](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/19-gRPC-and-Protocol-Buffers/Protobuf-Wire-Format-TLV-Tags-Varints-and-ZigZag-Encoding.md) and [Protobuf Schema Evolution](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/19-gRPC-and-Protocol-Buffers/Protobuf-Schema-Evolution-Invariants-Reserved-Tags-and-Unknown-Fields.md).

**Thrift.**
Fields are identified by integer ids in the IDL (`1: i64 order_id`).
The compact protocol writes the difference from the previous field id in the high nibble of a header byte when it is between 1 and 15, and zig-zag varints for `i16`, `i32` and `i64`.
Fields have three requiredness levels: `required`, `optional` and the implicit default.
The Thrift IDL documentation warns that required fields cannot be deprecated, and that removing one or making it optional breaks compatibility between versions; most teams therefore ban `required` entirely.

| Change | Avro | Protobuf | Thrift |
| :--- | :--- | :--- | :--- |
| Add a field | Safe for old readers; new readers need a default to read old data | Safe; old readers keep it as unknown | Safe if optional |
| Remove a field | Safe if readers that still use it have a default | Safe if the number is reserved | Safe if it was not required |
| Rename a field | Reader-side alias | Free on the binary wire; breaks JSON encoding | Free on the binary wire |
| Reuse a number or id | No numbers | Silent corruption | Silent corruption |
| Widen int to long | Promotion allowed | Compatible (`int32` to `int64`) | Not documented as compatible; avoid |

Compatibility modes (backward, forward, full) and how a registry enforces them are owned by [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md).

### Numbers: endianness, floats and decimals

**Endianness** is the order of bytes in a multi-byte number.
x86-64 and the ARM servers in common use run little-endian; network protocols and many binary exchange formats are big-endian.
Formats pin the order so hosts do not have to agree: Protobuf `fixed32`, `fixed64`, `float` and `double` are little-endian, while Avro's `decimal` logical type stores the unscaled integer as big-endian two's complement.
Variable-length integers sidestep endianness by writing seven bits per byte, least significant group first.
Byte order bites when you decode a fixed-width binary layout by hand, such as a vendor file, a market data feed or a raw sensor dump.
Fixed-layout encodings such as SBE and exchange feeds are covered in [CME MDP 3.0 and Simple Binary Encoding](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/14-Low-Latency-Systems/10%20-%20Protocols%20%26%20Codecs/CME%20MDP%203.0%20and%20Simple%20Binary%20Encoding%20SBE.md).

**Binary floating point** (IEEE 754 `float` and `double`) represents numbers as $m \times 2^e$, so most decimal fractions, including 0.1, have no exact representation.
Two consequences matter for data:

- Results depend on operation order, because floating-point addition is not associative.
  A parallel engine adds partial sums in whatever order threads finish, so the same `SUM(double)` can return different last digits on each run, which breaks reconciliation and snapshot tests.
- A double has a 53-bit significand, so integers above $2^{53} = 9{,}007{,}199{,}254{,}740{,}992$ cannot all be represented.
  RFC 8259 notes that JSON numbers are commonly parsed as doubles and only integers within $\pm(2^{53}-1)$ are interoperable, so 64-bit IDs should travel as strings in JSON.

**Fixed-point decimals** store an unscaled integer and a scale: `DECIMAL(18,2)` stores 19.99 as 1999 with scale 2.
Addition is exact and order-independent, which is why money uses `DECIMAL` in SQL, `decimal` logical types in Avro and Parquet, or integer minor units (cents) in APIs.
The cost is a declared precision that can overflow, and slower arithmetic than hardware floats.
Monetary and timestamp contracts at API boundaries are covered in [Monetary Quantities, Timestamps, Timezones and Locale Contracts](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Monetary-Quantities-Timestamps-Timezones-and-Locale-Contracts.md).

## Worked examples

All Python ran on CPython 3.14.6 with fastavro 1.14.0 and protobuf 7.36.2; SQL ran on DuckDB v2.0.1.
Each script was run twice with identical output unless the example says otherwise.

### Example 1: mojibake, strict decoding and the BOM

```python
import csv, io

s = "Zoë's café, São Paulo"
utf8 = s.encode("utf-8")
print("utf-8 bytes      :", len(s), "chars ->", len(utf8), "bytes")
print("decoded as cp1252:", utf8.decode("cp1252"))
twice = utf8.decode("cp1252").encode("utf-8")
print("double-encoded   :", twice.decode("cp1252"))
print("repair one layer :", utf8.decode("cp1252").encode("cp1252").decode("utf-8"))

latin1 = "café".encode("latin-1")
try:
    latin1.decode("utf-8")
except UnicodeDecodeError as e:
    print("strict utf-8     :", e)
print("errors=replace   :", latin1.decode("utf-8", errors="replace"))

bom_file = "﻿order_id,amount\n1,9.99\n".encode("utf-8")
for enc in ("utf-8", "utf-8-sig"):
    header = next(csv.reader(io.StringIO(bom_file.decode(enc))))
    print(f"{enc:<9} header   :", header, "| 'order_id' in header:", "order_id" in header)

for ch in ("A", "é", "€", "\U0001F600"):
    print(f"U+{ord(ch):04X} -> {len(ch.encode('utf-8'))} UTF-8 bytes, {len(ch.encode('utf-16-le'))} UTF-16 bytes")
```

```text
utf-8 bytes      : 21 chars -> 24 bytes
decoded as cp1252: ZoÃ«'s cafÃ©, SÃ£o Paulo
double-encoded   : ZoÃƒÂ«'s cafÃƒÂ©, SÃƒÂ£o Paulo
repair one layer : Zoë's café, São Paulo
strict utf-8     : 'utf-8' codec can't decode byte 0xe9 in position 3: unexpected end of data
errors=replace   : caf�
utf-8     header   : ['﻿order_id', 'amount'] | 'order_id' in header: False
utf-8-sig header   : ['order_id', 'amount'] | 'order_id' in header: True
U+0041 -> 1 UTF-8 bytes, 2 UTF-16 bytes
U+00E9 -> 2 UTF-8 bytes, 2 UTF-16 bytes
U+20AC -> 3 UTF-8 bytes, 2 UTF-16 bytes
U+1F600 -> 4 UTF-8 bytes, 4 UTF-16 bytes
```

The three accented characters each take two bytes, so 21 characters become 24 bytes.
Decoding as Windows-1252 produces the classic `Ã©` pattern; each further round trip adds another layer.
One layer is repairable by reversing the wrong step, which works only while no byte has been replaced.
Strict decoding stops at the Latin-1 byte `0xE9`, which is exactly the signal you want at ingestion; `errors="replace"` silently loses the byte.
The BOM case shows why a CSV loaded with plain `utf-8` reports a missing `order_id` column that is plainly visible in a text editor; `utf-8-sig` strips it.

### Example 2: the same 10,000 records in four encodings

The records have five fields: three 64-bit integers, a status string and a microsecond timestamp.
The Protobuf message type is built at runtime from a descriptor instead of generated by `protoc`, and each message is written with a one-byte length prefix, as a stream of delimited messages would be.
The Avro file uses a fixed sync marker so its bytes are reproducible.

```python
import csv, gzip, io, json, random

import fastavro
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

random.seed(7)
N = 10_000
rows = [
    {
        "order_id": 1_000_000 + i,
        "customer_id": random.randint(1, 50_000),
        "amount_cents": random.randint(100, 500_000),
        "status": random.choice(["complete", "cancelled", "pending"]),
        "created_at_us": 1_767_225_600_000_000 + i * 1_000_000,
    }
    for i in range(N)
]

buf = io.StringIO()
w = csv.DictWriter(buf, fieldnames=list(rows[0]))
w.writeheader()
w.writerows(rows)
csv_b = buf.getvalue().encode()

json_b = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows).encode()

schema = fastavro.parse_schema({
    "type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "long"},
        {"name": "customer_id", "type": "long"},
        {"name": "amount_cents", "type": "long"},
        {"name": "status", "type": "string"},
        {"name": "created_at_us", "type": {"type": "long", "logicalType": "timestamp-micros"}},
    ]})
abuf = io.BytesIO()
fastavro.writer(abuf, schema, rows, codec="null", sync_marker=b"0123456789abcdef")
avro_b = abuf.getvalue()

fdp = descriptor_pb2.FileDescriptorProto(name="order.proto", package="demo", syntax="proto3")
msg = fdp.message_type.add(name="Order")
T = descriptor_pb2.FieldDescriptorProto
for num, (name, typ) in enumerate([("order_id", T.TYPE_INT64), ("customer_id", T.TYPE_INT64),
                                   ("amount_cents", T.TYPE_INT64), ("status", T.TYPE_STRING),
                                   ("created_at_us", T.TYPE_INT64)], start=1):
    msg.field.add(name=name, number=num, type=typ, label=T.LABEL_OPTIONAL)
pool = descriptor_pool.DescriptorPool()
pool.Add(fdp)
Order = message_factory.GetMessageClass(pool.FindMessageTypeByName("demo.Order"))
pb_parts = []
for r in rows:
    body = Order(**r).SerializeToString()
    pb_parts.append(len(body).to_bytes(1, "little") if len(body) < 128 else b"")
    pb_parts.append(body)
pb_b = b"".join(pb_parts)

print(f"{'format':<22}{'bytes':>9}{'bytes/row':>11}{'gzip bytes':>12}")
for name, b in [("CSV with header", csv_b), ("JSON lines", json_b),
                ("Avro container (null)", avro_b), ("Protobuf (delimited)", pb_b)]:
    print(f"{name:<22}{len(b):>9,}{len(b)/N:>11.1f}{len(gzip.compress(b, mtime=0)):>12,}")
print("first JSON row:", json_b.splitlines()[0].decode())
print("first protobuf row hex:", Order(**rows[0]).SerializeToString().hex(" "))
```

```text
format                    bytes  bytes/row  gzip bytes
CSV with header         475,763       47.6     123,376
JSON lines            1,155,707      115.6     140,374
Avro container (null)   259,015       25.9     133,272
Protobuf (delimited)    316,451       31.6     141,966
first JSON row: {"order_id":1000000,"customer_id":21223,"amount_cents":497054,"status":"complete","created_at_us":1767225600000000}
first protobuf row hex: 08 c0 84 3d 10 e7 a5 01 18 9e ab 1e 22 08 63 6f 6d 70 6c 65 74 65 28 80 80 81 b1 84 e9 91 03
```

Uncompressed, JSON is 4.5 times the size of Avro ($1{,}155{,}707 / 259{,}015 = 4.46$) because it repeats every field name in every record.
Protobuf is about 22 percent larger than Avro ($316{,}451 / 259{,}015 = 1.22$) because each field carries a one-byte tag (`08`, `10`, `18`, `22`, `28` are fields 1 to 5) and each message a length prefix, where Avro relies on the schema for field order.
After gzip the ranking changes and CSV is smallest, because repeated names and digits compress well.
The lesson is that size alone rarely justifies a binary format; the schema, the types and the evolution contract do, along with parse speed, which this example does not measure.
For analytics at rest, a columnar format such as Parquet usually beats all four, as covered in [ORC and Format Comparison](../05-Storage-and-File-Formats/04-ORC-and-Format-Comparison.md).

### Example 3: Avro schema resolution

A v1 producer writes one record; readers with five different schemas read the same bytes.

```python
import io
import fastavro

v1 = {"type": "record", "name": "Order", "fields": [
    {"name": "order_id", "type": "int"},
    {"name": "amount_cents", "type": "long"},
    {"name": "status", "type": "string"}]}

buf = io.BytesIO()
fastavro.schemaless_writer(buf, fastavro.parse_schema(v1), {"order_id": 42, "amount_cents": 1999, "status": "complete"})
payload = buf.getvalue()
print("v1 payload:", payload.hex(" "), f"({len(payload)} bytes, no field names or tags)")

readers = {
    "v2 add field with default, widen int->long": {"type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "long"},
        {"name": "amount_cents", "type": "long"},
        {"name": "status", "type": "string"},
        {"name": "currency", "type": "string", "default": "USD"}]},
    "v3 drop status": {"type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "int"},
        {"name": "amount_cents", "type": "long"}]},
    "v4 add field without default": {"type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "int"},
        {"name": "amount_cents", "type": "long"},
        {"name": "status", "type": "string"},
        {"name": "currency", "type": "string"}]},
    "v5 rename status via alias": {"type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "int"},
        {"name": "amount_cents", "type": "long"},
        {"name": "order_status", "type": "string", "aliases": ["status"]}]},
    "v6 narrow long->int": {"type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "int"},
        {"name": "amount_cents", "type": "int"},
        {"name": "status", "type": "string"}]},
}
for label, rs in readers.items():
    try:
        rec = fastavro.schemaless_reader(io.BytesIO(payload), fastavro.parse_schema(v1), fastavro.parse_schema(rs))
        print(f"{label:<44} OK    {rec}")
    except Exception as e:
        print(f"{label:<44} ERROR {type(e).__name__}: {e}")

try:
    print("v1 bytes read as if v4 were the writer:", fastavro.schemaless_reader(io.BytesIO(payload), fastavro.parse_schema(readers["v4 add field without default"]), None))
except Exception as e:
    print("v1 bytes read as if v4 were the writer: ERROR", type(e).__name__, e)
```

```text
v1 payload: 54 9e 1f 10 63 6f 6d 70 6c 65 74 65 (12 bytes, no field names or tags)
v2 add field with default, widen int->long   OK    {'order_id': 42, 'amount_cents': 1999, 'status': 'complete', 'currency': 'USD'}
v3 drop status                               OK    {'order_id': 42, 'amount_cents': 1999}
v4 add field without default                 ERROR SchemaResolutionError: No default value for field currency in Order
v5 rename status via alias                   OK    {'order_id': 42, 'amount_cents': 1999, 'order_status': 'complete'}
v6 narrow long->int                          ERROR SchemaResolutionError: Schema mismatch: long is not int
v1 bytes read as if v4 were the writer: ERROR EOFError
```

The payload is just three values: `54` is 42 zig-zag encoded ($2 \times 42 = 84 = \text{0x54}$), `9e 1f` is 1999 zig-zag encoded as the varint for 3998, and `10` is the string length 8 zig-zag encoded, followed by `complete`.
Every outcome matches the specification: defaults fill added fields, dropped fields are skipped, aliases handle renames, and narrowing or a missing default is rejected.
The last line shows why Avro needs the writer schema: told the wrong writer schema, the reader runs off the end of the bytes.
A mismatch that happens to fit the byte count would instead decode garbage silently.

### Example 4: Protobuf unknown fields and a reused field number

```python
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

T = descriptor_pb2.FieldDescriptorProto


def message_class(file_name: str, fields: list[tuple[str, int, int]]):
    fdp = descriptor_pb2.FileDescriptorProto(name=file_name, package=file_name.split(".")[0], syntax="proto3")
    m = fdp.message_type.add(name="Order")
    for name, number, typ in fields:
        m.field.add(name=name, number=number, type=typ, label=T.LABEL_OPTIONAL)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(fdp)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName(f"{fdp.package}.Order"))


V2 = message_class("v2.proto", [("order_id", 1, T.TYPE_INT64), ("status", 2, T.TYPE_STRING),
                                ("amount_cents", 3, T.TYPE_INT64)])
V1 = message_class("v1.proto", [("order_id", 1, T.TYPE_INT64), ("status", 2, T.TYPE_STRING)])
REUSED = message_class("bad.proto", [("order_id", 1, T.TYPE_INT64), ("status", 2, T.TYPE_STRING),
                                     ("quantity", 3, T.TYPE_INT32)])

wire = V2(order_id=42, status="complete", amount_cents=1999).SerializeToString()
print("v2 bytes:", wire.hex(" "))

old = V1.FromString(wire)  # an old consumer that predates amount_cents
print("v1 reader sees:", old.order_id, old.status, "| unknown bytes kept:", len(old.SerializeToString()) == len(wire))
print("v1 re-serialised then read by v2:", V2.FromString(old.SerializeToString()).amount_cents)

bad = REUSED.FromString(wire)  # field number 3 reused for a different meaning
print("reader with field 3 reused as quantity:", bad.quantity)
```

```text
v2 bytes: 08 2a 12 08 63 6f 6d 70 6c 65 74 65 18 cf 0f
v1 reader sees: 42 complete | unknown bytes kept: True
v1 re-serialised then read by v2: 1999
reader with field 3 reused as quantity: 1999
```

An old consumer that passes messages through (an enrichment service, a mirror) keeps field 3 as an unknown field, so a newer consumer downstream still sees the amount.
A reader that reused number 3 for `quantity` decodes 1999 cents as a quantity of 1999 without any error, because `int64` and `int32` share the varint wire type.
That is the failure `reserved 3;` prevents at compile time.

### Example 5: floats, decimals and big identifiers in SQL

```sql
CREATE TABLE payments AS
SELECT i AS id, 0.10::DOUBLE AS amount_double, 0.10::DECIMAL(18, 2) AS amount_decimal
FROM range(1, 1000001) t(i);
SELECT SUM(amount_double) AS sum_double, SUM(amount_decimal) AS sum_decimal FROM payments;
SET threads = 1;
SELECT SUM(amount_double) AS sum_double_1_thread FROM payments;
```

Five consecutive runs of this script on a multi-core machine returned:

| run | sum_double | sum_decimal | sum_double_1_thread |
| ---: | ---: | ---: | ---: |
| 1 | 99999.9999991058 | 100000.00 | 100000.00000133288 |
| 2 | 99999.99999992973 | 100000.00 | 100000.00000133288 |
| 3 | 99999.99999996058 | 100000.00 | 100000.00000133288 |
| 4 | 99999.99999995396 | 100000.00 | 100000.00000133288 |
| 5 | 99999.99999938629 | 100000.00 | 100000.00000133288 |

The decimal sum is exact every time.
The parallel double sum is wrong in a different way on every run, because threads combine partial sums in a different order; forcing one thread makes it repeatable but still not 100,000.
DuckDB's `fsum` (compensated Kahan summation) returned `100000.0` on three runs, which reduces the error but does not make doubles a money type.

```sql
SELECT 0.1::DOUBLE + 0.2::DOUBLE = 0.3::DOUBLE AS double_point3,
       0.1::DECIMAL(18,2) + 0.2::DECIMAL(18,2) = 0.3::DECIMAL(18,2) AS decimal_point3,
       9007199254740993::BIGINT AS id_bigint,
       9007199254740993::DOUBLE::BIGINT AS id_through_double;
```

| double_point3 | decimal_point3 | id_bigint | id_through_double |
| :--- | :--- | ---: | ---: |
| false | true | 9007199254740993 | 9007199254740992 |

$2^{53} + 1$ does not survive a trip through a double: it comes back as $2^{53}$, so two distinct IDs collide.
This is what happens when a 64-bit ID passes through a JSON parser that stores numbers as doubles.

### Example 6: byte order

```python
import struct, sys

value = 1999
little = struct.pack("<i", value)
big = struct.pack(">i", value)
print("host byte order      :", sys.byteorder)
print("int32 1999 little    :", little.hex(" "))
print("int32 1999 big       :", big.hex(" "))
print("big bytes read little:", struct.unpack("<i", big)[0])
print("float64 0.1 big      :", struct.pack(">d", 0.1).hex(" "))
```

```text
host byte order      : little
int32 1999 little    : cf 07 00 00
int32 1999 big       : 00 00 07 cf
big bytes read little: -821624832
float64 0.1 big      : 3f b9 99 99 99 99 99 9a
```

Reading a big-endian 1999 as little-endian yields $-821{,}624{,}832$: a valid integer, so no parser complains.
The last line shows 0.1 as a double: the repeating `99` pattern is the binary expansion of 1/10 rounded at the 52nd fraction bit.

## Pitfalls

- Opening files without an explicit encoding, so the platform default (which differs between laptops, containers and Windows hosts) decides.
- Loading with "ignore" or "replace" error handling to make a load pass, which destroys the bytes needed to fix the data later.
- Joining on names that differ only by Unicode normalisation or by a BOM in the first header.
- Using JSON for high-volume events without a schema, then discovering that a field changed from number to string months ago.
- Adding a field to an Avro reader schema without a default, which breaks reads of all historical data.
- Reusing or renumbering a Protobuf field number or a Thrift field id; old data decodes into the wrong field silently.
- Marking Thrift fields `required`, which makes them impossible to remove later.
- Storing money as `DOUBLE` or `FLOAT`, then failing reconciliation by fractions of a cent that also change between runs.
- Sending 64-bit IDs as JSON numbers to JavaScript or any double-based parser.
- Hand-decoding a binary file with the host byte order instead of the format's declared order.

## Interview questions

> [!question]- found-encoding-mojibake | A customer name shows up as "cafÃ©" in the warehouse. What happened and can it be fixed?
> UTF-8 bytes were decoded as Windows-1252 or Latin-1 somewhere upstream.
> If no bytes were replaced, encoding back to the wrong charset and decoding as UTF-8 repairs one layer.
> Fix the root cause by decoding with the declared encoding and failing on invalid bytes.

> [!question]- found-encoding-bom | A CSV visibly has an order_id column but the loader says it is missing. What is a likely cause?
> A UTF-8 byte-order mark is glued to the first header name.
> Decode with `utf-8-sig` or strip the BOM at ingestion.

> [!question]- found-encoding-binary-why | If gzip makes CSV about as small as Avro, why use Avro for Kafka events?
> Avro gives a typed schema, defined evolution rules and registry-enforced compatibility.
> It also parses without per-record field names or string-to-number conversion.
> Size is a secondary benefit.

> [!question]- found-encoding-avro-default | Why must a field added to an Avro reader schema have a default?
> Old records were written without that field, so the reader needs a value to fill in.
> Without a default, schema resolution signals an error for every historical record.

> [!question]- found-encoding-avro-writer-schema | Why does an Avro reader need the exact writer schema?
> Avro binary has no tags or field names, only values in the writer's field order.
> The reader resolves the writer schema against its own schema to know which bytes belong to which field.

> [!question]- found-encoding-protobuf-reuse | What happens if a Protobuf field number is reused for a new field of a compatible wire type?
> Old messages decode silently into the new field, such as an amount becoming a quantity.
> Mark deleted numbers and names `reserved` so the compiler rejects reuse.

> [!question]- found-encoding-thrift-required | Why do many teams forbid `required` in Thrift IDL?
> A required field must always be present, so it can never be removed or made optional without breaking compatibility between versions.

> [!question]- found-encoding-float-sum | Why can SUM over a DOUBLE column return different values on two runs of the same query?
> Floating-point addition is not associative.
> A parallel engine combines partial sums in a nondeterministic order, so rounding differs; use DECIMAL or integer cents for money.

> [!question]- found-encoding-json-bigint | A 64-bit order ID loses its last digit after passing through a JSON API. Why?
> The consumer parses JSON numbers as IEEE doubles, which represent integers exactly only up to $2^{53}$.
> Send 64-bit IDs as strings.

> [!question]- found-encoding-endianness | You read a vendor's binary file and get huge or negative integers where small positive ones are expected. What is the first thing to check?
> Byte order.
> A big-endian 1999 read as little-endian is -821,624,832, which is a valid integer, so nothing errors.

## Further reading

- Martin Kleppmann, Designing Data-Intensive Applications, chapter 4 "Encoding and Evolution" - the classic comparison of JSON, Thrift, Protobuf and Avro.
- [Apache Avro 1.12.0 Specification](https://avro.apache.org/docs/1.12.0/specification/) - binary encoding, schema resolution and logical types.
- [Protocol Buffers Language Guide (proto3)](https://protobuf.dev/programming-guides/proto3/) and [Encoding](https://protobuf.dev/programming-guides/encoding/) - field numbers, compatible changes and the wire format.
- [Apache Thrift IDL](https://thrift.apache.org/docs/idl) and the [Compact Protocol specification](https://github.com/apache/thrift/blob/master/doc/specs/thrift-compact-protocol.md).
- [RFC 3629](https://www.rfc-editor.org/rfc/rfc3629) (UTF-8) and [RFC 8259](https://www.rfc-editor.org/rfc/rfc8259) (JSON, including number interoperability).
- [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) and [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) - where these rules are enforced in practice.

## Related in the library

- [Protobuf Wire Format: TLV Tags, Varints and ZigZag Encoding](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/19-gRPC-and-Protocol-Buffers/Protobuf-Wire-Format-TLV-Tags-Varints-and-ZigZag-Encoding.md) - the Protobuf wire format byte by byte.
- [Protobuf Schema Evolution: Reserved Tags and Unknown Fields](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/19-gRPC-and-Protocol-Buffers/Protobuf-Schema-Evolution-Invariants-Reserved-Tags-and-Unknown-Fields.md) - Protobuf evolution invariants in depth.
- [gRPC and Protocol Buffers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/04-APIs-and-Protocols/gRPC-and-Protocol-Buffers.md) - Protobuf in RPC system design.
- [Unicode and UTF-8 in Text Tools](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/07-Regex-and-Text-Processing/Unicode-and-UTF-8-in-Text-Tools.md) - UTF-8 bugs in shell pipelines.
- [The Unicode Paradigm Shift](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Volume_02_The_Python_3_Schism/Chapter_07_The_Unicode_Paradigm_Shift/Chapter_07_The_Unicode_Paradigm_Shift.md) - text versus bytes and codecs in Python.
- [Monetary Quantities, Timestamps, Timezones and Locale Contracts](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Monetary-Quantities-Timestamps-Timezones-and-Locale-Contracts.md) - decimal and money contracts at API boundaries.
- [CME MDP 3.0 and Simple Binary Encoding](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/14-Low-Latency-Systems/10%20-%20Protocols%20%26%20Codecs/CME%20MDP%203.0%20and%20Simple%20Binary%20Encoding%20SBE.md) - fixed-layout binary encoding for low latency.
- [Market Data Feed Handlers and Protocols](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/08-Market-Data-Feed-Handlers-and-Protocols.md) - applied in finance: decoding ITCH, FIX, FAST and SBE byte streams.
