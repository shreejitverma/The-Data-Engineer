---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [row-oriented-formats-csv-json-and-avro, open-table-formats]
est_hours: 2
aliases: [Schema evolution, Backward compatibility, Forward compatibility, Schema compatibility]
sources: [Apache Avro Specification - Schema Resolution https://avro.apache.org/docs/++version++/specification/, Confluent Schema Registry - Schema Evolution and Compatibility https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html, Apache Iceberg Table Spec - Schema Evolution https://iceberg.apache.org/spec/, Delta Transaction Log Protocol - Column Mapping and Type Widening https://github.com/delta-io/delta/blob/master/PROTOCOL.md, Delta Lake documentation - Type widening https://docs.delta.io/latest/delta-type-widening.html, Kleppmann - Designing Data-Intensive Applications ch. 4, Examples executed with fastavro 1.14.0 and pyiceberg 0.12.0 and deltalake 1.7.0]
---

# Schema Evolution and Compatibility

## TL;DR

- Backward compatible means readers using the new schema can read data written with the old one; forward compatible means readers using the old schema can read data written with the new one; full means both.
- The direction decides deployment order: under backward compatibility upgrade consumers first, under forward compatibility upgrade producers first, under full either order works.
- In Avro, adding or removing a field is safe only if the field has a default; renames need aliases; numeric types may only widen.
- Table formats evolve by column identity, not name: Iceberg field ids and Delta column mapping make add, drop, rename and reorder metadata-only and stop dropped columns from resurrecting.
- Breaking changes (narrowing types, changing meaning, making a field required) need a new versioned field or table, a dual-write or backfill period, and a cut-over, not an in-place edit.

## Learning objectives

- Define backward, forward and full compatibility, and their transitive variants.
- Apply Avro and Protobuf evolution rules.
- Evolve table schemas safely in Iceberg and Delta.
- Handle breaking changes with versioning and migration plans.

## Core concepts

### Why compatibility is a data-engineering problem

A schema change in a service is deployed once; in a data platform, data written under every past schema version still exists, in Kafka topics, landing files and table snapshots, and producers and consumers upgrade at different times.
So the question is never "is the new schema good" but "can every reader that will meet this data still read it, and can every writer still write".
The general taxonomy (wire, source and semantic compatibility), Protobuf's tag rules and API-level tolerant readers are covered in The-Distinguished-Engineer's [Compatibility Taxonomy](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Compatibility-Taxonomy-Wire-Source-and-Semantic-Compatibility-AIP-180.md) and [Protobuf Schema Evolution](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/19-gRPC-and-Protocol-Buffers/Protobuf-Schema-Evolution-Invariants-Reserved-Tags-and-Unknown-Fields.md); this note covers Avro, schema registries and table formats.

### The directions

```mermaid
flowchart LR
    subgraph Backward[Backward: new reader, old data]
      O1[Data written with v1] --> R2[Consumer on v2]
    end
    subgraph Forward[Forward: old reader, new data]
      N2[Data written with v2] --> R1[Consumer on v1]
    end
    Backward --> UC[Upgrade consumers first]
    Forward --> UP[Upgrade producers first]
```

Confluent Schema Registry, the reference implementation for Kafka pipelines, defines seven modes; `BACKWARD` is the default:

| Mode | Changes allowed | Checked against | Upgrade first |
| :--- | :--- | :--- | :--- |
| `BACKWARD` | delete fields, add optional fields | latest version | consumers |
| `BACKWARD_TRANSITIVE` | same | all previous versions | consumers |
| `FORWARD` | add fields, delete optional fields | latest version | producers |
| `FORWARD_TRANSITIVE` | same | all previous versions | producers |
| `FULL` | add or delete optional fields only | latest version | either |
| `FULL_TRANSITIVE` | same | all previous versions | either |
| `NONE` | anything | not checked | no guarantee |

Transitive modes matter whenever old data is replayed: a topic with long retention, a table backfill or a consumer rewinding to the beginning will meet version 1 data with a version 5 reader, and non-transitive checks only guarantee version 4 to version 5.
For Protobuf, Confluent recommends `BACKWARD_TRANSITIVE` because adding new message types is not forward compatible.
Registry operations, subject naming strategies and the wire format are in [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md).

### Avro schema resolution

Avro never stores field names or tags in each record; a reader needs the exact writer schema to parse the bytes, which is why Avro files embed it and Kafka messages carry a registry id.
The reader then resolves the writer schema into its own reader schema, per the Avro specification:

- Fields are matched by name, in any order.
- A writer field missing from the reader schema is skipped.
- A reader field missing from the writer schema takes the reader's default; with no default it is an error.
- Types must match, or the writer type must promote: `int` to `long`, `float` or `double`; `long` to `float` or `double`; `float` to `double`; `string` to and from `bytes`.
- Enums: an unknown writer symbol uses the reader enum's default, otherwise it is an error.
- Records must have the same unqualified name, unless the reader declares the old name as an alias; field renames work the same way through field aliases.

From these rules follow the compatibility rules: adding a field with a default and removing a field that had a default are full-compatible; adding a field without a default is forward-only (old readers ignore it, new readers cannot read old data); removing a field without a default is backward-only.
Avro has no `optional` keyword, so "optional" means a union with `null` first and `"default": null`.

### Protobuf and JSON Schema in one paragraph each

Protobuf identifies fields by tag number, so names can change freely, tags must never be reused (mark them `reserved`), and every field in proto3 is optional with a zero default, which makes most additions and removals compatible but makes "missing" and "zero" indistinguishable without `optional` presence tracking.
JSON Schema compatibility depends on whether the content model is open (`additionalProperties` true) or closed; adding a property to a closed model breaks old readers, and the registry checks differ by policy, so JSON events need explicit rules in the data contract (see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md)).

### Table schema evolution: identity beats names

Files on disk outlive the table's current schema, so a table format must map each column in an old file to the current schema.
Mapping by name breaks on rename (old files have the old name) and on drop-then-re-add (old values reappear under the new column); mapping by position breaks on reorder.
Both Iceberg and Delta map by a stable column identity:

| | Apache Iceberg | Delta Lake |
| :--- | :--- | :--- |
| Column identity | integer field id on every column, stored in data files | column mapping (`delta.columnMapping.mode` = `name` or `id`): physical name and id per column |
| Add column | metadata-only; required columns need a v3 `initial-default` | metadata-only; `mergeSchema` or `ALTER TABLE ADD COLUMNS` |
| Drop or rename | metadata-only | needs column mapping; without it rename and drop are not supported |
| Reorder | metadata-only | metadata-only |
| Type changes | `int` to `long`, `float` to `double`, decimal precision up; v3 adds `date` to `timestamp` or `timestamp_ns` and `unknown` to any | with `typeWidening` (Delta 4.0 and later): byte to short to int to long, float to double, byte or short or int to double, any integer to decimal, date to timestamp without time zone, decimal precision and scale up; not long to double, which would lose precision |
| Re-added column with an old name | new field id, old values stay hidden | new physical name, old values stay hidden |

Both reject narrowing or arbitrary type changes, because old files cannot be reinterpreted; those need a rewrite.
Enabling column mapping or type widening upgrades the Delta protocol, so older readers lose access, a compatibility event of its own (see [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md)).
Iceberg's rules are in [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md).

### Schema-on-write enforcement versus schema evolution

Table formats enforce the schema on write: a batch with an unexpected column or type is rejected unless the writer explicitly asks for evolution (`mergeSchema` in Delta Spark, `schema_mode="merge"` in delta-rs, `mergeSchema` with `write.spark.accept-any-schema` in Iceberg Spark).
Turning on automatic merging everywhere converts every upstream typo into a permanent column, so evolve deliberately: let ingestion land raw data permissively in bronze, and evolve curated tables through reviewed changes.

### Breaking changes: the expand and contract playbook

```mermaid
flowchart LR
    A[Expand: add new field or table version alongside the old] --> B[Dual write or backfill the new field]
    B --> C[Migrate consumers to the new field, one by one]
    C --> D[Verify no reads of the old field: query logs, lineage]
    D --> E[Contract: stop writing, then drop the old field after retention]
```

A breaking change, such as changing `amount` from dollars to cents, narrowing a type or splitting a field, is executed as a sequence of compatible changes:

1. **Expand.**
   Add `amount_cents` (or a new topic or table `orders_v2`) next to the old field, compatible under the current mode.
2. **Migrate.**
   Producers write both; a backfill fills history; consumers switch one at a time, tracked through lineage and query logs.
3. **Contract.**
   After every consumer moved and replayable data has aged out, stop writing the old field, then drop it (in Iceberg or Delta with column mapping, a metadata-only change).

Semantic changes with no schema change at all (same type, different meaning) are the most dangerous; registries cannot detect them, which is why data contracts version semantics, not just types.
The general migration pattern is in The-Distinguished-Engineer's [Schema Evolution and Migration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Schema-Evolution-and-Migration.md).

## Worked examples

All examples ran on the Apple M3 Pro machine used throughout this section.

### Example 1: Avro resolution, change by change

Data written with schema v1 (`fastavro` 1.14.0):

```json
{"type": "record", "name": "Customer", "namespace": "shop", "fields": [
  {"name": "id", "type": "int"},
  {"name": "name", "type": "string"},
  {"name": "tier", "type": {"type": "enum", "name": "Tier", "symbols": ["FREE", "PRO", "ENTERPRISE"]}}]}
```

Each row is a different reader schema applied to that data with `fastavro.reader(buf, reader_schema=...)`:

| Reader schema change | Result | Compatibility of the change |
| :--- | :--- | :--- |
| add `email` as `["null", "string"]` with `"default": null` | OK, `email: None` | full |
| add `email` as `string`, no default | `SchemaResolutionError: No default value for field email in shop.Customer` | forward only |
| drop `name` | OK, `name` skipped | full if `name` had a default, else backward only |
| `id` from `int` to `long` | OK | backward (widening) |
| `id` from `int` to `string` | `SchemaResolutionError: Schema mismatch: int is not string` | breaking |
| rename `name` to `full_name`, no alias | `SchemaResolutionError: No default value for field full_name in shop.Customer` | breaking |
| rename `name` to `full_name` with `"aliases": ["name"]` | OK, `full_name: 'cust0'` | backward |
| remove enum symbol `ENTERPRISE`, reader enum `"default": "FREE"` | OK, `tier: 'FREE'` | full, with silent value change on backward reads |
| remove enum symbol, no enum default | `SchemaResolutionError: ENTERPRISE not found in reader symbol list shop.Tier` | forward only |
| rename record `Customer` to `Client` | `SchemaResolutionError: Schema mismatch` | breaking without an alias |

The enum-default row is legal and still dangerous: every `ENTERPRISE` customer silently became `FREE` for that reader.
Removing a symbol is forward compatible with or without the default, because every symbol the new writer can emit exists in the old reader's enum; the v1 schema reads records written with the two-symbol schema unchanged.

### Example 2: Iceberg accepts widening and identity-safe changes only

pyiceberg 0.12.0 on a table with `id int` (required), `price float`, `sku string` and two rows:

```text
int -> long: OK
float -> double: OK
string -> int: ValidationError: Cannot change column type: sku: string -> int
add required column: ValueError: Incompatible change: cannot add required column: region
add optional column: OK
drop sku then re-add sku: OK
re-add sku: OK
table {
  1: id: required long
  2: price: optional double
  4: region: optional string
  5: sku: optional string
}
[{'id': 1, 'price': 1.5, 'region': None, 'sku': None}, {'id': 2, 'price': 2.5, 'region': None, 'sku': None}]
```

The re-added `sku` got field id 5, so the old values `'a'` and `'b'`, still physically present under field id 3 in the data file, are not shown.
A table format that resolved by name would have resurrected them.
Adding a required column was refused because existing rows have no value; format v3's `initial-default` is the mechanism that would allow it.

### Example 3: Delta enforces on write unless asked to merge

deltalake 1.7.0 on a table with `id int32` and `sku string`:

```text
append with extra column: SchemaMismatchError: Cannot cast schema, number of fields does not match: 3 vs 2
append with extra column, schema_mode=merge: OK, version 1
append missing column: SchemaMismatchError: Cannot cast schema, number of fields does not match: 2 vs 3
append id as string: OK, version 2
append id as non-numeric string: Exception: Cast error: Cannot cast string 'x7' to value of Int32 type
append id as int64 beyond int32: Exception: Cast error: Can't cast value 1099511627776 to type Int32
```

The unexpected `region` column was rejected until the writer opted in with `schema_mode="merge"`.
The string `"5"` was silently cast to the table's `int32`, while `"x7"` and an out-of-range `int64` failed: delta-rs casts when the value fits, so type mismatches upstream can pass unnoticed until a bad value arrives.
Writers differ here (Delta Spark, delta-rs and other engines apply their own casting rules), which is one more reason to validate types in the ingestion layer.

### Example 4: registry check before deploying (illustrative, not run)

Confluent Schema Registry REST API; shown without output because it needs a running registry.

```bash
curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data @customer-v2.json \
  http://registry:8081/compatibility/subjects/customers-value/versions/latest
# {"is_compatible": false} blocks the deploy in CI
curl -s -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "BACKWARD_TRANSITIVE"}' \
  http://registry:8081/config/customers-value
```

Run the compatibility check in CI against `latest` (or every version for transitive modes) so an incompatible schema fails the build, not the consumers.

## Pitfalls

- Using non-transitive modes on topics or tables that are replayed from the beginning.
- Adding Avro fields without defaults, which breaks every reader of old data on the new schema.
- Reusing a removed field's name or Protobuf tag with a different meaning.
- Relying on enum defaults or zero values that silently change meaning (Example 1).
- Turning on automatic schema merge for curated tables, so upstream typos become permanent columns.
- Renaming or dropping Delta columns without column mapping, or enabling column mapping without checking every reader supports it.
- Treating a unit or semantic change as non-breaking because the type did not change.
- Evolving a table schema without updating downstream models, contracts and tests in the same change.

## Interview questions

> [!question]- stor-schemaevo-directions | Define backward and forward compatibility and say which side to upgrade first for each.
> Backward: readers on the new schema can read data written with the old one, so upgrade consumers first.
> Forward: readers on the old schema can read data written with the new one, so upgrade producers first.
> Full is both, so either side can go first.

> [!question]- stor-schemaevo-transitive | When do you need a transitive compatibility mode?
> Whenever a reader can meet data written with any older schema, such as replaying a long-retention topic or backfilling a table.
> Non-transitive modes only check against the latest version, so version 1 to version 5 can still be incompatible.

> [!question]- stor-schemaevo-avro-add-field | Why must a new Avro field have a default?
> A reader on the new schema reading old data finds the field missing from the writer schema and fills it from the default.
> Without a default resolution fails, so the change is not backward compatible.

> [!question]- stor-schemaevo-avro-rename | How do you rename a field in Avro without breaking readers?
> Add the old name to the new field's `aliases`, so resolution matches the writer's old name to the new field.
> Without an alias the old field is skipped and the new one has no value.

> [!question]- stor-schemaevo-field-ids | Why do Iceberg and Delta track columns by id rather than name?
> Old data files keep old names and positions.
> Ids let rename, reorder and drop be metadata-only and prevent a re-added column from showing a dropped column's old values.

> [!question]- stor-schemaevo-type-change | A team wants to change a column from string to int in an Iceberg table. What do you tell them?
> Iceberg allows only safe widenings, so string to int is rejected because old files cannot be reinterpreted.
> Add a new int column, backfill and dual-write it, migrate readers, then drop the old column.

> [!question]- stor-schemaevo-breaking-change | How do you ship a breaking change such as dollars to cents?
> Expand and contract: add a new field or version beside the old, dual-write and backfill, migrate consumers one by one, then stop writing and drop the old field after retention.
> Never change the meaning of an existing field in place.

> [!question]- stor-schemaevo-merge-schema | Why not enable automatic schema merging on every table write?
> Every upstream mistake, such as a misspelled column or a wrong type, becomes a permanent schema change that downstream jobs must handle.
> Land raw data permissively and evolve curated tables through reviewed changes.

## Further reading

- Martin Kleppmann, "Designing Data-Intensive Applications", O'Reilly, 2017, chapter 4 - encoding and evolution across Avro, Thrift and Protocol Buffers.
- [Apache Avro specification](https://avro.apache.org/docs/++version++/specification/) - schema resolution and aliases.
- [Confluent Schema Registry - schema evolution and compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html).
- [Iceberg spec - schema evolution](https://iceberg.apache.org/spec/) and [Delta protocol - column mapping and type widening](https://github.com/delta-io/delta/blob/master/PROTOCOL.md).
- [Row-Oriented Formats: CSV, JSON and Avro](02-Row-Oriented-Formats-CSV-JSON-and-Avro.md) for Avro container files.

## Related in the library

- [Compatibility Taxonomy: Wire, Source and Semantic Compatibility (AIP-180)](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Compatibility-Taxonomy-Wire-Source-and-Semantic-Compatibility-AIP-180.md) - the general compatibility vocabulary.
- [Protobuf Schema Evolution: Reserved Tags and Unknown Fields](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/19-gRPC-and-Protocol-Buffers/Protobuf-Schema-Evolution-Invariants-Reserved-Tags-and-Unknown-Fields.md) - Protobuf tag and field rules in depth.
- [Additive Schema Evolution and Tolerant Reader Patterns](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Additive-Schema-Evolution-and-Tolerant-Reader-Patterns.md) - API-side additive change and tolerant readers.
- [Breaking-Change Detection and Semantic OpenAPI Diffing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/08-OpenAPI-JSON-Schema-and-Contracts/Breaking-Change-Detection-and-Semantic-OpenAPI-Diffing.md) - automated breaking-change gates for APIs.
- [Schema Evolution and Migration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Schema-Evolution-and-Migration.md) - expand and contract migrations.
- [gRPC and Protocol Buffers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/04-APIs-and-Protocols/gRPC-and-Protocol-Buffers.md) - Protobuf field-number rules in system design.
