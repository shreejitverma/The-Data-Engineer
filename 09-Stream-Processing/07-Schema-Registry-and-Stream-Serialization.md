---
type: concept
track: [streaming, platform, pipelines]
tier: core
status: solid
prereqs: [kafka-producers-and-consumers, schema-evolution-and-compatibility]
est_hours: 2
aliases: [Schema Registry, Confluent wire format, Subject name strategy, Dead letter queue, Poison pill]
sources: [Confluent Platform documentation - Formats Serializers and Deserializers (wire format and subject name strategies) https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html, Confluent Platform documentation - Schema Evolution and Compatibility https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html, Apache Avro specification 1.12 - Schema Resolution https://avro.apache.org/docs/1.12.0/specification/, Apache Kafka 4.4 documentation - Kafka Connect configs (errors.tolerance and dead letter queue) https://kafka.apache.org/44/configuration/kafka-connect-configs/, Apache Kafka 4.4 documentation - Kafka Streams configs https://kafka.apache.org/44/configuration/kafka-streams-configs/, Kleppmann - Designing Data-Intensive Applications ch. 4, Example executed with uv and fastavro 1.14.0]
---

# Schema Registry and Stream Serialization

A Kafka topic stores bytes, and every consumer must turn those bytes back into records, possibly years after they were written and with code that has changed since.
A schema registry makes that safe: producers register the schema they write with, each message carries a small schema identifier, and the registry refuses schema changes that would break readers.
Format-level evolution rules (how Avro, Protobuf and JSON Schema resolve a writer schema against a reader schema) are covered in [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md), and the encodings themselves in [Data Encoding and Serialization](../01-Foundations/08-Data-Encoding-and-Serialization.md); this note covers the streaming-specific mechanics: the wire format, subjects, per-subject compatibility modes, upgrade order, and what to do with messages that cannot be read.

## TL;DR

- A registry stores versioned schemas under subjects; a message carries only a schema id (Confluent format: magic byte 0, 4-byte big-endian id, then the payload), and readers fetch and cache the writer schema by id.
- The subject name strategy decides which schemas are compatibility-checked together: `TopicNameStrategy` (default) means one evolving schema per topic key or value, while the record-name strategies allow several event types in one topic.
- Compatibility mode is set per subject: `BACKWARD` (the default) lets new readers read old data, so upgrade consumers first; `FORWARD` lets old readers read new data, so upgrade producers first; `FULL` allows either order; `_TRANSITIVE` variants check against all versions, not just the last.
- For long-retention topics and replays, use a transitive mode, because consumers will read data written under every historical version.
- A message that cannot be deserialized or processed is a poison pill; route it to a dead-letter topic with error context instead of blocking the partition or silently skipping it.

## Learning objectives

- Explain how a schema registry stores schemas and how producers and consumers resolve them at runtime.
- Use Avro, Protobuf and JSON Schema with Kafka and choose between them.
- Configure compatibility modes and subject name strategies per subject, and derive the safe deployment order.
- Handle poison messages and dead-letter topics in consumers, Kafka Connect and Kafka Streams.

## Core concepts

### Why streams need a registry

Batch files such as Parquet and Avro container files carry their schema in the file footer or header, so each file is self-describing.
A Kafka message is too small for that: embedding a 1 KB schema in a 100-byte event would multiply storage and bandwidth tenfold.
Without a registry, teams fall back to schemaless JSON and discover breaking changes in production, when a renamed field silently becomes `null` in every downstream table.
A registry gives three things at once: compact messages (an id instead of a schema), a single place where producers and consumers agree on structure, and a gate that rejects incompatible changes before any message is written.
It is the enforcement point for [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).

The best-known implementation is Confluent Schema Registry; Apicurio Registry, Karapace and cloud registries such as AWS Glue Schema Registry implement similar ideas with their own APIs and wire formats, so check compatibility before mixing serializers from different vendors.

### The request path

```mermaid
sequenceDiagram
    participant P as Producer serializer
    participant R as Schema Registry
    participant K as Kafka topic orders
    participant C as Consumer deserializer
    P->>R: register or look up schema under subject orders-value
    R-->>P: schema id 42 (rejects if incompatible with the subject's mode)
    P->>K: [0][00 00 00 2a][Avro bytes]
    C->>K: fetch record
    C->>R: GET schema by id 42 (cached after the first call)
    R-->>C: writer schema v1
    C->>C: resolve writer schema v1 against the reader schema compiled into the consumer
```

- Serializers cache schema ids and deserializers cache schemas by id, so the registry is called once per schema, not once per message; it is still a hard dependency at startup and on every new schema version, so run it highly available.
- By default the serializer auto-registers new schemas (`auto.register.schemas=true`); in production, register schemas from CI and disable auto-registration in producers, so the compatibility check happens in review, not at deploy.
- Deleting a schema whose id still appears in retained messages makes those messages unreadable.

### The wire format

Confluent's default format puts the schema id in a payload prefix:

| Bytes | Content |
| :--- | :--- |
| 0 | magic byte, `0` for the schema-id format |
| 1-4 | schema id, 4-byte big-endian integer |
| 5-x | Protobuf only: message indexes, a zigzag varint array identifying which message type in the schema file was used |
| x+1... | the payload in the schema's binary encoding |

The same framing applies to keys and values, which has a consequence that trips people: a key serialized with a registry serializer includes the schema id, so the same logical key written by a plain string serializer lands in a different partition.
Since Confluent Platform 8.1.1 the serializer can instead put a 16-byte schema GUID in a `__value_schema_id` or `__key_schema_id` header (with format version byte 1) and leave the payload as raw serialized data, which eases migrating existing topics whose readers do not use the registry.

### Choosing a format

| | Avro | Protobuf | JSON Schema |
| :--- | :--- | :--- | :--- |
| Payload | compact binary, no field tags; needs the writer schema to decode | compact binary with field numbers; decodable without the exact writer schema | text JSON, large and slow to parse |
| Evolution model | writer and reader schema resolution by field name, defaults fill gaps | field numbers are the contract; unknown fields are skipped | depends on the content model (`additionalProperties`) and the registry's policy |
| Typical fit | data-platform pipelines, Kafka Connect, lakehouse ingestion | service-to-service events where teams already use gRPC | external producers and gradual migration from schemaless JSON |
| Gotchas | adding a field without a default breaks backward compatibility | never reuse a field number; adding new message types is not forward compatible | closed content models make almost every change incompatible |

Confluent's documentation recommends `BACKWARD_TRANSITIVE` as the best practice for Protobuf, because adding new message types is not forward compatible.
Avro's rules are covered in detail in [Row-Oriented Formats: CSV, JSON and Avro](../05-Storage-and-File-Formats/02-Row-Oriented-Formats-CSV-JSON-and-Avro.md).

### Subjects and subject name strategies

A subject is the named, versioned history of schemas against which compatibility is checked.

| Strategy | Subject for topic `orders`, record `shop.OrderPlaced` | Meaning |
| :--- | :--- | :--- |
| `TopicNameStrategy` (default) | `orders-value` | one evolving schema per topic value (and `orders-key` for the key) |
| `RecordNameStrategy` | `shop.OrderPlaced` | one history per record type, shared across topics |
| `TopicRecordNameStrategy` | `orders-shop.OrderPlaced` | one history per record type per topic |

The default implicitly requires every message in a topic to conform to one schema, so putting `OrderPlaced` and `OrderCancelled` in one topic fails the compatibility check.
That matters because per-entity ordering is often the reason to share a topic: all events for one order must be in one partition.
Use `TopicRecordNameStrategy` (or a Protobuf `oneof` or Avro union wrapper under the default strategy) for multi-event topics, and configure the strategy in every client, since the Confluent docs note that a strategy set on the broker for schema validation does not propagate to clients.

### Compatibility modes and deployment order

| Mode | Guarantee | Checked against | Safe deployment order |
| :--- | :--- | :--- | :--- |
| `BACKWARD` (default) | consumers on the new schema read data written with the previous one | latest version | upgrade consumers, then producers |
| `BACKWARD_TRANSITIVE` | new consumers read data written with any earlier version | all versions | consumers first; safe for replays of the full topic |
| `FORWARD` | consumers on the previous schema read data written with the new one | latest version | upgrade producers, then consumers |
| `FORWARD_TRANSITIVE` | consumers on any earlier schema read new data | all versions | producers first |
| `FULL` | both directions with the previous version | latest version | either order |
| `FULL_TRANSITIVE` | both directions with every version | all versions | either order; the strictest |
| `NONE` | no checks | none | coordinate everything by hand |

For Avro the rules reduce to field defaults: adding an optional field (with a default) or removing an optional field is fully compatible; adding a required field is only forward compatible, and removing a required field only backward compatible.
The transitive question is about history, not just the next deploy.
With `BACKWARD`, versions 1 to 2 and 2 to 3 can each be compatible while 3 cannot read 1: version 2 adds a field with a default, and version 3 removes the default, which is fine for version-2 data that always carries the field but fails on version-1 data that never had it.
A consumer that replays the topic from the beginning then fails on the oldest messages.
Topics with long retention, compacted topics and anything that feeds a Kappa-style replay should use a transitive mode.

### Poison pills and dead-letter topics

A poison pill is a record a consumer cannot handle: bytes that do not match the expected format, an unknown schema id, or a valid record that violates a business rule.
Consumers have only bad options by default: fail and retry forever (the partition is stuck and lag grows), or skip and log (the record is lost unless someone reads logs).
A dead-letter topic is the third option: write the original bytes plus error context to a separate topic, continue, and alert on its rate.

```mermaid
flowchart LR
    T[orders topic] --> D{Deserialize}
    D -->|ok| V{Validate and process}
    D -->|bad bytes or unknown schema id| DLQ[(orders.dlq: original key, value, headers, error class, source partition and offset)]
    V -->|ok| S[(Sink)]
    V -->|transient error: timeout| R[Retry with backoff, then DLQ]
    V -->|permanent error: rule violated| DLQ
    DLQ --> A[Alert on rate, triage, fix, replay into orders]
```

What each layer offers on Kafka 4.4:

| Layer | Mechanism | Default |
| :--- | :--- | :--- |
| Kafka Connect sink connectors | `errors.tolerance=all` plus `errors.deadletterqueue.topic.name`, with `errors.deadletterqueue.context.headers.enable=true` to add `__connect.errors.*` headers | `errors.tolerance=none`: any error fails the task |
| Kafka Streams | `errors.dead.letter.queue.topic.name` used by the default exception handlers; or `deserialization.exception.handler` set to a log-and-continue handler | `LogAndFailExceptionHandler`: the application stops on a bad record |
| Share groups | `REJECT` acknowledgement, and broker-side dead-letter queues for share groups added in Kafka 4.4 (KIP-1191) | redelivery up to the delivery count limit |
| Plain consumers, Flink, Spark | your code: catch, produce to a DLQ topic with context headers, then commit | none |

DLQ design rules:

- Keep the original bytes, not a re-serialized copy, so the record can be replayed exactly.
- Add context: source topic, partition, offset, error class and message, timestamp, and the consumer version.
- Distinguish transient errors (retry with backoff before giving up) from permanent ones (straight to the DLQ).
- Remember that a DLQ breaks per-key ordering: if a later event for the same key succeeds, replaying the earlier one out of order may corrupt state, so for ordered entities consider parking all later events for that key too.
- A DLQ nobody reads is a slower way of dropping data; give it an owner, an alert and a replay tool.

## Worked examples

### Example 1: the wire format and schema resolution, byte by byte

The script frames an Avro record the way the Confluent serializer does (magic byte, big-endian schema id 42, schemaless Avro body), then resolves it against later schema versions with fastavro 1.14.0.

```python
v1 = {"type": "record", "name": "Order", "namespace": "shop", "fields": [
    {"name": "order_id", "type": "long"}, {"name": "amount_cents", "type": "long"}]}
v2 = {... v1 fields ..., {"name": "currency", "type": "string", "default": "USD"}}
v3_bad = {... v1 fields ..., {"name": "channel", "type": "string"}}        # no default

def frame(schema_id, schema, record):
    buf = io.BytesIO()
    buf.write(struct.pack(">bI", 0, schema_id))
    schemaless_writer(buf, schema, record)
    return buf.getvalue()

msg = frame(42, v1, {"order_id": 1001, "amount_cents": 2599})
```

```text
framed bytes: 00 00 00 00 2a d2 0f ce 28
length: 9 = 1 magic + 4 schema id + 4 Avro payload
magic: 0 schema id: 42
v1 data read with v2 reader (BACKWARD): {'order_id': 1001, 'amount_cents': 2599, 'currency': 'USD'}
v2 data read with v1 reader (FORWARD): {'order_id': 1002, 'amount_cents': 1000}
v1 data read with v3 reader (field without default): SchemaResolutionError - No default value for field channel in shop.Order
```

- The whole message is 9 bytes: Avro writes the two longs as zigzag varints (`d2 0f` is 1001, `ce 28` is 2599) with no field names; the same record as compact JSON is 37 bytes.
- Adding `currency` with a default is both backward and forward compatible: new readers fill the default, old readers skip the unknown field.
- Adding `channel` without a default fails backward resolution, which is exactly the change the registry rejects under `BACKWARD`.

### Example 2: evolving a high-traffic topic safely

The `orders-value` subject is on `BACKWARD`; the team wants to rename `amount` to `amount_cents`.

1. A rename is a remove plus an add, which breaks readers unless both sides can resolve it.
   In Avro, add `amount_cents` with a default and give it an alias of `amount` in the reader schema, or run both fields in parallel.
2. Version 2 adds `amount_cents` (default 0) and keeps `amount`, now also with a default of 0; adding defaults and optional fields is fully compatible, so it ships in any order.
3. Producers populate both fields; consumers migrate to `amount_cents`.
4. Once every consumer is on version 2 or later, version 3 removes `amount`; removal is backward compatible, and it is also forward compatible because `amount` has a default that old readers can fill in.
5. Check the transitive view before step 4 if the topic is replayed from the start: a version-3 reader must still read version-1 data, so `amount_cents` needs its default.

The expand-and-contract pattern is the same one used for database migrations; the registry only makes each step checkable.

### Example 3: a sink connector with a dead-letter topic

```properties
# Kafka Connect sink connector, illustrative for Kafka 4.x
name=orders-to-warehouse
connector.class=<your JDBC or warehouse sink connector>
topics=orders
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=https://schema-registry.internal:8081
errors.tolerance=all
errors.deadletterqueue.topic.name=orders.dlq.warehouse
errors.deadletterqueue.topic.replication.factor=3
errors.deadletterqueue.context.headers.enable=true
errors.log.enable=true
```

With these settings a record that fails conversion or a transformation goes to `orders.dlq.warehouse` with `__connect.errors.*` headers naming the stage, class and exception, and the task keeps running.
Pair it with an alert on the DLQ topic's produce rate and a documented replay path.
The connector framework itself is covered in [Debezium and Kafka Connect](../07-Ingestion-and-Integration/04-Debezium-and-Kafka-Connect.md).

## Pitfalls

- Leaving `auto.register.schemas=true` in production producers, so a careless deploy registers a new version, and the compatibility check runs at deploy time instead of in review.
- Using `BACKWARD` on a topic that consumers replay from the beginning, then failing on the oldest messages after a chain of individually compatible changes.
- Upgrading producers first under `BACKWARD`, so old consumers receive data they cannot read.
- Putting several event types in one topic under `TopicNameStrategy` and fighting the compatibility checker.
- Serializing keys with a registry serializer in one service and a plain serializer in another, which sends the same logical key to different partitions.
- Hard-deleting schema versions while messages that reference them are still retained.
- Skipping bad records with a log-and-continue handler and no DLQ, which turns schema bugs into silent data loss.
- Replaying a DLQ without considering per-key ordering.

## Interview questions

> [!question]- stream-sr-wire-format | What does a Confluent-serialized Avro message contain?
> A magic byte 0, a 4-byte big-endian schema id, and the Avro binary payload (plus message indexes for Protobuf).
> The schema itself is not in the message; consumers fetch it by id from the registry and cache it.

> [!question]- stream-sr-backward-order | A subject uses BACKWARD compatibility. Which side do you deploy first and why?
> Consumers first.
> `BACKWARD` guarantees new readers can read data written with the previous schema, not that old readers can read new data.

> [!question]- stream-sr-transitive | Why do long-retention topics need a transitive compatibility mode?
> Non-transitive modes only check each version against the previous one, so a chain of compatible steps can still produce a schema that cannot read the oldest data.
> Consumers that replay the topic from the start read every historical version.

> [!question]- stream-sr-avro-default | Why does adding an Avro field without a default break backward compatibility?
> A new reader resolving old data finds no value for that field in the writer schema and has no default to fill in.
> Resolution fails with an error such as "No default value for field".

> [!question]- stream-sr-subject-strategy | How do you put OrderPlaced and OrderCancelled events in one topic with a registry?
> Use `TopicRecordNameStrategy` or `RecordNameStrategy`, so each event type has its own subject, or wrap them in one union or `oneof` schema under the default strategy.
> The default `TopicNameStrategy` checks every value in the topic against one evolving schema.

> [!question]- stream-sr-registry-outage | What happens to producers and consumers when the schema registry is down?
> Clients that already cached the schemas and ids they need keep working.
> New schema versions cannot be registered, and consumers that meet an unseen schema id fail, so the registry needs high availability.

> [!question]- stream-sr-poison-pill | What are the options when a consumer hits a record it cannot deserialize?
> Fail and block the partition, skip and log, or write the original bytes with error context to a dead-letter topic and continue.
> The DLQ is the only option that neither stops the pipeline nor loses the record, provided someone owns and replays it.

> [!question]- stream-sr-dlq-ordering | What ordering risk does replaying a dead-letter topic create?
> Later events for the same key may already have been processed, so replaying an earlier event applies it out of order.
> For ordered entities, park later events for that key too, or make replays version-aware.

> [!question]- stream-sr-protobuf-indexes | Why does the Confluent Protobuf wire format include message indexes?
> One registered Protobuf schema can define several, possibly nested, message types.
> The indexes identify which message type the payload uses.

## Further reading

- Confluent documentation, [Formats, Serializers and Deserializers](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html) - wire format and subject name strategies.
- Confluent documentation, [Schema Evolution and Compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html).
- Apache Avro specification, [Schema Resolution](https://avro.apache.org/docs/1.12.0/specification/).
- Apache Kafka documentation, [Kafka Connect configs](https://kafka.apache.org/44/configuration/kafka-connect-configs/) for error tolerance and dead-letter queues.
- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 4, "Encoding and Evolution".

## Related in the library

- [CloudEvents 1.0.2 Envelope, Content Modes and Schema Registries](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/CloudEvents-1-0-2-Envelope-Structured-vs-Binary-Content-Modes-and-Schema-Registries.md) - event envelopes and the role of a registry in event APIs.
- [Idempotent Event Consumers, Inbox Pattern and Poison Message DLQs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/Idempotent-Event-Consumers-Inbox-Pattern-and-Poison-Message-DLQs.md) - consumer-side idempotency, poison messages and dead-letter queue design for services.
- [Contract Governance and Central Schema Registries](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/22-API-Governance-at-Organizational-Scale/Contract-Governance-in-Monorepos-vs-Polyrepos-Central-Schema-Registries.md) - organisational governance of schemas across repositories.
