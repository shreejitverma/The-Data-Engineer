---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [how-a-database-works, lsm-tree-storage-engines]
est_hours: 2.5
aliases: [NoSQL, Key-value store, Wide-column store, Document database, DynamoDB export, Change streams]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 2 and 11, DeCandia et al. - Dynamo Amazon's Highly Available Key-value Store (SOSP 2007), Lakshman and Malik - Cassandra A Decentralized Structured Storage System (2010), AWS documentation - DynamoDB data export to Amazon S3 https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/S3DataExport.HowItWorks.html, AWS documentation - Requesting a table export in DynamoDB https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/S3DataExport_Requesting.html, AWS documentation - Change data capture with Amazon DynamoDB https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/streamsmain.html, Apache Cassandra 5.0 documentation - Change Data Capture https://cassandra.apache.org/doc/latest/cassandra/managing/operating/cdc.html, Spark Cassandra Connector FAQ https://github.com/apache/cassandra-spark-connector/blob/trunk/doc/FAQ.md, Spark Cassandra Connector configuration reference https://github.com/apache/cassandra-spark-connector/blob/trunk/doc/reference.md, MongoDB 9.0 manual - Change Streams https://www.mongodb.com/docs/manual/changeStreams/, Examples executed on DuckDB v2.0.1]
---

# NoSQL Databases for Data Engineers

## TL;DR

- Key-value, wide-column and document stores are designed for known access patterns at scale: each query reads one partition by key, so they are fast and horizontally scalable but cannot scan, join or aggregate efficiently.
- A data engineer's job with them is extraction, not modeling: get a consistent snapshot plus a change stream out without hurting production, and land the data without losing its nested structure.
- Use the database's native export and change feed instead of scanning: DynamoDB export to S3 plus DynamoDB Streams or Kinesis, MongoDB change streams with resume tokens, Cassandra CDC or token-range scans from a replica datacenter.
- Every change feed has a retention window (24 hours for DynamoDB Streams, the oplog window for MongoDB, disk space for Cassandra CDC), so a consumer outage longer than the window forces a re-snapshot.
- Land raw documents first, keep them, and derive typed and flattened tables from them, because schemaless sources drift: the same field can arrive as a number in one document and a string in the next.
- Running analytics on the operational NoSQL store, with scans, secondary indexes and application-side joins, is a misuse that costs money, throttles production and still answers slowly.

## Learning objectives

- Classify key-value, wide-column and document stores by access pattern and consistency.
- Extract data from DynamoDB, Cassandra and MongoDB for analytics, including their change streams.
- Preserve nested and schemaless structure when landing NoSQL data in a warehouse or lake.
- Recognize when an operational NoSQL store is misused as an analytics store.

## Core concepts

### The three families in one table

The internals of these systems are covered in depth elsewhere in the library (see Related in the library); the summary below is what an engineer extracting from them must know.

| Family | Examples | Data model | Primary access | Consistency | Storage engine |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Key-value | DynamoDB, Redis, Riak, FoundationDB | Opaque or lightly typed value under a key; DynamoDB adds a sort key per partition | Get, put and range by sort key within a partition | DynamoDB: eventually consistent reads by default, strongly consistent on request within a region | DynamoDB: managed, partitioned and replicated; Redis: in memory |
| Wide-column | Cassandra, ScyllaDB, HBase, Bigtable | Rows grouped in partitions; columns sorted by clustering key inside a partition | Read one partition or a slice of it | Tunable per query in Cassandra (`ONE`, `QUORUM`, `ALL`); strong per row in Bigtable and HBase | LSM trees |
| Document | MongoDB, Couchbase, Firestore, Cosmos DB | JSON-like documents with nested objects and arrays | By `_id` or secondary indexes, aggregation pipelines | MongoDB: tunable read and write concerns on a replica set | MongoDB: WiredTiger B-trees |

All three trade query flexibility for predictable latency at scale.
Their schemas are designed backwards from the queries, often with one table holding several entity types (DynamoDB single-table design) and data duplicated across partitions; that modeling discipline is the subject of [Access-Pattern-Driven NoSQL Modeling](../04-Data-Modeling/12-Access-Pattern-Driven-NoSQL-Modeling.md).
Wide-column stores and most key-value stores are built on [LSM trees](03-LSM-Tree-Storage-Engines.md), which is why deletes are tombstones and full scans fight compaction for I/O.

### Why extraction is the hard part

Analytics needs every row, joined with other sources, with history.
NoSQL stores are built to serve one partition at a time, which makes naive extraction harmful:

- A full `Scan` of a DynamoDB table consumes read capacity proportional to the bytes read, competes with production traffic and is billed for every item.
- A full-table `SELECT` in Cassandra fans out to every node, reads through tombstones and can time out or starve the read path.
- A `find({})` against a MongoDB primary pulls the whole working set through the WiredTiger cache and evicts the application's hot documents.
- None of them gives you a consistent point-in-time snapshot of the whole dataset by default.

The answer in every case is the same two-part pattern used for relational CDC in [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md): one consistent bulk snapshot from a source that does not hurt production, plus a change feed starting at or before the snapshot's point in time, applied idempotently.

```mermaid
flowchart LR
    subgraph SRC[Operational NoSQL store]
        T[(Table or collection)]
        F[Change feed: Streams, change stream, CDC log]
    end
    T -->|native export or replica scan| SNAP[Bulk snapshot in object storage]
    F -->|consumer with checkpoint| CH[Change events in Kafka or object storage]
    SNAP --> BR[(Bronze: raw documents, unchanged)]
    CH --> BR
    BR --> SI[(Silver: typed, flattened, deduplicated by key and version)]
    SI --> GO[(Gold: models and marts)]
```

### DynamoDB

**Bulk snapshot: export to S3.**
DynamoDB can export a full table snapshot from any point in time within the point-in-time recovery (PITR) window to S3, so PITR must be enabled.
Exports run asynchronously, do not consume read capacity units and do not affect table performance; output is DynamoDB JSON or Amazon Ion.
Full exports are billed by table size at the chosen point in time.

**Incremental export.**
An incremental export writes the items changed, updated or deleted during a period of at least 15 minutes and at most 24 hours, within the PITR window.
Output is compacted to the final state of each item in the period, with a choice of new and old images or new images only.
Exports are not transactionally consistent: a transaction can be split across two contiguous exports, though it is complete once both are applied.
Chaining incremental exports every hour or day is the simplest low-cost CDC for DynamoDB when minutes of latency are acceptable.

**Streaming: DynamoDB Streams or Kinesis Data Streams.**

| Property | DynamoDB Streams | Kinesis Data Streams for DynamoDB |
| :--- | :--- | :--- |
| Retention | 24 hours | Up to 1 year |
| Ordering | Per item, in modification order | Use the record timestamp to reconstruct order |
| Duplicates | None | Occasional duplicates |
| Consumers per shard | Up to 2 simultaneous | Up to 5, or 20 with enhanced fan-out |
| Typical consumers | Lambda, the Kinesis adapter | Lambda, Firehose, Managed Flink, Glue streaming |

DynamoDB Streams' 24-hour retention is the critical operational number: a consumer that is down for a day has lost changes and must re-snapshot.
Kinesis trades stricter guarantees for longer retention and more consumers, so its consumer must deduplicate.

**Landing DynamoDB data.**
Export records wrap every attribute in a type descriptor (`{"S": "..."}`, `{"N": "12.5"}`, `{"SS": [...]}`), numbers arrive as strings to preserve precision, and a single-table design mixes several entity types distinguished by key prefixes.
The silver layer splits entities by key pattern and unwraps type descriptors, as Example 2 shows.

### Cassandra

**Bulk snapshot: token-range scans.**
The Spark Cassandra Connector splits a table into Spark partitions along token ranges, sized from `system.size_estimates` by `spark.cassandra.input.split.sizeInMB` (512 MB by default; older releases called it `spark.cassandra.input.split.size_in_mb` with a 64 MB default), and each task reads whole Cassandra partitions.
Point the job at a dedicated analytics datacenter or replicas with `LOCAL_ONE` reads so the scan does not compete with the serving datacenter.
Alternatives are reading SSTable snapshots directly (taken with `nodetool snapshot`) with bulk-reader tools, which avoids the read path entirely but must reconcile the replication factor's duplicate copies and tombstones.

**Change data capture.**
Cassandra's CDC is file-based: with `cdc_enabled: true` in `cassandra.yaml` and `cdc = true` on a table, commit log segments containing that table's writes are hard-linked into `cdc_raw_directory`, with a `_cdc.idx` file recording how far the segment is durably written.
A consumer such as the Debezium Cassandra connector must run on every node, parse segments and delete them.
Two properties make this harder than relational CDC:

- `cdc_total_space` caps the space (by default the smaller of 4096 MiB or one-eighth of the volume); when it fills because no consumer is draining it, writes to CDC-enabled tables are rejected, so a broken pipeline becomes a production outage.
- Every replica logs every write, so with replication factor 3 the consumer sees each mutation three times and must deduplicate by key and write timestamp.

### MongoDB

**Bulk snapshot.**
Read from a secondary (or an analytics node in managed offerings) with a `secondary` read preference, in `_id` order or parallel `_id` ranges, so the primary's cache is untouched.
`mongodump` and `mongoexport` work for smaller collections; for large ones, a Spark or Debezium snapshot with parallel range reads is the norm.

**Change streams.**
Change streams expose the oplog as an ordered stream of change events per collection, database or deployment; they require a replica set or sharded cluster on WiredTiger and are not supported on time series collections.
Each event's `_id` is a resume token, so a consumer persists the last processed token and restarts with `resumeAfter` (or `startAfter` to continue past an invalidate event such as a collection drop).
Resuming works only while the oplog still contains that position, so the oplog window, which shrinks when write volume spikes, is the retention limit to monitor.
By default an update event carries only the changed fields; `fullDocument: "updateLookup"` fetches the current majority-committed document, which may already reflect later changes, while pre- and post-images (MongoDB 6.0 and later, enabled per collection with `changeStreamPreAndPostImages`) record the exact before and after state.
The Debezium MongoDB connector is built on change streams; see [Debezium and Kafka Connect](../07-Ingestion-and-Integration/04-Debezium-and-Kafka-Connect.md).

### Landing schemaless data without losing it

Schemaless means the schema lives in application code and changes with every deployment.
Landing must survive that:

1. **Keep the raw document.**
   Store each record as JSON text or a semi-structured type (`VARIANT` in Snowflake and Databricks, `JSON` in BigQuery and DuckDB) in a bronze table together with the source key, the operation and the source position (sequence number, resume token or export time).
2. **Derive typed columns, do not replace the raw.**
   Extract the fields analysts use into typed columns in silver, so a new field or a type change never breaks ingestion and can be backfilled from bronze.
3. **Detect drift explicitly.**
   Track the JSON type of key fields; a customer id that is a number in old documents and a string in new ones must be caught by a data-quality check, not by a failed cast in a dashboard.
4. **Explode arrays into child tables.**
   Arrays of sub-documents (order lines, addresses) become their own tables keyed by the parent id and the array position, and an empty array must not silently drop the parent.
5. **Preserve extended types.**
   MongoDB Extended JSON encodes `ObjectId`, dates and `Decimal128` as `{"$oid": ...}`, `{"$date": ...}` and `{"$numberDecimal": ...}`; DynamoDB encodes numbers as strings; cast them deliberately to keep precision and time zones.
6. **Deduplicate by key and version.**
   Change feeds are at-least-once (Kinesis duplicates, Cassandra replicas, MongoDB resumes), so silver keeps the latest version per key using a source sequence or timestamp; see [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).

SQL techniques for semi-structured columns are in [Strings, JSON and Semi-Structured Data](../02-SQL/10-Strings-JSON-and-Semi-Structured-Data.md), and schema evolution rules in [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md).

### Misusing an operational NoSQL store for analytics

The warning signs:

- Scheduled full-table `Scan` or `find({})` jobs, or a growing list of secondary indexes and GSIs added only for reports.
- "Allow filtering" queries in Cassandra, which scan partitions server-side.
- Application code that joins two collections by looping over one and querying the other.
- Aggregation pipelines over the whole collection on the primary during business hours.
- Throttling events or read-capacity bills that track the reporting schedule rather than user traffic.

Each of these spends the store's scarce resource, partition-level throughput, on work a columnar engine does orders of magnitude more cheaply.
Move the data out with the patterns above and run analytics on a warehouse, lakehouse or real-time OLAP engine; see [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md) and [Choosing a Database](11-Choosing-a-Database.md).

## Worked examples

All SQL ran on DuckDB v2.0.1 with `SET TimeZone = 'UTC'`, and produced identical output on two runs.

### Example 1: landing MongoDB documents with schema drift

Three orders exported in MongoDB Extended JSON; the third document stores `customer.id` as a string, has no line items and adds a `coupon` field:

```json
{"_id":{"$oid":"6650a1f0c2a4b1e0d1000001"},"customer":{"id":101,"tier":"gold"},"items":[{"sku":"A1","qty":2,"price":{"$numberDecimal":"9.99"}},{"sku":"B7","qty":1,"price":{"$numberDecimal":"24.50"}}],"created_at":{"$date":"2026-05-01T10:00:00Z"}}
{"_id":{"$oid":"6650a1f0c2a4b1e0d1000002"},"customer":{"id":102},"items":[{"sku":"A1","qty":1,"price":{"$numberDecimal":"9.99"}}],"created_at":{"$date":"2026-05-01T11:30:00Z"}}
{"_id":{"$oid":"6650a1f0c2a4b1e0d1000003"},"customer":{"id":"C-103","tier":"silver"},"items":[],"created_at":{"$date":"2026-05-02T09:15:00Z"},"coupon":"SPRING10"}
```

Schema inference shows the drift immediately:

```sql
DESCRIBE SELECT * FROM read_json_auto('orders_mongo.jsonl');
```

| column_name | column_type |
| :--- | :--- |
| _id | `STRUCT("$oid" VARCHAR)` |
| customer | `STRUCT(id JSON, tier VARCHAR)` |
| items | `STRUCT(sku VARCHAR, qty BIGINT, price STRUCT("$numberDecimal" VARCHAR))[]` |
| created_at | `STRUCT("$date" TIMESTAMP WITH TIME ZONE)` |
| coupon | `VARCHAR` |

Because `customer.id` is a number in two documents and a string in one, the inferred type fell back to `JSON`; a strict schema would have rejected the third document or the whole batch.
The robust approach keeps each document whole in bronze and derives typed columns from it:

```sql
CREATE TABLE bronze_orders AS
SELECT json AS doc FROM read_json_objects('orders_mongo.jsonl', format = 'newline_delimited') t(json);

SELECT doc->>'$._id."$oid"' AS order_id,
       doc->>'$.customer.id' AS customer_id,
       json_type(doc->'$.customer.id') AS customer_id_type,
       doc->>'$.customer.tier' AS tier,
       CAST(doc->>'$.created_at."$date"' AS TIMESTAMPTZ) AS created_at,
       json_array_length(doc->'$.items') AS n_items,
       doc->>'$.coupon' AS coupon
FROM bronze_orders ORDER BY order_id;
```

| order_id | customer_id | customer_id_type | tier | created_at | n_items | coupon |
| :--- | :--- | :--- | :--- | :--- | ---: | :--- |
| 6650a1f0c2a4b1e0d1000001 | 101 | UBIGINT | gold | 2026-05-01 10:00:00+00 | 2 | NULL |
| 6650a1f0c2a4b1e0d1000002 | 102 | UBIGINT | NULL | 2026-05-01 11:30:00+00 | 1 | NULL |
| 6650a1f0c2a4b1e0d1000003 | C-103 | VARCHAR | silver | 2026-05-02 09:15:00+00 | 0 | SPRING10 |

Storing `customer_id` as text keeps every value, and `customer_id_type` makes the drift visible to a data-quality test.
Missing fields (`tier` on order 2, `coupon` on orders 1 and 2) become `NULL` instead of errors.

The nested array becomes a child table:

```sql
SELECT doc->>'$._id."$oid"' AS order_id,
       item->>'$.sku' AS sku,
       CAST(item->>'$.qty' AS INTEGER) AS qty,
       CAST(item->>'$.price."$numberDecimal"' AS DECIMAL(10,2)) AS price
FROM bronze_orders, unnest(CAST(doc->'$.items' AS JSON[])) AS u(item)
ORDER BY order_id, sku;
```

| order_id | sku | qty | price |
| :--- | :--- | ---: | ---: |
| 6650a1f0c2a4b1e0d1000001 | A1 | 2 | 9.99 |
| 6650a1f0c2a4b1e0d1000001 | B7 | 1 | 24.50 |
| 6650a1f0c2a4b1e0d1000002 | A1 | 1 | 9.99 |

Order 3 has no lines, so it is absent here, which is correct for a line table and wrong if someone derives the order count from it; the order header table built above still has all three orders.
`Decimal128` prices were cast from their string form to `DECIMAL(10,2)`, avoiding binary floating-point rounding.

### Example 2: unwrapping a DynamoDB single-table export

Three items from a DynamoDB export of a single-table design, where `sk` distinguishes orders from profiles:

```json
{"Item":{"pk":{"S":"USER#101"},"sk":{"S":"ORDER#2026-05-01#0001"},"total":{"N":"44.48"},"tags":{"SS":["gift","express"]}}}
{"Item":{"pk":{"S":"USER#101"},"sk":{"S":"PROFILE"},"email":{"S":"a@example.com"},"tier":{"S":"gold"}}}
{"Item":{"pk":{"S":"USER#102"},"sk":{"S":"ORDER#2026-05-01#0002"},"total":{"N":"9.99"}}}
```

```sql
SELECT json->>'$.Item.pk.S' AS pk,
       json->>'$.Item.sk.S' AS sk,
       CAST(json->>'$.Item.total.N' AS DECIMAL(10,2)) AS total,
       CAST(json->'$.Item.tags.SS' AS VARCHAR[]) AS tags
FROM read_json_objects('ddb_export.jsonl', format = 'newline_delimited') t(json)
WHERE json->>'$.Item.sk.S' LIKE 'ORDER#%'
ORDER BY pk, sk;
```

| pk | sk | total | tags |
| :--- | :--- | ---: | :--- |
| USER#101 | ORDER#2026-05-01#0001 | 44.48 | [gift, express] |
| USER#102 | ORDER#2026-05-01#0002 | 9.99 | NULL |

The entity type lives in the key, so the silver layer has one query per entity type keyed on the sort-key prefix, and the profile item goes to a separate `users` table.
Numbers arrive as strings (`"N": "44.48"`) and are cast to a decimal type; string sets arrive as arrays.

### Example 3: sizing a change-feed outage

A DynamoDB table receives 2,000 writes per second, and the pipeline reads DynamoDB Streams.
The consumer crashed on Friday at 06:00 UTC and the alert is noticed on Saturday at 10:00 UTC, 28 hours later.

- DynamoDB Streams keeps 24 hours, so at Saturday 10:00 the oldest available record is from Friday 10:00; the changes made between Friday 06:00 and 10:00 are gone from the stream.
- Recovery: take incremental exports (each 15 minutes to 24 hours long, so two chained exports here) from the last committed checkpoint to the present, merge them idempotently by key, then resume the stream from `LATEST`.
- At 2,000 writes per second, the 24-hour window holds 172,800,000 change records; the incremental export instead returns at most one final image per changed item, usually far fewer rows.

The same reasoning applies to MongoDB with the oplog window and to Cassandra with `cdc_total_space`, except that Cassandra rejects writes when the space fills, so alert on CDC directory usage, not just consumer lag.

## Pitfalls

- Extracting with full `Scan` or `find({})` against production instead of native exports, secondaries or a replica datacenter.
- Treating DynamoDB Streams as durable storage; anything not consumed within 24 hours is lost.
- Enabling Cassandra CDC without a consumer on every node, which fills `cdc_raw` and then rejects writes.
- Forgetting that Cassandra CDC emits one copy per replica and that Kinesis may duplicate records.
- Using `fullDocument: "updateLookup"` and assuming it is the document as of the event; it is the current document at lookup time.
- Letting the MongoDB oplog window shrink below the longest plausible consumer outage during write spikes.
- Flattening documents into a fixed schema at ingestion and dropping fields or failing on type changes.
- Converting DynamoDB numbers or MongoDB `Decimal128` to floating point.
- Exploding arrays with an inner join and losing parents with empty arrays.
- Adding indexes and GSIs to an operational store to serve reports, instead of moving the data out.

## Interview questions

> [!question]- dbi-nosql-families | Classify key-value, wide-column and document stores by their primary access pattern.
> Key-value: get and put by key, plus sort-key ranges within a partition in DynamoDB.
> Wide-column: read one partition or a clustering-key slice of it.
> Document: fetch by id or secondary index and update nested documents, with aggregation pipelines.

> [!question]- dbi-nosql-snapshot-plus-feed | What is the general pattern for extracting a NoSQL table for analytics?
> One consistent bulk snapshot from a source that does not load production, plus a change feed starting at or before the snapshot point, applied idempotently by key and version.

> [!question]- dbi-nosql-ddb-export | Why is DynamoDB export to S3 preferred over a Scan for bulk extraction?
> It reads from point-in-time recovery backups, so it consumes no read capacity and does not affect table performance.
> It also gives a snapshot as of a chosen point in time, which a long Scan cannot.

> [!question]- dbi-nosql-ddb-streams-vs-kinesis | Compare DynamoDB Streams with Kinesis Data Streams for DynamoDB.
> Streams keeps 24 hours, orders records per item and has no duplicates, with up to 2 consumers per shard.
> Kinesis keeps up to a year and allows more consumers, but may duplicate records and needs timestamps to reconstruct order.

> [!question]- dbi-nosql-cassandra-cdc | What are the two operational traps of Cassandra CDC?
> If no consumer drains `cdc_raw`, the space cap fills and writes to CDC-enabled tables are rejected.
> Every replica logs every write, so consumers see each mutation once per replica and must deduplicate.

> [!question]- dbi-nosql-resume-token | How does a MongoDB change stream consumer recover after a crash, and when can it not?
> It restarts with `resumeAfter` set to the last processed event's resume token.
> It cannot if the oplog no longer contains that position, in which case it must re-snapshot.

> [!question]- dbi-nosql-update-lookup | What is the difference between `updateLookup` and pre- and post-images in MongoDB change streams?
> `updateLookup` fetches the current majority-committed document when the event is read, which may include later changes.
> Pre- and post-images (MongoDB 6.0 and later) store the exact document before and after that change.

> [!question]- dbi-nosql-schema-drift | A field arrives as a number in old documents and a string in new ones. How should the pipeline handle it?
> Keep the raw document in bronze, land the field as text or a semi-structured type in silver, and record its JSON type for a data-quality check.
> Fix the type in a curated model once owners agree on the meaning, and backfill from bronze.

> [!question]- dbi-nosql-misuse | What signals that a NoSQL store is being misused for analytics?
> Scheduled full scans, GSIs or indexes added only for reports, Cassandra `ALLOW FILTERING`, application-side joins, and throttling that follows the reporting schedule.

## Further reading

- Martin Kleppmann, Designing Data-Intensive Applications (O'Reilly), chapter 2 (document versus relational models) and chapter 11 (change streams and CDC).
- Giuseppe DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007.
- AWS documentation, [DynamoDB data export to Amazon S3](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/S3DataExport.HowItWorks.html) and [Change data capture with Amazon DynamoDB](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/streamsmain.html).
- Apache Cassandra documentation, [Change Data Capture](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/cdc.html).
- MongoDB manual, [Change Streams](https://www.mongodb.com/docs/manual/changeStreams/).
- [Access-Pattern-Driven NoSQL Modeling](../04-Data-Modeling/12-Access-Pattern-Driven-NoSQL-Modeling.md) - designing NoSQL schemas from queries.

## Related in the library

- [Amazon DynamoDB Architecture and Partitioning](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_10_Amazon_DynamoDB_Architecture_and_Partitioning.md) - partitions, GSIs and hot keys.
- [Dynamo and DynamoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_01_Dynamo_and_DynamoDB.md) - the Dynamo paper and its successor.
- [Cloud Bigtable LSM Storage and Tablet Serving](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_11_Cloud_Bigtable_LSM_Storage_and_Tablet_Serving.md) - Bigtable internals.
- [Apache Cassandra](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Apache-Cassandra.md) - ring, write path, compaction, tombstones and tunable consistency.
- [Redis Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Redis-Architecture.md) - data structures, persistence and eviction.
- [Memcached Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Memcached-Architecture.md) - a pure cache for contrast.
- [MongoDB and Couchbase](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MongoDB-and-Couchbase.md) - WiredTiger, replica sets, read and write concerns, sharding.
