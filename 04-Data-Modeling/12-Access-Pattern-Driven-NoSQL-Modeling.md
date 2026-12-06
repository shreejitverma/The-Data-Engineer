---
type: concept
track: [analytics, pipelines, ml]
tier: advanced
status: solid
prereqs: [nosql-databases-for-data-engineers]
est_hours: 2
aliases: [Single-table design, DynamoDB data modeling, Query-first modeling, Adjacency list pattern]
sources: [Amazon DynamoDB Developer Guide - Constraints https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html, Amazon DynamoDB Developer Guide - Service quotas https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html, Amazon DynamoDB Developer Guide - Partition key design https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html, Amazon DynamoDB Developer Guide - Key condition expressions https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Query.KeyConditionExpressions.html, Apache Cassandra documentation - Refining the data model https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/data-modeling_refining.html, DeBrie - The DynamoDB Book (2020), Examples executed on DuckDB v2.0.1 and Python 3]
---

# Access-Pattern-Driven NoSQL Modeling

## TL;DR

- Relational modeling starts from entities and lets the optimizer answer arbitrary queries; DynamoDB and Cassandra modeling starts from the list of access patterns, because each efficient read is a single-partition key lookup or key-range scan and there are no joins.
- Write the access-pattern table first (pattern, key condition, sort order, frequency, latency target), then design partition keys, sort keys and secondary indexes so every pattern is one `Query` on one partition.
- Single-table design stores several entity types in one DynamoDB table with overloaded generic keys (`PK`, `SK`, `GSI1PK`, `GSI1SK`) so related items share a partition and come back in one request, sorted by the sort key.
- Time-ordered data goes in sort keys with time-sortable values, and partitions are bounded with time buckets; size buckets by computing rows and bytes per partition, not by guessing.
- New access patterns are the cost of this approach: plan for them with spare overloaded GSIs, backfills via scan or export, and an analytics copy in the lake for everything ad hoc.

## Learning objectives

- Start NoSQL design from access patterns rather than entities.
- Apply single-table design in DynamoDB with overloaded keys and secondary indexes.
- Model time-ordered data and adjacency lists in wide-column and key-value stores.
- Plan for new access patterns and migrations.

## Core concepts

### Why access patterns come first

A relational database separates storage from questions: normalize, index, and the optimizer plans joins for any query, including ones nobody anticipated.
DynamoDB and Cassandra do not plan queries.
Their fast path is a request that names one partition key and optionally a range of the sort (clustering) key, and anything else is a scan or an application-side join.
So the model is shaped by the queries it must serve: the same data is laid out, and often duplicated, so that each query is a contiguous read.
Partition-level mechanics (hashing, hot keys, GSI back-pressure, Cassandra partition design, scatter-gather in sharded stores) are covered in the sibling system-design notes linked at the end; store classification and extraction for analytics are in [NoSQL Databases for Data Engineers](../03-Database-Internals/07-NoSQL-Databases-for-Data-Engineers.md).
This note covers the modeling method.

The DynamoDB facts that drive it, from the AWS documentation (December 2026):

| Constraint | Value | Modeling consequence |
| :--- | :--- | :--- |
| Key condition | Partition key must be an equality; sort key may use `=`, `<`, `<=`, `>`, `>=`, `BETWEEN` or `begins_with` | Every pattern must be "one partition, one contiguous sort-key range" |
| Query page size | 1 MB per call, applied before filter expressions | Filters do not reduce read cost; design keys so you read only what you need |
| Item size | 400 KB, attribute names included | Large collections become many items, not one big item |
| Per-partition throughput | 3,000 read units and 1,000 write units per second | One hot partition key caps throughput regardless of table capacity |
| Secondary indexes | 20 global (default quota, adjustable) and 5 local per table | Overload a few generic GSIs instead of one index per pattern |
| Item collection with LSIs | 10 GB per partition key value | Unbounded collections plus LSIs fail |

### The method

```mermaid
flowchart TD
    A[List entities and their relationships] --> B[List every access pattern with parameters, sort order, frequency and latency]
    B --> C[Group patterns that read related items together]
    C --> D[Design PK and SK so each group is one item collection]
    D --> E[Add overloaded GSIs for patterns keyed by other attributes]
    E --> F[Write the key design table: entity, PK, SK, GSI1PK, GSI1SK]
    F --> G[Check each pattern is one Query and estimate partition heat and size]
    G -->|a pattern needs a scan or a hot key| D
```

The output is a key design table, the NoSQL counterpart of an ER diagram.
For an online shop:

| # | Access pattern | Index | Key condition | Sort |
| ---: | :--- | :--- | :--- | :--- |
| 1 | Get customer profile | Table | `PK = CUSTOMER#<id> AND SK = PROFILE` | - |
| 2 | Get customer profile and most recent orders in one request | Table | `PK = CUSTOMER#<id> AND SK >= ORDER#` | Descending |
| 3 | Get a customer's orders in a date range | Table | `PK = CUSTOMER#<id> AND SK BETWEEN ORDER#<from> AND ORDER#<to>~` | Ascending |
| 4 | Get an order's line items | Table | `PK = ORDER#<id> AND begins_with(SK, ITEM#)` | Ascending |
| 5 | Get all orders in a status within a date range | GSI1 | `GSI1PK = STATUS#<status> AND GSI1SK BETWEEN <from> AND <to>~` | Ascending |

| Entity | PK | SK | GSI1PK | GSI1SK |
| :--- | :--- | :--- | :--- | :--- |
| Customer | `CUSTOMER#<customer_id>` | `PROFILE` | - | - |
| Order | `CUSTOMER#<customer_id>` | `ORDER#<placed_at>#<order_id>` | `STATUS#<status>` | `<placed_at>#<order_id>` |
| Order item | `ORDER#<order_id>` | `ITEM#<line_no>` | - | - |

### Single-table design

Putting customers and their orders in the same partition (`PK = CUSTOMER#C1`) is what lets pattern 2 return the profile and the latest orders in one round trip.
The keys are overloaded: `PK` and `SK` are generic attribute names whose values carry a type prefix, so one table and one index hold many entity types.
The sort key encodes hierarchy and order: `ORDER#<ISO timestamp>#<order_id>` sorts chronologically as a string, and the `PROFILE` item sorts just after every `ORDER#` key, so a descending query from `ORDER#` upward returns the profile first and then the newest orders.
A trailing `~` (ASCII 126, after digits and letters) makes an inclusive upper bound for prefix ranges.

Benefits and costs:

- **For:** related data in one request, fewer round trips and connections, one table to provision, back up and stream.
- **Against:** the design is opaque to anyone without the key design table, analytics on the raw table is painful, and it is rigid when a new pattern does not fit the existing item collections.

Single-table design is a tool, not a rule; separate tables are fine when entities are never read together.

### Time-ordered data and bucketing in wide-column stores

Time series and feeds are the natural fit: partition by the entity, cluster by time, read the latest N or a time range.
The risk is an unbounded partition: one sensor or one busy user writes forever into one partition.
The fix is a time bucket in the partition key, such as `(sensor_id, day)`, chosen by computing partition size.
The Cassandra documentation counts a partition's values as $N_v = N_r \times (N_c - N_{pk} - N_s) + N_s$ for $N_r$ rows, $N_c$ columns, $N_{pk}$ primary key columns and $N_s$ static columns, states a hard limit of 2 billion cells per partition, and warns that performance degrades well before that.
Its documented remedy for large partitions is exactly this: add a bucket column, such as a month, to the partition key.
Example 5 sizes the buckets for a one-reading-per-second sensor.

The cost of bucketing is on reads: a range spanning several buckets becomes one query per bucket, issued in parallel by the application, so bucket size trades read fan-out against partition size.
The same applies to DynamoDB, where a busy key can also exceed the per-partition write limit; write sharding (a random or calculated suffix on the partition key) spreads it, at the cost of reading every shard.

### Adjacency lists

Many-to-many relationships (users and groups, products and categories, graph edges) are modelled as edge items: `PK = USER#u1, SK = GROUP#g1` with edge attributes such as role.
Querying `PK = USER#u1` returns that user's groups; an inverted GSI whose partition key is `SK` and sort key is `PK` returns a group's members.
Each edge is stored once and indexed twice, and the entity items themselves use `PK = SK = <entity id>` so they live in the same partition as their outgoing edges.
This handles one-hop traversals; multi-hop graph queries belong in a graph database (see [Graph Databases](../03-Database-Internals/08-Graph-Databases.md)).

### Planning for new access patterns and migrations

New questions will come; plan for them up front:

| Situation | Approach | Cost |
| :--- | :--- | :--- |
| New pattern keyed by an existing attribute | Add a GSI; DynamoDB backfills it from existing items | Index storage and write amplification on every write |
| New pattern needs a new key shape | Write new attributes (`GSI2PK`, `GSI2SK`) on new items, backfill old items by scan or export, then add or reuse an overloaded GSI | A backfill job that must be idempotent and throttled |
| Pattern spans many partitions or is ad hoc | Do not serve it from the operational store; stream changes to the lake and query there | Pipeline latency |
| Entity restructured | Dual-write old and new shapes, migrate readers, backfill, then stop writing the old shape | Temporary double writes and storage |

Keep a spare overloaded GSI with generic attribute names so a new pattern can often be served by writing new values rather than creating a new index.
And treat every ad hoc, aggregate or cross-entity question as an analytics problem: export or stream the table to a lake or warehouse and model it relationally there.
The data engineer's main job with these stores is usually that bridge: change streams, exports, and unpacking overloaded keys into typed tables, covered in [NoSQL Databases for Data Engineers](../03-Database-Internals/07-NoSQL-Databases-for-Data-Engineers.md) and [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).

## Worked examples

DuckDB has no DynamoDB semantics, so these examples emulate the table with a composite primary key `(pk, sk)` and restrict every query to the shape DynamoDB allows: an equality on the partition key and at most one sort-key condition from the permitted set.
The point is to prove each access pattern is a single contiguous key range.
They run in the `duckdb` CLI (v2.0.1); Example 4 is Python.

### Example 1: the item collection

```sql
CREATE TABLE app_table (pk VARCHAR, sk VARCHAR, gsi1pk VARCHAR, gsi1sk VARCHAR, entity_type VARCHAR, attrs JSON,
                        PRIMARY KEY (pk, sk));
INSERT INTO app_table VALUES
  ('CUSTOMER#C1', 'PROFILE',                   NULL,             NULL,                  'Customer',  '{"name": "Asha", "email": "asha@example.com"}'),
  ('CUSTOMER#C1', 'ORDER#2026-03-02T08:20#O1', 'STATUS#SHIPPED', '2026-03-02T08:20#O1', 'Order',     '{"order_id": "O1", "total": 60.0}'),
  ('CUSTOMER#C1', 'ORDER#2026-03-06T19:00#O2', 'STATUS#PLACED',  '2026-03-06T19:00#O2', 'Order',     '{"order_id": "O2", "total": 25.0}'),
  ('CUSTOMER#C2', 'PROFILE',                   NULL,             NULL,                  'Customer',  '{"name": "Ben", "email": "ben@example.com"}'),
  ('CUSTOMER#C2', 'ORDER#2026-03-04T12:00#O3', 'STATUS#SHIPPED', '2026-03-04T12:00#O3', 'Order',     '{"order_id": "O3", "total": 120.0}'),
  ('ORDER#O1',    'ITEM#001',                  NULL,             NULL,                  'OrderItem', '{"product": "Kettle", "qty": 1, "price": 60.0}'),
  ('ORDER#O2',    'ITEM#001',                  NULL,             NULL,                  'OrderItem', '{"product": "Lamp", "qty": 1, "price": 25.0}'),
  ('ORDER#O3',    'ITEM#001',                  NULL,             NULL,                  'OrderItem', '{"product": "Rug", "qty": 1, "price": 100.0}'),
  ('ORDER#O3',    'ITEM#002',                  NULL,             NULL,                  'OrderItem', '{"product": "Mat", "qty": 2, "price": 10.0}');
```

Pattern 2, the profile and most recent orders in one request (`ScanIndexForward = false` in DynamoDB):

```sql
SELECT sk, entity_type, attrs FROM app_table
WHERE pk = 'CUSTOMER#C1' AND sk >= 'ORDER#' ORDER BY sk DESC;
```

| sk | entity_type | attrs |
| :--- | :--- | :--- |
| PROFILE | Customer | {"name": "Asha", "email": "asha@example.com"} |
| ORDER#2026-03-06T19:00#O2 | Order | {"order_id": "O2", "total": 25.0} |
| ORDER#2026-03-02T08:20#O1 | Order | {"order_id": "O1", "total": 60.0} |

`PROFILE` sorts after every `ORDER#` key because `P` follows `O`, so the descending range returns the parent first and then children newest first; add a limit to get "profile plus last N orders".
The design choice of the literal `PROFILE` is what makes this a single range.

### Example 2: range and prefix conditions

Pattern 3, a customer's orders in a date range, and pattern 4, an order's items:

```sql
SELECT sk, attrs->>'total' AS total FROM app_table
WHERE pk = 'CUSTOMER#C1' AND sk BETWEEN 'ORDER#2026-03-01' AND 'ORDER#2026-03-05~' ORDER BY sk;

SELECT sk, attrs FROM app_table WHERE pk = 'ORDER#O3' AND starts_with(sk, 'ITEM#') ORDER BY sk;
```

| sk | total |
| :--- | :--- |
| ORDER#2026-03-02T08:20#O1 | 60.0 |

| sk | attrs |
| :--- | :--- |
| ITEM#001 | {"product": "Rug", "qty": 1, "price": 100.0} |
| ITEM#002 | {"product": "Mat", "qty": 2, "price": 10.0} |

The ISO timestamp prefix makes string order equal time order, and `~` closes the upper bound so every order on 5 March is included.
Zero-padded line numbers (`ITEM#001`) keep numeric order under string comparison; `ITEM#10` would otherwise sort before `ITEM#2`.

### Example 3: an overloaded GSI for a different key

Pattern 5, shipped orders across all customers in March:

```sql
SELECT gsi1sk, pk AS customer, attrs->>'order_id' AS order_id FROM app_table
WHERE gsi1pk = 'STATUS#SHIPPED' AND gsi1sk BETWEEN '2026-03-01' AND '2026-03-31~' ORDER BY gsi1sk;
```

| gsi1sk | customer | order_id |
| :--- | :--- | :--- |
| 2026-03-02T08:20#O1 | CUSTOMER#C1 | O1 |
| 2026-03-04T12:00#O3 | CUSTOMER#C2 | O3 |

Only items with GSI attributes appear in the index (a sparse index), so customers and items cost nothing there.
The design has a heat problem worth naming: every shipped order in the business lands on one GSI partition key, `STATUS#SHIPPED`, which will exceed the per-partition write limit at scale; add a date or shard suffix (`STATUS#SHIPPED#2026-03`) and query each bucket.

### Example 4: adjacency list with an inverted index

```sql
CREATE TABLE graph_table (pk VARCHAR, sk VARCHAR, attrs JSON, PRIMARY KEY (pk, sk));
INSERT INTO graph_table VALUES
  ('USER#u1',  'USER#u1',  '{"name": "Asha"}'),
  ('USER#u2',  'USER#u2',  '{"name": "Ben"}'),
  ('GROUP#g1', 'GROUP#g1', '{"name": "Data Eng"}'),
  ('GROUP#g2', 'GROUP#g2', '{"name": "Platform"}'),
  ('USER#u1',  'GROUP#g1', '{"role": "admin", "joined": "2026-01-10"}'),
  ('USER#u1',  'GROUP#g2', '{"role": "member", "joined": "2026-02-01"}'),
  ('USER#u2',  'GROUP#g1', '{"role": "member", "joined": "2026-02-15"}');
-- an inverted GSI: partition key = sk, sort key = pk
CREATE VIEW gsi_inverted AS SELECT sk AS gsi_pk, pk AS gsi_sk, attrs FROM graph_table;

SELECT sk AS group_id, attrs->>'role' AS role FROM graph_table
WHERE pk = 'USER#u1' AND starts_with(sk, 'GROUP#') ORDER BY sk;

SELECT gsi_sk AS user_id, attrs->>'role' AS role FROM gsi_inverted
WHERE gsi_pk = 'GROUP#g1' AND starts_with(gsi_sk, 'USER#') ORDER BY gsi_sk;
```

| group_id | role |
| :--- | :--- |
| GROUP#g1 | admin |
| GROUP#g2 | member |

| user_id | role |
| :--- | :--- |
| USER#u1 | admin |
| USER#u2 | member |

Each membership edge is written once and read from both directions, with the edge attribute (`role`) available either way.

### Example 5: sizing time buckets for a sensor table

A Cassandra table `readings((sensor_id, bucket), ts, value)` receives one reading per second per sensor.
Using the documentation's value count and an estimated 8 bytes of per-cell metadata, plus 8 bytes each for the `ts` clustering value and the `value` double:

```python
readings_per_sec = 1
row_bytes = 8 + 8          # ts (timestamp) + value (double)
meta_per_value = 8         # per-cell metadata estimate
Nc, Npk, Ns = 4, 3, 0      # columns sensor_id, bucket, ts, value; primary key (sensor_id, bucket), ts
for name, seconds in [("hour", 3600), ("day", 86400), ("month (30 d)", 30 * 86400), ("year", 365 * 86400)]:
    Nr = readings_per_sec * seconds
    Nv = Nr * (Nc - Npk - Ns) + Ns
    size = Nr * row_bytes + Nv * meta_per_value
    print(name, Nr, Nv, round(size / 2**20, 1))
```

| bucket | rows per partition | values per partition | estimated size MiB |
| :--- | ---: | ---: | ---: |
| hour | 3,600 | 3,600 | 0.1 |
| day | 86,400 | 86,400 | 2.0 |
| month (30 d) | 2,592,000 | 2,592,000 | 59.3 |
| year | 31,536,000 | 31,536,000 | 721.8 |

Without a bucket, the partition grows by about 59 MiB a month per sensor forever, and every replica of it lives on the same nodes.
A day bucket keeps partitions near 2 MiB and makes the common "last 24 hours" query read at most two partitions, while a 90-day range becomes 90 parallel queries; if that range is common, a month bucket is the better trade.
These are single-replica estimates; multiply by the replication factor for disk capacity.

## Pitfalls

- Starting from an entity diagram and normalizing into one table per entity, then discovering every screen needs several round trips and application joins.
- Designing keys before writing down every access pattern with its parameters and sort order.
- Relying on filter expressions to narrow results; the 1 MB page and read cost apply before filtering.
- Low-cardinality partition keys on a GSI (status, type, date), which create hot partitions.
- Unbounded item collections or partitions, such as all events of a user forever in one partition.
- Sort keys that do not sort as intended: unpadded numbers, local-time timestamps, mixed formats.
- Creating one GSI per new pattern until the index quota and write amplification bite, instead of overloading generic GSIs.
- Running analytics and ad hoc queries against the operational table with scans instead of exporting it.
- Backfills without throttling or idempotency, which throttle production traffic or duplicate items.

## Interview questions

> [!question]- model-nosql-why-access-first | Why do DynamoDB and Cassandra models start from access patterns?
> Efficient reads must name one partition and at most a contiguous sort-key range, and there are no joins or query planner.
> The layout must therefore be built so each known query is one such read.

> [!question]- model-nosql-single-table | What does single-table design buy you, and what does it cost?
> Related items of different types share a partition, so one request returns, for example, a customer and their latest orders.
> The cost is an opaque, rigid design that needs a key design table to understand and is hard to query ad hoc.

> [!question]- model-nosql-overloaded-keys | What are overloaded keys?
> Generic key attributes such as PK, SK, GSI1PK and GSI1SK whose values carry type prefixes, so one table and one index serve many entity types and patterns.
> They save indexes and let new patterns reuse existing ones.

> [!question]- model-nosql-filter-cost | Why does a FilterExpression not make a DynamoDB Query cheaper?
> The 1 MB page limit and read capacity apply to items read before the filter runs.
> Only the key condition narrows what is read, so selectivity must be in the keys.

> [!question]- model-nosql-hot-partition | A GSI keyed by order status throttles at peak. Why, and how do you fix it?
> All orders with one status share one partition key, and a partition supports at most 3,000 reads and 1,000 writes per second.
> Add a time bucket or shard suffix to the key and query the buckets in parallel.

> [!question]- model-nosql-time-bucket | How do you choose a time bucket for a time-series partition?
> Compute rows and bytes per partition for candidate buckets from the write rate, and pick one that keeps partitions bounded and small while keeping common range queries to few buckets.
> Smaller buckets mean more parallel reads for long ranges.

> [!question]- model-nosql-adjacency | How do you model a many-to-many relationship in DynamoDB?
> Store each edge as an item with PK as one entity and SK as the other, plus edge attributes.
> An inverted GSI with SK as partition key and PK as sort key serves the reverse direction.

> [!question]- model-nosql-new-pattern | A product team needs a new query the keys do not support. What are your options?
> Add or reuse an overloaded GSI, backfilling new key attributes on existing items with an idempotent throttled job.
> If the query is ad hoc or cross-entity, serve it from an analytics copy in the lake instead.

## Further reading

- Amazon DynamoDB Developer Guide, [Constraints](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html) and [Service quotas](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html) - item size, key lengths, index quotas and page limits.
- Amazon DynamoDB Developer Guide, [Partition key design](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html) - per-partition throughput and write sharding.
- Apache Cassandra documentation, [Refining the data model](https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/data-modeling_refining.html) - partition size calculations and bucketing.
- Alex DeBrie, *The DynamoDB Book* (2020) - single-table design, overloaded indexes and migration strategies in depth.

## Related in the library

- [The-Distinguished-Engineer: Amazon DynamoDB architecture and partitioning](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_10_Amazon_DynamoDB_Architecture_and_Partitioning.md) - partition keys, GSI back-pressure and hot-key pitfalls.
- [The-Distinguished-Engineer: Apache Cassandra](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Apache-Cassandra.md) - partition design and hot partitions in a wide-column store.
- [The-Distinguished-Engineer: MongoDB and Couchbase](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MongoDB-and-Couchbase.md) - document stores, sharding and scatter-gather.
