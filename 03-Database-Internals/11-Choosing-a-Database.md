---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [oltp-vs-olap-and-htap, nosql-databases-for-data-engineers]
est_hours: 1.5
aliases: [Database selection, Polyglot persistence, Engine selection]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 1 to 3 and 12, Petrov - Database Internals ch. 1, Fowler and Sadalage - NoSQL Distilled ch. 13 (polyglot persistence), AWS documentation - Quotas in Amazon DynamoDB https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html, MongoDB manual - MongoDB Limits and Thresholds https://www.mongodb.com/docs/manual/reference/limits/, Sizing computed with Python 3 in this note]
---

# Choosing a Database

## TL;DR

- Choose by access pattern first: how data is written, how it is read (by key, by range, by scan and aggregate, by traversal, by text), and how fresh the reads must be; the engine class follows from that, and the product follows from scale, consistency and operations.
- Most systems need two or three engine classes, not one: an operational store for transactions, an analytical store for history and cross-source questions, and sometimes a cache, search index or real-time OLAP engine for specific read paths.
- Every additional engine is a pipeline to build, a copy to keep consistent, a security boundary and an on-call rotation; polyglot persistence is justified only by a workload the existing engines demonstrably cannot serve.
- Default to boring choices: a relational database (usually PostgreSQL) for operational data, and the organization's warehouse or lakehouse for analytics, and deviate only for a named, quantified requirement.
- For a data engineer, a source database's export and change-capture story is part of the choice: an engine whose data cannot be extracted cheaply and consistently becomes an analytics problem later.
- In an interview, defend a choice by stating the access patterns, the numbers, the trade-off you accept and the condition under which you would change your mind.

## Learning objectives

- Apply a decision framework based on access patterns, consistency, scale and operations.
- Map workload descriptions to engine classes and named systems.
- Explain polyglot persistence and its operational cost.
- Defend a database choice in a design interview.

## Core concepts

### Start from access patterns, not products

Every engine in this section is a bundle of trade-offs made for some access pattern: B-trees for point reads and updates ([B-Tree Storage Engines](02-B-Tree-Storage-Engines.md)), LSM trees for heavy writes ([LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md)), columns for scans and aggregates ([Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md)), and so on.
Choosing a database is matching those trade-offs to your workload, so write the workload down first:

| Question | What to write down |
| :--- | :--- |
| Writes | Rate (average and peak), size, insert versus update versus delete, ordering, idempotency |
| Reads | The top queries: by key, by key range, by secondary attribute, scan and aggregate, traversal, full text, similarity |
| Latency and concurrency | p99 targets and concurrent users or queries per second for each read path |
| Freshness | How old may the data be for each read path: milliseconds, seconds, minutes, hours |
| Consistency | Which operations need transactions, uniqueness, read-your-writes or linearizability |
| Volume and growth | Current size, growth per year, retention |
| Shape | Fixed schema, evolving schema, nested documents, graph, time series |
| Operations | Team skills, managed versus self-hosted, backup and recovery targets, regions, compliance |
| Data platform fit | How the data gets out: export, CDC, replication, and what the analytics side expects |

The last row is the data engineer's addition.
An operational choice that has no consistent export, no change feed, or a change feed with a short retention window will cost the data team for years; see [NoSQL Databases for Data Engineers](07-NoSQL-Databases-for-Data-Engineers.md) and [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).

### The decision framework

```mermaid
flowchart TD
    A[Write down access patterns, numbers, freshness and consistency] --> B{Main read pattern?}
    B -->|Transactions on individual records| C{Relational invariants or multi-row transactions?}
    C -->|Yes| C1{Fits one primary with replicas?}
    C1 -->|Yes| R1[Relational OLTP: PostgreSQL or MySQL]
    C1 -->|No| R2[Distributed SQL or sharded relational]
    C -->|No, single-key access at very high scale| K1[Key-value or wide-column: DynamoDB, Cassandra, Bigtable]
    C -->|No, nested documents with evolving schema| D1[Document store: MongoDB or relational JSON columns]
    B -->|Scans and aggregates over history| E{Who queries and how fast?}
    E -->|Analysts and pipelines, seconds to minutes| W1[Warehouse or lakehouse]
    E -->|Many users, sub-second, fresh data| O1[Real-time OLAP: ClickHouse, Druid, Pinot]
    E -->|One application's own data, light load| H1[HTAP or columnar extension on the OLTP store]
    B -->|Measurements by series and time| T1[Time-series database or lakehouse tables]
    B -->|Variable-depth relationships| G1[Graph database or SQL/PGQ over tables]
    B -->|Full text or similarity| S1[Search engine or vector index next to the system of record]
    B -->|Hot reads of derived data| X1[Cache in front of the system of record]
```

Read the flowchart as a sequence of eliminations, not a lookup table.
Each leaf is an engine class; the named systems are examples, and the choice among them depends on the operations row: what is managed in your cloud, what your team already runs, what your compliance rules allow.

### Engine classes at a glance

| Class | Strength | Weakness | Examples | Home note |
| :--- | :--- | :--- | :--- | :--- |
| Relational OLTP | Transactions, constraints, flexible queries, mature tooling | Single-primary write scaling, scans compete with transactions | PostgreSQL, MySQL, SQL Server, Oracle | [How a Database Works](01-How-a-Database-Works.md) |
| Distributed SQL | Relational semantics across nodes and regions | Higher write latency, operational complexity, cost | Spanner, CockroachDB, YugabyteDB, TiDB | TDE distributed SQL notes |
| Key-value and wide-column | Predictable latency and near-linear scaling for key access | No joins or ad hoc queries; modeling fixed by access patterns | DynamoDB, Cassandra, Bigtable, Redis | [NoSQL Databases for Data Engineers](07-NoSQL-Databases-for-Data-Engineers.md) |
| Document | Nested data, flexible schema, developer ergonomics | Cross-document joins and analytics, schema drift | MongoDB, Couchbase, Firestore | [NoSQL Databases for Data Engineers](07-NoSQL-Databases-for-Data-Engineers.md) |
| Warehouse and lakehouse | Scans, joins and aggregates over history from many sources | Not for per-request transactional access; latency and concurrency limits for user-facing use | Snowflake, BigQuery, Redshift, Databricks, Iceberg or Delta on object storage | [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md) |
| Real-time OLAP | Sub-second aggregates on fresh data at high concurrency | Updates and joins are weak; sort keys and pre-aggregation must be designed | ClickHouse, Druid, Pinot | [Real-Time OLAP Engines](10-Real-Time-OLAP-Engines.md) |
| HTAP | Fresh analytics on operational data without a pipeline | Scope limited to one database; write and memory overhead | TiDB with TiFlash, SQL Server columnstore, AlloyDB columnar engine | [OLTP vs OLAP and HTAP](06-OLTP-vs-OLAP-and-HTAP.md) |
| Time series | Time-partitioned ingest, compression, retention, downsampling | High-cardinality tags, general joins | TimescaleDB, InfluxDB, Prometheus | [Time Series Databases](09-Time-Series-Databases.md) |
| Graph | Variable-depth traversals and path queries | Aggregates over everything; scaling across machines | Neo4j, Neptune, SQL/PGQ engines | [Graph Databases](08-Graph-Databases.md) |
| Search | Full-text relevance, faceting, log search | Not a system of record; eventual consistency with the source | Elasticsearch, OpenSearch, Solr | TDE search engines note |
| Cache | Microsecond reads of hot derived data | Invalidation, memory cost, not durable by default | Redis, Memcached | TDE Redis and Memcached notes |

### Relational first, and why

A relational database covers more of this table than any other class: transactions, constraints, secondary indexes, joins, JSON columns for semi-structured data, full-text search, time partitioning, and extensions for time series, vectors and graph queries.
PostgreSQL on one primary with read replicas serves a very large share of real workloads, and modern hardware moves the point at which it stops being enough far beyond most startups' and many enterprises' needs.
Choosing it by default buys mature backups, CDC through logical decoding, well-known failure modes and a hiring pool.
The burden of proof sits on the alternative: name the requirement the relational database cannot meet (write rate on one key space beyond one primary, single-digit-millisecond latency at global scale, a scan workload that hurts transactions) and show the numbers.

### Polyglot persistence and its operational cost

Polyglot persistence means using different engines for different parts of a system, each chosen for its access pattern.
It is the norm at scale, and the data platform is where its cost lands:

- **One pipeline per engine.**
  Each engine needs its own extraction, CDC connector, schema handling and monitoring into the lakehouse.
- **Consistency between copies.**
  A search index, cache or real-time OLAP store fed from the system of record is eventually consistent; dual writes from the application make it silently inconsistent, so feed derived stores from the source's change log instead.
- **Identity and semantics drift.**
  The same customer is a row, a document and a node, with diverging definitions unless contracts pin them; see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).
- **Security and compliance multiplied.**
  Every engine is another place where personal data must be access-controlled, encrypted and deletable on request; see [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md).
- **Operational load.**
  Backups, upgrades, capacity planning and on-call for each engine, plus expertise to debug each one under pressure.

The rule that keeps polyglot persistence sane: one system of record per entity, every other store derived from it through a log, and every derived store rebuildable from the system of record or the lakehouse.

### Defending a choice in an interview

A strong answer has five parts, in this order:

1. **Access patterns and numbers.**
   "Writes are 700 per second at peak, reads are by trip id and by rider over the last 90 days, p99 under 50 ms."
2. **The engine class and why the alternatives lose.**
   "A relational store, because trips and payments need multi-row transactions and the write rate fits one primary; a key-value store would give up transactions for scale we do not need."
3. **The named system and operational reason.**
   "PostgreSQL on a managed service, because the team runs it already and its logical decoding feeds our CDC pipeline."
4. **The trade-off accepted.**
   "Analytics will not run here; it goes through CDC to the lakehouse with minutes of lag."
5. **The trigger to revisit.**
   "If peak writes exceed what one primary sustains with headroom, partition by city or move trips to a distributed SQL engine."

Interviewers probe the edges: failure modes, hot keys, migration path and cost.
Having the trigger condition ready shows that the choice is a decision with known limits, not a preference.

## Worked examples

### Example 1: a ride-hailing platform, engine by engine

The workload, sized with a short script so the numbers are reproducible:

```python
DAY = 86_400
def show(name, events_per_day=None, rate_per_s=None, bytes_each=0, peak=1.0, days=365):
    if rate_per_s is None:
        rate_per_s = events_per_day / DAY
    daily_bytes = rate_per_s * DAY * bytes_each
    print(f"| {name} | {rate_per_s:,.0f} | {rate_per_s*peak:,.0f} | {daily_bytes/1e9:,.1f} GB | {daily_bytes*days/1e12:,.1f} TB |")
show("Trips (20M/day, 2 KB, peak 3x)", events_per_day=20_000_000, bytes_each=2_000, peak=3)
show("Driver locations (500k drivers every 4 s, 100 B)", rate_per_s=500_000/4, bytes_each=100, peak=1.5)
show("Payments (20M/day, 1 KB, peak 3x)", events_per_day=20_000_000, bytes_each=1_000, peak=3)
show("App events (2B/day, 500 B, peak 2x)", events_per_day=2_000_000_000, bytes_each=500, peak=2)
```

| Data | Average writes/s | Peak writes/s | Per day | Per year |
| :--- | ---: | ---: | ---: | ---: |
| Trips (20M/day, 2 KB, peak 3x) | 231 | 694 | 40.0 GB | 14.6 TB |
| Driver locations (500k drivers every 4 s, 100 B) | 125,000 | 187,500 | 1,080.0 GB | 394.2 TB |
| Payments (20M/day, 1 KB, peak 3x) | 231 | 694 | 20.0 GB | 7.3 TB |
| App events (2B/day, 500 B, peak 2x) | 23,148 | 46,296 | 1,000.0 GB | 365.0 TB |

The choices, each with its reason and the trade-off accepted:

| Data | Access pattern | Choice | Reason | Trade-off |
| :--- | :--- | :--- | :--- | :--- |
| Trips and payments | Transactions across trip, payment and ledger rows; reads by id and by rider | Relational OLTP, partitioned by time, with history moved out | Under 700 writes per second fits one primary; transactions and constraints matter for money | Hot data kept to recent months; 14.6 TB per year of trips lives in the lakehouse, not the primary |
| Current driver location | Overwrite latest position per driver; read nearby drivers by geography | In-memory key-value store with geospatial indexes, plus the stream itself | 125,000 updates per second of short-lived state; only the latest value matters | Not durable history; positions are rebuilt from the stream after a failure |
| Location history | Append-only; scanned for analytics and model training | Stream to object storage as Parquet in the lakehouse | 394 TB per year is a storage and scan problem, not a transactional one | Minutes of latency for analytics |
| App events | Append-only; product analytics, plus per-city live dashboards | Lakehouse for history, real-time OLAP for the live dashboards | 46,000 events per second peak with sub-second dashboards needs a real-time engine; history needs cheap storage | Two copies of the same stream to keep consistent |
| Rider and driver support search | Full-text and fuzzy search over tickets | Search index fed by CDC from the relational store | Relevance ranking and fuzzy matching | Eventually consistent with the source |

Five engine classes appear, and each is justified by a number or an access pattern; the trips and payments store remains the single system of record for money, and every other store is derived from a log.

### Example 2: when the answer is "do not add a database"

A team with a 300 GB PostgreSQL database wants MongoDB for a new "flexible attributes" feature and Elasticsearch for a product search box over 50,000 products.

- Flexible attributes fit a `jsonb` column with a GIN index in the existing database, keeping transactions with the rest of the order and a single CDC pipeline; MongoDB would add a second system of record, a second extraction path and document limits such as the 16 MiB BSON maximum to design around.
- Searching 50,000 products fits PostgreSQL full-text search or a trigram index; a search cluster becomes worth its cost when relevance tuning, facets at scale or multilingual analysis are real requirements.
- The decision is to extend PostgreSQL, with the trigger to revisit stated: search relevance requirements beyond what PostgreSQL offers, or attribute volume that makes the `jsonb` column a bottleneck.

### Example 3: the analytics side of the choice

A product team chooses DynamoDB for a new high-traffic service, and the data team is consulted.
The data engineer's checklist:

1. Enable point-in-time recovery so full and incremental exports to S3 are possible.
2. Decide between DynamoDB Streams (24-hour retention, no duplicates, two consumers per shard) and Kinesis Data Streams (up to a year, possible duplicates) for low-latency CDC, or chained incremental exports if hourly freshness suffices.
3. Agree on key patterns and entity-type markers in the single-table design so the silver layer can split entities.
4. Confirm the default per-table throughput quota (40,000 read and 40,000 write request units for on-demand tables, adjustable) covers peak load, since analytics will not touch the table directly.
5. Write a data contract for the exported attributes, including numeric types, which DynamoDB serializes as strings.

None of these changes the product team's choice; all of them decide whether the data will be usable.

## Pitfalls

- Choosing by popularity, résumé value or a benchmark of someone else's workload instead of your own access patterns and numbers.
- Adding a NoSQL store for "scale" at write rates a single relational primary handles easily.
- Using the warehouse as an application backend for per-request lookups, or the OLTP database as the analytics platform.
- Dual-writing from the application to several stores instead of deriving secondary stores from one system of record's log.
- Ignoring how data will be extracted, so the analytics team inherits full scans and missing deletes.
- Treating a cache, search index or real-time OLAP store as a system of record that cannot be rebuilt.
- Forgetting operations: who is on call, how backups are tested, how the engine is upgraded, and what it costs at peak.
- Defending a choice without stating the trigger that would change it.

## Interview questions

> [!question]- dbi-choose-first-question | What is the first thing you establish before choosing a database?
> The access patterns with numbers: write rates and shapes, the top read queries, latency, concurrency, freshness and consistency needs.
> The engine class follows from those; the product follows from scale and operations.

> [!question]- dbi-choose-default | Why is a relational database the default operational choice, and what would make you leave it?
> It covers transactions, constraints, indexes, joins, JSON and mature CDC with well-known operations.
> Leave it for a quantified requirement it cannot meet, such as write rates beyond one primary on one key space or global single-digit-millisecond latency.

> [!question]- dbi-choose-polyglot-cost | What does polyglot persistence cost a data platform?
> A pipeline, schema handling and monitoring per engine, consistency between copies, identity drift, multiplied security and deletion obligations, and on-call load.
> It is justified only by workloads the existing engines demonstrably cannot serve.

> [!question]- dbi-choose-dual-write | Why should derived stores be fed from the system of record's change log rather than application dual writes?
> Dual writes fail partially and leave stores silently inconsistent with no way to reconcile.
> A log gives one ordered source of truth that every derived store can replay and rebuild from.

> [!question]- dbi-choose-location | 500,000 drivers send a location every 4 seconds. Where do current positions and history go?
> Current positions go to an in-memory key-value store with geospatial indexing, because only the latest value matters at 125,000 updates per second.
> History streams to object storage in the lakehouse, about 1 TB per day at 100 bytes per update.

> [!question]- dbi-choose-de-angle | What does a data engineer add to an operational database decision?
> The extraction story: consistent bulk export, a change feed and its retention, delete visibility, type fidelity and a data contract.
> An engine without them turns analytics into full scans and reconciliation work.

> [!question]- dbi-choose-defend | Give the structure of a strong answer defending a database choice.
> Access patterns and numbers, the engine class and why alternatives lose, the named system and operational reason, the trade-off accepted, and the trigger to revisit.

> [!question]- dbi-choose-warehouse-backend | Why is a cloud warehouse a poor backend for a customer-facing feature that looks up one record per request?
> Warehouses are built for scans with per-query overhead and limited concurrency, so per-request lookups are slow and expensive.
> Serve the feature from an operational store or a real-time OLAP engine, fed from the warehouse if needed.

## Further reading

- Martin Kleppmann, Designing Data-Intensive Applications (O'Reilly), chapters 1 to 3 (requirements, data models, storage) and chapter 12 (deriving data and the future of data systems).
- Alex Petrov, Database Internals (O'Reilly, 2019), chapter 1 - how storage engine design follows from workload.
- Pramod Sadalage and Martin Fowler, NoSQL Distilled (Addison-Wesley, 2012), chapter 13 - polyglot persistence.
- [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) - where this choice sits in a full design interview.
- [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) - producing the numbers this note starts from.
- [Case Study: Ride-Sharing Data Platform](../17-System-Design/06-Case-Study-Ride-Sharing-Data-Platform.md) - the full design behind Example 1.

## Related in the library

- [RDBMS vs NoSQL: Decision Framework](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/RDBMS-vs-NoSQL.md) - the OLTP-side decision and the four NoSQL archetypes.
- [Technology Comparison Matrix](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Technology-Comparison-Matrix.md) - side-by-side comparison of common systems.
- [Storage and Database Translation (AWS vs GCP)](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_04_AWS_vs_GCP_Translation/Chapter_04_Storage_and_Database_Translation.md) - mapping managed database services across clouds.
- [CockroachDB Distributed SQL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/CockroachDB-Distributed-SQL.md) - distributed SQL internals.
- [Elasticsearch and Apache Solr](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Elasticsearch-and-Apache-Solr.md) - search engines and inverted indexes.
- [Redis Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Redis-Architecture.md) - caching and in-memory data structures.
- [Storage and Compute (The-Quant-Prep)](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/14-Storage-and-Compute.md) - applied in finance: matching store types to access patterns for a risk platform.
