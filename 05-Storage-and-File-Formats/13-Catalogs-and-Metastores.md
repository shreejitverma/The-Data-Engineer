---
type: concept
track: [pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [open-table-formats]
est_hours: 2
aliases: [Hive Metastore, HMS, Iceberg REST catalog, Polaris, Unity Catalog, Nessie, Glue Data Catalog]
sources: [Apache Iceberg REST catalog OpenAPI spec (open-api/rest-catalog-open-api.yaml) https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml, Apache Iceberg Table Spec - Optimistic Concurrency https://iceberg.apache.org/spec/, AWS Glue - Connecting to the Data Catalog using the Iceberg REST endpoint https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html, Apache Polaris documentation https://polaris.apache.org/, Apache Polaris graduation announcement 2026-02-19 https://polaris.apache.org/blog/2026/02/19/apache-polaris-graduates-to-top-level-project/, Unity Catalog OSS repository https://github.com/unitycatalog/unitycatalog, Project Nessie https://projectnessie.org/, Delta Lake PROTOCOL.md - Catalog-managed tables https://github.com/delta-io/delta/blob/master/PROTOCOL.md, Examples executed with pyiceberg 0.12.0 SqlCatalog on SQLite]
---

# Catalogs and Metastores

## TL;DR

- A catalog maps a table name to the table's current state: for Hive tables a directory plus a partition list, for Iceberg a pointer to the current metadata file, for catalog-managed Delta the authority on which commit won.
- For open table formats the catalog's one non-negotiable job is an atomic compare-and-swap of that pointer; everything else (discovery, permissions, credentials, lineage) is added value.
- The Hive Metastore stores every partition as a database row and leaves file listing to the engine, which is why it bottlenecks large lakes and cannot make multi-partition writes atomic.
- The Iceberg REST catalog specification turned the catalog into an HTTP API with server-side commit validation, credential vending, multi-table transactions and server-side scan planning, so any engine can talk to any compliant catalog.
- Glue, Polaris, Unity Catalog, Nessie and others now implement Iceberg REST; choose by governance model, engine coverage, and whether you need multi-table branching, not by format alone.
- One table, one catalog of record: two catalogs committing to the same location give two pointers and lost updates.

## Learning objectives

- Explain the Hive Metastore and its limitations for large lakes and table formats.
- Compare AWS Glue Data Catalog, Unity Catalog, Apache Polaris and Nessie.
- Explain the Iceberg REST catalog specification and what a REST server validates.
- Design a catalog strategy for multi-engine access.

## Core concepts

### What a catalog does

```mermaid
flowchart LR
    E1[Spark] --> C[Catalog]
    E2[Trino] --> C
    E3[Flink] --> C
    E4[DuckDB or pyiceberg] --> C
    C -->|name to current metadata location, CAS on commit| M[(Table metadata in object storage)]
    C -->|vended short-lived credentials| S[(Object storage: data and metadata files)]
    E1 -. reads and writes files .-> S
    E2 -. reads files .-> S
```

A catalog answers four questions, in decreasing order of how hard they are to replace:

1. **Where is this table's current state?**
   For Iceberg, the location of the current `metadata.json`; for Hive, a storage location plus partition locations.
2. **Did my commit win?**
   An atomic swap from the version a writer read to the version it wrote, so concurrent writers serialize.
3. **Who may do what?**
   Namespaces, grants, and increasingly the storage credentials an engine receives.
4. **What exists and what does it mean?**
   Search, descriptions, tags and lineage, which overlap with the discovery catalogs in [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md).

The first two make it a technical catalog; this note is about those, and about the access-control part where catalogs now enforce it.

### The Hive Metastore and its limits

The Hive Metastore (HMS) is a Thrift service in front of a relational database (MySQL or PostgreSQL in most deployments) holding databases, tables, columns, storage descriptors and one row per partition with its directory.
It became the de facto catalog of the Hadoop era because Hive, Spark, Presto, Trino and Impala all speak its Thrift API.

Its model breaks at scale and under concurrent writes:

- **Partitions as rows.**
  A table with years of hourly partitions and a few keys has millions of rows; planning calls `get_partitions_by_filter` and then the engine lists each partition directory, which on object storage is one paginated `LIST` per prefix (see [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md)).
- **No file-level truth.**
  HMS knows directories, not files, so a reader that lists while a writer is adding files sees a partial write; there is no snapshot of "the files that make up the table".
- **No multi-partition atomicity.**
  An overwrite of ten partitions is ten directory swaps plus ten metastore calls; a crash halfway leaves a mixed table.
- **Statistics are coarse and stale.**
  Table and partition statistics exist but are updated by explicit `ANALYZE` runs, not per commit.
- **Single-region operational burden.**
  You run, scale, back up and upgrade the service and its database yourself.

Iceberg and Delta can still use HMS as a catalog: Iceberg's `HiveCatalog` stores the current metadata location as a table property and swaps it under an HMS lock, and Delta registers tables there for discovery.
That uses HMS for the one thing it does well, an atomic update of a single row, and moves file tracking into the table format.

### The Iceberg REST catalog specification

Early Iceberg catalogs were client libraries (Hive, Glue, JDBC, Nessie, Hadoop), each reimplemented in Java, Python, Rust, Go and C++, and each needing its own credentials and network access from every engine.
The REST specification, an OpenAPI document in the Iceberg repository, replaces that with one HTTP protocol.
Endpoints in the current spec on `main` (December 2026) include:

| Endpoint | Purpose |
| :--- | :--- |
| `GET /v1/config` | catalog-provided client defaults and overrides, and the `prefix` for multi-tenant servers |
| `/v1/{prefix}/namespaces` and `/v1/{prefix}/namespaces/{namespace}` | create, list, load, update and drop namespaces |
| `/v1/{prefix}/namespaces/{namespace}/tables` and `.../tables/{table}` | create, list, load, drop tables; `POST` to a table commits updates with requirements |
| `/v1/{prefix}/transactions/commit` | atomic commit across several tables |
| `.../tables/{table}/plan` and `.../tasks` | server-side scan planning: the server returns file scan tasks |
| `.../tables/{table}/credentials` | refresh vended storage credentials |
| `/v1/{prefix}/namespaces/{namespace}/views` | Iceberg views |
| `/v1/{prefix}/namespaces/{namespace}/register` | register an existing metadata file as a table |

A commit is a list of updates (add snapshot, set current schema, set properties) plus a list of requirements such as `assert-ref-snapshot-id` or `assert-current-schema-id`.
The server applies the updates only if every requirement holds, which moves conflict detection to the server and lets it log, authorize and audit every change.
Credential vending works through the `X-Iceberg-Access-Delegation` header: the client asks for `vended-credentials` (short-lived, table-scoped storage credentials) or `remote-signing` (the server signs each storage request), so engines never hold long-lived bucket keys.

### The catalog landscape

| Catalog | What it is (December 2026) | Strengths | Watch out for |
| :--- | :--- | :--- | :--- |
| Hive Metastore | Thrift service on an RDBMS; the Hadoop-era default | universal engine support | partition-row scaling, no file-level snapshots, self-operated |
| AWS Glue Data Catalog | managed, HMS-compatible catalog; also serves the Iceberg REST API at `https://glue.<region>.amazonaws.com/iceberg` with SigV4 or OAuth 2.0 bearer tokens | serverless, integrated with Lake Formation grants, Athena, EMR, Redshift and S3 Tables | single-level namespaces in the REST API; AWS-only |
| Unity Catalog (OSS) | LF AI & Data sandbox project (latest release v0.7.0, October 2026); Databricks runs the commercial Unity Catalog | Delta-first governance across tables, volumes, functions and models; Iceberg REST and HMS-compatible APIs | OSS and Databricks feature sets differ; check the specific API you need |
| Apache Polaris | Iceberg REST catalog, Apache top-level project since February 2026 (latest 1.9.1, November 2026) | vendor-neutral, RBAC with principals, principal roles and catalog roles, credential vending, internal and external catalogs | Iceberg-centric; newer, so plan upgrades as the project moves |
| Project Nessie | transactional catalog with Git-like commits, branches and tags across tables; serves Iceberg REST | multi-table branches and atomic cross-table commits for experiments and write-audit-publish | another stateful service; branch semantics differ from Iceberg's per-table branches |

Several smaller REST implementations (for example Lakekeeper) and managed services (Snowflake Open Catalog, built on Polaris, and Amazon S3 Tables) follow the same API, which is the point: the protocol, not the vendor, is the integration surface.

### Delta and catalogs

Delta was designed to be self-describing: the `_delta_log` holds the truth, and a catalog only maps names to paths.
That changes with the catalog-managed tables feature (preview in Delta 4.0, named `catalogManaged` since 4.0.1 in January 2026): the catalog becomes the authority on which commit succeeded, and filesystem-based writers are blocked from such tables.
The move mirrors Iceberg's: commit arbitration, access control and multi-engine discovery all want a server in the loop.

### Designing a multi-engine catalog strategy

```mermaid
flowchart TD
    Q1{Most writers on one platform?} -->|Databricks| UC[Unity Catalog of record; expose Iceberg via UniForm and Iceberg REST]
    Q1 -->|AWS-native services| GL[Glue Data Catalog with Lake Formation; Iceberg REST for third-party engines]
    Q1 -->|Mixed or vendor-neutral| PO[Iceberg REST catalog such as Polaris; engines connect via REST]
    UC --> R[One catalog of record per table; others federate read-only]
    GL --> R
    PO --> R
    R --> N{Need cross-table branches for WAP or experiments?}
    N -->|yes| NE[Nessie or catalog with multi-table transactions]
    N -->|no| D[Done: enforce grants and vended credentials in the catalog]
```

Principles that survive vendor changes:

- **One writer-side catalog per table.**
  Other catalogs may federate it read-only (Polaris external catalogs, Unity Catalog federation), but only one may commit.
- **Prefer REST over client-side catalogs.**
  New engines integrate once, and permission checks happen server-side.
- **Vend credentials instead of sharing bucket keys.**
  Table-scoped, short-lived credentials make the catalog grant the real access boundary.
- **Keep the catalog's database highly available and backed up.**
  Losing the pointer table loses the mapping from names to metadata files; the files survive and can be re-registered with `register`, but only if you know which metadata file was current.
- **Test the commit path under concurrency**, not just reads; retries and conflict errors are where integrations differ.

## Worked examples

Both examples ran with pyiceberg 0.12.0 and its `SqlCatalog` backed by SQLite on the Apple M3 Pro machine used throughout this section; UUIDs differ on every run.

### Example 1: a catalog is a pointer table

```python
cat = SqlCatalog("local", uri=f"sqlite:///{WH}/catalog.db", warehouse=f"file://{WH}")
cat.create_namespace("shop")
cat.create_table("shop.t", schema=data.schema)
```

The SQLite database holds two tables, `iceberg_namespace_properties` and `iceberg_tables`, and the schema of the second is the whole idea:

```text
CREATE TABLE iceberg_tables (
	catalog_name VARCHAR(255) NOT NULL,
	table_namespace VARCHAR(255) NOT NULL,
	table_name VARCHAR(255) NOT NULL,
	metadata_location VARCHAR(1000),
	previous_metadata_location VARCHAR(1000),
	iceberg_type VARCHAR(5),
	PRIMARY KEY (catalog_name, table_namespace, table_name)
);
```

Schemas, snapshots and files live in the metadata files; the catalog stores one row per table with the current and previous metadata location.

### Example 2: two writers, one compare-and-swap

```python
writer_a = cat.load_table("shop.t")
writer_b = cat.load_table("shop.t")   # both start from metadata version 00000
writer_a.append(data)
writer_b.append(data)                 # B's base is now stale
```

```text
after create : ('shop', 't', '00000-4e6b4618-....metadata.json', None)
after A commit: ('shop', 't', '00001-78eda24c-....metadata.json', '00000-4e6b4618-....metadata.json')
Commit failed due to a concurrent update, retrying (1/4) in 110 ms
B committed: ('shop', 't', '00002-277854c4-....metadata.json', '00001-78eda24c-....metadata.json')
rows: 4
```

Writer B's first attempt tried to swap the pointer from `00000` to its own new file; the catalog's conditional update failed because the row already said `00001`.
pyiceberg reloaded the table, re-applied the append on top of `00001` (an append always still applies), and committed `00002` on the second attempt; both appends are present.
A REST catalog does the same check server-side with an `assert-ref-snapshot-id` requirement, and returns HTTP 409 when it fails.

### Example 3: connecting Spark to Glue's Iceberg REST endpoint (illustrative, not run)

Configuration keys from the AWS Glue documentation; shown without output because it needs an AWS account.

```python
spark = (SparkSession.builder
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "rest")
    .config("spark.sql.catalog.lake.uri", "https://glue.us-east-1.amazonaws.com/iceberg")
    .config("spark.sql.catalog.lake.warehouse", "123456789012")
    .config("spark.sql.catalog.lake.rest.sigv4-enabled", "true")
    .config("spark.sql.catalog.lake.rest.signing-name", "glue")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .getOrCreate())
```

Swapping the URI, warehouse and authentication for a Polaris or Unity Catalog endpoint leaves the rest of the job unchanged, which is the practical payoff of the REST protocol.

## Pitfalls

- Registering the same Iceberg table in two catalogs that both accept writes; each keeps its own pointer and commits silently diverge.
- Treating the catalog database as disposable; without the pointer you must work out which metadata file was current before re-registering.
- Using a file-system ("Hadoop") catalog on object storage, which relies on atomic rename that S3 does not provide.
- Leaving long-lived bucket credentials in every engine when the catalog could vend scoped ones, so catalog grants are bypassable.
- Keeping millions of Hive partitions and blaming the engine for slow planning; the metastore and per-partition listing are the bottleneck.
- Assuming every REST catalog implements every endpoint; check multi-table transactions, views, server-side planning and credential vending per product.
- Mixing catalog names and namespace depths across engines (Glue's REST API supports single-level namespaces), which breaks three-part names in shared SQL.

## Interview questions

> [!question]- stor-catalog-core-job | What is the one thing a catalog must provide for Iceberg, and why?
> An atomic compare-and-swap of the table's current metadata location.
> Object stores have no atomic multi-file commit, so the pointer swap is what makes a commit all-or-nothing and serializes concurrent writers.

> [!question]- stor-catalog-hms-limits | Why does the Hive Metastore struggle with large data lakes?
> It stores one row per partition and knows directories, not files, so planning lists many prefixes and readers can see partial writes.
> Multi-partition overwrites are not atomic, and statistics are only as fresh as the last ANALYZE.

> [!question]- stor-catalog-rest-why | What did the Iceberg REST catalog specification change?
> Catalogs became an HTTP protocol instead of per-language client libraries.
> Any engine can use any compliant catalog, and the server validates commit requirements, enforces permissions and can vend scoped storage credentials.

> [!question]- stor-catalog-commit-requirements | How does a REST catalog detect a conflicting commit?
> The client sends updates with requirements such as `assert-ref-snapshot-id`.
> The server applies them only if every requirement still holds, otherwise it rejects the commit and the client reloads and retries.

> [!question]- stor-catalog-credential-vending | What is credential vending and why does it matter?
> The catalog returns short-lived, table-scoped storage credentials (or signs requests) when an engine loads a table.
> Engines no longer hold broad bucket keys, so the catalog's grants become the real access boundary.

> [!question]- stor-catalog-two-catalogs | A team registers the same Iceberg table in Glue and in Polaris and writes through both. What goes wrong?
> Each catalog keeps its own current-metadata pointer, so commits through one are invisible to the other and later commits overwrite them.
> Pick one catalog of record for writes and federate read-only access from the other.

> [!question]- stor-catalog-nessie | When is Nessie a better fit than a plain Iceberg REST catalog?
> When you need Git-like branches and atomic commits across many tables, for example to stage a multi-table load on a branch, validate it, and merge it at once.
> Per-table Iceberg branches cannot make several tables change together.

> [!question]- stor-catalog-choose | How do you choose a catalog for a lakehouse used by Spark, Trino, Flink and Snowflake?
> Pick one catalog of record that speaks Iceberg REST, so every engine connects the same way.
> Then choose among Glue, Polaris or Unity Catalog by where most writers run, the governance features you need and operational ownership, and federate the rest read-only.

## Further reading

- [Iceberg REST catalog OpenAPI specification](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml) - endpoints, requirements and access delegation.
- [AWS Glue Iceberg REST endpoint](https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html).
- [Apache Polaris documentation](https://polaris.apache.org/), [Unity Catalog OSS](https://github.com/unitycatalog/unitycatalog) and [Project Nessie](https://projectnessie.org/).
- [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md) for the commit protocol the catalog arbitrates, and [Access Control and Row and Column Security](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md) for the grant models layered on top.
