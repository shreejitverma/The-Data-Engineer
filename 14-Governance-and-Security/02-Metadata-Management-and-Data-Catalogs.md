---
type: concept
track: [platform, pipelines, analytics]
tier: core
status: solid
prereqs: [data-governance-fundamentals]
est_hours: 1.5
aliases: [Data catalog, Metadata management, DataHub, OpenMetadata, Amundsen, Business glossary]
sources: [DataHub documentation - Architecture https://docs.datahub.com/docs/architecture/architecture, DataHub documentation - Ingestion architecture https://docs.datahub.com/docs/architecture/metadata-ingestion, OpenMetadata documentation - High-level design https://docs.open-metadata.org/latest/main-concepts/high-level-design, Amundsen repository (archived) https://github.com/amundsen-io/amundsen, DuckDB documentation - duckdb_columns and duckdb_tables https://duckdb.org/docs/stable/sql/meta/duckdb_table_functions, DAMA-DMBOK 2nd ed. ch. 12 Metadata Management, Examples executed on DuckDB v2.0.1]
---

# Metadata Management and Data Catalogs

## TL;DR

- Metadata is data about data in three kinds: technical (schemas, types, locations, statistics), business (definitions, owners, glossary terms, classifications) and operational (runs, freshness, quality results, lineage, usage).
- A data catalog collects all three into a searchable graph so people can find data, judge whether to trust it, and so governance can be enforced from the same source of truth.
- Engine-facing technical catalogs (Hive Metastore, Glue, Unity Catalog, Polaris) tell engines where tables are; discovery catalogs (DataHub, OpenMetadata) tell people what tables mean and whether to use them; most platforms need both.
- Ingestion must be automated: pull connectors harvest technical metadata on a schedule, and pipelines push operational metadata (dbt artifacts, OpenLineage events, check results) as they run; hand-maintained metadata is stale within weeks.
- Adoption is the real success criterion: put the catalog where people already work, show trust signals (owner, freshness, certification, usage), and measure search success rather than the number of documented tables.

## Learning objectives

- Distinguish technical, business and operational metadata, and name the source of each.
- Compare DataHub, OpenMetadata and Amundsen on architecture and status.
- Automate metadata ingestion with pull and push mechanisms, including classification and tag propagation.
- Drive catalog adoption and measure it.

## Core concepts

### The three kinds of metadata

| Kind | Examples | Produced by | Changes |
| :--- | :--- | :--- | :--- |
| Technical | schemas, column types, partitioning, file locations, row counts, table sizes, view definitions | engines and storage (information schema, metastores, file footers) | on every DDL and load |
| Business | descriptions, owners, domains, glossary terms, sensitivity classifications, certification status | people: owners and stewards, sometimes with suggestions from tools | slowly, by decision |
| Operational | job runs, freshness, quality check results, lineage, query and usage logs, cost | orchestrators, engines, observability and quality tools | continuously |

Each kind answers a different question.
Technical metadata says what exists and where; business metadata says what it means and whether you may use it; operational metadata says whether it is healthy right now and who depends on it.
A catalog that holds only technical metadata is a schema browser; the value comes from joining all three on the same asset page.

### Technical catalogs versus discovery catalogs

The word "catalog" names two different systems:

- **Engine-facing technical catalogs** (Hive Metastore, AWS Glue Data Catalog, Unity Catalog, Apache Polaris, Nessie) are on the query path: engines ask them where a table's metadata lives and commit new versions through them.
  They are authoritative for table state and must be highly available; their design is covered in [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md).
- **Discovery and governance catalogs** (DataHub, OpenMetadata, Amundsen, and commercial products) are off the query path: they ingest metadata from many systems, including the technical catalogs, BI tools, orchestrators and SaaS sources, and present it to people and to policy engines.

Some products blur the line (Unity Catalog adds discovery and governance features to a technical catalog), but the distinction still guides design: an outage of the discovery catalog must never stop queries.

### Catalog architecture

```mermaid
flowchart LR
    subgraph Sources
        WH[Warehouse and lake: information schema, metastore]
        BI[BI tools]
        ORC[Orchestrator and dbt artifacts]
        OL[OpenLineage events]
        DQ[Quality and observability results]
    end
    WH -->|pull connector on a schedule| ING[Ingestion]
    BI -->|pull| ING
    ORC -->|push after each run| ING
    OL -->|push| ING
    DQ -->|push| ING
    ING --> G[(Metadata store: entities, aspects, relationships)]
    G --> S[Search index]
    G --> API[APIs: REST or GraphQL]
    S --> UI[Catalog UI]
    API --> UI
    API --> POL[Policy engines: masking, access, retention]
    API --> BOT[Integrations: SQL editor, chat, CI]
```

- **Pull** connectors query a source's metadata on a schedule; they are easy to deploy and cover systems you do not control, but lag behind changes.
- **Push** emitters send metadata from the system that produced it at the moment it changes; they are fresher and carry run-level detail, but every producer must be instrumented.
- The store models assets as entities with typed aspects (ownership, schema, tags, lineage) and relationships, backed by a database, a search index and sometimes a graph store.

### DataHub, OpenMetadata and Amundsen

| | DataHub | OpenMetadata | Amundsen |
| :--- | :--- | :--- | :--- |
| Origin | LinkedIn, open-sourced 2020 | the OpenMetadata project (Collate) | Lyft |
| Metadata model | schema-first model of entities and aspects, defined in PDL | entities defined as JSON Schemas; Java, Python and TypeScript types generated from them | metadata service over a graph (Neo4j) or Apache Atlas backend |
| Change transport | metadata change proposals sent over Kafka or REST; a consumer job writes them to the metadata service (GMS) | REST API server; entities stored as JSON in MySQL or PostgreSQL, change events in a table, no Kafka required | batch ingestion with the databuilder library |
| Ingestion | Python framework with pull connectors, plus push emitters for any system | Python ingestion framework with connectors | databuilder jobs |
| Status (December 2026) | active; v1.9.1 released November 2026 | active; 1.12.x and 2.1.x releases in November 2026 | repository archived in 2026; last databuilder release 7.5.1 in August 2024 |

How to choose, briefly:

- DataHub's Kafka-based, stream-oriented design suits large organizations that want push-based, near-real-time metadata and are comfortable operating Kafka.
- OpenMetadata's single API server with a relational store is simpler to run and its JSON-schema model is easy to extend, which suits smaller platform teams.
- Amundsen should not be chosen for new deployments, because the project's repository is archived; existing users should plan a migration.
- Commercial catalogs trade cost for less operations and more polished adoption features; evaluate them on connector coverage for your stack and on the adoption features below.

### Automating ingestion

Manual documentation drives produce a burst of descriptions that rot.
Durable metadata comes from automation at four points:

- **Harvest technical metadata** from information schemas and metastores on a schedule, including view definitions for lineage parsing.
- **Push operational metadata from pipelines**: dbt writes `manifest.json` and `run_results.json` artifacts after each run, OpenLineage integrations emit run events (see [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md)), and quality tools publish check results.
- **Keep business metadata as code** where engineers work: model descriptions, owners and tags in dbt YAML or contract files, reviewed in pull requests and synced to the catalog, so a schema change and its documentation ship together.
- **Classify automatically, confirm by hand**: name patterns, value sampling and detectors suggest sensitivity tags; a steward confirms them, and confirmed tags propagate along column lineage so derived columns inherit them.
  Classification techniques are covered in [PII, Masking and Anonymization](04-PII-Masking-and-Anonymization.md).

### Driving adoption

A catalog nobody opens has no value, however complete.
What tends to work:

- **Meet people in their tools**: catalog lookups in the SQL editor, BI tool and chat; links from dashboards to the asset page.
- **Show trust signals first**: owner, certification badge, freshness, last quality result and how many people query the asset; usage-ranked search results surface the tables colleagues actually use.
- **Certify a small set** of tier-one assets and make that status visible, so "which table should I use?" has a default answer.
- **Make the catalog the path to access**: request access from the asset page, approved by the owner recorded there; this creates a reason to visit and keeps ownership current.
- **Measure**: weekly active users, search-to-click rate, share of queries hitting certified assets, and time for a new hire to find a dataset.

## Worked examples

### Example 1: harvesting technical and operational metadata

A small warehouse in DuckDB (v2.0.1), with a table comment and a column comment as business metadata:

```sql
CREATE SCHEMA sales;
CREATE TABLE sales.customers (customer_id BIGINT PRIMARY KEY, email VARCHAR, full_name VARCHAR,
                              country VARCHAR, created_at TIMESTAMP);
CREATE TABLE sales.orders (order_id BIGINT PRIMARY KEY, customer_id BIGINT, amount DECIMAL(12,2),
                           ship_address VARCHAR, ordered_at TIMESTAMP);
CREATE VIEW sales.daily_revenue AS
  SELECT CAST(ordered_at AS DATE) AS day, SUM(amount) AS revenue FROM sales.orders GROUP BY 1;
CREATE VIEW sales.marketing_audience AS SELECT customer_id, email AS contact, country FROM sales.customers;
COMMENT ON TABLE sales.orders IS 'One row per order placed on the web shop; owner: checkout-team';
COMMENT ON COLUMN sales.orders.amount IS 'Order total in USD including tax';
INSERT INTO sales.customers SELECT i, 'user' || i || '@example.com', 'Name ' || i, 'US', TIMESTAMP '2026-01-01' + to_days(i)
  FROM range(1, 501) t(i);
INSERT INTO sales.orders SELECT i, 1 + i % 500, 10 + i % 90, i || ' Main St', TIMESTAMP '2026-02-01' + to_hours(i)
  FROM range(1, 2001) t(i);
CREATE TABLE sales.audience_export AS SELECT * FROM sales.marketing_audience;
```

A pull connector is, at heart, a set of queries against the engine's own metadata functions:

```sql
CREATE TABLE catalog_columns AS
SELECT schema_name || '.' || table_name AS asset, column_name, data_type, is_nullable, comment AS description
FROM duckdb_columns() WHERE schema_name = 'sales';

CREATE TABLE catalog_assets AS
SELECT schema_name || '.' || table_name AS asset, 'table' AS kind, estimated_size AS approx_rows, comment AS description
FROM duckdb_tables() WHERE schema_name = 'sales'
UNION ALL
SELECT schema_name || '.' || view_name, 'view', NULL, comment
FROM duckdb_views() WHERE schema_name = 'sales';

SELECT * FROM catalog_assets ORDER BY asset;
```

| asset | kind | approx_rows | description |
| :--- | :--- | ---: | :--- |
| sales.audience_export | table | 500 | NULL |
| sales.customers | table | 500 | NULL |
| sales.daily_revenue | view | NULL | NULL |
| sales.marketing_audience | view | NULL | NULL |
| sales.orders | table | 2000 | One row per order placed on the web shop; owner: checkout-team |

```sql
SELECT asset, column_name, data_type, description FROM catalog_columns
WHERE asset = 'sales.orders' ORDER BY column_name;
```

| asset | column_name | data_type | description |
| :--- | :--- | :--- | :--- |
| sales.orders | amount | DECIMAL(12,2) | Order total in USD including tax |
| sales.orders | customer_id | BIGINT | NULL |
| sales.orders | order_id | BIGINT | NULL |
| sales.orders | ordered_at | TIMESTAMP | NULL |
| sales.orders | ship_address | VARCHAR | NULL |

The harvest is complete for technical metadata and almost empty for business metadata: only two descriptions exist, and the owner is buried in free text.
That is the normal starting point, and it is why owners and descriptions should be structured fields maintained as code rather than comments.
`estimated_size` is the engine's row estimate, which is exact here but approximate in general; operational metadata should say how it was measured.

### Example 2: suggested classifications and propagation along lineage

Name-based rules suggest sensitivity tags for a steward to confirm:

```sql
CREATE TABLE classification_rules AS SELECT * FROM (VALUES
  ('(^|_)e?mail($|_)', 'pii.email'),
  ('(^|_)(full_)?name($|_)', 'pii.name'),
  ('address', 'pii.address')
) t(pattern, tag);
CREATE TABLE column_tags AS
SELECT c.asset, c.column_name, r.tag, 'suggested' AS status
FROM catalog_columns c JOIN classification_rules r ON regexp_matches(c.column_name, r.pattern);
SELECT * FROM column_tags ORDER BY asset, column_name;
```

| asset | column_name | tag | status |
| :--- | :--- | :--- | :--- |
| sales.customers | email | pii.email | suggested |
| sales.customers | full_name | pii.name | suggested |
| sales.orders | ship_address | pii.address | suggested |

The rules miss `marketing_audience.contact` and `audience_export.contact`, which hold the same email addresses under a different name.
Column lineage closes the gap: tags flow from a source column to every column derived from it.

```sql
CREATE TABLE column_lineage AS SELECT * FROM (VALUES
  ('sales.customers', 'email', 'sales.marketing_audience', 'contact'),
  ('sales.marketing_audience', 'contact', 'sales.audience_export', 'contact'),
  ('sales.orders', 'amount', 'sales.daily_revenue', 'revenue')
) t(src_asset, src_col, dst_asset, dst_col);

WITH RECURSIVE inherited(asset, column_name, tag, via) AS (
  SELECT asset, column_name, tag, asset || '.' || column_name FROM column_tags
  UNION
  SELECT l.dst_asset, l.dst_col, i.tag, i.via
  FROM inherited i JOIN column_lineage l ON l.src_asset = i.asset AND l.src_col = i.column_name
)
SELECT i.asset, i.column_name, i.tag,
       CASE WHEN t.tag IS NULL THEN 'inherited from ' || i.via ELSE 'matched by name rule' END AS source
FROM inherited i LEFT JOIN column_tags t USING (asset, column_name, tag)
ORDER BY i.asset, i.column_name;
```

| asset | column_name | tag | source |
| :--- | :--- | :--- | :--- |
| sales.audience_export | contact | pii.email | inherited from sales.customers.email |
| sales.customers | email | pii.email | matched by name rule |
| sales.customers | full_name | pii.name | matched by name rule |
| sales.marketing_audience | contact | pii.email | inherited from sales.customers.email |
| sales.orders | ship_address | pii.address | matched by name rule |

Both derived `contact` columns now carry `pii.email`, so a tag-based masking policy covers the export table that a name rule would have left exposed.
Propagation must follow direct lineage edges only; propagating through a `COUNT` or a hash would over-classify aggregates, which is why the OpenLineage column facet distinguishes transformation types and masking.
Each output was identical on two runs.

### Example 3: choosing a catalog for a 200-table platform

A reasoned decision for a team of four platform engineers running dbt on a cloud warehouse, Airflow, and one BI tool:

- Amundsen is out because its repository is archived.
- DataHub fits if the company already runs Kafka and wants push-based metadata from many producers; otherwise it adds Kafka and several services to operate.
- OpenMetadata fits a small team: one server and a relational store, connectors for the warehouse, dbt, Airflow and the BI tool.
- Whichever is chosen, the first milestone is not coverage but adoption: owners and certification for the 20 tier-one models, catalog links from every BI dashboard, and access requests routed through asset pages.

## Pitfalls

- Treating the discovery catalog as the source of truth for table locations, or putting it on the query path.
- Launching with a documentation drive instead of automated harvesting and metadata-as-code, so descriptions rot.
- Owners stored as free text in comments instead of structured, validated fields.
- Classifying by column names only, missing renamed copies; propagate along lineage and sample values.
- Propagating sensitivity tags through aggregations and hashes, which over-classifies and erodes trust in tags.
- Measuring success by tables documented rather than by search success and active users.
- Choosing a catalog without checking project health; an archived project becomes a migration.

## Interview questions

> [!question]- gov-catalog-kinds | Name the three kinds of metadata and a source for each.
> Technical metadata such as schemas and statistics comes from engines and metastores.
> Business metadata such as definitions, owners and classifications comes from people, ideally as code.
> Operational metadata such as runs, freshness, quality results, lineage and usage comes from orchestrators, engines and quality tools.

> [!question]- gov-catalog-technical-vs-discovery | How does a technical catalog like Glue or Unity differ from a discovery catalog like DataHub?
> A technical catalog is on the query path: engines use it to locate and commit table versions, so it must be authoritative and highly available.
> A discovery catalog ingests metadata from many systems for people and policy engines and is off the query path.
> Most platforms need both.

> [!question]- gov-catalog-push-pull | Compare push and pull metadata ingestion.
> Pull connectors query sources on a schedule; they are easy to deploy and cover systems you do not control, but lag.
> Push emitters send metadata from the producer when it changes; they are fresh and carry run detail, but need instrumentation.
> Use pull for coverage and push for pipelines you own.

> [!question]- gov-catalog-datahub-vs-openmetadata | What is the main architectural difference between DataHub and OpenMetadata?
> DataHub is stream-oriented: metadata change proposals flow over Kafka or REST to its metadata service, with a schema-first entity and aspect model.
> OpenMetadata centres on one REST API server with JSON-schema-defined entities stored in a relational database and no Kafka requirement.
> DataHub scales push-based metadata further; OpenMetadata is simpler to operate.

> [!question]- gov-catalog-amundsen | Would you adopt Amundsen for a new platform today?
> No.
> Its repository is archived and its last databuilder release was in August 2024, so it receives no fixes or new connectors.
> Existing users should plan a migration.

> [!question]- gov-catalog-propagation | Why propagate classification tags along lineage, and where should propagation stop?
> Derived columns often hold the same sensitive values under new names, which name-based rules miss.
> Propagating along direct lineage edges tags them automatically so masking policies cover them.
> Stop at aggregations and masking transformations, or every metric becomes "PII".

> [!question]- gov-catalog-adoption | How do you get people to actually use a data catalog?
> Put it in the tools they use, show trust signals like owner, certification, freshness and usage, and certify a small set of default tables.
> Route access requests through asset pages.
> Measure active users and search success, not tables documented.

> [!question]- gov-catalog-as-code | Why keep business metadata as code next to the models?
> Descriptions, owners and tags then change in the same pull request as the schema, are reviewed, and cannot drift silently.
> The catalog syncs them instead of being edited by hand.
> It makes metadata part of the definition of done.

## Further reading

- DataHub, [architecture](https://docs.datahub.com/docs/architecture/architecture) and [ingestion architecture](https://docs.datahub.com/docs/architecture/metadata-ingestion).
- OpenMetadata, [high-level design](https://docs.open-metadata.org/latest/main-concepts/high-level-design).
- [Amundsen repository](https://github.com/amundsen-io/amundsen) - archived; useful as a reference design.
- DAMA International, DAMA-DMBOK, 2nd edition, chapter 12 (Metadata Management).
- [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md) - Hive Metastore, Glue, Unity Catalog, Polaris and the Iceberg REST catalog.
- [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) - where the lineage a catalog displays comes from.
