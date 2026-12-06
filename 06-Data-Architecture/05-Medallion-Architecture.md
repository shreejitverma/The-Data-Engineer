---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [lakehouse-architecture]
est_hours: 1.5
aliases: [Medallion, Bronze silver gold, Multi-hop architecture]
sources: [Databricks glossary - Medallion architecture https://www.databricks.com/glossary/medallion-architecture, dbt Labs - How we structure our dbt projects https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1, Examples executed on DuckDB v2.0.1]
---

# Medallion Architecture

## TL;DR

- Medallion architecture organizes lakehouse tables into bronze (raw as received), silver (cleaned, conformed, deduplicated) and gold (business-ready, read-optimized) layers, with quality improving at each hop.
- Each layer is a contract: bronze promises completeness and replayability, silver promises correctness at the entity level, gold promises fitness for a named use.
- Cleansing and deduplication belong in silver, cross-source conformance in silver, and business rules, aggregation and denormalization in gold.
- It maps onto dbt as sources and staging for the bronze-to-silver boundary, intermediate models inside silver, and marts as gold.
- The common failures are layers without contracts: gold built straight from bronze, business logic in silver, consumers reading bronze, and a "platinum" layer added for every new need.
- Medallion is a naming convention for the old landing, staging, integration and mart idea, applied to tables in a lakehouse; the names matter less than the contracts.

## Learning objectives

- Define the bronze, silver and gold layers and the contract each offers its consumers.
- Place cleansing, conformance, deduplication, business rules and aggregation in the right layer.
- Explain common medallion anti-patterns and how to recognize them in an existing platform.
- Map medallion layers to dbt staging, intermediate and marts models.

## Core concepts

### Why layer at all

A single transformation from raw source data to a dashboard table mixes several jobs: parsing, typing, deduplication, joining sources, applying business definitions, aggregating.
When that one step is wrong, you cannot tell which job failed, you cannot reuse the cleaned data for a second consumer, and you cannot recompute without re-extracting from the source.
Layering splits those jobs so each intermediate result is stored, testable and reusable.
Databricks describes the medallion architecture as a pattern whose goal is to incrementally and progressively improve the structure and quality of data as it flows from bronze to silver to gold.
The idea is the same one the [warehouse](02-Data-Warehouse-Architecture.md) has used for decades with landing, staging, core and mart layers; the medallion names arrived with the [lakehouse](04-Lakehouse-Architecture.md).

```mermaid
flowchart LR
    S1[Databases via CDC] --> B[Bronze: raw, append-only, replayable]
    S2[Event streams] --> B
    S3[Files and APIs] --> B
    B --> SV[Silver: typed, validated, deduplicated, conformed entities]
    B -. rejected rows .-> Q[Quarantine]
    SV --> G1[Gold: finance marts]
    SV --> G2[Gold: product metrics]
    SV --> G3[Gold: ML feature tables]
    G1 --> C[BI, applications, models]
    G2 --> C
    G3 --> C
```

### The contract of each layer

| | Bronze | Silver | Gold |
| :--- | :--- | :--- | :--- |
| Promise to consumers | Everything the source sent, nothing lost, replayable | One correct, typed, current (or historized) row per business entity | Data shaped and defined for a named use case |
| Typical operations | Append, add ingestion metadata (load time, source file, offset) | Parse, cast, validate, deduplicate, apply CDC to current state, standardize codes, conform keys across sources, mask PII | Join to dimensions, apply business rules, aggregate, denormalize, compute metrics and features |
| Schema | Source schema, often semi-structured | Enforced, documented, evolves under control | Designed for consumers: star schemas, wide tables, aggregates |
| Granularity | As received, including duplicates and corrections | Entity or event grain | Grain of the use case, often aggregated |
| Who reads it | Pipelines, debugging engineers | Data engineers, analytics engineers, data scientists | Analysts, BI, applications, ML |
| Retention | Long; it is the replay source | As needed for history | As needed by consumers; rebuildable |
| Owner | Ingestion or platform team | Domain or data engineering team | Analytics engineering or the consuming domain |

### What goes where

The placement rule: put each operation in the earliest layer where it is true for every consumer.

- **Parsing and typing** are true for everyone, so they belong at the bronze-to-silver boundary.
- **Deduplication** of technical duplicates (retries, replays, at-least-once delivery) is true for everyone, so it belongs in silver; see [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).
- **Validation with quarantine** belongs in silver: rows that fail structural rules go to a quarantine table with a reason, rather than silently disappearing or breaking the load.
- **Conformance**, mapping customer ids from three sources to one key and standardizing country and currency codes, belongs in silver because every gold table depends on it.
- **Business rules** such as "revenue excludes refunds" or "an active user had a session in the last 28 days" belong in gold, because different consumers legitimately define them differently.
- **Aggregation and denormalization** belong in gold, shaped for the query patterns of each consumer.

Bronze should do as little as possible: if bronze applies a filter, data is lost before anyone can see that the filter was wrong.

### Mapping to dbt layers

dbt's guide to project structure describes three layers moving data from source-conformed to business-conformed: staging creates the atomic building blocks from source data, intermediate stacks purpose-built logic to prepare staging models for joining, and marts bring the pieces together into the entities the organization cares about.

| Medallion | dbt | Notes |
| :--- | :--- | :--- |
| Bronze | Sources (`sources.yml`), loaded by ingestion tools outside dbt | dbt reads bronze; it rarely writes it |
| Silver | Staging models (`stg_`), one per source table, plus intermediate models for conformance and entity resolution | Staging does renaming, casting and light cleaning; deduplication and conformance often live in intermediate models |
| Gold | Marts: facts, dimensions and wide entity tables | Business definitions and metrics; a semantic layer may sit on top |

The mapping is not one-to-one, and that is fine: dbt staging models are usually views with almost no logic, while a silver table in a lakehouse is usually materialized, deduplicated and conformed.
What must line up is the contract, not the folder name; see [dbt Project Structure and Best Practices](../11-Analytics-Engineering/05-dbt-Project-Structure-and-Best-Practices.md).

### Physical choices per layer

- **Bronze** is usually partitioned by ingestion date, append-only, and stored in a table format so it gets atomic appends and schema tracking; some teams keep a raw file copy as well.
- **Silver** is usually a merge target (CDC applied as upserts) clustered by the entity key or event date, and may keep history as type 2 dimensions; see [Modeling in the Lakehouse](../04-Data-Modeling/10-Modeling-in-the-Lakehouse.md).
- **Gold** is clustered for its consumers' filters and is often fully rebuildable from silver, which makes it the cheapest layer to change.

Streaming pipelines can use the same layers, with each hop a continuous job; the contracts do not change, only the latency.

### Anti-patterns

- **Gold from bronze.**
  A dashboard table built directly on raw data repeats cleaning logic and diverges from every other gold table.
- **Business logic in silver.**
  Filtering refunds out of the silver payments table hides them from the finance team that needs them.
- **Consumers in bronze.**
  Analysts querying bronze couple themselves to source schemas and see duplicates.
- **Layer inflation.**
  Adding platinum, diamond or "silver plus" layers whenever a need appears, instead of adding gold tables or intermediate models with clear contracts.
- **Copy-only layers.**
  A silver layer that is a byte-for-byte copy of bronze adds cost and no quality.
- **Silent drops.**
  Invalid rows filtered out with a `WHERE` clause, so row counts between layers cannot be reconciled.
- **Lossy bronze.**
  Bronze that keeps only the latest state of each record, so history and replay are gone.

## Worked examples

### Example 1: a payments pipeline through three layers

Run in the `duckdb` CLI (v2.0.1).
Bronze holds seven received records, including a retry duplicate (p-100), a later status change (p-101 refunded), a non-numeric amount, a missing account and inconsistent currency casing.

```sql
-- BRONZE: append-only, as received, plus ingestion metadata
CREATE TABLE bronze_payments AS SELECT * FROM (VALUES
  (1, '2026-12-01 09:00:00', 'p-100', 'acct-1', '25.00',  'EUR', 'captured'),
  (2, '2026-12-01 09:00:05', 'p-101', 'acct-2', '10.50',  'eur', 'captured'),
  (3, '2026-12-01 09:01:00', 'p-100', 'acct-1', '25.00',  'EUR', 'captured'),
  (4, '2026-12-01 09:02:00', 'p-102', 'acct-3', 'abc',    'EUR', 'captured'),
  (5, '2026-12-01 09:03:00', 'p-103', NULL,     '99.99',  'USD', 'captured'),
  (6, '2026-12-01 09:04:00', 'p-101', 'acct-2', '10.50',  'EUR', 'refunded'),
  (7, '2026-12-01 09:05:00', 'p-104', 'acct-1', '40.00',  'GBP', 'captured')
) t(ingest_seq, ingested_at, payment_id, account_id, amount_raw, currency_raw, status);

-- SILVER: typed, validated, deduplicated to latest state per payment
CREATE TABLE silver_candidates AS
SELECT ingest_seq, payment_id, account_id,
       TRY_CAST(amount_raw AS DECIMAL(12,2)) AS amount,
       upper(currency_raw) AS currency, status,
       CASE WHEN TRY_CAST(amount_raw AS DECIMAL(12,2)) IS NULL THEN 'amount not numeric'
            WHEN account_id IS NULL THEN 'missing account_id' END AS reject_reason
FROM bronze_payments;
CREATE TABLE quarantine_payments AS
SELECT * FROM silver_candidates WHERE reject_reason IS NOT NULL;
CREATE TABLE silver_payments AS
SELECT payment_id, account_id, amount, currency, status
FROM silver_candidates
WHERE reject_reason IS NULL
QUALIFY row_number() OVER (PARTITION BY payment_id ORDER BY ingest_seq DESC) = 1;

-- GOLD: business aggregate for one consumer
CREATE TABLE gold_captured_by_currency AS
SELECT currency, COUNT(*) AS payments, SUM(amount) AS captured_amount
FROM silver_payments WHERE status = 'captured'
GROUP BY currency;
```

Every bronze row must be accounted for:

```sql
SELECT 'bronze rows' AS check_name, COUNT(*) AS n FROM bronze_payments
UNION ALL SELECT 'quarantined', COUNT(*) FROM quarantine_payments
UNION ALL SELECT 'superseded or duplicate',
  (SELECT COUNT(*) FROM silver_candidates WHERE reject_reason IS NULL) - (SELECT COUNT(*) FROM silver_payments)
UNION ALL SELECT 'silver rows', COUNT(*) FROM silver_payments;
```

| check_name | n |
| :--- | ---: |
| bronze rows | 7 |
| quarantined | 2 |
| superseded or duplicate | 2 |
| silver rows | 3 |

The reconciliation closes: $7 = 2 + 2 + 3$.

| payment_id | reject_reason |
| :--- | :--- |
| p-102 | amount not numeric |
| p-103 | missing account_id |

| payment_id | account_id | amount | currency | status |
| :--- | :--- | ---: | :--- | :--- |
| p-100 | acct-1 | 25.00 | EUR | captured |
| p-101 | acct-2 | 10.50 | EUR | refunded |
| p-104 | acct-1 | 40.00 | GBP | captured |

| currency | payments | captured_amount |
| :--- | ---: | ---: |
| EUR | 1 | 25.00 |
| GBP | 1 | 40.00 |

Points worth defending in a review:

- The retry duplicate of p-100 and the earlier captured state of p-101 are both removed by one rule, latest by `ingest_seq` per payment, which needs a unique ordering column that only bronze's ingestion metadata provides.
- Silver keeps p-101 with status `refunded`, because "is this payment revenue" is a business question; the gold table answers it for one consumer by filtering on `captured`.
- Gold groups by currency instead of summing EUR and GBP together, because currency conversion is a business rule with its own rate source and belongs in a gold model that states which rate it used.
- The two quarantined rows are visible with reasons, so the source team can be told, and the counts reconcile; a `WHERE amount IS NOT NULL` in silver would have dropped them silently.

### Example 2: placing operations in an existing pipeline

A review of a customer pipeline finds these transformations.
The right layer follows from "earliest layer where it is true for every consumer".

| Transformation | Currently in | Should be in | Why |
| :--- | :--- | :--- | :--- |
| Parse JSON payload and cast timestamps to UTC | Gold dashboard model | Silver | Every consumer needs it |
| Drop test accounts created by QA | Bronze ingestion filter | Silver, flagged then filtered | Bronze must stay complete; whether test accounts matter can differ by consumer |
| Map CRM and billing customer ids to one customer key | Each gold model separately | Silver (intermediate) | Conformance must be done once or gold tables disagree |
| Define "active customer" as a purchase in 90 days | Silver customers table | Gold | A business definition that marketing and finance define differently |
| Monthly revenue by region | Gold | Gold | Aggregation for one use case |
| Hash email addresses | Gold | Silver | PII protection should apply before broad access, not after |

### Example 3: deciding whether a new "platinum" layer is needed

The ML team asks for a platinum layer of point-in-time correct feature tables built from gold.
The question to ask is whether the new tables have a different contract or just a different consumer.
Feature tables are consumer-shaped and rebuildable from silver, so they are gold tables owned by the ML team, possibly in their own schema.
Building them from finance-oriented gold tables would couple ML features to finance business rules, so they should read silver directly.
No new layer is needed; a new set of gold tables with their own owner is.

## Pitfalls

- Building gold tables directly from bronze, skipping the shared cleaning in silver.
- Putting consumer-specific business rules in silver, so other consumers inherit them unknowingly.
- Filtering or deduplicating in bronze, which destroys the replay source.
- Dropping invalid rows silently instead of quarantining them with a reason and reconciling counts.
- Making silver a copy of bronze with no added guarantees.
- Adding layers instead of adding tables with clear owners and contracts.
- Letting analysts read bronze for "the freshest data", coupling dashboards to source schemas.
- Deduplicating on a non-unique ordering column, so reruns choose different rows; see [Window Functions](../02-SQL/07-Window-Functions.md).

## Interview questions

> [!question]- arch-medallion-contracts | What does each medallion layer promise its consumers?
> Bronze promises completeness and replayability of what the source sent.
> Silver promises one correct, typed, deduplicated and conformed row per entity or event.
> Gold promises data shaped and defined for a specific use case.

> [!question]- arch-medallion-placement-rule | What rule decides which layer a transformation belongs in?
> Put it in the earliest layer where it is true for every consumer.
> Typing and deduplication are universal, so silver; business definitions differ by consumer, so gold.

> [!question]- arch-medallion-dedup-where | Why does deduplication belong in silver rather than bronze?
> Bronze must keep everything received so the pipeline can be replayed and audited.
> Deduplicating in silver keeps the evidence and lets you change the dedup rule and recompute.

> [!question]- arch-medallion-dbt-mapping | How do medallion layers map to dbt layers?
> Bronze corresponds to dbt sources, silver to staging plus intermediate models, and gold to marts.
> The mapping is loose; what must match is each layer's contract, not its folder name.

> [!question]- arch-medallion-quarantine | Why quarantine invalid rows instead of filtering them out?
> Filtering hides data loss and breaks reconciliation between layers.
> A quarantine table with a reason keeps counts explainable and gives the source team something to fix.

> [!question]- arch-medallion-anti-patterns | Name three medallion anti-patterns.
> Gold built straight from bronze, business rules baked into silver, and consumers reading bronze directly.
> Layer inflation such as adding a platinum layer for every new need is a fourth.

> [!question]- arch-medallion-same-as-warehouse | Is medallion a new idea?
> No.
> It is the warehouse's landing, staging, integration and mart layering renamed for lakehouse tables, and its value comes from the same contracts.

## Further reading

- Databricks glossary, [Medallion architecture](https://www.databricks.com/glossary/medallion-architecture) - the original framing.
- dbt Labs, [How we structure our dbt projects](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview) - staging, intermediate and marts.
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd edition, chapter 1 - the staging and presentation areas medallion inherits.
- [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) - gating publication between layers.
- [Case Study: CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md) - medallion layers in an end-to-end design.
