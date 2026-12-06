---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework, modern-data-stack-reference-architectures]
est_hours: 2
aliases: [Teradata to Snowflake migration, Data warehouse modernization, Cloud warehouse migration]
sources: [SQLGlot documentation https://sqlglot.com/sqlglot.html, Google Cloud - BigQuery date functions https://cloud.google.com/bigquery/docs/reference/standard-sql/date_functions, Google Cloud - BigQuery pricing https://cloud.google.com/bigquery/pricing, Snowflake documentation - Overview of warehouses https://docs.snowflake.com/en/user-guide/warehouses-overview, Snowflake documentation - Working with resource monitors https://docs.snowflake.com/en/user-guide/resource-monitors, Fowler - StranglerFigApplication (martinfowler.com 2004), Examples executed with SQLGlot 30.38.0 and DuckDB v2.0.1]
---

# Case Study: Warehouse Migration to the Cloud

## TL;DR

- A warehouse migration is a parity project with a deadline: move data, translate code, prove the new platform returns the same answers, then switch consumers over domain by domain with a rollback path.
- Start from usage, not inventory: query logs typically show that a large share of tables and scripts is dead, and not migrating them is the cheapest optimisation available.
- Automated dialect translation (SQLGlot or a vendor tool) handles syntax; the dangerous differences are semantic (integer division, NULL ordering, string padding, time zones, rounding), so every migrated output is validated by row-level and aggregate parity checks.
- Run old and new in parallel per domain until parity holds for a full business cycle (including month-end), cut over consumers, keep the legacy system read-only as the rollback, then decommission.
- Cost control is designed in from day one (workload-isolated warehouses, auto-suspend, resource monitors, bytes-billed limits), because consumption pricing turns every inefficient legacy query into a recurring bill.

## Learning objectives

- Plan a phased migration from an on-premises warehouse.
- Translate SQL dialects and validate parity.
- Run dual pipelines and cut over safely.
- Control cost after migration.

## Requirements

### Functional

- Migrate a 400 TB on-premises MPP warehouse (Teradata-style) with 12,000 tables, 25,000 SQL scripts and stored procedures, and 3,000 BI reports to a cloud warehouse.
- Re-point upstream loads (files, CDC, batch extracts) to the cloud platform.
- Re-point downstream consumers (BI, extracts to partners, ML feature jobs) without changing their numbers.
- Preserve history needed for regulatory reporting (7 years of finance data).
- Decommission the legacy appliance before its support contract renews.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Correctness | Every migrated report and extract matches legacy output, exactly for counts and money, within agreed tolerance for floating-point measures |
| Downtime | No consumer outage longer than a planned 4-hour window per domain cutover |
| Rollback | Any domain can revert to legacy within 1 business day until decommission |
| Timeline | Complete within 12 months |
| Security | Access policies, masking and audit at least as strict as legacy |
| Cost | Steady-state cloud spend within budget, with per-team showback |

### Out of scope

- Redesigning the data model (a lift, shift and fix, not a rebuild); modelling improvements follow after cutover.
- Migrating source operational systems.
- Choosing the target vendor, which is assumed made; the design works for Snowflake, BigQuery and Databricks SQL with dialect-specific details.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Legacy compressed data | 400 TB, Parquet export about the same size |
| Tables read in the last 90 days (from query logs) | 55 percent |
| Scripts translating and compiling without manual edits | 85 percent |
| Manual effort per remaining script, including test | 2 hours |
| Report rework | 0.75 hours per report |
| Team | 12 engineers at 30 focused hours per week |
| Network | 10 Gbps at 70 percent efficiency |
| Daily new and changed data during dual run | 1.5 TB |

The script `migration_estimates.py` computes:

```text
bulk transfer days over 10 Gbps at 70%   5.3
active tables                            6,600
active data TB if size tracks table count 220
scripts needing manual work              3,750
manual engineer-hours                    7,500
report rework engineer-hours             2,250
weeks for 12 engineers at 30 h/week      27.1
daily incremental transfer hours         0.48
weekly parity scan TB (active data)      220
weekly parity scan cost at $6.25/TiB on-demand $ 1,251
```

What the numbers say:

- The bulk copy is $400 \times 10^{12} \times 8 / (10^{10} \times 0.7) \approx 5.3$ days of saturated link, so it is a scheduled background job, not a weekend task; daily deltas take under half an hour.
- Usage pruning matters more than transfer speed: only 6,600 of 12,000 tables were read in 90 days, and their data (about 220 TB if size tracks count, which must be checked per table) is the real scope.
- Translation is the critical path: 3,750 scripts need manual work, 7,500 hours, plus 2,250 hours of report rework, about 27 weeks for 12 engineers, which is why automated translation rate and usage pruning dominate the plan.
- Weekly full-fingerprint parity over the active data on BigQuery on-demand would cost about $1,251 per week, cheap insurance compared with a wrong finance report.

## Design

```mermaid
flowchart LR
    subgraph Legacy[On-premises]
      SRC1[Source systems] --> ETL1[Legacy ETL and BTEQ]
      ETL1 --> TD[(Legacy MPP warehouse)]
      TD --> BI1[BI reports and extracts]
    end
    subgraph Migration[Migration factory]
      QL[Query logs and lineage] --> AS[Assessment: usage, complexity, waves]
      AS --> TR[SQLGlot translation plus manual fixes]
      TD -->|bulk export to Parquet| OBJ[(Cloud object storage landing)]
      TR --> CI[CI: compile, unit tests, parity tests]
    end
    subgraph Cloud[Cloud platform]
      SRC1 -->|re-pointed loads and CDC| LND[(Landing)]
      OBJ --> CW[(Cloud warehouse: Snowflake, BigQuery or Databricks SQL)]
      LND --> DBT[dbt models from translated code]
      DBT --> CW
      CW --> BI2[Re-pointed BI and extracts]
    end
    TD -.->|daily outputs| PAR[Parity service]
    CW -.->|daily outputs| PAR
    PAR --> GATE[Cutover gate per domain]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Target warehouse | Snowflake (or BigQuery, Databricks SQL) | Separated storage and compute, elastic workload isolation, managed operations | Self-managed Trino on a lakehouse; Amazon Redshift | [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md) |
| Assessment | Query-log mining plus column-level lineage | Finds dead objects, hot objects and dependency order for waves | Interviews and spreadsheets only | [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) |
| Historical data | Export to Parquet in object storage, then load or query as external or Iceberg tables | Parallel, restartable, verifiable by file checksums | Vendor migration services, physical transfer appliances for slow links | [File-Based Ingestion](../07-Ingestion-and-Integration/06-File-Based-Ingestion.md) |
| Ongoing loads | Re-point sources to land in the cloud first; CDC for databases | New data arrives in the cloud natively; legacy is fed from the same landing during dual run | Keep loading legacy and replicate to cloud | [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) |
| Code translation | SQLGlot for automated transpilation, then dbt models | Open source, many dialects, scriptable in CI | Vendor converters (for example Snowflake SnowConvert, BigQuery translation service) | [SQL Dialects Compared](../02-SQL/16-SQL-Dialects-Compared.md) |
| Transformation framework | dbt with tests and CI | Version control, tests and lineage the legacy scripts lacked | Stored procedures in the target | [dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md) |
| Parity validation | Automated row-level and aggregate comparison per output | Objective cutover criteria | Manual spot checks | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |
| Orchestration | Airflow or Dagster driving both legacy and cloud pipelines during dual run | One schedule, comparable runs | Separate schedulers that drift | [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |

### Data model and inventory

| Artefact | Key | Notes |
| :--- | :--- | :--- |
| `migration.objects` | Legacy object name | Type, size, last read, readers, wave, owner, status (not started, translated, parity passing, cut over, retired) |
| `migration.lineage` | (`upstream`, `downstream`) | From query logs and parsed SQL; defines wave order |
| `migration.parity_runs` | (`object`, `business_date`, `run_id`) | Row counts, fingerprints, diffs, tolerance used, pass or fail |
| `migration.waves` | Wave id | Domains, cutover date, rollback deadline |

## Deep dives

### Assessment and wave planning

The inventory alone (12,000 tables, 25,000 scripts) says nothing about what matters.
Query logs do: for each object, who read it, how often and when last, which turns a migration of everything into a migration of what is used.
Objects unread for 90 days are archived to object storage as Parquet with a catalog entry and are not translated; if someone needs one, it is restored on request, which happens rarely.
Lineage parsed from the scripts orders the work: a wave is a business domain (finance, marketing, supply chain) with its sources, transformations and consumers, migrated together so a cutover never splits a dependency chain across platforms.
The first wave is a domain with real users but modest risk, so the factory (tooling, tests, runbooks) is proven before finance month-end depends on it.
This is the strangler-fig approach applied to data: the new platform grows around the old one domain by domain until nothing is left.

### Dialect translation: syntax is easy, semantics are not

SQLGlot parses one dialect into an abstract syntax tree and generates another, which handles the bulk of syntactic differences automatically.
The run below (SQLGlot 30.38.0) transpiles three representative Teradata queries:

```text
sqlglot 30.38.0
-- qualify_top
snowflake: SELECT customer_id, order_ts, amount FROM sales.orders QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC NULLS LAST) = 1
bigquery: SELECT customer_id, order_ts, amount FROM sales.orders QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC) = 1
-- date_arith
snowflake: SELECT order_id, CAST(order_ts AS DATE) - 30 AS cutoff, ADD_MONTHS(order_date, 1) AS next_month FROM sales.orders WHERE order_date > CAST('2026-01-01' AS DATE)
bigquery: SELECT order_id, CAST(order_ts AS DATE) - 30 AS cutoff, ADD_MONTHS(order_date, 1) AS next_month FROM sales.orders WHERE order_date > CAST('2026-01-01' AS DATE)
-- top_n
snowflake: SELECT region, SUM(amount) AS total FROM sales.orders GROUP BY region ORDER BY total DESC NULLS LAST LIMIT 10
bigquery: SELECT region, SUM(amount) AS total FROM sales.orders GROUP BY region ORDER BY total DESC LIMIT 10
```

Three lessons are visible in this output.
`SEL` and `TOP 10` became `SELECT` and `LIMIT 10`, the easy part.
For Snowflake, SQLGlot added `NULLS LAST` to descending sorts because Teradata and Snowflake order NULLs differently by default, which preserves which row `ROW_NUMBER() = 1` picks; a hand translation would likely miss it.
For BigQuery, `ADD_MONTHS` passed through unchanged, but BigQuery's date function reference has no `ADD_MONTHS` (it uses `DATE_ADD` with an interval), so this query will fail to compile.
Compile failures are the good case, because CI catches them; the bad case is a construct that compiles on both and means different things.

Semantic differences that compile cleanly and change answers:

- Integer division: Teradata truncates `7 / 2` to 3, while Snowflake returns a decimal and BigQuery a float.
- NULL ordering defaults, as above, which change top-N and deduplication results.
- Fixed-width `CHAR` padding and trailing-space comparison rules.
- Case sensitivity of string comparison and of identifiers.
- Timestamp precision and time-zone handling of `TIMESTAMP` without zone.
- Rounding of decimals in intermediate results and of `AVG` over integers.

The general dialect map is in [SQL Dialects Compared](../02-SQL/16-SQL-Dialects-Compared.md); the migration's job is to catch these with tests, not memory.

### Parity validation

Parity is the cutover criterion, so it is automated, per output, per business date.
For each migrated table, report or extract, the parity service compares legacy and cloud results at three levels:

1. Row counts and control totals (sum of money columns per day and key dimension).
2. Order-independent fingerprints per key bucket, as in [Case Study: CDC to Lakehouse](05-Case-Study-CDC-to-Lakehouse.md), to localise differences cheaply on large tables.
3. Row-level differences for the mismatched buckets, in both directions, with tolerance rules for floating-point columns.

The DuckDB run below reproduces the integer-division trap: the legacy report computed average items per order with truncating integer division, and the translated one with `/`.

```sql
SELECT 'only in legacy' AS side, * FROM (SELECT * FROM legacy_out EXCEPT ALL SELECT * FROM new_out)
UNION ALL
SELECT 'only in new', * FROM (SELECT * FROM new_out EXCEPT ALL SELECT * FROM legacy_out)
ORDER BY region, side;
```

| side | region | orders | items | avg_items |
| :--- | :--- | ---: | ---: | ---: |
| only in legacy | north | 2 | 7 | 3.0 |
| only in new | north | 2 | 7 | 3.5 |

Only `north` differs, because 7 items over 2 orders is where truncation bites; `south` (10 over 2) and `east` (NULL) agree, which is exactly why spot checks miss this class of bug.
The fix is a business decision, not a technical one: the legacy number was arguably wrong, so the team either reproduces truncation to achieve parity and fixes it later as a tracked change, or fixes it now and documents the expected difference so the parity check accepts it.
Either way the difference is recorded in `migration.parity_runs`, never waved through.

### Dual run, cutover and rollback

Each domain runs on both platforms for at least one full business cycle (a month-end close for finance, a campaign cycle for marketing), fed from the same landing data so differences come from code, not inputs.
The cutover gate for a domain requires parity passing on every output for the cycle, performance within targets on the cloud platform, access policies verified, and consumers' owners signed off.

```mermaid
stateDiagram-v2
    [*] --> Assessed
    Assessed --> Translated: code converted and compiling
    Translated --> DualRun: loads and models running on both platforms
    DualRun --> DualRun: parity failures fixed and rerun
    DualRun --> CutOver: gate passed, consumers re-pointed
    CutOver --> DualRun: rollback within window
    CutOver --> LegacyReadOnly: rollback window ends
    LegacyReadOnly --> Retired: data archived, legacy objects dropped
    Retired --> [*]
```

Consumers are re-pointed through an indirection where possible (a DNS name, a BI connection alias, or a semantic layer), so cutover and rollback are configuration changes, not edits to 3,000 reports.
After cutover the legacy domain keeps running read-only for the rollback window, and is then frozen and archived.
Decommissioning is a milestone with its own checklist: final archive to object storage, regulatory retention confirmed, licences and support contracts ended, which is where the business case is realised.

### Cost control after migration

On an appliance, an inefficient query only slows others; on a consumption-priced warehouse it costs money every time it runs.
Controls designed in from day one:

- Workload isolation: separate warehouses (or reservations) for loading, transformation, BI and ad hoc work, sized independently, so a runaway notebook cannot starve finance reports and costs are attributable.
- Auto-suspend and auto-resume on every Snowflake warehouse, keeping in mind per-second billing with a 60-second minimum per resume.
- Resource monitors with credit quotas that notify and then suspend warehouses (Snowflake), or custom quotas and maximum bytes billed (BigQuery).
- Partitioning and clustering of large fact tables aligned with the dominant filters, and pre-aggregated tables for heavy dashboards; see [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).
- Showback per team from query history, reviewed monthly, with the top 20 most expensive queries as a standing agenda item.

Legacy queries are often written for an appliance (full scans, wide `SELECT *`, nightly rebuilds of whole tables), so the first quarter after cutover is a tuning project: incremental models, pruning-friendly predicates and retired reports.

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Migration style | Lift, shift and fix by domain | Big-bang cutover, or full redesign first | Reduces risk and proves parity incrementally; cost is a long dual-run period and two platforms' bills |
| Scope | Migrate only objects used in 90 days | Migrate everything | Cuts work roughly in half here; cost is a restore path for rare requests |
| Translation | SQLGlot plus manual fixes, into dbt | Vendor converter, or rewrite by hand | Scriptable in CI and dialect-agnostic; vendor tools may cover procedural code better |
| Parity criterion | Automated row-level and aggregate parity per output | Business sign-off from spot checks | Objective and repeatable; cost is building the parity service and accepting documented differences |
| Legacy feed during dual run | Both platforms fed from one cloud landing | Legacy keeps its own feeds | Same inputs isolate code differences; cost is reverse-feeding legacy for a while |
| Consumer cutover | Indirection layer | Edit every report | Fast cutover and rollback; cost is setting up the indirection first |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Silent semantic difference | Parity mismatches on specific rows | Row-level diffs, documented decisions, tests for known dialect traps |
| Hidden consumers discovered at cutover | Query logs and access logs on legacy after cutover | Watch legacy logs during the rollback window; extend the window |
| Dual-run drift because inputs differ | Parity failures on raw layers | Single landing feeding both platforms |
| Performance regression on the cloud platform | Query runtime comparison | Clustering, materialisation, warehouse sizing before cutover |
| Cost spike after cutover | Daily spend by warehouse and team | Resource monitors, bytes-billed caps, top-query reviews |
| Month-end failure in the first close | Finance reconciliation | Do not cut over finance before a full dual-run close |
| Schedule slip from translation backlog | Burn-down of objects by status | Prune scope with usage data, add automation for recurring patterns |

## Interview questions

> [!question]- sd-warehouse-migration-usage-first | Why start a warehouse migration from query logs rather than the object inventory?
> Usage shows which tables, scripts and reports actually matter, and often a large share is dead.
> Not migrating dead objects is the cheapest saving in the programme.
> Lineage from the same logs orders the work into domain waves.

> [!question]- sd-warehouse-migration-semantics | Why is automated SQL translation not enough?
> Transpilers fix syntax, but some constructs compile on both platforms and mean different things.
> Integer division, NULL ordering, CHAR padding, case sensitivity and time zones change answers silently.
> Only parity tests on real outputs catch them reliably.

> [!question]- sd-warehouse-migration-nulls-last | Why did SQLGlot add NULLS LAST when translating a Teradata window to Snowflake?
> The two engines order NULLs differently by default, so the same ORDER BY would pick a different first row.
> Adding the explicit clause preserves the legacy semantics of top-N and deduplication queries.
> It shows the kind of difference a manual translation would likely miss.

> [!question]- sd-warehouse-migration-parity | How do you prove a migrated report matches the legacy one?
> Compare counts and control totals, then bucketed fingerprints, then row-level differences in both directions with tolerance rules.
> Record every difference and its decision instead of waving it through.
> Run it per business date for a full cycle before cutover.

> [!question]- sd-warehouse-migration-legacy-bug | Parity fails because the legacy report was wrong; what do you do?
> Make an explicit decision: reproduce the legacy behaviour for parity and fix later, or fix now and document the expected difference.
> Either way the difference is recorded and approved by the report owner.
> Silent fixes during migration destroy trust in the new platform.

> [!question]- sd-warehouse-migration-dual-run | How long should old and new pipelines run in parallel?
> At least one full business cycle per domain, including month-end for finance.
> Cycle-specific logic such as closes and restatements only runs then.
> Feed both from the same landing data so differences come from code.

> [!question]- sd-warehouse-migration-rollback | How do you make cutover reversible?
> Re-point consumers through an indirection such as a connection alias or semantic layer, and keep legacy running read-only for a rollback window.
> Rollback is then a configuration change within a day.
> Decommission only after the window closes and legacy logs show no remaining readers.

> [!question]- sd-warehouse-migration-cost | Why does cloud cost often rise after a migration, and how do you prevent it?
> Consumption pricing charges for every inefficient legacy query that the appliance absorbed for free.
> Isolate workloads, enable auto-suspend, set resource monitors or bytes-billed caps, and cluster large tables.
> Review the most expensive queries and retire unused reports in the first quarter after cutover.

## Further reading

- [SQLGlot documentation](https://sqlglot.com/sqlglot.html) - dialect support and the transpile API used in the example.
- [Snowflake resource monitors](https://docs.snowflake.com/en/user-guide/resource-monitors) and [warehouse overview](https://docs.snowflake.com/en/user-guide/warehouses-overview) - credit quotas, sizes and billing.
- [BigQuery pricing](https://cloud.google.com/bigquery/pricing) - on-demand bytes scanned and capacity pricing.
- Martin Fowler, "StranglerFigApplication", martinfowler.com, 2004 - incremental replacement of a legacy system.
- [SQL Dialects Compared](../02-SQL/16-SQL-Dialects-Compared.md) and [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) - the target landscape.

## Related in the library

- [The Distinguished Engineer: Schema Evolution and Migration](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Schema-Evolution-and-Migration.md) - migration strategies for live systems.
- [The Distinguished Engineer: Technology Comparison Matrix](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Technology-Comparison-Matrix.md) - comparing data stores and platforms.
