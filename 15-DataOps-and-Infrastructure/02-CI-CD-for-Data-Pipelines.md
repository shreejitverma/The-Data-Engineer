---
type: concept
track: [platform, pipelines]
tier: core
status: solid
prereqs: [dataops-principles, git-and-collaboration-for-data-teams]
est_hours: 2
aliases: [Data CI/CD, Slim CI, Blue-green deployment for data, Data rollback]
sources: [dbt documentation - Defer https://docs.getdbt.com/reference/node-selection/defer, dbt documentation - Node selection methods state https://docs.getdbt.com/reference/node-selection/methods, dbt documentation - clone https://docs.getdbt.com/reference/commands/clone, Delta Lake documentation - Table utility commands RESTORE https://docs.delta.io/latest/delta-utility.html, Apache Iceberg documentation - Spark procedures https://iceberg.apache.org/docs/latest/spark-procedures/, Snowflake documentation - Understanding and using Time Travel https://docs.snowflake.com/en/user-guide/data-time-travel, Humble and Farley - Continuous Delivery ch. 5 and ch. 12, Examples executed with dbt Core 1.12.8 and dbt-duckdb 1.11.1 and DuckDB v2.0.1]
---

# CI/CD for Data Pipelines

## TL;DR

- CI for data runs the same gates as software CI (lint, unit tests, build) plus two data-specific ones: building only the changed models against production inputs, and diffing their output against production.
- dbt's slim CI pattern selects `state:modified+` and uses `--defer --state` so unchanged upstream models resolve to production; in the example below a PR touching one model built 2 of 5 models and ran its 2 tests.
- Deploy data changes blue-green: build the new version next to the old one, audit it, then switch consumers with one atomic metadata change such as a view swap or table swap.
- Rolling back code does not roll back data; data rollback needs versioned tables (time travel, snapshots, restore) or the previous version kept side by side.
- Promote one immutable artifact through environments, and make schema changes backward compatible with expand-and-contract so producers and consumers can deploy independently.

## Learning objectives

- Build CI for SQL, dbt and Python pipelines, including state-based selection and data diffs.
- Deploy pipelines with blue-green switches and versioned tables.
- Promote changes across development, staging and production environments.
- Roll back data and code safely, and know the retention limits that bound rollback.

## Core concepts

### Why data CI/CD is different

Generic CI/CD, including progressive delivery, canaries and GitOps, is covered in The Distinguished Engineer's [Progressive Delivery and Deployment Pipelines](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_06_Infrastructure_as_Code_and_Delivery/Chapter_06_Progressive_Delivery_and_Deployment_Pipelines.md) and [Progressive Delivery, Rollbacks and Feature Flags](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/07-Packaging-and-Release/Progressive-Delivery-Rollbacks-and-Feature-Flags.md).
Three properties of data pipelines change how those ideas apply:

- **The artifact operates on state.**
  A service deploy replaces running code; a pipeline deploy changes code that rewrites durable tables, so a bad deploy leaves bad data behind after it is reverted.
- **Correctness depends on production data.**
  A model can compile, pass unit tests on fixtures, and still produce wrong numbers on real data, so CI needs realistic inputs.
- **Builds are expensive.**
  Rebuilding every model in a 2,000-model project on every pull request costs hours and warehouse credits, so CI must select what a change affects.

### The pipeline from commit to production

```mermaid
flowchart LR
    PR[Pull request] --> L[Lint and compile: sqlfluff, ruff, dbt parse]
    L --> U[Unit tests: pytest, dbt unit tests]
    U --> S[Select changed models and their children]
    S --> B[Build selection in an isolated CI schema, deferring unchanged parents to prod]
    B --> T[Data tests on the built models]
    T --> D[Data diff vs production]
    D --> R[Human review of code and diff]
    R --> M[Merge]
    M --> ART[Build one versioned artifact]
    ART --> STG[Deploy to staging]
    STG --> PRD[Deploy to production: blue-green build, audit, switch]
    PRD --> MON[Monitor and keep previous version for rollback]
```

Each stage exists to catch a different class of error early and cheaply:

| Stage | Catches | Typical tools |
| :--- | :--- | :--- |
| Lint and compile | Syntax errors, broken refs, style drift | sqlfluff, ruff, `dbt parse`, `dbt compile` |
| Unit tests | Logic bugs on known inputs | pytest, dbt unit tests; see [Testing Data Pipeline Code](04-Testing-Data-Pipeline-Code.md) |
| Selective build | Runtime SQL errors, type errors on real data | dbt state selection, SQLMesh plans |
| Data tests | Broken keys, nulls, failed relationships on the new output | dbt data tests; see [dbt Testing and Documentation](../11-Analytics-Engineering/04-dbt-Testing-and-Documentation.md) |
| Data diff | Unintended changes in values, row counts and distributions | A keyed comparison of CI output with production |
| Review | Wrong intent, risky design | Code review with the diff attached |

### Selecting what to build: state comparison

dbt writes a `manifest.json` describing every node and its checksum on each run.
Saving production's manifest gives CI a baseline: `state:modified` selects nodes whose definitions differ from the saved manifest, and the `+` suffix adds everything downstream of them.
`--defer --state` then resolves `ref()`s to unselected models against the production relations listed in the saved manifest, so CI does not rebuild unchanged parents.
dbt's documentation is explicit that deferral requires both flags (or, from dbt 1.11, the `DBT_ENGINE_DEFER` and `DBT_ENGINE_STATE` environment variables), and that a parent is deferred only when it is not selected and does not already exist in the CI target, unless `--favor-state` is set.
`dbt clone` is the alternative when CI needs physical copies: it creates zero-copy clones on Snowflake, Databricks and BigQuery and pointer views elsewhere.
SQLMesh reaches the same goal differently, with plans and virtual environments that reuse unchanged model versions; see [SQLMesh and Transformation Alternatives](../11-Analytics-Engineering/07-SQLMesh-and-Transformation-Alternatives.md).

For Python pipelines the same idea is test selection by changed files plus a dependency graph, or simply running the fast suite every time and the slow integration suite on changes under specific paths.

### Data diffs

A data diff joins the CI build of a model to its production version on the model's grain and classifies each key as added, removed, changed or unchanged, often with per-column change counts.
It answers the reviewer's real question, "what will this change do to the numbers", which neither the SQL diff nor passing tests answer.
An expected change shows up as a diff the author explains in the pull request; an unexpected diff in a model the author did not mean to affect is the most valuable signal CI produces.
The cost is that it needs the CI and production outputs in one engine and a declared grain for each model; [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) covers the comparison techniques.

### Environments and promotion

The standard ladder is development, CI, staging and production, but what is promoted matters more than how many rungs there are:

- **Promote one immutable artifact.**
  Build the container image or package once from the merged commit, tag it with the commit SHA, and deploy that same artifact to each environment with environment-specific configuration injected at deploy time.
  Rebuilding per environment means production runs something that was never tested.
- **Configuration is data, not code branches.**
  Schemas, warehouses, credentials and schedules differ per environment; logic should not.
  dbt targets and per-environment variables do this for SQL; [configuration precedence](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/13-Robust-Scripting/Configuration-Precedence.md) covers the general pattern.
- **Declarative deployment.**
  Orchestrator DAGs, Kubernetes manifests and infrastructure are deployed from git by a controller or pipeline, never by hand; GitOps with Argo CD or Flux is covered in [GitOps Delivery: Argo CD and Flux](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_07_GitOps_Delivery_Argo_CD_and_Flux.md).

How to make staging and CI environments realistic without copying all of production is in [Environments and Data Versioning](06-Environments-and-Data-Versioning.md).

### Blue-green deployment for data

Blue-green for services runs two fleets and moves traffic.
Blue-green for data builds a second version of a dataset and moves readers:

1. **Build green** next to blue: a new table version (`revenue__v2`), a new schema, or a table-format branch.
2. **Audit green**: data tests, row counts, reconciliation against blue and against sources, data diff.
3. **Switch** readers with one atomic metadata operation: `CREATE OR REPLACE VIEW revenue AS SELECT * FROM revenue__v2`, Snowflake `ALTER TABLE ... SWAP WITH`, a schema rename, or publishing a branch.
4. **Keep blue** for a rollback window, then drop it.

The cost is double storage and compute during the overlap and the discipline that every consumer reads through the stable name (the view or the main branch), never the versioned table.
For incremental models that append to a large table, a full blue-green copy is often unaffordable; write-audit-publish on a branch or staging partition gives the same guarantee for the new partitions only.

### Rolling back code versus data

Reverting a commit and redeploying fixes future runs.
It does nothing to the partitions the bad version already wrote, nor to the downstream tables built from them.
Data rollback options, from cheapest to most expensive:

| Mechanism | How | Bound |
| :--- | :--- | :--- |
| Switch back | Point the view or alias back at the previous version kept by blue-green | Only while the old version is retained |
| Table-format time travel | Delta `RESTORE TABLE t TO VERSION AS OF n`; Iceberg `CALL catalog.system.rollback_to_snapshot('db.t', id)`; Snowflake `CREATE TABLE t_restored CLONE t AT(OFFSET => -3600)` then swap | Snapshot and file retention: Delta `VACUUM` and Iceberg snapshot expiry remove old files; Snowflake Time Travel retention is set per object (default 1 day) |
| Recompute | Rerun pure tasks for the affected partitions with the fixed code | Requires raw data retained and idempotent tasks; see [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) |

Rollback must also cover downstream: restoring one table while its children still hold values derived from the bad version leaves the platform inconsistent, so use [lineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) to find and rebuild them.
Table-format specifics are in [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) and [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md).

### Schema changes: expand and contract

A breaking schema change (renaming or retyping a column) deployed in one step breaks every consumer that has not deployed in the same instant, which in a data platform with many independent consumers is never.
Expand and contract splits it into compatible steps:

1. **Expand:** add the new column alongside the old one and populate both.
2. **Migrate:** move consumers to the new column, tracked through lineage and announced through the [data contract](../13-Data-Quality-and-Observability/04-Data-Contracts.md).
3. **Contract:** after a deprecation window with no reads of the old column, drop it.

Each step is independently deployable and reversible, which is what continuous delivery requires; compatibility rules are in [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md).

## Worked examples

### Example 1: slim CI with dbt state selection and deferral

The project has five models on DuckDB (`stg_orders`, `stg_customers`, `dim_country`, `fct_revenue`, `rpt_revenue_share`) and two tests on `fct_revenue`.
It ran with dbt Core 1.12.8 and dbt-duckdb 1.11.1.
The CI target attaches the production database read-only, which plays the role of a warehouse where CI and production schemas are both visible:

```yaml
# profiles.yml
shop:
  target: prod
  outputs:
    prod:
      type: duckdb
      path: prod.duckdb
    ci:
      type: duckdb
      path: ci.duckdb
      attach:
        - path: prod.duckdb
          read_only: true
```

```sh
dbt build --target prod                       # production run; keep its manifest
mkdir -p prod_state && cp target/manifest.json prod_state/
# the pull request changes one line in models/fct_revenue.sql:
#   where status <> 'cancelled'   ->   where status not in ('cancelled', 'refunded')
dbt ls --select state:modified+ --state prod_state --output name
dbt build --select state:modified+ --defer --state prod_state --target ci
```

```text
Done. PASS=7 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=7
--- dbt ls --select state:modified+ --state prod_state
fct_revenue
rpt_revenue_share
not_null_fct_revenue_country
unique_fct_revenue_country
--- dbt build --select state:modified+ --defer --state prod_state --target ci
1 of 4 OK created sql table model main.fct_revenue ............................. [OK in 1.48s]
2 of 4 PASS not_null_fct_revenue_country ....................................... [PASS in 1.56s]
3 of 4 PASS unique_fct_revenue_country ......................................... [PASS in 0.95s]
4 of 4 OK created sql table model main.rpt_revenue_share ....................... [OK in 0.13s]
Done. PASS=4 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=4
```

The production run built all five models and two tests (seven nodes).
CI selected only the changed model, its child and its tests, and `fct_revenue`'s `ref('stg_orders')` resolved to the production table because `stg_orders` was neither selected nor present in the CI database.
Before the CI profile attached production, the same command failed with `Catalog Error: Table with name "prod.main.stg_orders" does not exist`, which shows what deferral does: it rewrites the reference to the production relation, and CI must be able to read it.
In a real warehouse that means the CI role needs read access to production schemas, which is a deliberate security decision.

### Example 2: data diff of the CI build against production

```sql
ATTACH 'prod.duckdb' AS prod (READ_ONLY);
ATTACH 'ci.duckdb' AS ci (READ_ONLY);
SELECT coalesce(p.country, c.country) AS country,
       p.revenue AS prod_revenue, c.revenue AS ci_revenue,
       CASE WHEN p.country IS NULL THEN 'added'
            WHEN c.country IS NULL THEN 'removed'
            WHEN p.revenue IS DISTINCT FROM c.revenue THEN 'changed'
            ELSE 'same' END AS diff
FROM prod.main.fct_revenue p
FULL OUTER JOIN ci.main.fct_revenue c USING (country)
ORDER BY country;
```

| country | prod_revenue | ci_revenue | diff |
| :--- | ---: | ---: | :--- |
| DE | 25.50 | 25.50 | same |
| FR | 40.00 | 20.00 | changed |

The diff states the change's business effect: France loses the 20.00 refunded order and Germany is unaffected.
That is the line a reviewer should see in the pull request, next to the SQL change.
`IS DISTINCT FROM` treats two NULLs as equal and a NULL against a value as different, which plain `<>` would not; see [NULLs and Three-Valued Logic](../02-SQL/02-NULLs-and-Three-Valued-Logic.md).
The `FULL OUTER JOIN` on the model's grain is what catches added and removed keys; a diff on aggregates alone would miss a change that moves revenue between countries while preserving the total.

### Example 3: blue-green switch and rollback with versioned tables

Run in the `duckdb` CLI (v2.0.1); `orders` holds the same five orders as the dbt example.

```sql
-- version 1 is live; consumers only ever read the view
CREATE TABLE revenue__v1 AS
  SELECT country, sum(amount) AS revenue FROM orders WHERE status <> 'cancelled' GROUP BY country;
CREATE VIEW revenue AS SELECT * FROM revenue__v1;

-- deploy: build version 2 next to version 1, consumers still see version 1
CREATE TABLE revenue__v2 AS
  SELECT country, sum(amount) AS revenue FROM orders WHERE status NOT IN ('cancelled', 'refunded') GROUP BY country;

-- audit green before switching
SELECT 'v1' AS version, count(*) AS rows, count(DISTINCT country) AS keys, sum(revenue) AS total FROM revenue__v1
UNION ALL
SELECT 'v2', count(*), count(DISTINCT country), sum(revenue) FROM revenue__v2
ORDER BY version;
```

| version | rows | keys | total |
| :--- | ---: | ---: | ---: |
| v1 | 2 | 2 | 65.50 |
| v2 | 2 | 2 | 45.50 |

The audit confirms the grain is unchanged (two rows, two unique keys) and the total dropped by exactly the 20.00 refund, which is the expected effect; any other difference would block the switch.

```sql
CREATE OR REPLACE VIEW revenue AS SELECT * FROM revenue__v2;   -- switch
SELECT 'after switch' AS stage, * FROM revenue ORDER BY country;

CREATE OR REPLACE VIEW revenue AS SELECT * FROM revenue__v1;   -- rollback
SELECT 'after rollback' AS stage, * FROM revenue ORDER BY country;
```

| stage | country | revenue |
| :--- | :--- | ---: |
| after switch | DE | 25.50 |
| after switch | FR | 20.00 |

| stage | country | revenue |
| :--- | :--- | ---: |
| after rollback | DE | 25.50 |
| after rollback | FR | 40.00 |

Both the switch and the rollback are single metadata changes that take effect for all readers at once, and rollback needs no recomputation because version 1 was never modified.
The same pattern at warehouse scale uses schema-level swaps (build into `analytics__green`, then swap) or table-format branches.

### Example 4: rolling back a table with time travel (illustrative)

These commands were not run here; they are the documented forms for each platform.

```sql
-- Delta Lake: inspect history, then restore an earlier version
DESCRIBE HISTORY sales.fct_revenue;
RESTORE TABLE sales.fct_revenue TO VERSION AS OF 41;

-- Apache Iceberg with Spark: roll the table's current snapshot back
CALL prod.system.rollback_to_snapshot('sales.fct_revenue', 5781947118336215154);

-- Snowflake: clone the table as of one hour ago, then swap it in atomically
CREATE TABLE sales.fct_revenue_restored CLONE sales.fct_revenue AT(OFFSET => -3600);
ALTER TABLE sales.fct_revenue SWAP WITH sales.fct_revenue_restored;
```

Each works only while the old version's data files are retained: Delta `VACUUM` deletes files older than the retention threshold, Iceberg snapshot expiry removes old snapshots and their unreferenced files, and Snowflake keeps history only for the object's Time Travel retention period.
Set those retention windows at least as long as the time it takes to detect a bad deploy, or the rollback you plan on will not exist when you need it.

## Pitfalls

- Running `dbt build` on the whole project in every pull request, so CI is slow, expensive and eventually skipped.
- Using `--defer` without understanding that CI then reads production relations, which needs read access and can mix environments in surprising ways.
- Letting the saved production manifest go stale, so `state:modified` compares against an old baseline and selects too much or too little.
- Reviewing SQL diffs without data diffs, so value changes in untouched-looking models go unnoticed.
- Rebuilding artifacts per environment instead of promoting the one that was tested.
- Pointing consumers at versioned physical tables instead of a stable name, which makes blue-green switches impossible.
- Assuming a code revert fixes data already written by the bad version.
- Setting snapshot expiry, `VACUUM` retention or Time Travel shorter than the time it takes to notice a bad deploy.
- Renaming or retyping a column in one deploy instead of expand and contract.
- Granting CI write access to production schemas in order to make deferral work.

## Interview questions

> [!question]- ops-cicd-slim-ci | What does dbt's slim CI do, and why?
> It builds `state:modified+` (changed models and their descendants) and defers unchanged parents to production with `--defer --state`.
> CI then costs a fraction of a full build while still testing changes on production inputs.

> [!question]- ops-cicd-defer-semantics | When does dbt defer a ref to the state manifest's relation?
> When the referenced node is not selected and does not exist in the current target, or when `--favor-state` is set.
> Both `--defer` and `--state` are required.

> [!question]- ops-cicd-data-diff | What does a data diff add over passing tests?
> It shows the change's effect on values: keys added, removed or changed relative to production.
> Tests check invariants; a diff reveals unintended but valid-looking changes.

> [!question]- ops-cicd-blue-green | How do you do a blue-green deployment of a table?
> Build the new version next to the old, audit it, then switch readers with an atomic metadata change such as a view or table swap.
> Keep the old version for a rollback window; consumers must read only the stable name.

> [!question]- ops-cicd-code-vs-data-rollback | Why is reverting the commit not a complete rollback for a data pipeline?
> The bad version already wrote partitions, and downstream tables were built from them.
> Restore or recompute those partitions and their descendants, found through lineage.

> [!question]- ops-cicd-retention | What limits how far back you can roll back a Delta or Iceberg table?
> Retention of old data files and snapshots: Delta `VACUUM` and Iceberg snapshot expiry delete them.
> Retention must exceed the time to detect a bad deploy.

> [!question]- ops-cicd-promote-artifact | Why promote one artifact instead of rebuilding per environment?
> A rebuilt artifact is not the one that was tested; dependencies or build inputs may differ.
> Build once from the merged commit and inject environment configuration at deploy time.

> [!question]- ops-cicd-expand-contract | How do you rename a column used by many consumers without breaking them?
> Expand by adding the new column and populating both, migrate consumers, then contract by dropping the old column after a deprecation window.
> Each step is compatible and independently reversible.

> [!question]- ops-cicd-incremental-blue-green | Why is full blue-green often impractical for large incremental tables, and what replaces it?
> Copying a multi-terabyte table per deploy doubles storage and build time.
> Write-audit-publish on a branch or staging partition validates only the new data before it becomes visible.

## Further reading

- dbt documentation, [Defer](https://docs.getdbt.com/reference/node-selection/defer), [state selection](https://docs.getdbt.com/reference/node-selection/methods) and [clone](https://docs.getdbt.com/reference/commands/clone).
- Delta Lake documentation, [table utility commands](https://docs.delta.io/latest/delta-utility.html) - `RESTORE`, `VACUUM` and history.
- Apache Iceberg documentation, [Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/) - `rollback_to_snapshot` and snapshot expiry.
- Snowflake documentation, [Time Travel](https://docs.snowflake.com/en/user-guide/data-time-travel).
- Jez Humble and David Farley, *Continuous Delivery* (Addison-Wesley, 2010), ch. 5 on the deployment pipeline and ch. 12 on managing data.
- [Git and Collaboration for Data Teams](../01-Foundations/05-Git-and-Collaboration-for-Data-Teams.md) - branching and review that feed this pipeline.

## Related in the library

- [Progressive Delivery and Deployment Pipelines](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_06_Infrastructure_as_Code_and_Delivery/Chapter_06_Progressive_Delivery_and_Deployment_Pipelines.md) - blue-green, canary and promotion waves for services.
- [Progressive Delivery, Rollbacks and Feature Flags](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/07-Packaging-and-Release/Progressive-Delivery-Rollbacks-and-Feature-Flags.md) - rollback mechanics and feature flags.
- [GitOps Delivery: Argo CD and Flux](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_07_GitOps_Delivery_Argo_CD_and_Flux.md) - declarative deployment from git.
- [Docker, Kubernetes, CI/CD and Cloud](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/09-Docker-Kubernetes-CICD-Cloud.md) - general CI/CD and deployment strategy questions.
