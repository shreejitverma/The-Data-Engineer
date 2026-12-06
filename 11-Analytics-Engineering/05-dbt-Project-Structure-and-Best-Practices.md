---
type: concept
track: [analytics, pipelines]
tier: core
status: solid
prereqs: [dbt-testing-and-documentation]
est_hours: 2
aliases: [dbt Mesh, dbt project layout, staging intermediate marts, dbt groups and access]
sources: [dbt Labs - How we structure our dbt projects https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview, dbt documentation - Node selection methods (state and result) https://docs.getdbt.com/reference/node-selection/methods, dbt documentation - Defer https://docs.getdbt.com/reference/node-selection/defer, dbt documentation - clone https://docs.getdbt.com/reference/commands/clone, dbt documentation - Model access https://docs.getdbt.com/docs/mesh/govern/model-access, dbt documentation - Model versions https://docs.getdbt.com/docs/mesh/govern/model-versions, dbt documentation - Project dependencies (Enterprise plans; checked 2026-12-06) https://docs.getdbt.com/docs/mesh/govern/project-dependencies, Examples executed with dbt-core 1.12.8 and dbt-duckdb 1.11.1 on DuckDB and state selection re-run on dbt 2.0.14]
---

# dbt Project Structure and Best Practices

## TL;DR

- Organize models as staging (one per source table, source-conformed, views), intermediate (business logic building blocks) and marts (business-conformed entities consumed by people and tools).
- `source()` appears only in staging, so every raw table has one entry point and a source change touches one file.
- Slim CI (owned by [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md)) builds `state:modified+` and defers the rest to production; its efficiency in a big project depends on state subselectors and on keeping environment-dependent code out of models.
- `dbt retry` reruns only what failed, and `dbt clone` copies production relations into a CI or dev schema (zero-copy where the platform supports it).
- At scale, groups and `access` make models private to a team, contracts and versions make public models safe to depend on, and cross-project `ref` (dbt platform Enterprise plans) splits one project into many.
- Conventions only help if they are enforced: SQL linting, naming rules and a project evaluator in CI.

## Learning objectives

- Organize staging, intermediate and mart layers and explain what belongs in each.
- Apply naming conventions and a SQL style guide, and enforce them in CI.
- Use state subselectors, retry, clone and source-status selection to keep builds and CI proportional to the change.
- Scale dbt across teams with packages, groups, access, versions and multi-project setups.

## Core concepts

### Why structure matters

A dbt project with 50 models works with any layout.
At 1,000 models and 20 contributors, the layout decides whether someone can find the model they need, whether a source change has a predictable blast radius, and whether CI finishes in minutes.
The dbt Labs guide "How we structure our dbt projects" frames the whole project as an arc from source-conformed data (shaped by systems you do not control) to business-conformed data (shaped by your definitions).

```mermaid
flowchart LR
    subgraph Sources
        A1[(app db: orders)]
        A2[(app db: customers)]
        A3[(stripe: payments)]
    end
    subgraph SG1["Staging - views, one per source table"]
        S1[stg_app__orders]
        S2[stg_app__customers]
        S3[stg_stripe__payments]
    end
    subgraph Intermediate - ephemeral or views
        I1[int_payments_pivoted_to_orders]
    end
    subgraph Marts - tables or incremental
        M1[orders]
        M2[customers]
    end
    A1 --> S1
    A2 --> S2
    A3 --> S3
    S3 --> I1
    S1 --> M1
    I1 --> M1
    S2 --> M2
    M1 --> M2
```

### The three layers

| Layer | Purpose | Allowed | Not allowed | Materialization | Naming |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Staging | Clean one source table into an atomic building block | Renaming, type casting, basic computation (cents to dollars), categorizing with CASE | Joins (except in `base` models), aggregations | `view` | `stg_[source]__[entity]s`, folders by source system |
| Intermediate | Isolate one piece of business logic | Joins, re-graining, pivots, complex logic | Being consumed by end users | `ephemeral`, or views in a restricted schema | `int_[entity]s_[verb]s`, folders by business area |
| Marts | The entities the business talks about | Wide, denormalized joins of a few concepts | Two teams' versions of one concept | `table`, then `incremental` when builds get slow | Plain entity names (`orders`, `customers`) or `fct_`/`dim_` by team convention, folders by department |

Rules that come out of this, all from the dbt Labs guide:

- Staging models are one-to-one with source tables, and they are the only place `source()` is used.
- When a source concept needs a join to be usable (a separate deletes table, unioning symmetrical sources), build `base` models inside the staging folder.
- A model may have many inputs but should not have many outputs fanning into unrelated places; the DAG should look like an arrowhead pointing right.
- If a mart joins more than four or five concepts, split the work into intermediate models.
- `finance_orders` and `marketing_orders` is an anti-pattern; if the concepts really differ, name them as different concepts (`tax_revenue` and `revenue`).
- With a semantic layer, keep marts closer to normalized so MetricFlow can join them; without one, denormalize heavily.

Many teams use Kimball names (`fct_orders`, `dim_customers`) for marts, as in [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md).
The guide's examples use plain entity names; either works if the project picks one and enforces it.

### Mapping folders to the warehouse

Folder configs in `dbt_project.yml` set materialization and a custom schema per layer:

```yaml
models:
  shop:
    staging:
      +materialized: view
      +schema: staging
    intermediate:
      +materialized: ephemeral
    marts:
      +materialized: table
      +schema: marts
```

The default `generate_schema_name` macro builds `<target_schema>_<custom_schema>`, so a developer whose target schema is `dbt_alice` gets `dbt_alice_marts`.
That prefix is what keeps developers, CI runs and production from overwriting each other.
Many teams override the macro so production uses the bare custom schema (`marts`) and every other target keeps the prefix.

### Style and naming

- One model per file, file name equals model name, and models named for their grain in plural (`orders`, not `order`).
- Import CTEs at the top (`with orders as (select * from {{ ref('stg_app__orders') }})`), then logical CTEs, then a final `select`; it makes dependencies and grain readable.
- Primary keys named `<entity>_id`, booleans prefixed `is_` or `has_`, timestamps suffixed `_at` and in UTC, dates suffixed `_date`.
- Every model has a YAML entry with a description that states its grain, and a `unique` and `not_null` test on that grain.
- Lint SQL in CI with SQLFluff (it has a dbt templater); dbt v2 ships a SQLFluff-compatible `dbt lint`.
- The `dbt-project-evaluator` package checks a project against these conventions (sources referenced outside staging, models without tests or descriptions, fan-outs) and can fail CI.

### Selectors and jobs

Production jobs should be defined by selection, not by lists of model names.
YAML selectors in `selectors.yml` give a selection a name and a description, so a job runs `dbt build --selector nightly_marts`.
Tags (`+tags: ['hourly']` on a folder) select by schedule.
Use `dbt build` in jobs so tests gate downstream models (see [dbt Fundamentals](02-dbt-Fundamentals.md)).

### Selective builds and recovery: state, retry and clone

Slim CI (build `state:modified+` against a saved production manifest and resolve unchanged parents to production with `--defer --state`) is covered with a run example in [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md).
This section covers the dbt selection details that decide how well it works in a large project.

- **Narrow the change with subselectors.**
  `state:modified` is the union of `state:modified.body` (SQL or seed values changed), `.configs` (configs other than database, schema, alias, tags and meta), `.relation` (database, schema or alias), `.persisted_descriptions` (only when `persist_docs` is on), `.macros` (an upstream macro changed) and `.contract`.
  A job that should ignore documentation-only edits can select `state:modified.body+ state:modified.configs+` instead.
- **Know what inflates the selection.**
  Environment-dependent code (branches on `target.name`, dates computed at compile time, environment-specific `generate_schema_name` logic) looks modified on every comparison, so a small pull request selects half the project.
- **Ephemeral models are never deferred**, because they are inlined into their consumers.
- **Recover cheaply.**
  `dbt retry` reruns only the nodes that failed or were skipped in the previous invocation, from `run_results.json`; `dbt build --select result:error+ --state <dir>` does the same explicitly.
- **Build only what has new data.**
  After `dbt source freshness`, `--select source_status:fresher+ --state <dir>` builds models whose sources received data since the last run.
- **Give CI realistic incremental models.**
  `dbt clone --state <dir>` creates the selected production relations in the CI schema (zero-copy on Snowflake, Databricks and BigQuery when the source is a table, otherwise a pointer view), so an incremental model is tested on its incremental path instead of being built from scratch.
- **Contracts in state comparison.**
  Removing or retyping a contracted column is reported as a breaking change during state comparison; versioned models (below) are how you ship it deliberately.

dbt v2 produces the same v12 manifest format, so state comparison works across a v1 production and a v2 CI during a migration (upgrade guide, checked 2026-12-06).
On this note's example project, adding one column to `stg_customers` made `dbt ls --select state:modified+` return the same nine nodes (five models, two data tests, two unit tests) on dbt-core 1.12.8 and on dbt 2.0.14.

### Packages

`packages.yml` (or `dependencies.yml`) lists packages from dbt Hub or Git; `dbt deps` installs them into `dbt_packages/` and records exact versions in `package-lock.yml`.
Pin version ranges, upgrade deliberately, and treat a package's macros as code you are responsible for, because they compile into your SQL.
Common ones: `dbt_utils`, `dbt_expectations`, `dbt_project_evaluator`, `codegen` (generates YAML and staging boilerplate) and `audit_helper` (compares relations during refactors).

### Scaling to many teams

A single project with hundreds of contributors has two problems: anyone can depend on anything, and one broken model blocks everyone's CI.
dbt's governance features address the first in one project and the second across projects.

| Feature | What it does | Where it works |
| :--- | :--- | :--- |
| Groups | Name an owner (team, email) for a set of models | dbt Core and platform |
| `access: private` | Only models in the same group may `ref` it | dbt Core and platform; violation is a parse error |
| `access: protected` (default) | Any model in the same project or installing it as a package may `ref` it | dbt Core and platform |
| `access: public` | Any group, package or project may `ref` it | dbt Core and platform |
| Contracts | Enforce column names and types on public models | dbt Core and platform; see [dbt Testing and Documentation](04-dbt-Testing-and-Documentation.md) |
| Model versions | Ship a breaking change as `v2` alongside `v1`, with `deprecation_date`, and let consumers `ref('model', v=1)` during migration | dbt Core and platform |
| Cross-project `ref('project', 'model')` | Depend on another project's public models without installing its code | dbt platform Enterprise and Enterprise+ plans (checked 2026-12-06) |

Versioned models build into `<model>_v<n>` relations, and an unpinned `ref` resolves to `latest_version`.
The workflow for a breaking change to a public model: add `v2` with the new contract, keep `v1` building, set a `deprecation_date` on `v1`, migrate consumers, then remove `v1`.

Splitting into multiple projects ("dbt Mesh") isolates CI and ownership, at the cost of coordination: cross-project changes need versioning, and lineage across projects depends on the platform's metadata service.
Split along team and domain boundaries that already exist, with a small number of public, contracted interface models between them; splitting by layer (one staging project, one marts project) just moves the coupling.
This is the dbt-specific form of the ownership ideas in [Data Mesh](../06-Data-Architecture/07-Data-Mesh.md).

## Worked examples

All output is real, from dbt-core 1.12.8 with dbt-duckdb 1.11.1, on the `shop` project used in [dbt Fundamentals](02-dbt-Fundamentals.md), which by this point has 9 models, a snapshot, 5 data tests and 2 unit tests.

### Example 1: access control is enforced at parse time

Two groups, a private finance model and a marketing model that references it (condensed into one block here; the run used separate YAML files):

```yaml
groups:
  - name: finance
    owner: {name: Finance Analytics, email: finance-data@example.com}
  - name: marketing
    owner: {name: Marketing Analytics, email: marketing-data@example.com}

models:
  - name: fin_revenue_by_customer
    config: {group: finance, access: private}
  - name: mkt_top_customers
    config: {group: marketing}
```

```text
$ dbt parse
[ERROR]: Encountered an error:
Parsing Error
  Node model.shop.mkt_top_customers attempted to reference node model.shop.fin_revenue_by_customer, which is not allowed because the referenced node is private to the 'finance' group.
```

The dependency is rejected before any SQL runs, in dbt Core, with no platform involved.
The fix is a conversation: finance either publishes a `public`, contracted model for marketing, or marketing builds what it needs from staging.

### Example 2: a YAML selector for a nightly job

```yaml
# selectors.yml
selectors:
  - name: nightly_marts
    description: Marts and everything they need, excluding unit tests.
    definition:
      union:
        - method: path
          value: models/marts
          parents: true
        - exclude:
            - method: resource_type
              value: unit_test
```

```text
$ dbt ls --selector nightly_marts
shop.marts.customer_segments
shop.marts.dim_customers
shop.marts.fct_orders
shop.intermediate.int_orders_enriched
shop.staging.stg_customers
shop.staging.stg_orders
source:shop.raw.customers
source:shop.raw.orders
shop.staging.accepted_values_stg_orders_status__placed__completed__returned
shop.assert_no_negative_net_amount
shop.staging.not_null_stg_orders_order_id
shop.staging.relationships_stg_orders_customer_id__customer_id__ref_stg_customers_
shop.staging.unique_stg_orders_order_id
```

Parents and their data tests are included, unit tests are excluded (they belong in CI), and the event models outside marts are not selected.
The production job is now `dbt build --selector nightly_marts`, and the selection is reviewed like code.

### Example 3: designing a split into projects

A company has one 1,800-model project shared by finance, growth and product teams; CI takes 50 minutes because shared staging changes rebuild everything.
A defensible design:

1. A `platform` project owns staging for shared sources and publishes a handful of `public`, contracted, versioned models (`customers`, `orders`).
2. Each domain project (`finance`, `growth`, `product`) depends on `platform` through cross-project `ref` and keeps its own staging for domain-only sources.
3. Within each project, groups and `private` access hide intermediate models.
4. Breaking changes to `platform` public models ship as new versions with a deprecation date.

The cost: a breaking change now needs a migration window instead of one pull request, and the design needs a dbt platform Enterprise plan for cross-project `ref`.
On dbt Core alone, the fallback is installing upstream projects as packages, which reintroduces shared builds.

## Pitfalls

- Using `source()` in marts or intermediate models, so a source change has an unknown blast radius.
- Joining in staging "because it was convenient", which turns building blocks into one-off views.
- Building `finance_orders` and `marketing_orders` with silently different logic.
- Making every mart incremental by default and paying the correctness cost where a table would do.
- Selecting with plain `state:modified+` in a project full of environment-dependent code, so every pull request rebuilds most of the project.
- Branching on `target.name` in models, which both makes dev differ from prod and inflates `state:modified`.
- Letting packages float to latest versions, so an upstream macro change alters compiled SQL without review.
- Splitting into many projects by layer instead of by owning team, which adds coordination without isolation.
- Publishing models as `public` without contracts, so consumers depend on a shape nobody promised.

## Interview questions

> [!question]- ae-dbt-struct-layers | What belongs in staging, intermediate and marts?
> Staging: one view per source table with renames, casts and simple derivations, and the only place `source()` is used.
> Intermediate: isolated business logic such as joins, pivots and re-graining.
> Marts: business-conformed entities consumed by people and tools, built as tables or incremental models.

> [!question]- ae-dbt-struct-source-in-staging | Why should source() appear only in staging models?
> Each raw table then has exactly one entry point, so a source rename or type change is fixed in one file.
> Lineage also shows clearly which models depend on which source.

> [!question]- ae-dbt-struct-subselectors | A docs-only pull request makes slim CI rebuild 300 models. What do you change?
> With `persist_docs` on, description edits count as `state:modified.persisted_descriptions`, so select narrower subselectors such as `state:modified.body+` and `state:modified.configs+` for build jobs.
> Also look for environment-dependent code, which makes nodes look modified on every comparison.

> [!question]- ae-dbt-struct-state-false-positives | Why does state:modified select models nobody touched?
> Their compiled definition differs between environments, typically through `target.name` branches, compile-time dates or environment-specific schema logic.
> Remove environment branching from models, or the selection grows until slim CI is no longer slim.

> [!question]- ae-dbt-struct-clone | Why run dbt clone before a CI build of incremental models?
> Without it, an incremental model missing from the CI schema is built from scratch, which is slow and never tests the incremental path.
> Cloning gives CI the production table cheaply, zero-copy on Snowflake, Databricks and BigQuery.

> [!question]- ae-dbt-struct-retry | A nightly build fails at model 600 of 900 on a transient warehouse error. What do you run?
> `dbt retry`, which reads the last `run_results.json` and reruns only the failed and skipped nodes.
> Rerunning the whole build repeats 600 successful models for nothing.

> [!question]- ae-dbt-struct-access | What do groups and access levels give you inside a single project?
> An owner for each set of models and a parse-time error when another group references a `private` model.
> Teams can refactor internals freely and expose only deliberate, ideally contracted, public models.

> [!question]- ae-dbt-struct-versions | How do you make a breaking change to a model other teams depend on?
> Add a new model version with the new contract, keep the old version building, set a `deprecation_date` on it, and migrate consumers.
> Consumers can pin `ref('model', v=1)` during the window, and an unpinned `ref` follows `latest_version`.

> [!question]- ae-dbt-struct-mesh-split | How should you split a large dbt project into several?
> Along existing team and domain ownership, with a small set of public, contracted, versioned interface models between projects.
> Splitting by layer just moves the coupling, and cross-project `ref` requires a dbt platform Enterprise plan.

## Further reading

- dbt Labs, [How we structure our dbt projects](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview) - staging, intermediate, marts and folder mapping.
- dbt documentation, [Defer](https://docs.getdbt.com/reference/node-selection/defer) and [state selection methods](https://docs.getdbt.com/reference/node-selection/methods) - the slim CI building blocks.
- dbt documentation, [Model access](https://docs.getdbt.com/docs/mesh/govern/model-access), [Model versions](https://docs.getdbt.com/docs/mesh/govern/model-versions) and [Project dependencies](https://docs.getdbt.com/docs/mesh/govern/project-dependencies).
- [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md) - environments, promotion and rollback beyond dbt.
- [Environments and Data Versioning](../15-DataOps-and-Infrastructure/06-Environments-and-Data-Versioning.md) - zero-copy environments across tools.
- [Git and Collaboration for Data Teams](../01-Foundations/05-Git-and-Collaboration-for-Data-Teams.md) - branching and review practice.
