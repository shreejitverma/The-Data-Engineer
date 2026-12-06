---
type: concept
track: [analytics, pipelines]
tier: core
status: solid
prereqs: [analytics-engineering-overview, subqueries-and-ctes]
est_hours: 3
aliases: [dbt, data build tool, dbt Core, dbt Fusion, ref and source]
sources: [dbt documentation - Deprecations https://docs.getdbt.com/reference/deprecations, dbt documentation - Materializations https://docs.getdbt.com/docs/build/materializations, dbt documentation - Node selection syntax and methods https://docs.getdbt.com/reference/node-selection/methods, dbt documentation - Jinja and macros https://docs.getdbt.com/docs/build/jinja-macros, dbt documentation - Upgrading to dbt v2 (checked 2026-12-06) https://docs.getdbt.com/docs/dbt-versions/dbt-upgrade/upgrading-to-v2, dbt documentation - dbt licensing (checked 2026-12-06) https://docs.getdbt.com/docs/dbt-licensing, dbt Labs blog - dbt v2 is GA 2026-09-16 https://docs.getdbt.com/blog/dbt-v2-is-ga, Examples executed with dbt-core 1.12.8 and dbt-duckdb 1.11.1 on DuckDB and re-run on dbt 2.0.14]
---

# dbt Fundamentals

## TL;DR

- dbt compiles Jinja-templated `SELECT` statements into DDL and DML, runs them in dependency order inside your warehouse, and adds tests, documentation and environments around them; it does not move data between systems.
- `ref('model')` and `source('src', 'table')` are how models name their inputs, and dbt builds the DAG from those calls, so you never hand-write run order.
- A materialization decides what a model becomes: `view`, `table`, `incremental`, `ephemeral` (inlined as a CTE) or `materialized_view`, trading build cost against query latency and freshness.
- Because `ref` resolves to the current target's schema, the same code builds into a developer schema, a CI schema or production without edits.
- Jinja macros remove repetition, but every macro is indirection a reviewer must expand mentally; prefer plain SQL unless the repetition is real.
- As of 2026-12, `dbt` (v2, the Rust Fusion engine, GA on 2026-09-16) is the default install; dbt Core v1 stays supported and Apache 2.0, and v2 enforces a strict YAML and config spec at parse time.

## Learning objectives

- Structure a dbt project with models, sources, seeds, snapshots, tests and macros.
- Use `ref` and `source` to build the dependency graph, and select parts of it with graph operators.
- Choose view, table, incremental and ephemeral materializations from the cost and latency trade-off.
- Use Jinja and macros without hurting readability, and read the compiled SQL dbt actually runs.

## Core concepts

### What problem dbt solves

A warehouse can already run `CREATE TABLE AS SELECT`.
What it cannot do is tell you that `dim_customers` must be rebuilt after `stg_orders`, build the same 300 statements into a sandbox schema for a pull request, test the result, and document it.
Before dbt, teams wrote that glue themselves as stored procedures or scripts with hand-maintained ordering.
dbt makes every transformation a `SELECT` in a file, infers the dependency graph from `ref` calls, and generates the DDL, so the SQL author only writes the query.

The cost is a framework: a project layout, a compile step, Jinja templating and a manifest to understand.
dbt also only transforms data that is already in the warehouse; extraction, loading and cross-system orchestration belong elsewhere ([Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md)).

### Project anatomy

```text
shop/
  dbt_project.yml          project name, paths, default configs per folder
  profiles.yml             connection targets (usually in ~/.dbt, never committed with secrets)
  models/
    staging/_sources.yml   source declarations
    staging/stg_orders.sql one SELECT per model
    intermediate/...
    marts/_marts.yml       descriptions, tests, contracts
  seeds/                   small static CSVs loaded with dbt seed
  snapshots/               SCD2 history definitions
  tests/                   singular tests (SQL returning failing rows)
  macros/                  reusable Jinja
```

| Resource | What it is | Built by |
| :--- | :--- | :--- |
| Model | A `SELECT` (or Python function on some adapters) that becomes a relation | `dbt run` |
| Source | A declared raw table loaded by something else | Nothing; dbt only reads it and can check freshness |
| Seed | A small CSV in the repo, such as a country code mapping | `dbt seed` |
| Snapshot | Type 2 history of a mutable table | `dbt snapshot`, see [dbt Incremental Models and Snapshots](03-dbt-Incremental-Models-and-Snapshots.md) |
| Data test | A query returning rows that violate an assertion | `dbt test`, see [dbt Testing and Documentation](04-dbt-Testing-and-Documentation.md) |
| Unit test | Fixed inputs and expected output for one model | `dbt test` |
| Macro | A Jinja function that returns SQL text | Called during compile |

Seeds are for small reference data that changes through code review.
They are not an ingestion tool: large or frequently changing files belong in a loader.

### ref, source and the DAG

```sql
-- models/staging/stg_orders.sql
select order_id, customer_id, status,
       {{ cents_to_dollars('amount_cents') }} as amount,
       ordered_at
from {{ source('raw', 'orders') }}
```

`source('raw', 'orders')` resolves to the schema and table declared in YAML, and records the source as an input.
`ref('stg_orders')` resolves to wherever `stg_orders` is built in the current target, and records an edge in the graph.
That indirection gives dbt three things:

1. **Order.** dbt topologically sorts the graph and runs independent nodes in parallel up to `threads`.
2. **Environments.** In the `dev` target `ref('stg_orders')` becomes `dev.stg_orders`; in `prod` it becomes `prod.stg_orders`.
3. **Lineage.** The manifest (`target/manifest.json`) records every edge, which powers documentation, state comparison and impact analysis.

Hard-coding `prod.stg_orders` in a model breaks all three: the graph misses the edge, dev builds read production, and lineage is wrong.

```mermaid
flowchart LR
    RC[(source raw.customers)] --> SC[stg_customers]
    RO[(source raw.orders)] --> SO[stg_orders]
    SC --> IO[int_orders_enriched - ephemeral]
    SO --> IO
    SC --> DC[dim_customers]
    IO --> DC
    IO --> FO[fct_orders - incremental]
    DC --> CS[customer_segments]
```

### Compile, then run

dbt renders Jinja into plain SQL (compile), then wraps it in the materialization's DDL and executes it (run).
The compiled query is in `target/compiled/`, and the full statement executed is in `target/run/`.
Reading those files is the fastest way to debug a macro or an incremental filter.
dbt v1 renders Jinja and sends the SQL to the warehouse without understanding it.
dbt v2 adds a static analysis phase that parses the compiled SQL, resolves column types in strict mode, and reports errors such as a missing column before any query runs (upgrade guide, checked 2026-12-06).

### Materializations

| Materialization | Becomes | Build cost | Query cost and latency | Use when |
| :--- | :--- | :--- | :--- | :--- |
| `view` | A view | Near zero | Recomputed on every query | Staging models, light logic, rarely queried relations |
| `table` | A table rebuilt in full each run | Full recompute every run | Fast | Marts queried often, moderate size |
| `incremental` | A table updated with only new or changed rows | Proportional to new data | Fast | Large or append-heavy facts where full rebuilds are too slow or costly |
| `ephemeral` | Nothing; inlined as a CTE into each consumer | Zero on its own | Recomputed inside every consumer | Small helper logic used by one or two models |
| `materialized_view` | A warehouse-managed materialized view (dbt-snowflake uses `dynamic_table` instead) | Managed by the warehouse | Fast, freshness set by the platform | Platforms with good incremental view maintenance |

The decision is a cost trade: a view moves cost to every reader, a table moves it to every build, and incremental reduces build cost at the price of correctness logic you must own.
dbt Labs' own guidance is to start with a view, promote to a table when queries are too slow, and promote to incremental only when the table build is too slow.

Models default to `view` when nothing is configured.
Python models (on adapters that support them, such as Snowflake, Databricks and BigQuery) can only be `table` or `incremental`.

Ephemeral models have sharp edges.
They cannot be queried directly, so you cannot inspect them in the warehouse while debugging.
Each consumer inlines its own copy, so expensive ephemeral logic is computed once per consumer.
They do not support model contracts, they are never deferred in slim CI, and unit tests that read an ephemeral input must supply it in `format: sql`.

### Configuration precedence

Configs can be set in `dbt_project.yml` by folder (`+materialized: view`), in a model's YAML properties, or in a `{{ config(...) }}` block at the top of the model.
The most specific wins: in-file `config()` beats YAML properties, which beat `dbt_project.yml`.
Set defaults by folder and override per model only with a reason, so a reader can predict how a model is built from where it lives.

### Jinja and macros

Jinja adds variables, control flow and functions to SQL.
The constructs you will use most:

| Construct | Purpose |
| :--- | :--- |
| `{{ ref() }}`, `{{ source() }}`, `{{ this }}` | Relation names; `this` is the model's own relation, used in incremental filters |
| `{{ config() }}` | Per-model configuration |
| `{% if is_incremental() %}` | Different SQL on incremental runs |
| `{{ var('name', default) }}` | Project or command-line variables |
| `{{ target.name }}` | Behave differently per environment, used sparingly |
| `{% macro %}` | A reusable SQL-generating function |
| `{{ run_query() }}` | Run a query at compile time and use the result, for example to pivot on distinct values |
| `{{ adapter.dispatch() }}` | Cross-database macros with per-adapter implementations, as in `dbt_utils` |

A macro is justified when the same SQL fragment appears in many models and must change in one place, like a currency conversion or a surrogate key.
It is not justified to save three lines in one model.
Macros that branch on `target.name` deserve extra scrutiny, because they make dev and prod run different SQL, which defeats testing in dev.
Packages such as `dbt_utils` provide well-tested macros (`generate_surrogate_key`, `date_spine`, `union_relations`) and are installed with `dbt deps`.

### Commands and selection

| Command | Does |
| :--- | :--- |
| `dbt run` | Builds models |
| `dbt test` | Runs data tests and unit tests |
| `dbt build` | Seeds, snapshots, models, and tests in DAG order; a failing test skips the nodes downstream of it |
| `dbt compile` | Renders SQL without running it |
| `dbt show` | Runs a model's query and prints a preview |
| `dbt ls` | Lists selected resources without running them |
| `dbt seed`, `dbt snapshot`, `dbt deps`, `dbt docs generate` | Load seeds, capture history, install packages, build the docs catalog |

Selection syntax applies to all of them:

| Selector | Meaning |
| :--- | :--- |
| `model_name` | One node |
| `+model` | The node and all its ancestors |
| `model+` | The node and all its descendants; `model+1` stops one level down |
| `@model` | The node, its descendants, and all ancestors of those descendants, so every child has its inputs built |
| `tag:nightly`, `path:models/marts`, `config.materialized:incremental` | Selection by metadata |
| `state:modified+` | Changed nodes and their children against a saved manifest, the basis of slim CI in [dbt Project Structure and Best Practices](05-dbt-Project-Structure-and-Best-Practices.md) |

Use `dbt build` rather than `run` then `test` in scheduled jobs: it tests each model before its children consume it, so bad data stops at the first broken model.

### dbt v1 and v2 in 2026

dbt v2 is the dbt Fusion engine, a Rust rewrite that reached general availability on 2026-09-16 and was renamed simply "dbt"; `pip install dbt` now installs it, and dbt Core 1.12.8 prints a notice saying so.

| Aspect | dbt Core v1 (1.x) | dbt v2 (Fusion engine) |
| :--- | :--- | :--- |
| Implementation | Python, adapters as Python packages | Rust, single binary, adapters over ADBC |
| Licence | Apache 2.0 | `dbt` proprietary but free; `dbt-oss` is the Apache 2.0 distribution |
| Parsing | Lenient: unknown config keys and YAML typos are ignored | Strict: violations of the language spec are errors at parse time |
| SQL understanding | None; renders strings | Static analysis; strict mode resolves column types and enables column-level lineage |
| Deprecated features | Warn | Removed; `--models`/`-m` is an error, use `--select`/`-s` |
| Adapters | Many community adapters | BigQuery, Databricks, Redshift and Snowflake listed as generally available; DuckDB CLI only; ClickHouse and Spark in beta (upgrade guide, checked 2026-12-06) |

Both versions read the same project language and produce compatible (v12) manifests, so the concepts in this note apply to both, and the two can run side by side during a migration.
The practical migration work is resolving every deprecation warning and every YAML key v1 silently ignored; `dbt parse --show-all-deprecations` on v1 and the `dbt-autofix` script find most of them.
Static analysis has two modes: `baseline` (the default, findings are warnings) and `strict` (resolves column types across the project before execution and is required for column-level lineage).
Example 5 below runs this note's project on dbt 2.0.14.

## Worked examples

All output below is real, from dbt-core 1.12.8 with dbt-duckdb 1.11.1 on a throwaway DuckDB file.
The raw schema holds three customers and four orders loaded by a separate script, standing in for a loader.

### Example 1: a minimal project and its first build

```yaml
# dbt_project.yml
name: shop
profile: shop
models:
  shop:
    staging:
      +materialized: view
    intermediate:
      +materialized: ephemeral
    marts:
      +materialized: table
```

```yaml
# models/staging/_sources.yml
sources:
  - name: raw
    schema: raw
    tables:
      - name: customers
      - name: orders
        loaded_at_field: ordered_at
```

dbt 1.12.8 accepts `loaded_at_field` at this level, but dbt v2 requires it under `config:`; Example 5 shows the error.

```sql
-- macros/cents_to_dollars.sql
{% macro cents_to_dollars(column_name, scale=2) -%}
    round({{ column_name }} / 100.0, {{ scale }})
{%- endmacro %}
```

```sql
-- models/intermediate/int_orders_enriched.sql
select
    o.order_id,
    o.customer_id,
    c.tier,
    o.status,
    case when o.status = 'returned' then 0 else o.amount end as net_amount,
    o.ordered_at
from {{ ref('stg_orders') }} as o
left join {{ ref('stg_customers') }} as c using (customer_id)
```

```sql
-- models/marts/dim_customers.sql
select
    c.customer_id,
    c.customer_name,
    c.tier,
    count(o.order_id) as order_count,
    coalesce(sum(o.net_amount), 0) as lifetime_value
from {{ ref('stg_customers') }} as c
left join {{ ref('int_orders_enriched') }} as o using (customer_id)
group by all
```

```sql
-- models/marts/fct_orders.sql
{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='merge') }}

select * from {{ ref('int_orders_enriched') }}
{% if is_incremental() %}
where ordered_at > (select max(ordered_at) from {{ this }})
{% endif %}
```

`stg_customers.sql` mirrors `stg_orders.sql` above.
`dbt build` output, trimmed of blank lines:

```text
Running with dbt=1.12.8
Registered adapter: duckdb=1.11.1
Found 5 models, 2 sources, 515 macros
Concurrency: 4 threads (target='dev')
1 of 4 START sql view model dev.stg_customers .................................. [RUN]
2 of 4 START sql view model dev.stg_orders ..................................... [RUN]
1 of 4 OK created sql view model dev.stg_customers ............................. [OK in 0.37s]
2 of 4 OK created sql view model dev.stg_orders ................................ [OK in 0.51s]
3 of 4 START sql table model dev.dim_customers ................................. [RUN]
4 of 4 START sql incremental model dev.fct_orders .............................. [RUN]
4 of 4 OK created sql incremental model dev.fct_orders ......................... [OK in 1.11s]
3 of 4 OK created sql table model dev.dim_customers ............................ [OK in 1.43s]
Done. PASS=4 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=4
```

Five models were found but only four were built: the ephemeral model is not a relation.
The two staging views ran in parallel, and the two marts waited for both, because dbt read the order from `ref` calls.
The 515 macros are mostly dbt's and the adapter's own built-ins.

### Example 2: what ephemeral compiles to

`target/compiled/shop/models/marts/dim_customers.sql`:

```sql
with __dbt__cte__int_orders_enriched as (
select
    o.order_id,
    o.customer_id,
    c.tier,
    o.status,
    case when o.status = 'returned' then 0 else o.amount end as net_amount,
    o.ordered_at
from "shop"."dev"."stg_orders" as o
left join "shop"."dev"."stg_customers" as c using (customer_id)
) select
    c.customer_id,
    c.customer_name,
    c.tier,
    count(o.order_id) as order_count,
    coalesce(sum(o.net_amount), 0) as lifetime_value
from "shop"."dev"."stg_customers" as c
left join __dbt__cte__int_orders_enriched as o using (customer_id)
group by all
```

`fct_orders` contains the same CTE again.
With two consumers that is acceptable; with ten consumers of a heavy join, materialize the intermediate model as a view or table instead.
Note also that every `ref` resolved to the `dev` schema because the target was `dev`.

### Example 3: graph selection

```text
$ dbt ls --resource-type model --select "+dim_customers"
shop.marts.dim_customers
shop.intermediate.int_orders_enriched
shop.staging.stg_customers
shop.staging.stg_orders

$ dbt ls --resource-type model --select "stg_customers+"
shop.marts.customer_segments
shop.marts.dim_customers
shop.marts.fct_orders
shop.intermediate.int_orders_enriched
shop.staging.stg_customers

$ dbt ls --resource-type model --select "@int_orders_enriched"
shop.marts.customer_segments
shop.marts.dim_customers
shop.marts.fct_orders
shop.intermediate.int_orders_enriched
shop.staging.stg_customers
shop.staging.stg_orders
```

`stg_customers+` is the blast radius of a change to customers.
`@int_orders_enriched` also pulls in `stg_orders`, an ancestor of the selected descendants, so every selected model has its inputs built; that is the selector to use when building a subgraph into an empty schema.

### Example 4: the result in the warehouse

After a production build (after a later change to the raw data in which customer 2 moved to gold, customer 3 was deleted and customer 4 was added), querying the marts in DuckDB gives:

| customer_id | customer_name | tier | order_count | lifetime_value |
| ---: | :--- | :--- | ---: | ---: |
| 1 | Ada | gold | 2 | 12.50 |
| 2 | Grace | gold | 1 | 9.90 |
| 4 | Barbara | silver | 0 | 0.00 |

| order_id | customer_id | tier | status | net_amount |
| ---: | ---: | :--- | :--- | ---: |
| 101 | 1 | gold | completed | 12.5 |
| 102 | 2 | gold | completed | 9.9 |
| 103 | 1 | gold | returned | 0.0 |
| 104 | 3 | NULL | placed | 30.0 |

Order 104 has a NULL tier because its customer no longer exists in the source, and `dim_customers` has no row for customer 3.
The models ran green; only a `relationships` test would have flagged the orphan, which is the subject of [dbt Testing and Documentation](04-dbt-Testing-and-Documentation.md).
Also note that `lifetime_value` prints as `12.50` here because a later contract cast it to `decimal(18, 2)`; the version above returns a `DOUBLE`.

### Example 5: the same project on dbt v2

The project above, copied unchanged and run with `dbt` 2.0.14 (installed with `uv run --with dbt`), failed at parse time:

```text
[error] [UnusedConfigKey (dbt1060)]: Ignored unexpected key `"loaded_at_field"`. YAML path: `loaded_at_field`.
  --> models/staging/_sources.yml:7:9
```

`loaded_at_field` sat directly on the source table instead of under `config:`.
dbt Core 1.12.8 accepted that file without a warning, and `dbt parse --show-all-deprecations` on 1.12.8 reported nothing, so the strictness is new in v2.
After moving it under `config:` the full build, including the incremental, microbatch and snapshot models and the unit tests from later notes, succeeded:

```text
Processed: 9 models | 5 tests | 1 snapshot | 2 unit tests
Summary: 17 total | 15 success | 1 warn | 1 no-op
```

The one warning was new as well: v2 reports `ConstraintNotEnforced (dbt1109)` because DuckDB does not enforce the `primary_key` constraint declared in a contract.

Static analysis, tested with a model that misspells a column:

```sql
select customer_idd, tier from {{ ref('stg_customers') }}
```

With the default baseline mode `dbt compile` succeeded and printed the SQL, exactly as v1 would.
With `--static-analysis strict` it failed before any query reached the warehouse:

```text
[error] [UnresolvedIdentifier (dbt0227)]: No column customer_idd found. Available are shop.dev.stg_customers.customer_id, shop.dev.stg_customers.customer_name, shop.dev.stg_customers.is_premium, shop.dev.stg_customers.tier, shop.dev.stg_customers.updated_at, shop.dev.stg_customers.email
  --> models/marts/typo_model.sql:1:8 (target/compiled/shop/models/marts/typo_model.sql:1:8)
```

In v1 the same mistake surfaces only when the warehouse rejects the query at run time.

## Pitfalls

- Hard-coding schema-qualified table names instead of `ref` or `source`, which breaks ordering, environments and lineage.
- Making everything a table "for speed" and paying for full rebuilds of models nobody queries.
- Chaining ephemeral models several levels deep, which produces giant compiled queries that are hard to debug and recompute shared logic per consumer.
- Writing clever macros that generate most of a model, so reviewers approve SQL they never saw; read `target/compiled` in review when a macro changes.
- Branching on `target.name` inside models, so production runs code that dev never executed.
- Using seeds as a data loader for large or frequently changing files.
- Running `dbt run` then `dbt test` in production, so children are built from data that later fails tests; use `dbt build`.
- Relying on dbt v1 ignoring YAML typos; under dbt v2's strict parsing those projects fail to parse, and under v1 the misspelled config silently did nothing.

## Interview questions

> [!question]- ae-dbt-fund-what-dbt-does | What does dbt do and what does it not do?
> It compiles templated SELECT statements into DDL and DML, runs them in dependency order inside the warehouse, and adds tests, docs and environments.
> It does not extract or load data, and it is not a general-purpose orchestrator for other systems.

> [!question]- ae-dbt-fund-ref-why | Why use ref('stg_orders') instead of writing prod.stg_orders?
> `ref` records a DAG edge, so dbt orders the build correctly and lineage is complete.
> It also resolves to the current target's schema, so the same code builds into dev, CI and prod.
> A hard-coded name makes dev read production and drops the dependency from the graph.

> [!question]- ae-dbt-fund-materialization-choice | How do you choose between view, table and incremental?
> Start with a view, which costs nothing to build but recomputes on every query.
> Promote to a table when queries are too slow, paying a full rebuild each run.
> Promote to incremental only when the table build itself is too slow or expensive, accepting the correctness logic incremental requires.

> [!question]- ae-dbt-fund-ephemeral-cost | What is the hidden cost of an ephemeral model?
> It is inlined as a CTE into every consumer, so its logic is recomputed once per consumer and it cannot be queried directly for debugging.
> Use it for small helpers with one or two consumers, and materialize it when it is heavy or widely used.

> [!question]- ae-dbt-fund-build-vs-run | Why prefer dbt build over dbt run followed by dbt test?
> `dbt build` tests each node before its children run and skips descendants of a failure.
> With run then test, children are built from bad data before any test reports it.

> [!question]- ae-dbt-fund-at-selector | What does the @ selector add over model+?
> `@model` selects the model, its descendants, and all ancestors of those descendants.
> That guarantees every selected child has its other inputs built, which matters when building into an empty schema.

> [!question]- ae-dbt-fund-compiled-sql | A macro-heavy model produces wrong results. Where do you look first?
> At `target/compiled/` for the rendered SELECT and `target/run/` for the full statement executed.
> The bug is in the SQL dbt generated, and the rendered text removes the Jinja indirection.

> [!question]- ae-dbt-fund-v2-strictness | What breaks when a v1 project moves to dbt v2?
> Anything v1 tolerated: deprecated features, unknown or misspelled config keys and YAML properties, and `--models` flags, because v2 validates the language spec at parse time.
> The project language and DAG semantics carry over, so the work is cleaning up, not rewriting.

> [!question]- ae-dbt-fund-static-analysis | What does dbt v2 strict static analysis catch that dbt v1 cannot?
> References to columns that do not exist, and type errors, at compile time before any query runs.
> v1 only renders Jinja into text, so the warehouse reports the error at run time; v2 baseline mode keeps v1-like behaviour with findings as warnings.

> [!question]- ae-dbt-fund-config-precedence | A folder sets +materialized: view but one model in it builds as a table. Why?
> A more specific config overrides it: an in-file `config()` block or the model's YAML properties beat `dbt_project.yml`.
> Check the model file first, because in-file config has the highest precedence.

## Further reading

- dbt documentation, [Materializations](https://docs.getdbt.com/docs/build/materializations) - every built-in materialization and its configs.
- dbt documentation, [Node selection methods](https://docs.getdbt.com/reference/node-selection/methods) - the full selector grammar.
- dbt documentation, [Jinja and macros](https://docs.getdbt.com/docs/build/jinja-macros) - templating reference.
- dbt documentation, [Upgrading to dbt v2](https://docs.getdbt.com/docs/dbt-versions/dbt-upgrade/upgrading-to-v2) - what changes under the Fusion engine.
- [Subqueries and CTEs](../02-SQL/05-Subqueries-and-CTEs.md) - the CTE mechanics behind ephemeral models.
- [dbt Incremental Models and Snapshots](03-dbt-Incremental-Models-and-Snapshots.md) - the incremental materialization in depth.
