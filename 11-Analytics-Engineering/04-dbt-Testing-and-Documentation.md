---
type: concept
track: [analytics, pipelines]
tier: core
status: solid
prereqs: [dbt-fundamentals]
est_hours: 2
aliases: [dbt tests, dbt unit tests, model contracts, data_tests, dbt docs]
sources: [dbt documentation - Data tests https://docs.getdbt.com/reference/resource-properties/data-tests, dbt documentation - Unit tests (v1.8 and later) https://docs.getdbt.com/docs/build/unit-tests, dbt documentation - Model contracts https://docs.getdbt.com/docs/mesh/govern/model-contracts, dbt documentation - Constraints https://docs.getdbt.com/reference/resource-properties/constraints, dbt documentation - severity error_if warn_if https://docs.getdbt.com/reference/resource-configs/severity, dbt documentation - Upgrading to v1.8 https://docs.getdbt.com/docs/dbt-versions/core-upgrade/upgrading-to-v1.8, Metaplane - dbt-expectations fork announcement 2024-12-18 https://www.metaplane.dev/blog/dbt-expectations, Examples executed with dbt-core 1.12.8 and dbt-duckdb 1.11.1 on DuckDB and re-run on dbt 2.0.14 (checked 2026-12-06)]
---

# dbt Testing and Documentation

## TL;DR

- dbt has two kinds of test: data tests query the built data and fail when they return rows, while unit tests (dbt 1.8 and later) run a model's logic on fixed inputs and compare with expected output.
- Data tests catch bad data from upstream; unit tests catch bad logic in your SQL; contracts catch shape changes before a table is replaced.
- Generic tests (`unique`, `not_null`, `accepted_values`, `relationships`, plus package and custom ones) are parameterized queries attached in YAML; singular tests are one-off SQL files.
- `severity`, `warn_if` and `error_if` turn a failure count into pass, warn or error, so tests can be strict where wrong data is dangerous and advisory where it is merely suspicious.
- An enforced model contract checks column names and types at build time and fails before the old table is replaced; constraints are enforced only as far as the platform enforces them, which on Snowflake, BigQuery and Redshift means little beyond `not null`.
- Documentation lives in YAML next to the code, is compiled with `dbt docs generate` into a catalog with lineage, and can be written into the warehouse with `persist_docs`.

## Learning objectives

- Use generic, singular and unit tests, and say which class of bug each catches.
- Enforce model contracts and constraints, and know what each platform actually enforces.
- Document models and columns and publish the docs site.
- Set test severity, thresholds and failure storage to avoid both silent data and alert fatigue.

## Core concepts

### What each mechanism protects against

```mermaid
flowchart LR
    SRC[(Source data)] -->|source freshness, source tests| STG[Staging models]
    STG -->|unit tests: logic on fixed inputs, before build| BUILD[Model build]
    BUILD -->|contract: names and types, before swap| TABLE[(Model table)]
    TABLE -->|data tests: properties of real rows, after build| DOWN[Downstream models and BI]
```

| Mechanism | Question | Runs | Catches |
| :--- | :--- | :--- | :--- |
| Source freshness | Did the loader deliver recently? | `dbt source freshness` | Stalled ingestion |
| Data test | Do the real rows satisfy a property? | After the model is built | Duplicates, nulls, orphans, invalid values from upstream data |
| Unit test | Does my SQL produce the right output for these inputs? | Before the model is built, on fixtures | Logic errors, edge cases, regressions in CASE and join logic |
| Contract | Does the output have exactly these columns and types? | During the build, before the table is replaced | Accidental column drops, renames and type drift |

They are complementary.
A unit test cannot tell you that today's source has duplicate keys; a data test cannot tell you that your boundary condition is off by one when no current row sits on the boundary.
The general strategy of where to place checks across a platform is in [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md); this note is the dbt mechanics.

### Data tests

A data test is a SELECT that returns failing rows; zero rows means pass.
dbt 1.8 renamed the YAML key from `tests:` to `data_tests:` to separate them from unit tests; the old key still works but new projects should use `data_tests:`.

**Generic tests** are parameterized and attached to a model or column.
The four built-ins:

| Test | Asserts | Typical use |
| :--- | :--- | :--- |
| `unique` | No duplicate values | The grain key of every model |
| `not_null` | No NULLs | Keys and required attributes |
| `accepted_values` | Every non-NULL value is in a list | Status and type enums |
| `relationships` | Every child key exists in the parent | Foreign keys between facts and dimensions |

From dbt 1.10.5 test parameters go under an `arguments:` key, and test configuration under `config:`:

```yaml
columns:
  - name: status
    data_tests:
      - accepted_values:
          arguments:
            values: ['placed', 'completed', 'returned']
```

Packages add more: `dbt_utils` provides tests such as `unique_combination_of_columns`, `expression_is_true` and `recency`, and `dbt_expectations` ports Great Expectations-style tests.
The original calogica `dbt-expectations` stopped active maintenance on 2024-12-18 and continues as a fork published as `metaplane/dbt_expectations` on dbt Hub.
A custom generic test is a `{% test name(model, column_name) %}` block in `macros/` or `tests/generic/` that returns failing rows.

**Singular tests** are SQL files in `tests/` that reference models and return failing rows.
Use them for one-off business rules ("no order has a negative net amount") that do not generalize.

### Severity, thresholds and failure storage

Each data test returns a failure count, and three configs map it to a status:

- `severity`: `error` (default) or `warn`.
- `error_if`: a condition on the count, default `!=0`.
- `warn_if`: a condition on the count, default `!=0`.

With `severity: error`, dbt checks `error_if` first, then `warn_if`; with `severity: warn` it ignores `error_if` entirely.
So `warn_if: ">0"` with `error_if: ">10"` means "tolerate up to ten orphans with a warning, fail beyond that".
`--warn-error` promotes warnings to errors for a run, which is useful in CI.

Other test configs:

| Config | Purpose |
| :--- | :--- |
| `where` | Test a subset, such as recent partitions of a large table |
| `limit` | Cap rows returned when only the existence of failures matters |
| `store_failures` | Write the failing rows to a table in an audit schema for triage |
| `store_failures_as` | `table`, `view` or `ephemeral` (the default, nothing stored); takes precedence over `store_failures` |
| `fail_calc` | Change how the failure count is computed, such as `sum(n_records)` |

The design goal is that an error means "stop the pipeline, this data is unsafe" and a warning means "a human should look".
A suite where many tests are permanently warning trains people to ignore it; either fix the data, tighten the rule, or delete the test.

### Unit tests

Unit tests arrived in dbt 1.8.
You declare mock rows for a model's direct inputs and the rows you expect out; dbt builds the model's SQL against those fixtures as CTEs and diffs the result.

```yaml
unit_tests:
  - name: test_segment_boundaries
    model: customer_segments
    given:
      - input: ref('dim_customers')
        rows:
          - {customer_id: 1, lifetime_value: 20.00}
    expect:
      rows:
        - {customer_id: 1, segment: high}
```

- Fixtures can be `dict` (default), `csv` or `sql`, inline or in a `fixtures` folder; with `dict` and `csv` you specify only the columns that matter.
- An input that is an ephemeral model must use `format: sql`.
- Incremental logic is tested by overriding `is_incremental` to true and supplying a `this` input with the existing table's rows; the expected output is what would be merged, not the final table.
- Unsupported: models materialized as `materialized view`, recursive SQL, introspective queries, and models in other projects.
- The direct parents must exist in the warehouse (their columns are introspected); `dbt run --select parents --empty` creates them with zero rows cheaply.
- dbt Labs recommends running unit tests only in development and CI, because their inputs are static; exclude them from production builds with `--exclude-resource-type unit_test`.
- `dbt build` runs a model's unit tests before building it, so failing logic never reaches the table.

Write unit tests for logic with edges: CASE boundaries, NULL handling, date arithmetic, window functions, dedup rules.
Do not unit test `select a, b from x`.

### Model contracts and constraints

A contract declares the exact output columns and types of a model:

```yaml
models:
  - name: dim_customers
    config:
      contract:
        enforced: true
    columns:
      - name: customer_id
        data_type: integer
        constraints:
          - type: not_null
          - type: primary_key
      - name: lifetime_value
        data_type: decimal(18,2)
```

With `enforced: true`, dbt runs a preflight comparing the model's actual column names and types with the YAML and fails before the existing table is replaced.
It then creates the table with explicit DDL (column types and constraints) and inserts into it.

Contracts are supported on `table`, `view` (names and types only, no constraints) and `incremental` models (with `on_schema_change` set to `append_new_columns` or `fail`).
They are not supported on `ephemeral` and `materialized view` models, or on Python models.

Constraints are declared through contracts, but enforcement belongs to the platform (dbt documentation, checked 2026-12-06):

| Platform | Actually enforced | Metadata only |
| :--- | :--- | :--- |
| Postgres | `not_null`, `unique`, `primary_key`, `foreign_key`, `check` | none |
| Snowflake | `not_null` (including the not-null part of `primary_key`) | `unique`, `primary_key`, `foreign_key`; `check` is skipped |
| BigQuery | `not_null` | `primary_key`, `foreign_key` |
| Redshift | `not_null` | All others |
| Databricks | `not_null`, `check` | Others; on failure the table with the failing data still exists |

So on most warehouses a `primary_key` constraint documents intent and helps optimizers but does not prevent duplicates; keep the `unique` data test.

With state comparison, dbt also treats removing a contracted column, changing its type, and (from 1.6) removing or modifying its constraints as breaking changes; removing a contracted model is breaking from 1.9, an error for versioned models and a warning for unversioned ones.
That is how a contract protects consumers in CI; model versions for managing intentional breaks are in [dbt Project Structure and Best Practices](05-dbt-Project-Structure-and-Best-Practices.md).
Contracts here are the dbt mechanism; the organisational practice of producer-consumer agreements is [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).

### Documentation

Descriptions live in the same YAML as tests:

```yaml
models:
  - name: stg_orders
    description: One row per order from the shop OLTP database, amounts in dollars.
    columns:
      - name: order_id
        description: Primary key of the order.
```

- `{% docs name %}...{% enddocs %}` blocks in Markdown files hold long descriptions reused across columns with `description: '{{ doc("name") }}'`.
- `dbt docs generate` writes `manifest.json` (code, configs, descriptions, lineage) and `catalog.json` (column types and statistics queried from the warehouse); `dbt docs serve` hosts a static site over them.
- `persist_docs: {relation: true, columns: true}` writes descriptions into the warehouse as table and column comments, so they appear in the warehouse's own catalog and in BI tools that read comments.
- Under dbt v2, duplicate docs block names are an error rather than a silent override.

Documentation pays for itself where it removes a question: the grain of each model, the definition behind each metric column, caveats such as "excludes test accounts".
Describing `customer_id` as "the customer id" is noise.
Enterprise catalogs ingest the same artifacts; see [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md).

### dbt v1 and v2

The test, unit-test and contract syntax in this note is the same on dbt v2 (the Fusion engine, GA 2026-09-16); the examples ran on dbt-core 1.12.8 and the same project then ran on dbt 2.0.14.
Observed differences on 2.0.14:

- v2 warns when a declared constraint is not enforced by the platform: `[warning] [ConstraintNotEnforced (dbt1109)]: The constraint type primary_key is not enforced by duckdb`; set `warn_unenforced: false` on the constraint to silence it once you have a `unique` test.
- A failing unit test is reported as a table of the differing rows (`high -> low` in the cell that changed) followed by `3 row(s) differ.`, instead of v1's diff layout; the model is skipped in both.
- v2 parses YAML strictly, so misplaced test or source properties that v1 ignored become errors; use `data_tests:` and put generic test parameters under `arguments:` before upgrading.

## Worked examples

All output is real, from dbt-core 1.12.8 with dbt-duckdb 1.11.1, on the `shop` project from [dbt Fundamentals](02-dbt-Fundamentals.md).
Between builds, customer 3 was hard-deleted from the source while their order 104 remains.

### Example 1: generic, singular and warning tests

```yaml
# models/staging/_staging.yml
models:
  - name: stg_orders
    columns:
      - name: order_id
        data_tests: [unique, not_null]
      - name: status
        data_tests:
          - accepted_values:
              arguments:
                values: ['placed', 'completed', 'returned']
      - name: customer_id
        data_tests:
          - relationships:
              arguments:
                to: ref('stg_customers')
                field: customer_id
              config:
                severity: warn
```

```sql
-- tests/assert_no_negative_net_amount.sql
select order_id, net_amount
from {{ ref('fct_orders') }}
where net_amount < 0
```

```text
1 of 5 PASS accepted_values_stg_orders_status__placed__completed__returned ..... [PASS in 0.36s]
4 of 5 WARN 1 relationships_stg_orders_customer_id__customer_id__ref_stg_customers_  [WARN 1 in 0.60s]
3 of 5 PASS not_null_stg_orders_order_id ....................................... [PASS in 0.64s]
2 of 5 PASS assert_no_negative_net_amount ...................................... [PASS in 0.67s]
5 of 5 PASS unique_stg_orders_order_id ......................................... [PASS in 0.33s]
[WARNING]: Got 1 result, configured to warn if != 0
Done. PASS=4 WARN=1 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=5
```

The `relationships` test compiles to an anti-join:

```sql
with child as (
    select customer_id as from_field
    from "shop"."dev"."stg_orders"
    where customer_id is not null
),
parent as (
    select customer_id as to_field
    from "shop"."dev"."stg_customers"
)
select from_field
from child
left join parent on child.from_field = parent.to_field
where parent.to_field is null
```

The one failing row is the orphaned order's customer 3.
Note the `where customer_id is not null`: `relationships` ignores NULL keys, so pair it with `not_null` when every order must have a customer.

### Example 1b: what the unique test counts

The failure count is the number of rows the test query returns, and for `unique` that is one row per duplicated value, not one per duplicated row.
A model with ids `1, 1, 1, 2, 2, 3` and a `unique` test on `id`:

```text
2 of 2 FAIL 2 unique_dup_demo_id ............................................... [FAIL 2 in 0.38s]
  Got 2 results, configured to fail if != 0
```

The compiled test groups by the column:

```sql
select
    id as unique_field,
    count(*) as n_records
from "shop"."dev"."dup_demo"
where id is not null
group by id
having count(*) > 1
```

| unique_field | n_records |
| ---: | ---: |
| 2 | 2 |
| 1 | 3 |

The test reports 2 (duplicated keys), while five rows sit in duplicate groups and three are extra copies.
Other validation tools count duplicates differently, which matters when you port a threshold such as `error_if: ">100"`; [Validation Frameworks](../13-Data-Quality-and-Observability/03-Validation-Frameworks.md) compares them.
Set `fail_calc: "sum(n_records)"` if the threshold should count rows in duplicate groups instead of keys; on the same data the test then reports `FAIL 5`.

### Example 2: error, stored failures and thresholds

Replacing `severity: warn` with `store_failures: true` makes the same test an error and keeps the evidence:

```text
1 of 1 FAIL 1 relationships_stg_orders_customer_id__customer_id__ref_stg_customers_  [FAIL 1 in 0.19s]
[ERROR]: in test relationships_stg_orders_customer_id__customer_id__ref_stg_customers_ (models/staging/_staging.yml)
  See test failures:
  select * from "shop"."dev_dbt_test__audit"."relationships_stg_orders_96411fe0c89b49c3f4da955dfd358ba0"
Done. PASS=0 WARN=0 ERROR=1 SKIP=0 NO-OP=0 REUSED=0 TOTAL=1
```

| from_field |
| ---: |
| 3 |

The audit table name is hashed because the generated test name is long; read it from the log rather than guessing.
With `warn_if: ">0"` and `error_if: ">10"` instead:

```text
1 of 1 WARN 1 relationships_stg_orders_customer_id__customer_id__ref_stg_customers_  [WARN 1 in 0.04s]
[WARNING]: Got 1 result, configured to warn if >0
```

One orphan is tolerated with a warning; eleven would fail the build.

### Example 3: a unit test catching a regression

The model under test:

```sql
-- models/marts/customer_segments.sql
select customer_id, lifetime_value,
    case
        when lifetime_value >= 20 then 'high'
        when lifetime_value > 0 then 'low'
        else 'none'
    end as segment
from {{ ref('dim_customers') }}
```

```yaml
unit_tests:
  - name: test_segment_boundaries
    description: Exactly 20 dollars is high; zero lifetime value is none.
    model: customer_segments
    given:
      - input: ref('dim_customers')
        rows:
          - {customer_id: 1, lifetime_value: 20.00}
          - {customer_id: 2, lifetime_value: 19.99}
          - {customer_id: 3, lifetime_value: 0}
    expect:
      rows:
        - {customer_id: 1, segment: high}
        - {customer_id: 2, segment: low}
        - {customer_id: 3, segment: none}

  - name: test_returned_orders_count_zero
    model: dim_customers
    given:
      - input: ref('stg_customers')
        rows:
          - {customer_id: 1, customer_name: Ada, tier: gold}
          - {customer_id: 2, customer_name: Grace, tier: silver}
      - input: ref('int_orders_enriched')
        format: sql
        rows: |
          select 101 as order_id, 1 as customer_id, 'completed' as status, 12.50 as net_amount
          union all
          select 103, 1, 'returned', 0
    expect:
      rows:
        - {customer_id: 1, order_count: 2, lifetime_value: 12.50}
        - {customer_id: 2, order_count: 0, lifetime_value: 0}
```

`int_orders_enriched` is ephemeral, so its fixture is SQL.
Both pass, and `dbt build` runs each unit test before its model:

```text
1 of 4 PASS dim_customers::test_returned_orders_count_zero ..................... [PASS in 0.53s]
2 of 4 OK created sql table model dev.dim_customers ............................ [OK in 0.63s]
3 of 4 PASS customer_segments::test_segment_boundaries ......................... [PASS in 0.03s]
4 of 4 OK created sql table model dev.customer_segments ........................ [OK in 0.02s]
```

Now someone "simplifies" the CASE to `lifetime_value > 20`:

```text
1 of 2 FAIL 1 customer_segments::test_segment_boundaries ....................... [FAIL 1 in 0.61s]
2 of 2 SKIP relation dev.customer_segments ..................................... [SKIP]
[ERROR]: in unit_test test_segment_boundaries (models/marts/_unit_tests.yml)
actual differs from expected:
@@ ,customer_id,segment
→  ,1          ,high→low
   ,2          ,low
...,...        ,...
```

The model was skipped, so the production table never received the wrong segments.
No data test would have caught this unless a real customer had exactly 20.00 that day.

### Example 4: a contract catching a type drift

Adding the enforced contract above to `dim_customers` failed the first time:

```text
Compilation Error in model dim_customers (models/marts/dim_customers.sql)
  This model has an enforced contract that failed.
  Please ensure the name, data_type, and number of columns in your contract match the columns in your model's definition.
  | column_name    | definition_type | contract_type | mismatch_reason    |
  | -------------- | --------------- | ------------- | ------------------ |
  | lifetime_value | DOUBLE          | DECIMAL(18,2) | data type mismatch |
```

`round(x / 100.0, 2)` in the staging macro returns a `DOUBLE` in DuckDB, so the money column was a float, which is the wrong type for money.
Casting in the model (`cast(coalesce(sum(o.net_amount), 0) as decimal(18, 2))`) fixed it, and dbt then created the table with explicit DDL:

```sql
create table "shop"."dev"."dim_customers__dbt_tmp" (
    customer_id integer not null primary key,
    customer_name varchar,
    tier varchar,
    order_count bigint,
    lifetime_value decimal(18,2)
);
```

The contract surfaced a latent type bug that every downstream consumer had been inheriting.

### Example 5: what the catalog records

`dbt docs generate` queried the warehouse and wrote column types to `target/catalog.json`; for `dim_customers` they were:

```text
{'customer_id': 'INTEGER', 'customer_name': 'VARCHAR', 'tier': 'VARCHAR', 'order_count': 'BIGINT', 'lifetime_value': 'DECIMAL(18,2)'}
```

The docs site joins these with the descriptions and lineage in `manifest.json`.

## Pitfalls

- Testing only `unique` and `not_null` on keys and nothing about business rules, so the suite is green while metrics are wrong.
- Leaving many tests permanently at warn, which trains everyone to ignore warnings.
- Relying on a `primary_key` constraint on Snowflake, BigQuery or Redshift to prevent duplicates; it is metadata only there.
- Forgetting that `relationships` and `accepted_values` skip NULLs; add `not_null` where NULL is not allowed.
- Running full-table data tests on billion-row facts every hour; scope them with `where` to recent partitions and run the full version daily.
- Running unit tests in production jobs, which spends compute re-checking static fixtures.
- Writing unit tests whose fixtures mirror the SQL's own assumptions, so they can never fail; derive expected rows from the business rule.
- Enforcing contracts on staging models that change with every source tweak; contracts belong on models other teams consume.
- Descriptions that restate the column name instead of the grain, units and caveats.

## Interview questions

> [!question]- ae-dbt-test-unit-vs-data | What is the difference between a dbt unit test and a data test?
> A unit test runs a model's SQL on fixed mock inputs before the model is built and checks the logic.
> A data test queries the real built data after the build and checks properties such as uniqueness.
> Unit tests catch logic bugs; data tests catch bad or changed upstream data.

> [!question]- ae-dbt-test-severity-logic | A test has warn_if: ">0" and error_if: ">10" and returns 4 rows. What happens, and what if severity were warn?
> It warns: `error_if` is checked first and is not met, then `warn_if` is met.
> With `severity: warn`, `error_if` is ignored entirely, so the test could only ever warn.

> [!question]- ae-dbt-test-contract-vs-test | What does an enforced contract catch that data tests do not?
> A change to output column names or types, detected before the existing table is replaced.
> Data tests run after the build and assert row properties, so a dropped or retyped column would already have reached consumers.

> [!question]- ae-dbt-test-constraint-enforcement | You declare a primary_key constraint on a Snowflake model. Are duplicates prevented?
> No.
> Snowflake enforces only `not null`; unique and primary key constraints are metadata, so keep a `unique` data test.

> [!question]- ae-dbt-test-relationships-null | Why can a relationships test pass while some orders have no customer?
> The test excludes rows whose child key is NULL.
> Add `not_null` on the foreign key when every row must reference a parent.

> [!question]- ae-dbt-test-unit-where | Which models deserve unit tests, and where should unit tests run?
> Models with edge-prone logic such as CASE boundaries, NULL handling, date arithmetic, windows and dedup rules.
> Run them in development and CI, and exclude them from production builds because their inputs are static.

> [!question]- ae-dbt-test-store-failures | Why turn on store_failures for critical tests?
> The failing rows are written to an audit table, so triage starts from the evidence instead of rerunning the test query.
> It costs extra writes and storage, so reserve it for tests that are investigated when they fail.

> [!question]- ae-dbt-test-alert-fatigue | Half your 2,000 dbt tests are permanently warning. What do you do?
> Treat each as a decision: fix the data, tighten the rule to what is actually wrong, or delete the test.
> A permanently warning test carries no information and hides new warnings among the old ones.

> [!question]- ae-dbt-test-unique-count | A dbt unique test on ids 1, 1, 1, 2, 2, 3 fails. What failure count does it report?
> 2, one per duplicated value, because the test groups by the column and returns each key with `count(*) > 1`.
> Five rows are in duplicate groups and three are extra copies, so thresholds ported from other tools need translating, or `fail_calc: "sum(n_records)"`.

> [!question]- ae-dbt-test-persist-docs | What does persist_docs add over dbt docs generate?
> It writes model and column descriptions into the warehouse as comments.
> Tools that read the warehouse catalog, including BI tools, then show the descriptions without reading dbt artifacts.

## Further reading

- dbt documentation, [Unit tests](https://docs.getdbt.com/docs/build/unit-tests) - fixtures, overrides and limitations.
- dbt documentation, [Model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts) and [Constraints](https://docs.getdbt.com/reference/resource-properties/constraints) - per-platform enforcement.
- dbt documentation, [severity, error_if and warn_if](https://docs.getdbt.com/reference/resource-configs/severity) - the evaluation order.
- [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md) - where tests belong across a platform.
- [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) - contracts as an organisational agreement.
- [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) - gating publication on test results.
