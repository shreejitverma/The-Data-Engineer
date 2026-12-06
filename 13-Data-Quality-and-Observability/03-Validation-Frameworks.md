---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-testing-strategies]
est_hours: 2
aliases: [Great Expectations, GX Core, Soda, SodaCL, pandera, Data validation libraries]
sources: [Great Expectations GX Core documentation - Create a Validation Definition https://docs.greatexpectations.io/docs/core/run_validations/create_a_validation_definition, Soda v4 Contract Language reference https://docs.soda.io/soda-v4/reference/contract-language-reference, Soda Core README https://github.com/sodadata/soda-core, pandera documentation https://pandera.readthedocs.io/en/stable/, dbt documentation - Unit tests https://docs.getdbt.com/docs/build/unit-tests, Examples executed with great_expectations 1.25.0 and pandera 0.36.0 and soda-duckdb 4.33.0 (December 2026)]
---

# Validation Frameworks

## TL;DR

- A validation framework turns data-quality rules into declarative, reusable checks with a runner, a result format and a way to fail a pipeline; the alternative is hand-written SQL that every team reinvents.
- Great Expectations (GX Core 1.x) is a Python library: expectations grouped in a suite, run against a batch through a validation definition and a checkpoint, with rich per-expectation results.
- Soda Core v4 is a YAML data-contract engine: `dataset`, `columns` and `checks` compile to SQL that runs inside the warehouse, verified from a CLI or Python and returning a non-zero exit code on failure.
- pandera validates dataframes in-process with schemas or typed models, which makes it the natural fit for Python transformations and unit tests.
- The same rule can mean different numbers in different tools: on one table with a duplicated key, GX and pandera report 2 failing rows while Soda reports a duplicate count of 1.
- Choose by where the data lives and who writes the rules: SQL in the warehouse favors dbt tests or Soda, Python dataframes favor pandera, and broad multi-backend profiling with rich reports favors GX.

## Learning objectives

- Write expectations with Great Expectations GX Core 1.x and read their results.
- Write checks with Soda (v4 contract language) and with pandera.
- Integrate validation into orchestration so that a failed check fails the right task.
- Compare frameworks on expressiveness, execution model and operational cost.

## Core concepts

### What a framework adds over hand-written SQL

Every check in [Data Testing Strategies](02-Data-Testing-Strategies.md) can be written as a SQL query returning failing rows.
Frameworks exist because, at scale, the hard parts are not the predicates but everything around them:

- **A vocabulary of reusable rules** (not null, unique, in set, between, matches regex, row count) with consistent parameters such as tolerated failure fractions.
- **A result model**: per-check success, observed values, counts and samples of failing rows, stored for history and trend analysis.
- **A runner** that executes many checks efficiently, often batching metrics into few queries.
- **Integration points**: exit codes, Python exceptions, orchestrator tasks, notifications and rendered documentation.

The cost is a dependency with its own configuration model, upgrade path and learning curve.
For a handful of checks in a dbt project, built-in dbt tests are often enough; their home is [dbt Testing and Documentation](../11-Analytics-Engineering/04-dbt-Testing-and-Documentation.md).

### Execution models

The most important difference between frameworks is where the data is when the check runs.

```mermaid
flowchart TB
    subgraph InWarehouse[Pushdown: checks compile to SQL]
        SQ[Soda contract YAML] --> SQL1[SQL queries]
        DBT[dbt data tests] --> SQL1
        GXS[GX on a SQL data source] --> SQL1
        SQL1 --> WH[(Warehouse or lake engine)]
        WH --> M1[Metrics only leave the engine]
    end
    subgraph InProcess[In-process: data is in memory]
        DF[pandas or polars dataframe] --> PA[pandera schema]
        DF --> GXP[GX on a pandas data source]
        PA --> M2[Exceptions or failure-case frames]
    end
```

- **Pushdown** frameworks send SQL to the engine and pull back only metrics, so they scale with the warehouse and never move the data.
  Their cost is warehouse compute per run, which is why checks should be scoped to the new partition.
- **In-process** frameworks validate a dataframe that is already in memory, which is fast, needs no warehouse and suits unit tests and Python pipelines, but cannot validate a table larger than the worker's memory.
- Great Expectations supports both: the same expectation runs on pandas, Spark or a SQL backend depending on the data source.

### Great Expectations (GX Core 1.x)

GX Core 1.0 (released in 2024) reorganized the API around a small set of objects, all reachable from a data context:

| Object | Role |
| :--- | :--- |
| Data context | Entry point holding configuration; `gx.get_context()` (ephemeral, file-backed or cloud) |
| Data source, data asset | Where the data lives: `context.data_sources.add_pandas(...)`, then `add_dataframe_asset(...)`, or SQL and Spark equivalents |
| Batch definition | Which slice of an asset to validate, for example the whole dataframe or one date partition |
| Expectation suite | A named list of expectations such as `ExpectColumnValuesToBeUnique` |
| Validation definition | Binds one batch definition to one suite |
| Checkpoint | Runs one or more validation definitions and then actions (notifications, Data Docs updates) |

Expectations are classes under `gx.expectations`, each with parameters and an optional `mostly` fraction that tolerates a share of failing rows.
Results are verbose: each expectation reports `success`, `unexpected_count`, `unexpected_percent` and a sample of unexpected values, which makes GX good for exploratory profiling and human-readable reports (Data Docs).
The cost is ceremony: four or five objects to configure before the first check runs, and a history of breaking API changes between the 0.x and 1.x lines, so old blog posts and Stack Overflow answers are frequently wrong for 1.x.

### Soda Core v4

Soda Core v4 is a data-contract verification engine: a contract is a YAML file naming a dataset, its columns and the checks on each.
Column checks include `missing`, `invalid` (with `valid_values`, `valid_format`, `valid_min` and `valid_max` and others), and `duplicate`; dataset checks include `row_count`, `schema`, `freshness` and `failed_rows` (an arbitrary SQL expression or query).
Thresholds use keys such as `must_be`, `must_be_less_than` and `must_be_between`, optionally with `metric: percent`, and a `level: warn` threshold gives warning semantics.
The CLI command `soda contract verify -ds <data source yaml> -c <contract yaml>` compiles the contract to SQL, runs it and exits non-zero when a check fails.
v4 packages install as `soda-<data source>` (for example `soda-duckdb`), while the legacy v3 line used `soda-core-<data source>` and the older SodaCL `checks for <table>:` syntax; check which one a codebase uses before copying examples.
Soda Cloud, the commercial product, adds a UI, history, alerting and collaboration on top; the open-source engine runs without it.

### pandera

pandera validates dataframes against a schema, either a `DataFrameSchema` object or a class-based `DataFrameModel` whose annotations double as type hints.
Current pandera documentation recommends `import pandera.pandas as pa` for pandas; defining a pandas schema from the top-level `pandera` module raises a `FutureWarning`.
Backends include pandas, polars, pyspark, dask, modin and ibis.
Three features make it distinctive:

- `@pa.check_types` validates function arguments and return values at call time, so a typed transformation rejects bad input at its boundary.
- `lazy=True` collects every failure into one `SchemaErrors` exception with a `failure_cases` dataframe, instead of stopping at the first.
- `coerce=True` casts columns to the declared type, which is convenient and dangerous: coercion can hide a producer sending strings where numbers were promised.

pandera has no scheduler, result store or UI; it is a library you call, which keeps its operational cost near zero.

### Comparison

| | dbt data tests | Great Expectations | Soda Core v4 | pandera |
| :--- | :--- | :--- | :--- | :--- |
| Rules written in | YAML plus SQL | Python (or JSON suites) | YAML contracts | Python |
| Executes | SQL in the warehouse | pandas, Spark or SQL | SQL in the warehouse | in-process dataframes |
| Result detail | failing-row count, optional stored failures | rich per-expectation metrics and samples | per-check metrics table | failure-case dataframe |
| Fails a pipeline via | `dbt build` exit code | checkpoint result or exception | CLI exit code | exception |
| Best for | checks on dbt models | multi-backend validation with reports | contracts on warehouse tables | Python transforms and unit tests |
| Main cost | tied to dbt runs | configuration ceremony and API churn | another YAML dialect and versions | memory-bound, no history |

For large Spark tables, AWS Deequ (a Scala library on Spark, with the PyDeequ wrapper) computes constraint metrics in Spark jobs; it is the Spark-native option when neither SQL pushdown nor in-memory validation fits.

### Integrating with orchestration

A validation step is only useful if its failure stops the right downstream work.
Three integration patterns cover most cases:

- **Exit code.**
  Run the framework's CLI (`dbt build`, `soda contract verify`) as a task; a non-zero exit fails the task, and the orchestrator blocks downstream tasks.
- **Exception in a Python task.**
  Call the library (GX checkpoint, pandera `validate`) inside the task and raise when the result is unsuccessful.
- **Asset checks.**
  Asset-based orchestrators attach checks to the data asset they validate, so the asset graph shows quality status per asset; see [Dagster and Asset-Based Orchestration](../10-Orchestration/05-Dagster-and-Asset-Based-Orchestration.md).

```mermaid
flowchart LR
    L[load_to_staging] --> V[validate_staging]
    V -- success --> P[publish: swap staging into prod]
    V -- failure --> X[task fails, publish skipped, owner alerted]
```

Validate the staging copy, not the published table, so a failure blocks publication instead of reporting on data consumers already see; this is the write-audit-publish pattern from [Reconciliation and Write-Audit-Publish](09-Reconciliation-and-Write-Audit-Publish.md).

## Worked examples

All three examples validate an `orders` dataset with the same planted defects: a duplicated `order_id` 105, a lowercase `'usd'` currency on both copies of 105, and a missing amount on order 103.
Each was run with `uv run --with <package>` in December 2026.

### Example 1: Great Expectations GX Core 1.25.0

```python
import great_expectations as gx
import pandas as pd

df = pd.DataFrame({
    "order_id": [101, 102, 103, 104, 105, 105],
    "currency": ["USD", "GBP", "USD", "EUR", "usd", "usd"],
    "amount":   [25.0, 40.0, None, 12.0, 30.0, 30.0],
})

context = gx.get_context(mode="ephemeral")
source = context.data_sources.add_pandas(name="orders_source")
asset = source.add_dataframe_asset(name="orders")
batch_def = asset.add_batch_definition_whole_dataframe("whole_batch")

suite = context.suites.add(gx.ExpectationSuite(name="orders_suite"))
suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column="order_id"))
suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="amount"))
suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(
    column="currency", value_set=["USD", "GBP", "EUR"], mostly=0.9))
suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(min_value=1, max_value=1000))

vd = context.validation_definitions.add(
    gx.ValidationDefinition(name="orders_vd", data=batch_def, suite=suite))
checkpoint = context.checkpoints.add(gx.Checkpoint(name="orders_cp", validation_definitions=[vd]))
result = checkpoint.run(batch_parameters={"dataframe": df})

print("success:", result.success)
for vr in result.run_results.values():
    for r in vr.results:
        cfg = r.expectation_config
        res = r.result
        print(f"{cfg.type:40s} success={r.success!s:5s} "
              f"unexpected={res.get('unexpected_count')} pct={res.get('unexpected_percent')}")
```

Output (progress bars removed, identical on two runs):

```text
success: False
expect_column_values_to_be_unique        success=False unexpected=2 pct=33.33333333333333
expect_column_values_to_not_be_null      success=False unexpected=1 pct=16.666666666666664
expect_column_values_to_be_in_set        success=False unexpected=2 pct=33.33333333333333
expect_table_row_count_to_be_between     success=True  unexpected=None pct=None
```

The in-set expectation tolerates 10 percent failures through `mostly=0.9`, but 2 of 6 rows (33 percent) fail, so it still fails.
The uniqueness expectation counts both copies of 105 as unexpected, because every row in a duplicate group violates "values are unique".
`checkpoint.run` does not raise; the caller must check `result.success` and fail the task, a common integration bug.

### Example 2: Soda Core v4.33.0 on DuckDB

The data source file points Soda at a DuckDB database:

```yaml
type: duckdb
name: local
connection:
  database: shop.duckdb
```

The contract declares the schema and the checks:

```yaml
dataset: local/main/orders

checks:
  - row_count:
      threshold:
        must_be_greater_than: 0
  - schema:

columns:
  - name: order_id
    data_type: integer
    checks:
      - missing:
      - duplicate:
  - name: currency
    data_type: varchar
    checks:
      - invalid:
          valid_values: ['USD', 'GBP', 'EUR']
  - name: amount
    data_type: decimal
    checks:
      - missing:
          threshold:
            metric: percent
            must_be_less_than: 5
  - name: created_at
    data_type: timestamp
```

`soda contract verify -ds ds.yml -c contract.yml` exited with code 1 and reported (diagnostic columns abridged):

| Column | Check | Threshold | Outcome | Diagnostics |
| :--- | :--- | :--- | :--- | :--- |
| dataset-level | Row count meets expected threshold | must be greater than: 0 | PASSED | check_rows_tested: 6 |
| dataset-level | Schema matches expected structure | must be less than or equal: 0 | PASSED | |
| amount | No missing values | must be less than: 5 (percent) | FAILED | missing_count: 1, missing_percent: 16.66 |
| currency | No invalid values | must be: 0 | FAILED | invalid_count: 2, invalid_percent: 33.33 |
| order_id | No duplicate values | must be: 0 | FAILED | duplicate_count: 1, duplicate_percent: 16.66 |
| order_id | No missing values | must be: 0 | PASSED | missing_count: 0 |

Summary: 6 checks, 3 passed, 3 failed.
Two details only appeared when running it.
The dataset path for a DuckDB data source is `datasource/schema/table` (`local/main/orders`); a four-part `local/shop/main/orders` path made the schema check silently `NOT_EVALUATED` because it queried the wrong schema, a reminder to treat "not evaluated" as a failure in CI.
And the database file had to be created with the DuckDB version that `soda-duckdb` pins (1.5.6 here), because a file written by the DuckDB 2.0.1 CLI uses a newer storage version that older libraries cannot read.

Notice the duplicate count: Soda reports 1 duplicate (the extra copy), while GX reported 2 unexpected rows (every member of the duplicate group).
Both are defensible, but a threshold such as "at most 1 duplicate" means different things in the two tools.

### Example 3: pandera 0.36.0 schema and typed function

```python
import pandas as pd
import pandera
import pandera.pandas as pa

schema = pa.DataFrameSchema(
    {
        "order_id": pa.Column(int, unique=True),
        "currency": pa.Column(str, pa.Check.isin(["USD", "GBP", "EUR"])),
        "amount": pa.Column(float, pa.Check.ge(0), nullable=False),
    },
    checks=pa.Check(lambda df: df["amount"].sum() < 10_000, name="batch_total_below_limit"),
    strict=True,
    coerce=True,
)

df = pd.DataFrame({
    "order_id": [101, 102, 103, 104, 105, 105],
    "currency": ["USD", "GBP", "USD", "EUR", "usd", "usd"],
    "amount":   [25.0, 40.0, None, -12.0, 30.0, 30.0],
})

try:
    schema.validate(df, lazy=True)
except pa.errors.SchemaErrors as exc:
    fc = exc.failure_cases[["column", "check", "index", "failure_case"]]
    print(fc.sort_values(["column", "check", "index"]).to_string(index=False))
```

This dataframe also carries a negative amount on order 104, to exercise the range check:

```text
  column                       check  index failure_case
  amount greater_than_or_equal_to(0)      3        -12.0
  amount                not_nullable      2          NaN
currency isin(['USD', 'GBP', 'EUR'])      4          usd
currency isin(['USD', 'GBP', 'EUR'])      5          usd
order_id            field_uniqueness      4          105
order_id            field_uniqueness      5          105
```

`lazy=True` reports all six failure cases with their row index, which is exactly what a quarantine step needs.
Like GX, pandera flags both members of the duplicate group.

The class-based API validates at function boundaries:

```python
class Order(pa.DataFrameModel):
    order_id: int = pa.Field(unique=True)
    currency: str = pa.Field(isin=["USD", "GBP", "EUR"])
    amount: float = pa.Field(ge=0)

    class Config:
        strict = True


@pa.check_types
def total_by_currency(orders: pandera.typing.DataFrame[Order]) -> pd.Series:
    return orders.groupby("currency")["amount"].sum()


good = pd.DataFrame({"order_id": [1, 2], "currency": ["USD", "USD"], "amount": [1.5, 2.5]})
print(total_by_currency(good).to_dict())
try:
    total_by_currency(good.assign(currency=["USD", "XXX"]))
except pa.errors.SchemaError as exc:
    print(f"rejected: {type(exc).__name__} - {exc}")
```

```text
{'USD': 4.0}
rejected: SchemaError - Column 'currency' failed element-wise validator number 0: isin(['USD', 'GBP', 'EUR']) failure cases: XXX
```

The second call never reaches the `groupby`; the contract on the function's input rejects it, which is how pandera turns a Python transformation into a self-checking unit.

### Example 4: wiring a check into an Airflow task (illustrative)

This Airflow 3 sketch was not run here; it shows the exit-code pattern with the Soda CLI verified in Example 2:

```python
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


@dag(schedule="@daily", catchup=False)
def orders_pipeline():
    load = BashOperator(task_id="load_to_staging", bash_command="python load.py --target staging")
    validate = BashOperator(
        task_id="validate_staging",
        bash_command="soda contract verify -ds /opt/soda/ds.yml -c /opt/soda/orders_staging.yml",
    )
    publish = BashOperator(task_id="publish", bash_command="python publish.py --swap staging prod")
    load >> validate >> publish


orders_pipeline()
```

A failed contract makes `validate_staging` fail, so with the default trigger rule `publish` never runs and consumers keep the previous version.

## Pitfalls

- Calling a GX checkpoint and never checking `result.success`, so the pipeline continues after a failed validation.
- Copying GX 0.x examples (`great_expectations.dataset`, `get_validator` with batch requests from old tutorials) into a 1.x project.
- Mixing Soda v3 SodaCL syntax and v4 contract syntax, or v3 `soda-core-*` and v4 `soda-*` packages, in one environment.
- Treating a "not evaluated" or skipped check as a pass.
- Comparing thresholds across tools without checking how each one counts duplicates and nulls.
- Relying on pandera's `coerce=True` at an ingestion boundary, which hides type drift from the producer.
- Validating the full history every run in a pushdown framework and paying warehouse compute for it.
- Validating the published table instead of staging, so a failure only reports damage that is already visible.
- Adopting a framework for five checks that dbt tests or one SQL file would cover.

## Interview questions

> [!question]- dq-frameworks-why | What does a validation framework give you over hand-written SQL checks?
> A reusable rule vocabulary, a structured result model with history, an efficient runner and integration points such as exit codes and reports.
> The predicates themselves are easy; consistency, results and wiring are the hard parts.
> The cost is another dependency with its own configuration and upgrade path.

> [!question]- dq-frameworks-pushdown | Why does the execution model (pushdown versus in-process) matter when choosing a framework?
> Pushdown frameworks compile checks to SQL, so they scale with the warehouse and only metrics leave the engine.
> In-process frameworks validate dataframes in memory, which is fast and ideal for unit tests but bounded by worker memory.
> Pick the model that matches where the data already is.

> [!question]- dq-frameworks-gx-objects | Name the main GX Core 1.x objects and how they connect.
> A data context holds data sources, whose assets have batch definitions.
> An expectation suite holds expectations, a validation definition binds one batch definition to one suite.
> A checkpoint runs validation definitions and triggers actions.

> [!question]- dq-frameworks-gx-mostly | What does `mostly=0.9` do on a GX expectation?
> It lets the expectation pass when at least 90 percent of rows satisfy it.
> It turns a strict rule into a tolerance for known-imperfect data.
> It should be set from measured history, not guessed.

> [!question]- dq-frameworks-duplicate-semantics | GX reports 2 unexpected rows for a key duplicated once, while Soda reports duplicate_count 1. Who is right?
> Both: GX counts every row in a duplicate group, Soda counts the extra copies.
> The difference matters when you set thresholds.
> Always read how a tool defines its metric before porting a threshold.

> [!question]- dq-frameworks-pandera-fit | When is pandera a better choice than GX or Soda?
> When the data is a dataframe inside a Python transformation or a unit test.
> Typed `DataFrameModel` classes with `@check_types` validate inputs and outputs at function boundaries with near-zero operational cost.
> It does not scale beyond memory and keeps no history, so it complements rather than replaces warehouse checks.

> [!question]- dq-frameworks-orchestration | How should a validation step be wired into an orchestrated pipeline?
> Validate the staging copy in its own task, and make failure propagate as a non-zero exit code or exception.
> The publish task depends on it, so a failure skips publication and consumers keep the last good version.
> Treat not-evaluated checks as failures.

> [!question]- dq-frameworks-coerce | Why is automatic type coercion risky at an ingestion boundary?
> It silently converts a producer's type change, such as numbers arriving as strings, into apparently valid data.
> The drift that a contract should surface is hidden.
> Coerce inside your own transformations, but validate types strictly where producers hand data over.

## Further reading

- Great Expectations, [GX Core documentation](https://docs.greatexpectations.io/docs/core/run_validations/create_a_validation_definition) - validation definitions, checkpoints and expectations for 1.x.
- Soda, [Contract Language reference (v4)](https://docs.soda.io/soda-v4/reference/contract-language-reference) and the [soda-core repository](https://github.com/sodadata/soda-core).
- pandera, [documentation](https://pandera.readthedocs.io/en/stable/) - schemas, `DataFrameModel`, backends.
- dbt, [unit tests](https://docs.getdbt.com/docs/build/unit-tests) - fixture-based tests inside dbt.
- [Data Contracts](04-Data-Contracts.md) - what the rules in these frameworks should be agreed with producers.
- [Data Observability](05-Data-Observability.md) - monitoring for the failures no one wrote a rule for.

## Related in the library

- [The-Data-Scientist: Data Validation and Contracts](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/10-Data-Validation-and-Contracts.md) - validating a dataset inside an analysis; this note covers frameworks running inside production pipelines.
