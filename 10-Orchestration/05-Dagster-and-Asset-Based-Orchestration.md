---
type: concept
track: [pipelines, platform, analytics]
tier: core
status: solid
prereqs: [orchestration-fundamentals]
est_hours: 2
aliases: [Dagster, Software-defined assets, Declarative Automation, Asset checks]
sources: [Dagster releases https://github.com/dagster-io/dagster/releases, Dagster documentation - Declarative Automation https://dagster.io/docs/guides/automate/declarative-automation, Dagster documentation - Partitioning assets https://dagster.io/docs/guides/build/partitions-and-backfills/partitioning-assets, Dagster documentation - Backfilling data https://dagster.io/docs/guides/build/partitions-and-backfills/backfilling-data, Dagster documentation - I/O managers https://dagster.io/docs/guides/build/io-managers, Dagster documentation - Asset checks https://dagster.io/docs/guides/test/asset-checks, Dagster documentation - Sensors https://dagster.io/docs/guides/automate/sensors, Examples run on Dagster 1.13.32 with DuckDB 2.0.1]
---

# Dagster and Asset Based Orchestration

## TL;DR

- Dagster models a pipeline as software-defined assets: each asset is a function that materializes a data product, its dependencies are other assets, and the graph of assets is the lineage.
- Partitions make "which slice of this asset" first-class, so the orchestrator tracks materialization per partition, launches backfills over ranges, and knows which partitions are missing or stale.
- Automation is declarative: an asset states when it should be materialized (`AutomationCondition.eager()`, `on_cron()`, `on_missing()`), and a sensor evaluates those conditions against the asset graph.
- Resources inject external clients so assets stay testable; I/O managers abstract storage for in-memory values but are the wrong tool when assets write to a warehouse with SQL.
- Asset checks attach data quality to the asset they test, and a blocking check stops downstream assets from materializing on bad data.

## Learning objectives

- Model pipelines as software-defined assets and explain what the asset graph buys you.
- Use partitions, sensors, schedules and declarative automation.
- Use resources and I/O managers for testability, and know when not to use I/O managers.
- Compare Dagster with Airflow and choose between them.

## Core concepts

### Version context

Dagster releases weekly; this note was checked against 1.13.32 (core) and 0.29.32 (libraries), released on 2026-12-04, with examples run on that version.
Recent releases dropped Python 3.10 support (1.13.30) and stopped `dagster-dbt` from installing `dbt-core` by default (1.13.26).
The recommended import style is `import dagster as dg`, and projects are increasingly scaffolded and run with the `dg` command-line tool and YAML-configured components; the asset concepts below are unchanged by that tooling.

### Software-defined assets

```mermaid
flowchart LR
    R[raw_orders: daily partitions] --> D[daily_revenue: daily partitions, eager]
    R -.-> C{{check: no negative amounts, blocking}}
    C -.->|must pass| D
    D --> M[revenue_dashboard_extract]
```

An asset is declared with `@dg.asset`; its key is the function name, and its upstream assets come from parameters (when values are passed in memory through an I/O manager) or from `deps=[...]` (when the asset reads its inputs itself, for example with SQL).
A `dg.Definitions` object collects assets, checks, resources, schedules and sensors into a code location the Dagster daemon and UI load.
Because the graph is of data products rather than steps, Dagster can answer questions a task scheduler cannot: is `daily_revenue` for 2026-03-02 materialized, was it computed from the current version of `raw_orders`, and which downstream assets must be rebuilt after a code change.
[Orchestration Fundamentals](01-Orchestration-Fundamentals.md) compares the task-based and asset-based models in general.

### Partitions

A partitions definition splits an asset into independently materializable slices:

- `DailyPartitionsDefinition(start_date="2026-03-01")` and other time-window definitions (hourly, weekly, monthly, or `TimeWindowPartitionsDefinition` with a custom cron and exclusions).
- `StaticPartitionsDefinition(["us", "eu", "jp"])` for a fixed set of keys.
- `DynamicPartitionsDefinition(name="partners")` for keys added at run time, for example one per partner onboarded.
- `MultiPartitionsDefinition` for two dimensions, such as date by region.

Inside an asset, `context.partition_key` is the slice being computed; idempotent assets delete and rewrite exactly that slice.
Dagster's documentation recommends keeping partitions per asset at 100,000 or fewer, which rules out partitioning by user or order id.
Dependencies between partitioned assets map partitions to partitions (by default, same key to same key for identical definitions; `TimeWindowPartitionMapping` for offsets and windows), which is how a daily asset can depend on the previous day of itself or a weekly asset on seven daily partitions.

**Backfills** are launched over partition ranges from the UI or API.
By default a backfill of N partitions launches N runs.
An asset with `backfill_policy=dg.BackfillPolicy.single_run()` processes a whole range in one run instead, reading `context.partition_time_window` or `context.partition_key_range`, which suits engines that are faster with one large query than with 365 small ones.

### Schedules, sensors and declarative automation

**Schedules** launch runs on a cron for a selection of assets or a job.
**Sensors** run a function at an interval and emit `RunRequest`s when an external condition holds (a file landed, an API reports a new export).
The `run_key` on a `RunRequest` is Dagster's idempotency mechanism: the documentation states that Dagster "will skip processing requests with previously used run keys", so a sensor that sees the same file twice launches one run.
Sensors can also keep a cursor, and the documentation warns that combining cursors with run keys means resetting the cursor will not relaunch runs whose keys were already used.

**Declarative Automation** replaces "run this at 02:00" with conditions on each asset:

- `AutomationCondition.eager()` requests the asset whenever any dependency updates, waits for in-progress upstream runs, and does not request it while an upstream partition is missing.
- `AutomationCondition.on_cron("0 2 * * *")` requests it once per cron tick after all its dependencies have updated; for time-partitioned assets only the latest partition is requested.
- `AutomationCondition.on_missing()` fills in partitions that have never been materialized once their upstream partitions exist.

Conditions compose with boolean operators, so policies such as "eager, but not more than once an hour" are expressible.
They are evaluated by an automation condition sensor, and the documentation notes that the default sensor (`default_automation_condition_sensor`) must be switched on in the UI before anything happens, a common first-day surprise.

### Resources and I/O managers

**Resources** are typed, configurable clients (a warehouse connection, an API client) declared once and injected into assets by parameter name.
Subclassing `dg.ConfigurableResource` gives validated configuration and lets tests pass a fake or a local DuckDB file instead of production credentials, as Example 1 does.

**I/O managers** separate how values are stored from how they are computed: an asset returns a DataFrame and the I/O manager writes it to Parquet, a warehouse table or memory, then loads it for downstream assets.
They shine when assets pass in-memory values and storage differs by environment.
Dagster's own guidance lists cases where they are not a good fit: when you "want to run SQL queries that create or update a table in a database", when another tool manages I/O, or when data is too large for memory; in those cases assets declare `deps` and do their own reads and writes.
Most warehouse-centric pipelines, including dbt projects orchestrated through `dagster-dbt`'s `@dbt_assets`, fall in that category.

### Asset checks

`@dg.asset_check(asset=...)` defines a test that returns `dg.AssetCheckResult(passed=...)` with metadata, and appears next to the asset in the UI and lineage.
By default a failing check is recorded but downstream assets still materialize; with `blocking=True` a failed check prevents downstream assets in the same run from materializing.
That makes write-audit-publish a property of the asset graph rather than of a hand-built DAG, see [Workflow Design Patterns](08-Workflow-Design-Patterns.md) and [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md).

### Dagster compared with Airflow

| Dimension | Dagster | Airflow 3 |
| :--- | :--- | :--- |
| Core abstraction | Asset (data product), with ops and jobs underneath | DAG of tasks, with assets as scheduling signals |
| Lineage | The asset graph, per partition | Asset events between DAGs; table-level lineage via OpenLineage |
| Partitions | First-class on every asset, with mappings and status per partition | Asset partitions since 3.2 and mappers since 3.3; time intervals per DAG run |
| Automation | Declarative conditions per asset | Timetables, asset schedules and event watchers per DAG |
| Testing | Assets are functions; resources injected; `materialize()` in-process | DAG import tests, `dag.test()` with a metadata database |
| Data quality | Asset checks, optionally blocking | Tasks in the DAG, or external tools |
| Ecosystem | Smaller, integration libraries per tool | Very large provider ecosystem and operator catalog |
| Typical fit | Analytics and ML platforms whose outputs are tables and models | Heterogeneous operational workflows, large existing estates |

The honest summary for an interview: Dagster makes the data, its freshness and its lineage the unit of orchestration, which pays off when most of your pipelines produce tables; Airflow's breadth of operators, deployment options and installed base make it the default where workflows are heterogeneous or already exist, and Airflow 3's assets have narrowed but not closed the modeling gap.

## Worked examples

### Example 1: partitioned assets, a resource and a blocking check

The definitions below were materialized in-process with `dg.materialize()` on Dagster 1.13.32, writing to a local DuckDB file through a resource.
The raw asset for 2026-03-03 simulates a bad upstream extract with one negative amount.

```python
import dagster as dg
import duckdb

daily = dg.DailyPartitionsDefinition(start_date="2026-03-01")


class DuckDBResource(dg.ConfigurableResource):
    path: str

    def connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(self.path)


@dg.asset(partitions_def=daily)
def raw_orders(context: dg.AssetExecutionContext, warehouse: DuckDBResource) -> dg.MaterializeResult:
    day = context.partition_key
    with warehouse.connect() as con:
        con.execute("CREATE TABLE IF NOT EXISTS raw_orders (day DATE, order_id INT, amount INT)")
        con.execute("DELETE FROM raw_orders WHERE day = ?", [day])  # idempotent per partition
        con.execute(
            # 2026-03-03 simulates a bad upstream extract with one negative amount
            "INSERT INTO raw_orders SELECT ?::DATE, i, CASE WHEN ? = '2026-03-03' AND i = 1 THEN -60"
            " ELSE (i * 7) % 50 + day(?::DATE) END FROM range(1, 101) t(i)",
            [day, day, day],
        )
        n = con.execute("SELECT count(*) FROM raw_orders WHERE day = ?", [day]).fetchone()[0]
    return dg.MaterializeResult(metadata={"rows": n})


@dg.asset_check(asset=raw_orders, blocking=True)
def raw_orders_no_negative_amounts(warehouse: DuckDBResource) -> dg.AssetCheckResult:
    with warehouse.connect() as con:
        bad = con.execute("SELECT count(*) FROM raw_orders WHERE amount < 0").fetchone()[0]
    return dg.AssetCheckResult(passed=bad == 0, metadata={"negative_rows": bad})


@dg.asset(partitions_def=daily, deps=[raw_orders], automation_condition=dg.AutomationCondition.eager())
def daily_revenue(context: dg.AssetExecutionContext, warehouse: DuckDBResource) -> dg.MaterializeResult:
    day = context.partition_key
    with warehouse.connect() as con:
        con.execute("CREATE TABLE IF NOT EXISTS daily_revenue (day DATE, revenue BIGINT)")
        con.execute("DELETE FROM daily_revenue WHERE day = ?", [day])
        con.execute("INSERT INTO daily_revenue SELECT day, sum(amount) FROM raw_orders WHERE day = ? GROUP BY day", [day])
        rev = con.execute("SELECT revenue FROM daily_revenue WHERE day = ?", [day]).fetchone()[0]
    return dg.MaterializeResult(metadata={"revenue": rev})
```

The driver materialized the three definitions for 2026-03-01, then 2026-03-02 twice (a rerun), then 2026-03-03, and printed each run's outcome and the final table:

```text
2026-03-01 success: True | raw rows: 100 | revenue: 2550 | checks: [('raw_orders_no_negative_amounts', True)]
2026-03-02 success: True | raw rows: 100 | revenue: 2650 | checks: [('raw_orders_no_negative_amounts', True)]
2026-03-02 success: True | raw rows: 100 | revenue: 2650 | checks: [('raw_orders_no_negative_amounts', True)]
2026-03-03 success: False | raw rows: 100 | revenue: not materialized | checks: [('raw_orders_no_negative_amounts', False)]
[(datetime.date(2026, 3, 1), 2550), (datetime.date(2026, 3, 2), 2650)]
```

Three behaviors are visible.
Rerunning 2026-03-02 produced the same revenue and no duplicate rows, because both assets replace their partition.
On 2026-03-03 the raw asset materialized, the blocking check failed, and `daily_revenue` was not materialized, so the bad data never reached the derived table and the run reported failure.
The resource made the whole pipeline runnable against a local file; production would pass a resource pointing at the real warehouse.
One simplification to note: this check scans the whole `raw_orders` table rather than only the current partition, so once a bad partition exists every later check fails until it is fixed, which is acceptable for a demo and usually not what you want in production.

### Example 2: replacing cron with conditions

A team runs `raw_orders` hourly from a sensor on the source, and a daily `finance_mart` at 05:00 by cron.
On days the hourly loads finish late, the 05:00 run computes on partial data.
With `finance_mart` set to `AutomationCondition.on_cron("0 5 * * *")`, the mart is requested once per tick but only after all its dependencies have updated, so a late upstream delays the mart instead of corrupting it, and a freshness alert on the mart (not on the cron job) tells the business.

### Example 3: choosing single-run backfills

A year of a daily asset must be recomputed after a logic fix; each partition is a small `INSERT ... SELECT` in the warehouse that takes 20 seconds.
Assume, for the sake of the estimate, that launching and tearing down a run in your deployment costs about 20 seconds as well (measure it: it depends on the run launcher, for example a new Kubernetes pod per run).
Then 365 runs spend about half their $365 \times 40 = 14{,}600$ seconds on overhead; a `BackfillPolicy.single_run()` asset receives the whole range and issues one set-based statement per month or for the whole year.
The trade-off is coarser failure handling: if the single run fails, the whole range is retried, so keep the statement idempotent over the range.

## Pitfalls

- Forgetting to enable the automation condition sensor, so declarative conditions never fire.
- Using I/O managers for assets that write warehouse tables with SQL, forcing data through Python memory.
- Partitioning by a high-cardinality key and exceeding the recommended 100,000 partitions per asset.
- Partitioned assets that read `now()` instead of `context.partition_key`, which breaks backfills.
- Non-blocking checks on data that downstream consumers must never see.
- Sensors without `run_key`, launching duplicate runs for the same file.
- Combining sensor cursors and run keys and expecting a cursor reset to relaunch old work.
- Asset checks that scan the whole table when they should test one partition.

## Interview questions

> [!question]- orch-dagster-sda | What is a software-defined asset and what does modeling pipelines this way buy you?
> A function that materializes a named data product, with its upstream assets declared as dependencies.
> The asset graph is the lineage, so the orchestrator can track freshness and materialization per partition and compute what a change or backfill affects.

> [!question]- orch-dagster-eager-vs-cron | Compare AutomationCondition.eager() and on_cron().
> `eager()` requests the asset whenever a dependency updates, as long as no upstream partition is missing.
> `on_cron()` requests it once per cron tick, but only after all dependencies have updated, which suits deadline-driven marts.

> [!question]- orch-dagster-io-manager | When should a Dagster asset not use an I/O manager?
> When it writes to a database with SQL, when another tool handles I/O, or when data is too large for memory.
> Declare `deps` and let the asset read and write itself.

> [!question]- orch-dagster-blocking-check | What does a blocking asset check do?
> If it fails, downstream assets in the run are not materialized, so bad data does not propagate.
> A non-blocking check only records the failure.

> [!question]- orch-dagster-run-key | How does a Dagster sensor avoid launching duplicate runs?
> Each `RunRequest` carries a `run_key`, and Dagster skips requests whose key was already used by that sensor.

> [!question]- orch-dagster-single-run | When is a single-run backfill better than one run per partition?
> When per-run overhead is large relative to per-partition work, or the engine is faster with one set-based query over a range.
> The cost is coarser failure handling, so the range computation must be idempotent.

> [!question]- orch-dagster-vs-airflow | When would you choose Dagster over Airflow, and the reverse?
> Dagster when most pipelines produce tables and models and you want lineage, partition status and checks as first-class concepts.
> Airflow when workflows are heterogeneous, need its large operator ecosystem, or an existing estate makes migration costly.

## Further reading

- Dagster documentation, [Declarative Automation](https://dagster.io/docs/guides/automate/declarative-automation).
- Dagster documentation, [Partitioning assets](https://dagster.io/docs/guides/build/partitions-and-backfills/partitioning-assets) and [Backfilling data](https://dagster.io/docs/guides/build/partitions-and-backfills/backfilling-data).
- Dagster documentation, [I/O managers](https://dagster.io/docs/guides/build/io-managers), [Asset checks](https://dagster.io/docs/guides/test/asset-checks) and [Sensors](https://dagster.io/docs/guides/automate/sensors).
- [dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md) - the transformation layer most Dagster asset graphs wrap.
