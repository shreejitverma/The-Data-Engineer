---
type: concept
track: [pipelines, platform, analytics]
tier: core
status: solid
prereqs: [apache-airflow-architecture]
est_hours: 3
aliases: [TaskFlow API, Airflow operators, Dynamic task mapping, Airflow assets, Deferrable operators, XCom]
sources: [Apache Airflow 3.4 documentation - Dynamic Task Mapping https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html, Apache Airflow documentation - XComs https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html, Apache Airflow documentation - Assets https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html, Apache Airflow documentation - Asset-aware scheduling https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html, Apache Airflow 3.4.0 release notes https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html, Apache Airflow documentation - Event-driven scheduling https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/event-scheduling.html, Apache Airflow documentation - Best practices https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html, Examples parsed and run on Apache Airflow 3.4.0 with Task SDK 1.4.0 and apache-airflow-providers-standard 1.21.0]
---

# Airflow DAG Authoring

## TL;DR

- Write DAGs against the `airflow.sdk` namespace in Airflow 3: the `@dag` and `@task` decorators (TaskFlow) for Python logic, classic operators from provider packages for integrations, and both mix freely.
- TaskFlow passes return values between tasks as XComs; XComs are for small metadata such as paths, counts and ids, never for datasets.
- Dynamic task mapping (`.expand()` and `.partial()`) creates one task instance per element of a list known only at run time, capped by `[core] max_map_length` (default 1024).
- Sensors that wait should be deferrable, so the wait happens in the triggerer instead of occupying a worker slot.
- Assets make scheduling data-aware: a producing task lists an asset in `outlets`, and a DAG with `schedule=[asset]` runs when it is updated; the `@asset` decorator collapses a one-task DAG and its asset into a single function.
- Template on `data_interval_start` and `data_interval_end`, not on `ds` or "now": in Airflow 3 the meaning of the logical date depends on the timetable and on whether the run was manual.

## Learning objectives

- Write DAGs with the TaskFlow API and classic operators, and choose between them.
- Use sensors, deferrable operators, XComs and dynamic task mapping correctly.
- Use data-aware scheduling with assets, asset aliases and the `@asset` decorator.
- Template with Jinja and the data interval.

## Core concepts

### Two authoring styles, one graph

Classic operators are classes configured with arguments (`BashOperator`, `SQLExecuteQueryOperator`, a provider's transfer operator); the work is inside the operator.
TaskFlow turns a Python function into a task with `@task`, and wires dependencies by passing one task's return value into another.

| Use | Style |
| :--- | :--- |
| Calling an external system a provider already wraps (warehouse query, Kubernetes pod, cloud job) | Classic operator, or its deferrable variant |
| Python glue: computing parameters, small transformations of metadata, branching decisions | TaskFlow `@task` |
| Running Python with different dependencies | `@task.virtualenv`, or `@task.docker` and `@task.kubernetes` once the Docker or Kubernetes provider is installed |

Both produce the same objects and mix in one DAG; a TaskFlow output can feed an operator argument and `>>` sets ordering where no data flows.
In Airflow 3 most core operators (`BashOperator`, `PythonOperator`, the file and external-task sensors) live in the `apache-airflow-providers-standard` package, so their import paths start with `airflow.providers.standard`.

### A complete TaskFlow DAG with mapping and an asset outlet

This DAG was parsed and run with `dag.test()` on Airflow 3.4.0.

```python
from __future__ import annotations

import pendulum

from airflow.sdk import Asset, dag, task

orders_daily = Asset(name="orders_daily", uri="s3://lake/silver/orders_daily")


@dag(
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2},
    tags=["orders"],
)
def orders_daily_pipeline():
    @task
    def list_shards(data_interval_start=None, data_interval_end=None) -> list[str]:
        # The run's window comes from the context, never from now()
        print(f"window [{data_interval_start}, {data_interval_end})")
        return ["eu", "us", "apac"]

    @task
    def extract_shard(shard: str, ds=None) -> dict:
        # Idempotent: writes one object per (ds, shard) and overwrites it on retry
        return {"shard": shard, "path": f"s3://lake/raw/orders/ds={ds}/shard={shard}.parquet", "rows": len(shard) * 100}

    @task(outlets=[orders_daily])
    def publish(results: list[dict]) -> int:
        total = sum(r["rows"] for r in results)
        print(f"published {len(results)} shards, {total} rows")
        return total

    publish(extract_shard.expand(shard=list_shards()))


orders_daily_pipeline()
```

Relevant lines of the run log, for logical date 2026-03-05 02:00 UTC:

```text
[DAG TEST] starting task_id=list_shards map_index=-1
window [2026-03-05 02:00:00+00:00, 2026-03-05 02:00:00+00:00)
[DAG TEST] starting task_id=extract_shard map_index=1
[DAG TEST] starting task_id=extract_shard map_index=2
[DAG TEST] starting task_id=extract_shard map_index=0
[DAG TEST] starting task_id=publish map_index=-1
published 3 shards, 800 rows
RESULT success 2026-03-05 02:00:00+00:00 2026-03-05 02:00:00+00:00
```

Points worth noticing:

- Context values such as `data_interval_start` and `ds` are injected into TaskFlow functions by naming them as keyword arguments with a default of `None`.
- `extract_shard.expand(shard=...)` created three mapped instances at run time, numbered by `map_index`; they ran in no particular order.
- `publish` received the list of all mapped results, a fan-in, and lists `orders_daily` as an outlet, so its success records an asset event.
- The window is zero length because a plain cron string uses `CronTriggerTimetable` in Airflow 3; see the templating section below.
- The first attempt at this example failed to parse with `TypeError: Asset.__init__() got multiple values for argument 'name'` because the URI was passed positionally: the first positional parameter of `Asset` is `name`, so pass `uri=` by keyword.

### XComs: what may flow between tasks

Every TaskFlow return value is pushed as an XCom and pulled by the consumer.
The Airflow documentation is explicit that XComs are "only designed for small amounts of data; do not use them to pass around large values, like dataframes", and the default backend stores them in the metadata database.
Pass references instead: an object storage path, a table name and partition, a row count.
For larger values, the common-io provider offers an object-storage XCom backend that stores values over a size threshold in object storage and keeps only a reference in the database; it is a safety net, not a licence to push data through the orchestrator.

### Dynamic task mapping

Mapping solves "process N things where N is only known at run time": files that landed, tables in a schema, partners in a config table.
`task.expand(arg=list)` creates one task instance per element; `task.partial(fixed=...)` sets the arguments shared by all of them; `expand_kwargs` maps over a list of dicts when each element supplies several arguments.
Limits, from the 3.4 documentation:

- `[core] max_map_length` (default 1024) caps the number of mapped instances; an upstream returning a longer list fails.
- Only lists, dicts or XComs of those types can be mapped.
- An empty input creates no instances and marks the mapped task skipped.
- `max_active_tis_per_dag` on the mapped task limits how many copies run at once across all active runs, which is how you protect a source from 500 parallel extractions.

For more elements than the cap, batch them: map over chunks of 100 files rather than over files.

### Sensors and deferrable operators

A classic sensor polls in a loop inside a worker slot: a `FileSensor` waiting six hours for a partner file holds a slot for six hours.
`mode="reschedule"` releases the slot between pokes but still costs a worker start per poke.
A **deferrable** operator hands its wait to a trigger, an asyncio coroutine running in the triggerer, and releases its slot entirely until the trigger fires:

```python
from airflow.providers.standard.sensors.filesystem import FileSensor

wait_for_export = FileSensor(
    task_id="wait_for_export",
    filepath="/landing/orders/{{ ds }}/_SUCCESS",
    deferrable=True,  # waits in the triggerer, not in a worker slot
    timeout=6 * 3600,
)
```

Many provider operators accept `deferrable=True`, and `[operators] default_deferrable` sets the default for operators that support it.
Always set a sensor `timeout`, or a missing file holds the run open forever.
Custom operators defer by calling `self.defer(trigger=..., method_name=...)`; the named method runs on a worker when the trigger fires.

### Assets and data-aware scheduling

A time schedule says when to run; an asset schedule says after which data has changed.

- **Producing.**
  A task lists assets in `outlets`; when it succeeds, Airflow records an asset event (a failed or skipped task records none).
- **Consuming.**
  A DAG with `schedule=[asset_a, asset_b]` runs once all listed assets have been updated since its last run; `&` and `|` build conditions such as `asset_a | (asset_b & asset_c)`.
- **Mixing with time.**
  `AssetOrTimeSchedule` runs on a timetable and on asset updates; `AssetAndTimeSchedule` runs on the timetable only after the assets were updated.
- **Event batching.**
  Since 3.4, single-asset schedules and `|` expressions (and `AssetOrTimeSchedule` and `PartitionedAssetTimetable`) create one run per asset event by default; set `batch_asset_events=True` on the timetable (or `[scheduler] batch_asset_events` for the deployment) to combine events that arrived before the run was created.
  Schedules that need several events (`schedule=[asset_a, asset_b]`, `&` expressions and `RollupMapper` partitioned timetables) still batch by default and reject `batch_asset_events=False`.
- **Aliases.**
  An `AssetAlias` lets a task decide at run time which asset it produced, for example one per partner, while downstream DAGs schedule on the alias.
- **External events.**
  Other systems can create asset events through the REST API, and an `AssetWatcher` attached to an asset can listen to a message queue through an event trigger, for example the Kafka provider's message-queue trigger.
- **Partitions.**
  Asset events can carry a partition key since 3.2, with partition mappers (3.3) that roll up or fan out keys between upstream and downstream, which brings Airflow closer to the partitioned assets of [Dagster](05-Dagster-and-Asset-Based-Orchestration.md).

A consumer DAG, parsed on 3.4.0, reads which events triggered it:

```python
@dag(schedule=[orders_daily], start_date=pendulum.datetime(2026, 3, 1, tz="UTC"), catchup=False)
def orders_report():
    @task
    def build_report(triggering_asset_events=None) -> None:
        for asset, events in triggering_asset_events.items():
            print(asset.name, "events:", len(events))

    build_report()
```

The `@asset` decorator declares an asset, a DAG and its single task in one function; a parameter named after another asset declares it as an input:

```python
from airflow.sdk import asset


@asset(uri="s3://lake/bronze/fx_rates", schedule="@daily")
def fx_rates():
    """Fetch daily FX rates and write them to the lake."""


@asset(uri="s3://lake/silver/orders_eur", schedule=fx_rates)
def orders_eur(fx_rates):
    """Runs whenever fx_rates is updated; the parameter name declares the inlet."""
```

Parsing these two files produced two DAGs, `fx_rates` on a `CronTriggerTimetable` and `orders_eur` on an `AssetTriggeredTimetable`, each with one task named after the function.
Asset-triggered runs have no data interval: the upgrade guide notes that manual and asset-triggered runs without a logical date raise `KeyError` when a task reads the data-interval fields, so asset-scheduled tasks must take their scope from the triggering events or from the data itself.

### Jinja templating and the data interval

Operator arguments listed in an operator's `template_fields` are rendered with Jinja before execution, with the run's context: `{{ ds }}`, `{{ data_interval_start }}`, `{{ data_interval_end }}`, `{{ params.x }}`, `{{ var.value.name }}`, `{{ conn.my_conn.host }}`, plus filters such as `ts` and `ds`.
Templates are rendered at run time, so reading a Variable in a template costs nothing at parse time, unlike reading it at the top of the file.

Which value to template on matters more in Airflow 3.
A classic DAG on an explicit `CronDataIntervalTimetable` was run manually with `dag.test()` for logical date 2026-03-05 02:00 UTC:

```python
export = BashOperator(
    task_id="export",
    bash_command=(
        "echo 'export rows with ts in [{{ data_interval_start | ts }}, {{ data_interval_end | ts }})"
        " to s3://lake/raw/orders/ds={{ ds }}/'"
    ),
)
```

```text
export rows with ts in [2026-03-04T02:00:00+00:00, 2026-03-05T02:00:00+00:00) to s3://lake/raw/orders/ds=2026-03-05/
python sees ds=2026-03-05 start=2026-03-04 02:00:00+00:00 end=2026-03-05 02:00:00+00:00
```

For a manual run, Airflow keeps the requested logical date (so `ds` is 2026-03-05) and infers the data interval as the last complete interval ending at it ([03-04 02:00, 03-05 02:00)).
For scheduled runs of the same timetable, the logical date is the start of the interval, as the timetable output in [Scheduling, Backfills and Dependencies](07-Scheduling-Backfills-and-Dependencies.md) shows.
So `ds` and `data_interval_start` agree for scheduled runs and disagree for manual ones, and a task that reads `ds` processes a different day depending on how it was started.
Bound every query by `data_interval_start` and `data_interval_end`, and use a timetable that defines a real interval when the data is interval-shaped.
The first version of this example also failed for an instructive reason: the unquoted `<` and `>` inside `bash_command` were interpreted by the shell as redirections.

### Branching, trigger rules and task groups

`@task.branch` returns the task id (or ids) to follow and the others are skipped; `@task.short_circuit` skips everything downstream when it returns false.
Trigger rules decide how a task reacts to upstream states; the default `all_success` means a task after a branch would be skipped, so joins after branches use `none_failed_min_one_success`.
Task groups (`@task_group`) organize the graph visually and can be mapped; they replaced SubDAGs, which Airflow 3 removed.
[Workflow Design Patterns](08-Workflow-Design-Patterns.md) uses these to build fan-out, fan-in and write-audit-publish.

## Worked examples

The DAGs above are the worked examples: a mapped TaskFlow pipeline with an asset outlet, an asset-scheduled consumer, `@asset` definitions and a templated classic DAG, each parsed and, where output is shown, run on Airflow 3.4.0.
Two further reasoned cases follow.

### Example 1: replacing a sensor chain with assets

Team A's DAG loads `stg_orders`; team B's DAG waits for it with an `ExternalTaskSensor` that must match team A's schedule exactly and breaks whenever team A changes theirs.
With assets, team A adds `outlets=[Asset(name="stg_orders", uri="snowflake://analytics/staging/stg_orders")]` to its load task and team B sets `schedule=[stg_orders]`.
Team B now runs when the data changes, regardless of when team A runs, and no worker slot is spent polling.
The remaining question is what scope team B processes, since asset-triggered runs have no data interval: it reads the triggering events' metadata, or recomputes a lookback window by event date.

### Example 2: bounding a mapped extraction

A DAG lists files in a landing prefix and maps one extraction task per file.
On a normal day there are 40 files; after a partner outage there are 3,000, which exceeds `max_map_length` and fails the listing task.
The fix is to return chunks of 100 file paths (30 mapped instances) and set `max_active_tis_per_dag=8` on the mapped task, so the backlog drains at a rate the target warehouse can absorb.

## Pitfalls

- Returning DataFrames or large lists from TaskFlow tasks, filling the metadata database with XComs.
- Mapping over an unbounded list without chunking or `max_active_tis_per_dag`.
- Classic sensors in `poke` mode waiting for hours; use deferrable operators and always set `timeout`.
- Joining after a branch with the default trigger rule, so the join is always skipped.
- Templating on `ds` or computing dates with `datetime.now()` instead of using the data interval.
- Reading data-interval fields in asset-triggered DAGs, which have none.
- Passing an asset URI positionally to `Asset`, which sets its name.
- Putting `<`, `>` or other shell metacharacters unquoted in templated Bash commands.
- Importing core operators from Airflow 2 paths instead of the standard provider.

## Interview questions

> [!question]- orch-dag-taskflow-vs-operator | When do you use a TaskFlow task and when a classic operator?
> Use a provider operator, preferably deferrable, to call external systems it already wraps.
> Use TaskFlow for Python glue such as computing parameters, branching and small metadata transformations.
> They mix freely in one DAG.

> [!question]- orch-dag-xcom | What may be passed through XCom?
> Small metadata such as paths, table and partition names, counts and ids.
> The default backend stores XComs in the metadata database, so datasets go to object storage or tables and only references pass between tasks.

> [!question]- orch-dag-mapping | What does dynamic task mapping solve, and what limits apply?
> It creates one task instance per element of a list known only at run time, such as files that landed.
> `max_map_length` (default 1024) caps the count, only lists and dicts can be mapped, and `max_active_tis_per_dag` bounds concurrency.

> [!question]- orch-dag-deferrable | Why prefer a deferrable sensor over a poking sensor?
> A poking sensor occupies a worker slot for the whole wait.
> A deferrable sensor hands the wait to an asyncio trigger in the triggerer and frees the slot until the condition fires.

> [!question]- orch-dag-asset-semantics | A DAG has schedule=[a, b]. When does it run, and what changed in 3.4?
> It runs after both a and b have been updated since its last run; `|` would make either sufficient.
> In 3.4 single-asset and `|` schedules switched to one run per asset event by default unless `batch_asset_events=True` is set.
> This AND schedule is unchanged: it still batches its events into one run and rejects `batch_asset_events=False`.

> [!question]- orch-dag-manual-ds | Why can ds and data_interval_start differ for the same timetable?
> For scheduled interval-timetable runs the logical date is the interval start, but a manual run keeps the requested logical date and infers the interval as the last complete one ending at it.
> Bound queries by the data interval, not `ds`.

> [!question]- orch-dag-asset-interval | Why must asset-triggered DAGs not read data_interval_start?
> Asset-triggered and manual runs without a logical date have no data interval, and reading it raises KeyError.
> Take scope from the triggering asset events or recompute a lookback by event date.

> [!question]- orch-dag-branch-join | Why is a task after a branch skipped, and how do you fix it?
> The default trigger rule `all_success` treats the skipped branch as unsatisfied.
> Use `none_failed_min_one_success` on the join.

## Further reading

- Apache Airflow documentation, [Dynamic Task Mapping](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html).
- Apache Airflow documentation, [Assets](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html), [Asset-aware scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html) and [Event-driven scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/event-scheduling.html).
- Apache Airflow documentation, [XComs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html).
- [Airflow Best Practices and Anti-Patterns](04-Airflow-Best-Practices-and-Anti-Patterns.md) - what to avoid once DAGs multiply.
- [Airflow Cheat Sheet](../19-Resources/07-Airflow-Cheat-Sheet.md) - syntax at a glance.
