---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [airflow-dag-authoring]
est_hours: 0.5
aliases: [Airflow CLI cheat sheet, Airflow 3 reference]
sources: [Apache Airflow 3.4.0 - airflow cheat-sheet and --help output from a local install with the official constraints file, Apache Airflow 3.4.0 - airflow config get-value defaults, Apache Airflow documentation https://airflow.apache.org/docs/apache-airflow/stable/, Apache Airflow 3.4.0 constraints https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt, Example DAG executed with airflow dags test on Airflow 3.4.0 and Python 3.12]
---

# Airflow Cheat Sheet

## TL;DR

- Everything here was checked on Apache Airflow 3.4.0 (Task SDK 1.4.0) installed in a scratch virtual environment with the official constraints file: commands from `airflow cheat-sheet` and `--help`, defaults from `airflow config get-value`, and the example DAG from `airflow dags test`.
- Author DAGs against the Task SDK: `from airflow.sdk import dag, task, Asset`; operators and sensors such as `BashOperator` now come from the `apache-airflow-providers-standard` package.
- Airflow 3 removed `schedule_interval` (use `schedule`), the `webserver` command (use `api-server`) and `dags backfill` (use `backfill create`), and calls Airflow 2's Datasets "Assets".
- `catchup` defaults to `False` and new DAGs start paused; retries default to 0, so set them per task or in `default_args`.
- Concepts and anti-patterns live in [Airflow DAG Authoring](../10-Orchestration/03-Airflow-DAG-Authoring.md), [Apache Airflow Architecture](../10-Orchestration/02-Apache-Airflow-Architecture.md) and [Airflow Best Practices and Anti-Patterns](../10-Orchestration/04-Airflow-Best-Practices-and-Anti-Patterns.md).

## Install for local work

```sh
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python "apache-airflow==3.4.0" \
  -c https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt
export AIRFLOW_HOME=$PWD/airflow_home AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate
airflow standalone          # all-in-one: api-server, scheduler, dag-processor, triggerer
```

Any config option can be set with an environment variable `AIRFLOW__<SECTION>__<KEY>`, as `AIRFLOW__CORE__LOAD_EXAMPLES` shows.

## A DAG with TaskFlow, dynamic mapping and assets

```python
import pendulum
from airflow.sdk import Asset, dag, task

orders_asset = Asset("s3://lake/silver/orders")


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["cheatsheet"],
)
def orders_daily():
    @task
    def list_files(ds=None) -> list[str]:
        return [f"orders/{ds}/part-{i}.json" for i in range(3)]

    @task(pool="default_pool", retries=3)
    def load(path: str) -> int:
        return len(path)

    @task(outlets=[orders_asset])
    def publish(counts: list[int]) -> int:
        return sum(counts)

    publish(load.expand(path=list_files()))


orders_daily()


@dag(schedule=[orders_asset], start_date=pendulum.datetime(2026, 12, 1, tz="UTC"), catchup=False)
def orders_downstream():
    @task
    def refresh_mart() -> str:
        return "ok"

    refresh_mart()


orders_downstream()
```

`airflow dags test orders_daily 2026-12-05` ran `list_files`, three mapped `load` instances (`map_index` 0 to 2) and `publish`, which returned 87, and marked the run successful.
`load.expand(path=...)` creates one task instance per element at runtime; `publish` receives the list of mapped results.
`outlets=[orders_asset]` marks the asset updated when `publish` succeeds, which triggers `orders_downstream` because its `schedule` is that asset.

## Authoring reference

| Need | Use |
| :--- | :--- |
| Decorators | `@dag`, `@task`, `@task_group` from `airflow.sdk` |
| Classic objects | `DAG`, `BaseOperator`, `BaseSensorOperator`, `TaskGroup`, `Param`, `Variable`, `Connection` from `airflow.sdk` |
| Dependencies | `a >> b`, `chain(a, b, c)`, `cross_downstream([a, b], [c, d])` |
| Edge label in the UI | `Label("on success")` |
| Runtime context | `get_current_context()`, or accept `ds`, `logical_date` and other context names as task arguments |
| Data-aware scheduling | `Asset(uri)`, `AssetAlias`, `schedule=[asset]`, `outlets=[asset]` |
| Dynamic task mapping | `task.expand(arg=list)`, `task.partial(fixed=1).expand(arg=list)` |
| Standard operators | `BashOperator`, `PythonOperator`, `EmptyOperator`, `TriggerDagRunOperator` from `airflow.providers.standard.operators.*` |
| Standard sensors | `FileSensor`, `TimeDeltaSensor`, `ExternalTaskSensor` from `airflow.providers.standard.sensors.*` |

| DAG argument | Meaning |
| :--- | :--- |
| `schedule` | Cron string, preset (`@daily`), `timedelta`, timetable, list of assets, or `None`. |
| `start_date`, `end_date` | Bounds of scheduled runs; use timezone-aware datetimes. |
| `catchup` | Create runs for past intervals since `start_date`. |
| `max_active_runs`, `max_active_tasks` | Concurrency limits per DAG. |
| `max_consecutive_failed_dag_runs` | Auto-pause after this many failed runs (0 disables). |
| `dagrun_timeout` | Fail a run that takes longer. |
| `default_args` | Defaults applied to every task. |
| `params`, `tags`, `doc_md`, `fail_fast` | Run parameters, UI tags, docs, stop remaining tasks on first failure. |

| Task argument | Meaning |
| :--- | :--- |
| `retries`, `retry_delay`, `retry_exponential_backoff`, `max_retry_delay` | Retry policy. |
| `execution_timeout` | Fail the attempt after this duration. |
| `pool`, `pool_slots`, `priority_weight`, `queue` | Resource limits and scheduling priority. |
| `trigger_rule` | When to run given upstream states, for example `all_success` or `all_done`. |
| `depends_on_past` | Wait for the same task's previous run to succeed. |
| `max_active_tis_per_dag` | Concurrency of this task across runs. |
| `on_failure_callback` | Alerting hook. |

Sensors take `mode` (`poke` holds a worker slot, `reschedule` frees it between checks), `poke_interval`, `timeout`, `soft_fail` and `exponential_backoff`; `FileSensor` and `TimeDeltaSensor` also accept `deferrable=True`, which hands the wait to the triggerer and frees the worker entirely.

## CLI

| Task | Command |
| :--- | :--- |
| List DAGs and import errors | `airflow dags list`, `airflow dags list-import-errors` |
| Run a whole DAG once, locally, without the scheduler | `airflow dags test <dag_id> [logical_date]` |
| Run one task without recording state | `airflow tasks test <dag_id> <task_id> [logical_date_or_run_id]` |
| Trigger a run | `airflow dags trigger <dag_id> -c '{"key": "value"}'` |
| Pause or unpause | `airflow dags pause <dag_id>`, `airflow dags unpause <dag_id>` |
| Runs of a DAG | `airflow dags list-runs <dag_id> --state failed` |
| Backfill a date range | `airflow backfill create --dag-id <dag_id> --from-date 2026-11-01 --to-date 2026-11-30 --reprocess-behavior failed --max-active-runs 4` |
| Preview a backfill | add `--dry-run` |
| Clear task instances | `airflow tasks clear <dag_id> -t <task_regex> -s <start> -e <end> -d -y` (`-d` downstream, `-u` upstream, `-f` only failed) |
| Clear DAG runs | `airflow dags clear <dag_id> --run-id <run_id> -y` |
| Why is a task not running | `airflow tasks failed-deps <dag_id> <task_id> <logical_date_or_run_id>` |
| Render templates | `airflow tasks render <dag_id> <task_id> <logical_date_or_run_id>` |
| Variables | `airflow variables set <key> <value>`, `airflow variables get <key>` |
| Connections | `airflow connections add <conn_id> --conn-uri <uri>`, `airflow connections test <conn_id>` |
| Pools | `airflow pools set <name> <slots> <description>`, `airflow pools list` |
| Assets | `airflow assets list`, `airflow assets materialize --uri <uri>` (or `--name`) |
| Configuration | `airflow config get-value core parallelism`, `airflow config list` |
| Migrate Airflow 2 config | `airflow config lint`, `airflow config update` |
| Metadata database | `airflow db migrate`, `airflow db check`, `airflow db clean --clean-before-timestamp <ts> --dry-run` |
| Components | `airflow api-server`, `airflow scheduler`, `airflow dag-processor`, `airflow triggerer` |

`backfill create --reprocess-behavior` takes `none` (missing runs only, the default), `failed` (missing and failed runs) or `completed` (all runs).

## Configuration defaults (Airflow 3.4.0)

| Section and key | Default | Meaning |
| :--- | :--- | :--- |
| `core.executor` | `LocalExecutor` | Runs tasks as local processes. |
| `core.parallelism` | 32 | Task instances running at once per scheduler. |
| `core.max_active_tasks_per_dag` | 16 | Default `max_active_tasks` for a DAG. |
| `core.max_active_runs_per_dag` | 16 | Default `max_active_runs` for a DAG. |
| `core.default_pool_task_slot_count` | 128 | Slots in `default_pool`. |
| `core.default_task_retries` | 0 | Retries when a task sets none. |
| `core.default_task_retry_delay` | 300 | Seconds between retries. |
| `core.dags_are_paused_at_creation` | True | New DAGs start paused. |
| `core.load_examples` | True | Example DAGs load unless disabled. |
| `core.dagbag_import_timeout` | 30.0 | Seconds allowed to import one DAG file. |
| `core.max_map_length` | 1024 | Maximum mapped task instances per `expand`. |
| `core.max_consecutive_failed_dag_runs_per_dag` | 0 | Auto-pause threshold (disabled). |
| `core.default_timezone` | `utc` | Time zone for naive datetimes. |
| `scheduler.catchup_by_default` | False | Default `catchup` for DAGs. |
| `scheduler.create_cron_data_intervals` | False | Cron schedules produce runs without data intervals unless enabled. |
| `scheduler.task_instance_heartbeat_timeout` | 300 | Seconds without heartbeat before a task is considered dead. |
| `dag_processor.refresh_interval` | 300 | Seconds between scans of the DAG folder for new files. |
| `dag_processor.min_file_process_interval` | 30 | Minimum seconds between re-parses of a file. |
| `dag_processor.dag_file_processor_timeout` | 50 | Seconds before a file parse is killed. |

## Airflow 2 habits that no longer work

| Airflow 2 | Airflow 3.4 |
| :--- | :--- |
| `DAG(schedule_interval=...)` | `DAG(schedule=...)`; `schedule_interval` raises `TypeError` |
| `airflow webserver` | `airflow api-server` |
| `airflow dags backfill` | `airflow backfill create` |
| `airflow db init` | `airflow db migrate` |
| `from airflow.decorators import dag, task` | `from airflow.sdk import dag, task` |
| `from airflow.operators.bash import BashOperator` | `from airflow.providers.standard.operators.bash import BashOperator` |
| Datasets | Assets (`airflow.sdk.Asset`) |
| `execution_date` in the task context | `logical_date`, `data_interval_start` and `data_interval_end`; the Task SDK `Context` has no `execution_date` key |
| `catchup` on by default | `catchup_by_default = False` |
