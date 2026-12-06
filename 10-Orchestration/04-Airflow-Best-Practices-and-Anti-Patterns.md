---
type: concept
track: [pipelines, platform, analytics]
tier: core
status: solid
prereqs: [airflow-dag-authoring]
est_hours: 2
aliases: [Airflow anti-patterns, Airflow pools, Airflow testing, Top-level code]
sources: [Apache Airflow 3.4 documentation - Best practices https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html, Apache Airflow documentation - Configuration reference https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html, Apache Airflow documentation - Dag bundles https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html, Apache Airflow documentation - Backfill https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html, Apache Airflow documentation - Release notes https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html, Examples run on Apache Airflow 3.4.0]
---

# Airflow Best Practices and Anti-Patterns

## TL;DR

- A DAG file is executed by the DAG processor every 30 seconds by default, so anything at its top level (API calls, database queries, Variable reads, heavy imports) runs thousands of times a day and slows parsing for everyone.
- Keep Airflow an orchestrator: tasks submit work to warehouses and clusters, pass references through XCom, and write idempotently by the run's data interval.
- Concurrency is a policy, not a performance knob: pools protect shared systems, `priority_weight` decides who gets slots first, and per-DAG and per-task limits stop one pipeline starving the rest.
- Test DAGs in CI at three levels: import tests that assert no import errors and expected structure, unit tests that call task logic without Airflow, and `dag.test()` runs against a test metadata database.
- Catchup is off by default in Airflow 3; backfills are explicit, scheduler-managed operations; and with a versioned bundle each run keeps the code version it started with, which changes how you deploy.

## Learning objectives

- Avoid top-level code, heavy XComs and non-idempotent tasks, and explain the cost of each.
- Use pools, priority weights and concurrency limits deliberately.
- Test DAGs and run those tests in CI.
- Handle catchup, backfills and DAG versioning in Airflow 3.

## Core concepts

### Anti-pattern 1: top-level code

The DAG processor imports every DAG file to discover its structure, and re-parses each file at least every `[dag_processor] min_file_process_interval` (30 seconds by default).
Any code at module level runs on every parse: a partner list fetched from an API, a `Variable.get()` at the top of the file, a `SELECT` against a config table, `import tensorflow`.
The costs compound:

- Parse time per file grows, and a file that exceeds `dag_file_processor_timeout` (50 seconds) is skipped, so its DAG silently stops updating.
- External systems receive a call every 30 seconds per file, around the clock: $86{,}400 / 30 = 2{,}880$ calls a day per file, even when nothing runs.
- A slow or failing external call breaks parsing, which makes every DAG in the file disappear from the scheduler.

The Airflow best-practices guide is blunt: at the top level "you should not run any database access, heavy computations and networking operations".
Move such work into tasks (as in Example 1), or into templates such as `{{ var.value.partner_list }}` which render at run time, and import heavy libraries inside the task function.
Dynamic DAG generation (one DAG per config entry) is fine when the config is a file in the bundle; it is an anti-pattern when the config lives in a database read at parse time.

### Anti-pattern 2: Airflow as a compute engine

Pulling a table into pandas inside a task, transforming it and pushing it back makes workers the bottleneck: memory-bound, single-node, and shared with every other task on the same worker.
Push computation down to the system that owns the data (a SQL statement in the warehouse, a Spark job, a container with its own resources) and let the task submit and monitor it.
The same applies to XCom: returning DataFrames or large lists from tasks stores them in the metadata database, which slows the scheduler for everyone; pass paths and counts, as [Airflow DAG Authoring](03-Airflow-DAG-Authoring.md) explains.

### Anti-pattern 3: non-idempotent tasks

Airflow retries tasks, reruns them on clear and replays them in backfills, so every task runs more than once in its life.
The best-practices guide asks you to treat tasks like transactions, warns "Do not use INSERT during a task re-run", recommends UPSERT, and says to read from specific partitions such as `data_interval_start` and to avoid `now()` for critical computation.
[Orchestration Fundamentals](01-Orchestration-Fundamentals.md) has the idempotency checklist; in Airflow the specific rules are:

- Bound every read and write by `data_interval_start` and `data_interval_end` (or the triggering asset events), never by `datetime.now()` or `ds` in manual-run-sensitive logic.
- Write with partition overwrite, delete-insert in one transaction, or `MERGE`.
- Put side effects that cannot be idempotent (notifications, external writes) in their own task with `retries=0` or an idempotency key.
- Set `execution_timeout` on every task, or `[core] default_task_execution_timeout`, so a hung call fails and retries instead of occupying a slot indefinitely.

### Other anti-patterns worth naming

| Anti-pattern | Why it hurts | Instead |
| :--- | :--- | :--- |
| Local files passed between tasks | Downstream tasks may run on another worker or pod | Object storage paths passed through XCom |
| Credentials in DAG code or Variables in plain text | Leaks through the UI, logs and Git | Connections backed by a secrets manager |
| One giant DAG for the whole platform | Every change redeploys and re-parses everything; blast radius is total | DAGs per domain, connected by assets |
| `ExternalTaskSensor` webs with hard-coded offsets | Break when anyone changes a schedule | Asset-based scheduling |
| `depends_on_past=True` everywhere | One failure blocks every future run | Use it only for genuinely sequential partitions |
| Sensors in poke mode for hours | Worker slots spent waiting | Deferrable operators with timeouts |
| `catchup=True` on a new DAG with an old `start_date` | Hundreds of runs created on deploy | Leave catchup off; backfill deliberately |

### Pools, priority weights and concurrency limits

Limits exist to protect shared systems and to decide who goes first when there is contention.

- **Pools** cap concurrent tasks against a shared resource across all DAGs: a production replica, a rate-limited API, a warehouse with a concurrency quota.
  A task joins a pool with `pool="source_db"` and can take more than one slot with `pool_slots`.
  The `default_pool` has 128 slots by default.
- **Priority weights** order queued tasks competing for the same slots.
  Each task's `priority_weight` defaults to 1, and the effective weight is computed by the weight rule, which defaults to `downstream`: a task's weight is summed with all its downstream tasks, so tasks early in long DAGs go first.
  Raise `priority_weight` on DAGs that feed deadlines, or switch the rule to `absolute` when you want explicit control.
- **Per-DAG and per-task limits** (`max_active_runs`, `max_active_tasks`, `max_active_tis_per_dag`) stop one DAG, a backfill or a wide mapped task from taking every slot.

Size pools from the protected system's capacity, not from Airflow's: if the replica can serve 8 concurrent extraction queries, the pool has 8 slots, and the schedule is planned around the resulting queueing time.

### Testing DAGs and running them in CI

Three levels, cheapest first:

1. **Import and structure tests.**
   Load the bundle with `DagBag`, assert `import_errors` is empty, and assert invariants: every DAG has an owner tag, retries and a timeout; no DAG has `catchup=True`; task counts match expectations.
   These catch syntax errors, missing dependencies and parse-time regressions on every pull request, in seconds.
   Example 1 is an import test that also measures parse time.
2. **Unit tests of task logic.**
   Keep logic in plain functions or modules and test them with pytest, without Airflow; for custom operators, instantiate the operator and call `execute()` with a minimal context (the best-practices guide notes that `TaskInstance.run()` was removed in 3.2).
   [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md) covers fixtures, containers and golden files.
3. **DAG runs.**
   `dag.test()` (or `airflow dags test`) runs a whole DAG in one process against a metadata database, which exercises templating, mapping and dependencies end to end; the documentation classes it as an integration test, not a replacement for unit tests.

For upgrades, Airflow's migration tooling includes `ruff` rules that flag Airflow 2 constructs removed in Airflow 3, and `airflow config update` for configuration; run both in CI before switching versions.
Deploy DAGs through CI to a Git bundle rather than copying files onto servers, so every deployed version is a commit, see [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md).

### Catchup, backfills and DAG versioning in Airflow 3

**Catchup.**
`[scheduler] catchup_by_default` is `False` in Airflow 3, so a new or unpaused DAG schedules only its most recent interval instead of every interval since `start_date`.
Set `catchup=True` only for DAGs whose every interval must exist and whose start date is recent.

**Backfills.**
Backfills are scheduler-managed runs created with `airflow backfill create`, the REST API or the UI, not a separate CLI process that dies with your terminal.
The 3.4 CLI exposes `--dag-id`, `--from-date`, `--to-date`, `--reprocess-behavior` (`none` for missing runs only, the default; `failed` for missing and errored; `completed` for all), `--max-active-runs` (applied independently of the DAG's own limit), `--run-backwards` (not supported with `depends_on_past`), `--dry-run` and `--dag-run-conf`.
[Scheduling, Backfills and Dependencies](07-Scheduling-Backfills-and-Dependencies.md) covers when to use each.

**DAG versioning.**
With a versioned bundle (Git), each run records the commit it was created with and executes to completion on that code, even if a new version is deployed mid-run.
That makes deploys safe for in-flight runs, and it means a bug fix does not reach running DAG runs until they are cleared or rerun.
Since 3.3, `rerun_with_latest_version` controls whether clears and reruns use the original or the latest bundle version (default: original for clear and rerun, latest for backfills), and the backfill CLI has `--run-on-latest-version` to override it.
Local folder and object storage bundles do not support versioning, so tasks always run the latest code.

## Worked examples

### Example 1: measuring the cost of top-level code

Two DAG files produce the same fan-out of exports per partner.
`report_bad.py` fetches the partner list at the top level (a 1.5-second sleep stands in for an API call); `report_good.py` fetches it inside a task and maps over the result.

```python
# report_bad.py (excerpt)
PARTNERS = fetch_partner_list()  # runs on every parse, in the DAG processor

@dag(schedule="@daily", start_date=pendulum.datetime(2026, 3, 1, tz="UTC"), catchup=False)
def report_bad():
    @task
    def export(partner: str) -> None:
        print("export", partner)

    export.expand(partner=PARTNERS)

# report_good.py (excerpt)
@dag(schedule="@daily", start_date=pendulum.datetime(2026, 3, 1, tz="UTC"), catchup=False)
def report_good():
    @task
    def list_partners() -> list[str]:
        import time

        time.sleep(1.5)  # the same call, now at run time inside a task
        return ["acme", "globex", "initech"]

    @task
    def export(partner: str) -> None:
        print("export", partner)

    export.expand(partner=list_partners())
```

An import test loads each folder with `DagBag`, asserts there are no import errors and prints the parse time (Airflow 3.4.0, second of two runs):

```python
bag = DagBag(dag_folder=Path(folder).resolve())
assert bag.import_errors == {}, bag.import_errors
```

```text
report_bad: parsed in 1.54s, tasks=['export']
report_good: parsed in 0.01s, tasks=['export', 'list_partners']
```

The bad file pays the external call on every parse, about 2,880 times a day at the default interval, and fails to parse whenever the API is down.
The good file parses in milliseconds and calls the API once per run, inside a task with retries and a timeout.
The same test, run in CI over the whole bundle with a parse-time budget per file, stops the regression before it ships.

### Example 2: protecting a replica with a pool and priorities

Twelve DAGs extract from one PostgreSQL replica that tolerates 8 concurrent queries; one of them feeds a 06:00 finance deadline.
Create a pool `source_db` with 8 slots, set `pool="source_db"` on every extraction task, and give the finance DAG's extraction `priority_weight=10`.
When 60 extraction tasks queue at 02:00, the finance tasks take slots first and the rest drain at 8 at a time; the replica never sees more than 8 queries regardless of how many DAGs are added later.

### Example 3: a deploy during a long run

A Git-bundle DAG starts at 01:00 and runs for four hours.
At 03:00 a fix to its final task is merged and deployed.
The 01:00 run finishes on the commit it started with, so the fix does not apply to it; the next scheduled run uses the new commit.
If the 01:00 output must include the fix, clear the affected tasks after deciding whether they should use the original or latest version, which is what `rerun_with_latest_version` controls.

## Pitfalls

- API calls, database queries or `Variable.get()` at module level.
- Heavy imports at module level in every DAG file.
- Pulling large datasets through workers or XCom.
- Appending in tasks that can be retried, cleared or backfilled.
- No `execution_timeout`, so hung tasks hold slots until a human notices.
- Pools sized from Airflow's capacity instead of the protected system's.
- Turning on catchup for a DAG with a years-old `start_date`.
- Assuming a deployed fix applies to runs already in progress on a versioned bundle.
- No import test in CI, so a broken DAG file is discovered in production when its DAGs vanish.

## Interview questions

> [!question]- orch-bp-top-level | Why is top-level code in a DAG file harmful?
> The DAG processor re-parses each file every 30 seconds by default, so top-level calls run thousands of times a day.
> They slow parsing, can exceed the per-file timeout, load external systems, and make DAGs disappear when the external call fails.

> [!question]- orch-bp-pool-vs-parallelism | What is the difference between a pool and parallelism?
> `parallelism` caps all running tasks for a scheduler.
> A pool caps tasks that use one shared resource across all DAGs, sized from that resource's capacity, for example a replica that tolerates 8 queries.

> [!question]- orch-bp-priority | How does Airflow decide which queued task gets a free slot first?
> By effective priority weight; `priority_weight` defaults to 1 and the default `downstream` weight rule adds the weights of all downstream tasks.
> Raise the weight of deadline-critical work or use the `absolute` rule for explicit control.

> [!question]- orch-bp-ci-tests | What should CI test for an Airflow repository?
> Import tests asserting no import errors, structural invariants and a parse-time budget; unit tests of task logic without Airflow; and `dag.test()` runs as integration tests.

> [!question]- orch-bp-catchup | What does catchup do, and what is its default in Airflow 3?
> With catchup the scheduler creates runs for every missed interval since `start_date`.
> It defaults to False in Airflow 3, so history is filled deliberately with scheduler-managed backfills.

> [!question]- orch-bp-reprocess | What do the backfill reprocess behaviors none, failed and completed mean?
> `none` creates runs only for intervals with no run, `failed` also reruns failed intervals, and `completed` reruns every interval.
> Runs still queued or running are never duplicated.

> [!question]- orch-bp-versioning-deploy | With a Git bundle, does a fix deployed mid-run apply to the running DAG run?
> No.
> Each run executes on the commit it started with; the fix applies to new runs, or to cleared tasks if they are rerun on the latest version.

> [!question]- orch-bp-compute | Why should Airflow tasks not transform large data in worker memory?
> Workers are shared, single-node and memory-bound, so one heavy task degrades others and cannot scale.
> Push computation to the warehouse or a cluster and have the task submit and monitor it.

## Further reading

- Apache Airflow documentation, [Best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html) - top-level code, idempotency and testing.
- Apache Airflow documentation, [Backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html) and [Dag bundles](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html).
- [Apache Airflow Architecture](02-Apache-Airflow-Architecture.md) - the components these practices protect.
- [Monitoring, Logging and Alerting](../15-DataOps-and-Infrastructure/05-Monitoring-Logging-and-Alerting.md) - observing a running Airflow deployment.
