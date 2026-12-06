---
type: concept
track: [pipelines, platform, analytics]
tier: core
status: solid
prereqs: [orchestration-fundamentals]
est_hours: 2.5
aliases: [Airflow 3, Airflow architecture, Airflow scheduler, Airflow executors]
sources: [Apache Airflow 3.4 documentation - Architecture overview https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html, Apache Airflow documentation - Upgrading to Airflow 3 https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html, Apache Airflow documentation - Release notes https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html, Apache Airflow documentation - Executors https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/index.html, Apache Airflow documentation - Configuration reference https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html, Apache Airflow documentation - Dag bundles https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html, Behavior verified on Apache Airflow 3.4.0]
---

# Apache Airflow Architecture

## TL;DR

- Airflow 3 is a set of cooperating services around a metadata database: a DAG processor parses DAG files from DAG bundles, the scheduler decides what runs and hands it to an executor, workers run tasks, the triggerer waits on deferred tasks, and the API server serves the UI, the REST API and the Task Execution API.
- The defining Airflow 3 change (3.0, released 2025-04-22) is that task code no longer touches the metadata database: tasks talk to the API server through the Task SDK, which isolates workers and lets them run remotely or in other languages.
- Executors decide where tasks run: `LocalExecutor` (the default) runs them as local processes, `CeleryExecutor` on a worker fleet via a queue, `KubernetesExecutor` one pod per task, `EdgeExecutor` on remote workers over HTTP; several can be configured at once since 2.10.
- DAG versioning means a run executes the code version it started with when the bundle supports versioning (Git bundles do; local folders do not).
- Most "Airflow is slow" incidents are parse time, concurrency limits (`parallelism`, pools, per-DAG limits) or a saturated database; diagnose by finding which limit a queued task is waiting on.

## Learning objectives

- Explain the scheduler, DAG processor, executor, workers, triggerer, API server and metadata database, and which talk to which.
- Compare Local, Celery, Kubernetes and Edge executors.
- Explain what changed in Airflow 3 and the 3.x releases since.
- Diagnose scheduler latency and stuck tasks.

## Core concepts

### Versions in this note

Airflow 3.0.0 shipped on 2025-04-22.
Since then 3.1.0 (2025-09-25), 3.2.0 (2026-04-07), 3.3.0 (2026-07-06) and 3.4.0 (2026-11-06) have followed, and 3.4.0 is the latest release as of December 2026.
Defaults and behavior below were checked against the 3.4 documentation and, where marked, by running Airflow 3.4.0 locally with its Task SDK 1.4.0.

### The components

```mermaid
flowchart LR
    B[(DAG bundles: local folder, Git, object storage)] --> DP[DAG processor]
    DP -->|serialized DAGs| DB[(Metadata database)]
    S[Scheduler with executor] <--> DB
    T[Triggerer] <--> DB
    API[API server: UI, REST API v2, Task Execution API] <--> DB
    S -->|workloads| W[Workers]
    W -->|state, XCom, heartbeats via Task SDK| API
    B --> W
    U[Users and CI] --> API
```

- **DAG processor.**
  Parses DAG files from DAG bundles and writes serialized DAGs into the metadata database.
  In Airflow 3 it always runs as its own process (`airflow dag-processor`), even in development, so parsing user code no longer happens inside the scheduler.
  Defaults in `[dag_processor]`: `min_file_process_interval` 30 seconds between re-parses of a file, `refresh_interval` 300 seconds between bundle refreshes, `dag_file_processor_timeout` 50 seconds per file, `parsing_processes` 2.
- **DAG bundles.**
  The source of DAG files: a local folder (`LocalDagBundle`, the default bundle named `dags-folder`), a Git repository (`GitDagBundle`), or object storage (S3 and GCS bundles), configured through `[dag_processor] dag_bundle_config_list`.
- **Scheduler.**
  Creates DAG runs from timetables and asset events, evaluates dependencies, and moves task instances from scheduled to queued subject to concurrency limits.
  The executor is not a separate service; its logic runs inside the scheduler process.
  Several schedulers can run at once for high availability, coordinating through row-level locks in the database (`[scheduler] use_row_level_locking`, default `True`).
- **Executor and workers.**
  The executor decides how queued tasks reach compute; workers run them.
- **Triggerer.**
  Runs deferred tasks' triggers in an asyncio event loop, so thousands of waits (for a file, a job, a time) cost no worker slots; `[triggerer] capacity` defaults to 1000 triggers per triggerer.
- **API server.**
  Started with `airflow api-server`, it replaces the Airflow 2 webserver and serves the React UI, the public REST API at `/api/v2` (v1 was removed) and the Task Execution API that workers use.
- **Metadata database.**
  PostgreSQL or MySQL in production (SQLite only for local development); it stores DAG runs, task instances, serialized DAGs, XComs, connections and variables.

### The Airflow 3 isolation model

In Airflow 2, task code ran with database credentials and could read or write any metadata, which made workers hard to secure and impossible to run outside the cluster's network.
Airflow 3 introduced the Task Execution API and the Task SDK (AIP-72).
The upgrade guide states that task code "can no longer directly import and use Airflow database sessions or models", and the architecture overview says the subprocess running task code never reaches the metadata database directly; runtime interactions such as state transitions, heartbeats, XComs, connections and variables go through the API server.
DAG authors import from the stable `airflow.sdk` namespace (`from airflow.sdk import DAG, dag, task, Asset`), which is versioned separately from the core so the two can be upgraded independently.
Consequences:

- Workers can run in different networks, clouds or edge locations, which is what the `EdgeExecutor` and the later language SDKs (Java and Go task SDKs, experimental in 3.3) build on.
- Task code that queried the metadata database (custom sensors reading `TaskInstance`, scripts using `settings.Session`) must be rewritten against the REST API or the task context.
- The API server is now on the critical path of every running task; size and monitor it like the scheduler.

Local verification on Airflow 3.4.0 showed the model in action: during `dag.test()`, every task's start, XCom push and state change was logged by `airflow.api_fastapi.execution_api.routes.task_instances`, the Execution API, rather than by direct database writes from the task.

### Executors

| Executor | Where tasks run | Scaling and isolation | Best for |
| :--- | :--- | :--- | :--- |
| `LocalExecutor` (default) | Processes on the scheduler host | Bounded by one machine; no isolation between tasks | Development, small deployments |
| `CeleryExecutor` | Long-lived workers pulling from a broker (Redis or RabbitMQ) | Scale the worker fleet; tasks share worker environments | Many short tasks with low start-up latency |
| `KubernetesExecutor` | One pod per task | Per-task images and resources, strong isolation; pod start-up adds seconds | Heterogeneous dependencies, spiky load, multi-tenant clusters |
| `EdgeExecutor` (edge3 provider) | Remote workers that poll over HTTP | Workers outside the cluster network | Tasks that must run near data or on-premises |
| Cloud batch executors (`EcsExecutor`, `BatchExecutor`) | Managed container services | Provider-managed | Teams standardized on those services |

Since Airflow 2.10 several executors can be configured at once, for example `[core] executor = LocalExecutor,CeleryExecutor`; the first is the default, and a task or DAG chooses another with `executor="CeleryExecutor"`.
That replaced the hybrid `CeleryKubernetesExecutor` and `LocalKubernetesExecutor`, which Airflow 3 removed together with `SequentialExecutor` (use `LocalExecutor` with SQLite for local development) and `DebugExecutor`.

### Concurrency limits, from widest to narrowest

A task instance moves to queued only when every applicable limit has room:

| Limit | Default (3.4) | Scope |
| :--- | :--- | :--- |
| `[core] parallelism` | 32 | Running task instances per scheduler |
| Pool slots | `default_pool` has 128 slots (`[core] default_pool_task_slot_count`) | Tasks assigned to a pool, across all DAGs |
| `[core] max_active_tasks_per_dag` | 16 | Running tasks of one DAG across its runs |
| `[core] max_active_runs_per_dag` | 16 | Concurrent runs of one DAG |
| `max_active_tis_per_dag` on a task | unset | Concurrent instances of one task across runs |
| Executor capacity | Workers, Celery concurrency, cluster quotas | Physical slots |

The scheduler also bounds its own work per loop (`[scheduler] max_tis_per_query` 16, `max_dagruns_to_create_per_loop` 10, `max_dagruns_per_loop_to_schedule` 20), which matters for very large deployments.
Workers heartbeat while running; a task with no heartbeat for `[scheduler] task_instance_heartbeat_timeout` (300 seconds) is treated as a failed zombie and retried if attempts remain.

### What changed in Airflow 3 and since

**3.0 (2025-04-22)**, from the release notes and upgrade guide:

- Task Execution API and Task SDK; no direct database access from task code.
- Standalone DAG processor required; API server replaces the webserver; REST API v2; new React UI.
- DAG versioning (AIP-66) and DAG bundles (AIP-65): with a versioned bundle such as Git, each run records the commit it was created with and runs to completion on that code.
- Datasets renamed to assets (`airflow.sdk.Asset`), with an `@asset` decorator and event-driven scheduling through `AssetWatcher`.
- Scheduler-managed backfills, created through the UI, REST API or `airflow backfill create`.
- DAG runs can have no logical date (`logical_date=None`) for asset-triggered and manual runs.
- Removed: SubDAGs, SLA misses, pickling, `SequentialExecutor`, `DebugExecutor`, the `execution_date` context variable, `schedule_interval` and `timetable` arguments (use `schedule`).
- New defaults: `catchup_by_default=False`, default schedule `None` instead of Airflow 2's implicit `timedelta(days=1)`, `create_cron_data_intervals=False` so plain cron strings use `CronTriggerTimetable`, and `SimpleAuthManager` instead of FAB.

**3.1 (2025-09-25):** human-in-the-loop operators (`HITLOperator`, `ApprovalOperator`, `HITLEntryOperator`) in the standard provider; experimental Deadline Alerts as the replacement for SLAs; UI internationalization and a React plugin system; Python 3.10 to 3.13.

**3.2 (2026-04-07):** asset partitions, experimental multi-team deployments with isolated DAGs, connections, pools and executors, synchronous deadline callbacks, and further Task SDK separation.

**3.3 (2026-07-06):** richer asset partition mappers (roll-up and fan-out), a task and asset state store (AIP-103), pluggable retry policies (AIP-105), experimental Java and Go task SDKs, and a setting controlling which bundle version clears, reruns and backfills use.

**3.4 (2026-11-06):** task loops for repeating a task group, an experimental DAG importer for DAGs written in other languages and YAML, one run per asset event by default for single-asset and `|` schedules unless batching is enabled, a draining state for DAGs, psycopg3 as the default PostgreSQL driver, and Python 3.11 or newer required.

### Diagnosing latency and stuck tasks

Start from the symptom and find the limit:

```mermaid
flowchart TD
    A[Task not starting] --> B{Task instance state?}
    B -->|none or no run| C[DAG not parsed or run not created: check DAG processor import errors, parse time, paused DAG, timetable]
    B -->|scheduled| D[Waiting on a concurrency limit: parallelism, pool slots, max_active_tasks, max_active_tis_per_dag]
    B -->|queued| E[Executor has no capacity: workers down, Celery queue mismatch, pods pending on cluster quota]
    B -->|running but silent| F[Hung call without timeout, or zombie: check worker logs and heartbeats]
    B -->|deferred for too long| G[Triggerer down or at capacity, or the trigger condition never fires]
```

Root causes worth checking, cheapest first:

1. **Slow parsing.**
   Top-level code in DAG files (database queries, API calls, heavy imports) runs on every parse, so changes appear late and the processor times out at 50 seconds per file.
   Time a file with `python dag_file.py` and read the DAG processor's import errors and parse-duration metrics; [Airflow Best Practices and Anti-Patterns](04-Airflow-Best-Practices-and-Anti-Patterns.md) covers the fixes.
2. **Pool or per-DAG limits.**
   Tasks sit in `scheduled` because a pool is full or a DAG hit `max_active_tasks`; the task instance details show the unmet dependency.
3. **Executor capacity.**
   Tasks sit in `queued`: Celery workers are not listening on the task's queue, or Kubernetes pods are pending on resource quotas or image pulls.
4. **Database pressure.**
   Thousands of task instances, huge XCom tables or unpruned history slow every scheduler query; clean old records with `airflow db clean` and keep large data out of XCom.
5. **Hung tasks.**
   No `execution_timeout`, so a stuck network call holds a slot indefinitely; set `[core] default_task_execution_timeout` or per-task timeouts.

## Worked examples

### Example 1: what a plain cron string means in Airflow 3

A DAG declared with `schedule="0 2 * * *"` was parsed on Airflow 3.4.0, and its timetable class printed:

```text
orders_daily_pipeline | tasks: ['extract_shard', 'list_shards', 'publish'] | schedule: CronTriggerTimetable
```

Because `create_cron_data_intervals` now defaults to `False`, a cron string becomes a `CronTriggerTimetable`: the run is stamped with the time it fires, and its data interval has zero length.
Running the DAG with `dag.test()` for logical date 2026-03-05 02:00 UTC, a task printed its window:

```text
window [2026-03-05 02:00:00+00:00, 2026-03-05 02:00:00+00:00)
```

A DAG migrated from Airflow 2 that filtered `WHERE ts >= data_interval_start AND ts < data_interval_end` would now select nothing.
Either pass an explicit timetable with an interval, or set `create_cron_data_intervals=True`; [Scheduling, Backfills and Dependencies](07-Scheduling-Backfills-and-Dependencies.md) compares the timetables with real output.

### Example 2: choosing an executor

A platform team runs 400 DAGs: most are dbt and SQL tasks that start in under a second and submit work to the warehouse, while a few dozen ML tasks need GPUs and conflicting Python dependencies.
A single `KubernetesExecutor` gives the ML tasks isolation but adds pod start-up time to thousands of tiny SQL tasks.
A single `CeleryExecutor` makes SQL tasks fast but forces one environment on everything.
Configuring `executor = CeleryExecutor,KubernetesExecutor` makes Celery the default and lets the ML DAGs set `executor="KubernetesExecutor"` in `default_args`, which matches each workload to the executor built for it.

### Example 3: a task stuck in scheduled

Symptom: at 02:00 every night, 60 extraction tasks across 12 DAGs sit in `scheduled` for 40 minutes although Celery has idle workers.
The task instance's dependency details show that the `source_db` pool has no open slots.
The team created a `source_db` pool with 8 slots to protect a production replica, and each extraction takes about 5 minutes, so 60 tasks need $\lceil 60/8 \rceil \times 5 = 40$ minutes.
The limit is working as designed; the fix is a decision, not a bug fix: raise the pool if the replica can take it, give critical DAGs a higher `priority_weight` so they get slots first, or spread the schedules.

## Pitfalls

- Running Airflow 3 without a separate DAG processor process and wondering why DAGs never appear.
- Keeping Airflow 2 custom code that opens database sessions from tasks; it fails under the Task SDK.
- Assuming cron schedules still carry a one-period data interval after upgrading.
- Treating the API server as UI-only and under-provisioning it, although every task's state changes now flow through it.
- Using `LocalExecutor` in production at a scale that one machine cannot carry.
- Raising `parallelism` while the real limit is a pool, a per-DAG cap or executor capacity.
- Never pruning the metadata database, so scheduler queries slow down month by month.
- Relying on DAG versioning with a local folder bundle, which does not support versioning.

## Interview questions

> [!question]- orch-af-components | Name Airflow 3's components and what each does.
> The DAG processor parses bundles into serialized DAGs; the scheduler creates runs and queues tasks through its executor; workers run tasks; the triggerer runs deferred waits in asyncio.
> The API server serves the UI, REST API v2 and the Task Execution API, and the metadata database stores all state.

> [!question]- orch-af-task-sdk | What does the Task SDK change about how tasks interact with Airflow?
> Task code no longer accesses the metadata database; state changes, heartbeats, XComs, connections and variables go through the API server's Task Execution API.
> That isolates workers, allows remote and edge execution, and breaks Airflow 2 code that opened database sessions.

> [!question]- orch-af-executors | Compare the Celery and Kubernetes executors.
> Celery runs tasks on long-lived workers fed by a broker: low start-up latency, shared environments.
> Kubernetes runs one pod per task: per-task images and resources and strong isolation, at the cost of pod start-up time.
> Since 2.10 both can be configured together and chosen per task.

> [!question]- orch-af-dag-versioning | What does DAG versioning guarantee, and when does it not apply?
> With a versioned bundle such as Git, each run records the commit it started with and runs to completion on that code even if the DAG changes mid-run.
> Local folder and object storage bundles do not support versioning, so tasks run the latest code.

> [!question]- orch-af-stuck-scheduled | Tasks sit in the scheduled state while workers are idle. Where do you look?
> At concurrency limits the task must pass before queuing: pool slots, `max_active_tasks_per_dag`, `max_active_tis_per_dag` and `parallelism`.
> The task instance details name the unmet dependency.

> [!question]- orch-af-removed | Name features removed in Airflow 3 that break Airflow 2 DAGs.
> SubDAGs, SLA misses, the `execution_date` context variable, `schedule_interval` and `timetable` arguments, `SequentialExecutor`, the hybrid Celery-Kubernetes executors, REST API v1 and direct database access from tasks.

> [!question]- orch-af-cron-interval | Why might an Airflow 2 DAG with a cron schedule process no data after upgrading to Airflow 3?
> `create_cron_data_intervals` defaults to False, so cron strings use `CronTriggerTimetable`, whose data interval has zero length.
> Queries bounded by `data_interval_start` and `data_interval_end` select nothing until the DAG declares an interval timetable.

> [!question]- orch-af-triggerer | Why does the triggerer exist?
> Waiting tasks (sensors, long-running external jobs) would otherwise hold worker slots doing nothing.
> Deferred tasks hand their wait to an asyncio trigger in the triggerer, which can hold about a thousand per process by default, and resume on a worker when it fires.

## Further reading

- Apache Airflow documentation, [Architecture overview](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html) - components and their access boundaries.
- Apache Airflow documentation, [Upgrading to Airflow 3](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html) - every breaking change and new default.
- Apache Airflow documentation, [Release notes](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html) - the 3.1 to 3.4 feature history.
- Apache Airflow documentation, [Executors](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/index.html) and [Dag bundles](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html).
- [Kubernetes for Data Engineers](../15-DataOps-and-Infrastructure/03-Kubernetes-for-Data-Engineers.md) - running Airflow and its workers on Kubernetes.
- [Airflow Cheat Sheet](../19-Resources/07-Airflow-Cheat-Sheet.md) - commands at a glance.
