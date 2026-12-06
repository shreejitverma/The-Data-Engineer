---
type: concept
track: [pipelines, platform, analytics]
tier: core
status: solid
prereqs: [delivery-semantics-and-idempotency]
est_hours: 1.5
aliases: [Workflow orchestration, DAG, Data orchestration, Task-based vs asset-based orchestration]
sources: [Apache Airflow 3.4 documentation - Architecture overview https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html, Apache Airflow documentation - Best practices https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html, Dagster documentation - Declarative Automation https://dagster.io/docs/guides/automate/declarative-automation, Maxime Beauchemin - Functional Data Engineering (2018), Reis and Housley - Fundamentals of Data Engineering ch. 2 (undercurrents - orchestration)]
---

# Orchestration Fundamentals

## TL;DR

- An orchestrator decides what should run, when, in what order and what to do when it fails; it records every attempt so the state of the whole pipeline is queryable.
- It is distinct from the transformation layer (what the code computes) and the execution layer (where compute happens); good orchestrators do little work themselves and delegate heavy lifting to warehouses, Spark clusters or containers.
- Pipelines are DAGs of dependencies, started by triggers: time schedules, upstream data becoming available, external events, or a human.
- Task-based orchestrators (Airflow's classic model) schedule units of work; asset-based orchestrators (Dagster, and Airflow's asset features) schedule the data products those tasks produce, which makes lineage, freshness and backfills first-class.
- Retries are only safe when tasks are idempotent and parameterized by the slice of data they own, so design every task as "compute partition X and replace it", never "process whatever is new".

## Learning objectives

- Explain DAGs, dependencies, schedules and triggers.
- Distinguish orchestration from transformation and execution.
- Explain task-based versus asset-based orchestration and their trade-offs.
- Design idempotent, retryable tasks.

## Core concepts

### What problem orchestration solves

A data platform is hundreds of jobs with dependencies between them: ingestion before staging, staging before facts, facts before marts, marts before dashboards and reverse-ETL syncs.
Run them from cron and you get three problems.
Cron knows time but not dependencies, so a late upstream silently produces wrong downstream data.
Cron knows nothing about outcomes, so failures are found by the people reading dashboards.
Cron keeps no history, so "did Tuesday's load run, and with which inputs?" has no answer.
An orchestrator replaces this with an explicit dependency graph, a state machine per run and task, retries and alerts, and a metadata store that answers those questions.
The tool-agnostic batch mechanics (the batch as a DAG, critical path, task states, scheduler high availability with a lease) are worked through in The-Quant-Prep's EOD risk batch note, linked below; this note focuses on the data-engineering design choices.

### DAGs, dependencies and runs

A pipeline is a directed acyclic graph: nodes are units of work, edges say "B may start only after A succeeded" (or another trigger rule).
Acyclic matters because a cycle has no valid start; orchestrators reject cyclic definitions at parse time.

```mermaid
flowchart LR
    E1[extract_orders] --> S1[stage_orders]
    E2[extract_customers] --> D1[dim_customer]
    S1 --> F[fct_orders]
    D1 --> F
    E3[extract_fx_rates] --> F
    F --> M[revenue_mart]
    F --> Q[dq_checks]
    M --> P[publish]
    Q --> P
```

The same definition runs many times.
Each **run** is one instance of the DAG for one slice of data, typically a time interval or a partition key, and each node in a run is a **task instance** with its own state, attempts and logs.
Keeping definition and run separate is what lets you rerun last Tuesday without touching today, and what makes backfills a loop over runs rather than a special program.

### Orchestration, transformation and execution

| Layer | Responsibility | Examples |
| :--- | :--- | :--- |
| Orchestration | When and in what order, retries, state, alerting, lineage | Airflow, Dagster, Prefect, Argo Workflows |
| Transformation | What is computed: SQL models, DataFrame logic | dbt, SQLMesh, Spark jobs, Python functions |
| Execution | Where compute runs and scales | Warehouses, Spark clusters, Kubernetes pods, serverless functions |

Keeping the layers separate is a design rule, not pedantry.
An orchestrator worker that pulls 50 GB into pandas has become an execution engine with none of the scaling or isolation one needs, and every other task on that worker suffers.
The orchestrator should submit work (a SQL statement, a Spark job, a container) and track it, while the warehouse or cluster does the heavy lifting.
The same rule keeps transformation logic testable without the orchestrator: a dbt model or a Python function can be unit-tested and run locally, and the orchestrator only wires it into the graph.

### Triggers

| Trigger | Starts a run when | Good for | Watch out for |
| :--- | :--- | :--- | :--- |
| Time schedule (cron or interval) | The clock reaches a point | Sources that change continuously; fixed business deadlines | Running before the input is ready |
| Data-aware (asset or dataset update) | An upstream data product was updated | Chains across teams and DAGs | Hidden fan-in semantics: does it wait for all upstreams or any? |
| Sensor or poll | An external condition becomes true (file exists, partition landed) | External systems with no events | Sensors that occupy worker slots while waiting |
| External event | A message, webhook or API call arrives | Event-driven ingestion, on-demand runs | Duplicate events causing duplicate runs |
| Manual | A person triggers it | Backfills, reruns, ad hoc | Unrecorded parameters |

Mature platforms combine them: time-scheduled ingestion, data-aware triggering for everything downstream of it, and sensors only at the edges where an external system offers nothing better.
[Scheduling, Backfills and Dependencies](07-Scheduling-Backfills-and-Dependencies.md) covers how schedules map to data intervals, which is where off-by-one-day bugs come from.

### Task-based versus asset-based orchestration

Task-based orchestration models the pipeline as steps: "run extract, then load, then transform".
The orchestrator knows tasks succeeded, but not what data they produced, so questions like "is the `fct_orders` table fresh?" or "what must be rebuilt if `stg_orders` changes?" need external lineage tooling.

Asset-based orchestration models the pipeline as data products and the code that produces each one: "`fct_orders` is computed from `stg_orders` and `dim_customer` by this function".
Dependencies are between data, so the graph is lineage, and the orchestrator can reason about freshness, partitions, staleness after a code change, and which downstream assets a backfill must cover.

| Question | Task-based | Asset-based |
| :--- | :--- | :--- |
| Primary object | Task in a DAG | Data asset (table, file, model) |
| Lineage | Implicit in task order; external tools for table level | The graph itself |
| Freshness | Inferred from task success | Tracked per asset and partition |
| Cross-team dependencies | Sensors or dataset triggers between DAGs | Dependencies between assets, regardless of team |
| Fits best | Operational workflows: file transfers, API calls, ML training runs, side effects | Analytical pipelines whose outputs are tables and models |

The distinction has blurred: Airflow 3 has assets, an `@asset` decorator and asset-triggered scheduling, and Dagster can run plain jobs and ops.
The question to ask of any orchestrator is which model its scheduling, UI and backfill tooling are built around, because that is what you get for free.
[Dagster and Asset Based Orchestration](05-Dagster-and-Asset-Based-Orchestration.md) and [Apache Airflow Architecture](02-Apache-Airflow-Architecture.md) cover the two leading implementations.

### Task and run state machines

Every orchestrator tracks a state per task attempt.
The names differ, but the shape is common:

```mermaid
stateDiagram-v2
    [*] --> Scheduled
    Scheduled --> Queued: dependencies met, slot available
    Queued --> Running: worker picks it up
    Running --> Success
    Running --> Failed: error, timeout
    Failed --> UpForRetry: attempts remain
    UpForRetry --> Queued: after retry delay
    Running --> Deferred: waiting on an external condition without a worker slot
    Deferred --> Queued: condition met
    Scheduled --> Skipped: branch not taken
    Success --> [*]
    Failed --> [*]
    Skipped --> [*]
```

Two properties matter operationally.
First, the orchestrator's state is a record of attempts, not of data: a task can succeed and write nothing, which is why data checks are tasks too.
Second, a task the orchestrator believes is running can be dead (its worker was killed), so orchestrators detect missing heartbeats and fail or retry such tasks; a task that runs on after its worker lost contact can therefore run twice.

### Designing idempotent, retryable tasks

Retries turn transient failures (a network blip, a warehouse queue timeout, a spot instance reclaimed) into non-events, but only if running a task twice has the same effect as running it once.
[Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) owns the theory; for orchestrated tasks it reduces to a checklist:

- **Own a slice.**
  The task is parameterized by the run's interval or partition key, read from the orchestrator's context, never by `now()` or "whatever is new since last time".
- **Replace the slice.**
  Write with partition overwrite, delete-insert in one transaction, or `MERGE` on a key, never plain `INSERT` or append.
  The Airflow documentation says it directly: "Do not use INSERT during a task re-run".
- **Make side effects idempotent or isolate them.**
  Emails, API writes and payments get an idempotency key, or live in their own task with no automatic retry.
- **Fail loudly.**
  A task that swallows an error and succeeds defeats retries, alerts and lineage.
- **Bound everything.**
  Timeouts on every task, so a hung call fails and retries instead of holding a slot forever.
- **Keep state in the data, not the orchestrator.**
  Cursors and watermarks live in durable state tables or the target, so a rerun from another worker or after a migration behaves the same.

The payoff is that backfills, reruns and retries are the same operation: run the task for a slice.
[Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) relies on exactly this property.

### What an orchestrator should not do

- Move large data through itself (in Airflow, through XCom; in any tool, through worker memory).
- Hold business logic that cannot run without it.
- Be the only record of what data exists; that is the catalog's and the table format's job.
- Replace data quality checks; it can run them, but it cannot know what correct data looks like.

## Worked examples

### Example 1: from a cron chain to a DAG

A team runs three cron entries: `01:00 extract.sh`, `02:00 transform.sh`, `03:00 report.sh`, each assuming the previous one finished.
When the extract runs long, transform reads a partial file and the report shows half a day of revenue, with every job reporting success.

The orchestrated version makes the assumptions explicit:

- One DAG with three tasks and edges `extract -> transform -> report`, so transform starts only after extract succeeds.
- Each task receives the run's data interval and processes exactly that day, writing with partition overwrite.
- Extract waits for the source's completion signal (a manifest or a sensor), not for 01:00.
- Each task has retries with backoff for transient errors and a timeout.
- A data check between transform and report fails the run if today's row count is outside an expected band.
- A deadline alert fires if the report is not done by 06:00, the time the business needs it.

Nothing about the computation changed; the failure modes changed from silent to visible, and a rerun of any past day is one command.

### Example 2: choosing a trigger per edge

| Edge | Trigger | Why |
| :--- | :--- | :--- |
| Partner SFTP drop to raw | Sensor on the manifest file, deferrable | The partner's delivery time varies; time scheduling would race it |
| CDC raw tables to staging | Time schedule every 15 minutes | The source changes continuously; there is no natural "done" |
| Staging to the orders fact | Data-aware: run when both staging assets update | Cross-team dependency without hard-coded times |
| Fact to finance report | Data-aware, plus a deadline alert at 06:00 | Runs as early as possible, alerts if late |
| Model retraining | Manual or weekly schedule | Expensive, reviewed by a person |

### Example 3: the same pipeline, task-based and asset-based

Task-based, in Airflow's TaskFlow style, the graph is of functions and the data they write is a convention:

```python
@dag(schedule="0 2 * * *", start_date=pendulum.datetime(2026, 3, 1, tz="UTC"), catchup=False)
def orders_pipeline():
    publish(extract_shard.expand(shard=list_shards()))
```

Asset-based, in Dagster, the graph is of data products, each partitioned by day:

```python
@dg.asset(partitions_def=daily)
def raw_orders(context: dg.AssetExecutionContext, warehouse: DuckDBResource): ...

@dg.asset(partitions_def=daily, deps=[raw_orders], automation_condition=dg.AutomationCondition.eager())
def daily_revenue(context: dg.AssetExecutionContext, warehouse: DuckDBResource): ...
```

Both snippets are excerpts of DAGs that were parsed and run in this vault's orchestration notes (Airflow 3.4.0 and Dagster 1.13.32).
In the asset version, "is `daily_revenue` for 2026-03-02 up to date?" is a property the orchestrator tracks; in the task version, it is inferred from whether last night's run succeeded.

### Example 4: making a task safe to retry

A task computes daily active users:

```sql
INSERT INTO daily_active_users
SELECT CURRENT_DATE - 1 AS day, count(DISTINCT user_id) FROM events
WHERE event_ts >= CURRENT_DATE - 1 AND event_ts < CURRENT_DATE;
```

It has two defects: a retry inserts a second row for the same day, and a rerun next week computes the wrong day because it reads the clock.
The retryable version takes the day from the orchestrator and replaces its slice:

```sql
DELETE FROM daily_active_users WHERE day = :ds;
INSERT INTO daily_active_users
SELECT :ds AS day, count(DISTINCT user_id) FROM events
WHERE event_ts >= :ds AND event_ts < :ds + INTERVAL 1 DAY;
```

Run both statements in one transaction (or use `MERGE` or `INSERT OVERWRITE` for the partition) so readers never see the day missing.
These statements are illustrative; the run-twice behavior of delete-insert versus append is demonstrated with real output in [Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md).

## Pitfalls

- Using the orchestrator as a compute engine, pulling large data into worker memory.
- Time-scheduled downstream jobs that assume upstream finished, instead of declaring the dependency.
- Tasks that read `now()` or "latest" instead of the run's interval, which makes reruns and backfills compute the wrong thing.
- Append-only writes in retryable tasks.
- Retrying non-idempotent side effects such as emails, payments or external API writes.
- No timeouts, so a hung connection holds a worker slot until someone notices.
- Treating task success as data correctness, with no data checks in the graph.
- Business logic that only exists inside DAG files and cannot be tested without the orchestrator.

## Interview questions

> [!question]- orch-fund-why | What does an orchestrator give you that cron does not?
> Explicit dependencies, so downstream work waits for upstream success.
> A state machine per run and task with retries and alerts, so failures are visible.
> A history of every run and its parameters, so reruns and backfills are routine.

> [!question]- orch-fund-layers | Distinguish orchestration, transformation and execution.
> Orchestration decides when and in what order and records state; transformation is the logic that computes data; execution is the compute that runs it.
> Keeping them separate stops the orchestrator becoming an unscalable compute engine and keeps logic testable without it.

> [!question]- orch-fund-task-vs-asset | What is the difference between task-based and asset-based orchestration?
> Task-based schedules units of work and knows only whether they succeeded.
> Asset-based schedules the data products those units produce, so lineage, freshness per partition and backfill scope are first-class.

> [!question]- orch-fund-idempotent | What makes an orchestrated task safe to retry?
> It owns a slice defined by the run's interval or partition, replaces that slice with overwrite or merge semantics, isolates or keys its side effects, has a timeout, and fails loudly.
> Then retries, reruns and backfills are the same operation.

> [!question]- orch-fund-triggers | When would you use a sensor rather than a time schedule?
> When an external system's delivery time varies and it offers no event, such as a partner file drop.
> A time schedule would race the delivery; a sensor, ideally deferrable, waits for the actual completion signal.

> [!question]- orch-fund-success-not-correct | A task succeeded but the table is wrong. How should the pipeline have caught it?
> The orchestrator records attempts, not data correctness.
> Data checks such as row-count bands, reconciliation and contract tests must be tasks in the graph that fail the run before publication.

> [!question]- orch-fund-zombie | Why can a task run twice even without a retry being configured?
> If its worker loses contact, the orchestrator stops receiving heartbeats, marks the task failed and may reschedule it, while the original process may still be running.
> Idempotent writes make this harmless.

## Further reading

- Apache Airflow documentation, [Best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html) - idempotent tasks and avoiding top-level code.
- Maxime Beauchemin, "Functional Data Engineering: a modern paradigm for batch data processing" (2018) - pure, idempotent tasks over immutable partitions.
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapter 2 - orchestration as an undercurrent of the lifecycle.
- [Workflow Design Patterns](08-Workflow-Design-Patterns.md) - fan-out, branching, retries and write-audit-publish built on these fundamentals.

## Related in the library

- [The-Quant-Prep: EOD Risk Batch](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/13-EOD-Risk-Batch.md) - applied in finance: the batch as a DAG, critical path, task states, retries and scheduler high availability.
