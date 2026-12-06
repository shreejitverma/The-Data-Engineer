---
type: concept
track: [pipelines, platform, analytics]
tier: advanced
status: solid
prereqs: [orchestration-fundamentals]
est_hours: 1.5
aliases: [Prefect, Temporal, Durable execution, Argo Workflows, Kestra, Mage]
sources: [Prefect releases https://github.com/PrefectHQ/prefect/releases, Prefect blog - Prefect 3.0 now generally available https://www.prefect.io/blog/prefect-3-generally-available-september-3, Prefect documentation - Task runners https://www.prefect.io/docs/v3/concepts/task-runners, Prefect documentation - Caching https://www.prefect.io/docs/v3/concepts/caching, Prefect documentation - Transactions https://www.prefect.io/docs/v3/advanced/transactions, Prefect documentation - Work pools https://www.prefect.io/docs/v3/deploy/infrastructure-concepts/work-pools, Prefect documentation - Workers https://www.prefect.io/docs/v3/concepts/workers, Temporal documentation - Retry policies https://docs.temporal.io/encyclopedia/retry-policies, Temporal documentation - Events and Event History https://docs.temporal.io/workflow-execution/event, Argo Workflows documentation https://argo-workflows.readthedocs.io/en/latest/, CNCF - Argo project page https://www.cncf.io/projects/argo/, Kestra documentation - Flow https://kestra.io/docs/workflow-components/flow, Mage documentation - Overview https://docs.mage.ai/introduction/overview, Examples run on Prefect 3.9.6 and temporalio 1.37.0]
---

# Prefect, Temporal and Other Orchestrators

## TL;DR

- Prefect turns ordinary Python functions into observable flows and tasks with retries, caching and transactions, and runs them anywhere through deployments, work pools and workers; its graph is whatever your Python control flow does at run time.
- Temporal is not a data orchestrator but a durable execution engine: workflow code is replayed from an event history, so it survives crashes, sleeps for days and retries activities with policies, which fits long-running, stateful business processes and agentic workflows better than nightly table builds.
- Argo Workflows runs each step as a Kubernetes pod defined in YAML, Kestra declares flows in YAML with event triggers, and Mage offers notebook-style pipeline blocks; each fits a specific team shape.
- Choose from the workload and the team: asset-centric analytics platforms lean to Dagster, heterogeneous operational DAGs and big estates to Airflow, Python-first dynamic workflows to Prefect, long-running stateful processes to Temporal, Kubernetes-native batch to Argo.
- Whatever the tool, the data-engineering requirements do not change: idempotent steps, explicit dependencies, bounded retries, and state that lives in durable storage.

## Learning objectives

- Explain Prefect flows, tasks, deployments, caching and transactions.
- Explain Temporal's durable execution model and where it fits relative to data orchestrators.
- Compare Argo Workflows, Kestra and Mage.
- Choose an orchestrator from team and workload needs.

## Core concepts

### Prefect: Python-native orchestration

Prefect 3.0 became generally available on 2024-09-03 and Prefect is on the 3.x line as of December 2026 (3.9.6, released 2026-11-30, at the time of writing).
Its premise is that orchestration should wrap the Python you already have rather than require a separate DAG definition.

- **Flows and tasks.**
  `@flow` marks a function as an observable unit of work with a run history; `@task` marks a step inside it with its own state, retries and caching.
  Calling a task directly runs it in the flow's thread; `task.submit()` sends it to a task runner and returns a `PrefectFuture`, and `task.map()` submits one run per element.
  The default task runner is `ThreadPoolTaskRunner`; `ProcessPoolTaskRunner` suits CPU-bound work, and Dask and Ray runners distribute across machines.
- **Dynamic graphs.**
  There is no upfront DAG to declare: loops, conditionals and data-dependent branching are plain Python, and Prefect records the graph that actually ran.
  That is flexible, and it moves the burden of keeping runs reproducible onto the code.
- **Retries.**
  `@task(retries=3, retry_delay_seconds=[1, 2, 4])` sets attempts and delays; the `exponential_backoff` helper in `prefect.tasks` builds a list of growing delays.
- **Caching.**
  A cache policy computes a key per task run; the default uses the task's inputs, its source code and the flow run id, and `INPUTS`, `TASK_SOURCE` and `FLOW_PARAMETERS` can be combined explicitly.
  Caching requires result persistence, which is off by default (`persist_result=True` per task or `PREFECT_RESULTS_PERSIST_BY_DEFAULT`).
- **Transactions.**
  `with transaction():` from `prefect.transactions` groups tasks so they commit together; tasks register `on_rollback` hooks to undo side effects (delete a staging file) and `on_commit` hooks, and results are persisted at commit time.
  Isolation can be raised to serializable with a lock manager, which serializes runs that share a transaction key.
- **Deployments, work pools and workers.**
  A deployment is a flow plus its schedule, parameters and infrastructure.
  `flow.serve()` runs a long-lived process that executes the flow's scheduled runs itself; `flow.deploy()` registers it with a work pool, and workers (`prefect worker start -p <pool>`) poll the pool, every 15 seconds by default, and launch runs on the pool's infrastructure.
  Push work pools (Cloud Run, ECS, Azure Container Instances, Modal) submit runs to serverless infrastructure with no worker at all.
- **Events and automations.**
  Prefect emits events for state changes and can trigger deployments or notifications from them, which gives event-driven pipelines without sensors.

### Temporal: durable execution

Temporal solves a different problem: running code that must complete despite crashes, deploys and multi-day waits, such as a payment saga, a customer onboarding that waits for documents, or an agent that calls tools for hours.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Temporal service
    participant W as Worker
    C->>S: start workflow DailyExport(day)
    S->>W: workflow task
    W->>S: command: schedule activity submit_export
    S->>W: activity task (attempt 1, 2, 3 per retry policy)
    W-->>S: activity result, appended to event history
    W->>S: command: start timer 6 h
    Note over S: timer is durable, workers may restart
    S->>W: timer fired: replay history, continue
    W->>S: command: schedule activity notify
    W-->>S: workflow completed
```

- **Workflows** are code (Go, Java, Python, TypeScript, .NET and others) that must be deterministic.
  The service stores an event history of every decision and result; after a crash, a worker replays the history through the workflow code to rebuild its state and continues.
  Non-deterministic operations (I/O, random numbers, wall-clock time) are forbidden in workflow code and go into activities or SDK-provided equivalents such as `workflow.sleep`.
- **Activities** do the side effects, with timeouts (start-to-close, schedule-to-close, schedule-to-start, heartbeat) and retry policies.
  The documented default activity retry policy is an initial interval of 1 second, backoff coefficient 2.0, maximum interval of 100 times the initial interval, unlimited attempts and no non-retryable error types; workflows themselves do not retry by default.
- **Limits.**
  The service warns after 10,240 events in a history and terminates executions that exceed 51,200 events, so long-lived or looping workflows periodically use Continue-As-New to start a fresh history.
- **Versioning.**
  Because old histories are replayed through new code, changing workflow logic needs versioning: the Python SDK's `workflow.patched()` marks a branch so in-flight executions keep their old path, or deployments pin workers to code versions.

Where Temporal fits in a data platform: orchestrating long-running, per-entity processes (a backfill per tenant with human approval, a multi-step ML training and evaluation saga, a CDC re-snapshot workflow that waits on external systems), or the control plane of a data product.
Where it does not: hundreds of nightly SQL models with partitions, lineage and freshness, which is what Airflow and Dagster are built around; Temporal has no notion of datasets, partitions or data intervals.

### Argo Workflows, Kestra and Mage

| Tool | Model | Strengths | Costs |
| :--- | :--- | :--- | :--- |
| Argo Workflows | Kubernetes custom resource; each step is a container; steps or DAG templates in YAML | Native to Kubernetes, scales with the cluster, any language per step; Argo is a CNCF graduated project (graduated 2022-12-06) | Pod start-up per step, YAML-heavy authoring, little data awareness |
| Kestra | Flows declared in YAML (`id`, `namespace`, `tasks`) with plugins and triggers | Declarative and language-agnostic, event-driven triggers, approachable for non-Python teams | Logic spread across YAML and scripts; smaller ecosystem |
| Mage | Pipelines of code blocks in a notebook-style UI; open-source engine plus a managed offering | Fast iteration for small teams, combines integration and transformation | Less suited to large multi-team estates and strict code review |

### Choosing an orchestrator

```mermaid
flowchart TD
    A{Main output of the pipelines?} -->|Tables, models, partitions| B{Existing Airflow estate or many heterogeneous integrations?}
    B -->|Yes| AF[Airflow]
    B -->|No| DG[Dagster]
    A -->|Long-running stateful processes, sagas, human waits| T[Temporal]
    A -->|Python jobs with dynamic control flow| PF[Prefect]
    A -->|Containers on Kubernetes, CI-like batch| AR[Argo Workflows]
    A -->|YAML-first, event-driven, mixed-language team| KE[Kestra]
```

The tree is a starting point; the questions that decide the last mile are:

- **Unit of orchestration.**
  Do you think in tables and partitions (asset-based) or in steps and side effects (task- or code-based)?
- **Team.**
  Python engineers, analytics engineers, platform engineers on Kubernetes, or a mix that needs YAML?
- **Scale and estate.**
  How many pipelines exist, in what tool, and what does migration cost?
- **Operations.**
  Self-hosted or managed, and who is on call for the orchestrator itself?
- **Integrations.**
  Do providers or plugins exist for your warehouse, lake and SaaS sources, or will you write them?

Many organizations run two: a data orchestrator for analytical pipelines and Temporal or Argo for application workflows, with assets or events as the contract between them.

## Worked examples

### Example 1: Prefect retries, caching and a transaction rollback

Run on Prefect 3.9.6 with a fresh local `PREFECT_HOME` (which starts a temporary local server).
The extract fails twice before succeeding, the enrichment is called twice with the same input, and the audit inside a transaction fails after a staging file was written.

```python
from datetime import timedelta

from prefect import flow, task
from prefect.cache_policies import INPUTS
from prefect.transactions import transaction

attempts = {"extract": 0}


@task(retries=3, retry_delay_seconds=[1, 2, 4])
def extract(day: str) -> list[int]:
    attempts["extract"] += 1
    if attempts["extract"] < 3:
        raise ConnectionError(f"source timeout (attempt {attempts['extract']})")
    return [1, 2, 3]


@task(cache_policy=INPUTS, cache_expiration=timedelta(hours=1), persist_result=True)
def expensive_enrich(day: str) -> str:
    print(f"enriching {day} (this line prints only on a cache miss)")
    return f"enriched-{day}"


@task
def write_staging(rows: list[int]) -> str:
    print("wrote staging file")
    return "staging/orders.parquet"


@write_staging.on_rollback
def drop_staging(txn) -> None:
    print("rollback: deleting staging file")


@task
def validate(rows: list[int]) -> None:
    raise ValueError(f"audit failed for {len(rows)} rows")  # simulate a failed audit


@flow(log_prints=True)
def daily_orders(day: str) -> None:
    rows = extract(day)
    print("extract succeeded after", attempts["extract"], "attempts")
    expensive_enrich(day)
    expensive_enrich(day)  # same inputs: served from the cache
    try:
        with transaction():
            write_staging(rows)
            validate(rows)
    except ValueError as exc:
        print("transaction failed:", exc)
```

Log lines (timestamps and generated run names removed):

```text
Task run 'extract-ce8' - Task run failed with exception: ConnectionError('source timeout (attempt 1)') - Retry 1/3 will start 1 second(s) from now
Task run 'extract-ce8' - Task run failed with exception: ConnectionError('source timeout (attempt 2)') - Retry 2/3 will start 2 second(s) from now
Task run 'extract-ce8' - Finished in state Completed()
Flow run - extract succeeded after 3 attempts
Task run 'expensive_enrich-89f' - enriching 2026-03-01 (this line prints only on a cache miss)
Task run 'expensive_enrich-89f' - Finished in state Completed()
Task run 'expensive_enrich-eae' - Finished in state Cached(type=COMPLETED)
Task run 'write_staging-428' - wrote staging file
Task run 'write_staging-428' - Finished in state Completed()
Task run 'write_staging-428' - Running rollback hook 'drop_staging'
Task run 'validate-e37' - rollback: deleting staging file
Task run 'write_staging-428' - Rollback hook 'drop_staging' finished running successfully
Task run 'validate-e37' - Task run failed with exception: ValueError('audit failed for 3 rows')
Flow run - transaction failed: audit failed for 3 rows
Flow run - Finished in state Completed()
```

The retries absorbed two transient failures, the second enrichment was served from the cache, and the failed audit rolled back the staging write through its hook, a small write-audit-publish.
Note the final line: the flow caught the exception and finished `Completed`; whether an audit failure should fail the flow is a decision to make explicitly, not a default to inherit.

### Example 2: a Temporal workflow with retries and a durable timer

Run with temporalio 1.37.0 in the SDK's time-skipping test environment, which starts a local test server and fast-forwards timers.

```python
@activity.defn
async def submit_export(day: str) -> str:
    calls["submit"] += 1
    if calls["submit"] < 3:
        raise RuntimeError(f"warehouse busy (attempt {calls['submit']})")
    return f"s3://lake/exports/{day}.parquet"


@workflow.defn
class DailyExport:
    @workflow.run
    async def run(self, day: str) -> str:
        path = await workflow.execute_activity(
            submit_export,
            day,
            start_to_close_timeout=timedelta(minutes=10),
            retry_policy=RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=5),
        )
        await workflow.sleep(timedelta(hours=6))  # durable timer: survives worker restarts
        return await workflow.execute_activity(notify, path, start_to_close_timeout=timedelta(minutes=1))
```

```text
result: notified consumers about s3://lake/exports/2026-03-01.parquet
submit_export attempts: 3
```

The activity failed twice and succeeded on its third attempt under the retry policy, and the six-hour sleep was a durable timer that the test environment skipped; the whole script took under 5 seconds of wall time.
In production, the worker could crash during those six hours and a different worker would resume the workflow by replaying its history.
The first attempt at this example failed with "Failed validating workflow DailyExport" because the module called `asyncio.run()` at import time and Temporal's workflow sandbox re-imports the module; workflow modules must be free of import-time side effects, the same lesson as Airflow's top-level code.

### Example 3: one company, two orchestrators

A fintech runs 600 dbt models and 80 ingestion jobs in Dagster, and a merchant-onboarding process that waits for KYC documents, calls three vendors and may take two weeks.
Putting onboarding into Dagster would mean sensors polling for documents and state hand-rolled in tables; putting the dbt models into Temporal would lose partitions, lineage and freshness tracking.
Onboarding runs in Temporal, and its completion emits an event that a Dagster sensor turns into a materialization of the `merchants` asset, so each system does what it is designed for and the contract between them is explicit.

## Pitfalls

- Choosing an orchestrator from a feature checklist instead of from the unit of work your pipelines produce.
- Dynamic Python graphs whose shape depends on wall-clock time or external state, making reruns irreproducible.
- Expecting Prefect caching to work without result persistence.
- Swallowing failures inside flows so runs report success after a failed audit.
- Non-deterministic code (I/O, `datetime.now()`, random) inside Temporal workflows instead of activities.
- Unbounded Temporal histories from long loops without Continue-As-New.
- Changing Temporal workflow logic without versioning, breaking replay of in-flight executions.
- Running large-volume per-step pods in Argo for work that a single warehouse query would do.

## Interview questions

> [!question]- orch-other-prefect-model | How does Prefect's model differ from Airflow's?
> Prefect wraps ordinary Python functions as flows and tasks and records the graph that actually ran, so control flow is dynamic Python rather than a DAG declared up front.
> Deployments, work pools and workers run flows on chosen infrastructure.

> [!question]- orch-other-prefect-cache | What must be true for a Prefect task result to be served from the cache?
> A cache policy must produce a matching key and the result must have been persisted, which is off by default.
> The default key covers inputs, task source and the flow run id.

> [!question]- orch-other-durable-execution | What is durable execution in Temporal?
> Workflow code is deterministic and its decisions and results are stored in an event history.
> After a crash a worker replays the history to rebuild state and continues, so workflows survive restarts and can wait for days.

> [!question]- orch-other-temporal-determinism | Why must Temporal workflow code be deterministic?
> Recovery replays the event history through the code, and the code must make the same decisions to reach the same state.
> I/O, randomness and wall-clock time go into activities or SDK-provided equivalents.

> [!question]- orch-other-temporal-retry | What is Temporal's default activity retry policy?
> Initial interval 1 second, backoff coefficient 2.0, maximum interval 100 times the initial interval, unlimited attempts and no non-retryable errors.
> Workflows themselves do not retry by default.

> [!question]- orch-other-temporal-vs-airflow | Why is Temporal a poor fit for a nightly warehouse build?
> It has no notion of datasets, partitions, data intervals or lineage, which are the core of analytical orchestration.
> It excels at long-running, stateful, per-entity processes instead.

> [!question]- orch-other-argo | When is Argo Workflows a good choice?
> When the team is Kubernetes-native and steps are containers in different languages, as in ML pipelines, batch processing or CI-like jobs.
> The costs are pod start-up per step, YAML authoring and little data awareness.

## Further reading

- Prefect documentation, [Task runners](https://www.prefect.io/docs/v3/concepts/task-runners), [Caching](https://www.prefect.io/docs/v3/concepts/caching) and [Transactions](https://www.prefect.io/docs/v3/advanced/transactions).
- Temporal documentation, [Retry policies](https://docs.temporal.io/encyclopedia/retry-policies) and [Events and Event History](https://docs.temporal.io/workflow-execution/event).
- Argo Workflows documentation, [Overview](https://argo-workflows.readthedocs.io/en/latest/).
- Kestra documentation, [Flow](https://kestra.io/docs/workflow-components/flow); Mage documentation, [Overview](https://docs.mage.ai/introduction/overview).
- [Dagster and Asset Based Orchestration](05-Dagster-and-Asset-Based-Orchestration.md) and [Apache Airflow Architecture](02-Apache-Airflow-Architecture.md) - the two data orchestrators this note compares against.
