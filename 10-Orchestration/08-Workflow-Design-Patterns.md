---
type: concept
track: [pipelines, platform, analytics]
tier: advanced
status: solid
prereqs: [orchestration-fundamentals]
est_hours: 2
aliases: [Fan-out fan-in, Write-audit-publish orchestration, Quarantine table, Dead-letter queue, Branching]
sources: [Apache Airflow 3.4 documentation - Dynamic Task Mapping https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html, Apache Airflow documentation - Release notes https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html, Apache Airflow 3.4 documentation - Dags and trigger rules https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html, Apache Airflow documentation - Deadline Alerts https://airflow.apache.org/docs/apache-airflow/stable/howto/deadline-alerts.html, Dagster documentation - Asset checks https://dagster.io/docs/guides/test/asset-checks, Prefect documentation - Transactions https://www.prefect.io/docs/v3/advanced/transactions, Examples parsed on Apache Airflow 3.4.0 and executed on DuckDB v2.0.1]
---

# Workflow Design Patterns

## TL;DR

- Fan-out splits work into independent units that run in parallel and fan-in gathers their results; size the fan-out from the bottleneck it hits (source quotas, warehouse slots), not from the number of items.
- Branching and conditional execution make skipping explicit; every join after a branch needs a trigger rule that tolerates skipped paths.
- Retries with exponential backoff and timeouts handle transient failure inside a task; circuit breakers and quarantine handle persistent failure without retrying forever or blocking every other record.
- Bad records go to a quarantine table or dead-letter queue with the reason, the run id and enough context to replay them, and the quarantine rate is a monitored metric.
- Write-audit-publish (WAP) is the orchestration pattern that keeps bad data invisible: write to a staging location, audit it, and publish atomically only when the audit passes.

## Learning objectives

- Apply fan-out and fan-in, branching and conditional execution in orchestrated pipelines.
- Use retries with exponential backoff, timeouts and circuit breakers at the right level.
- Use dead-letter queues and quarantine tables.
- Apply write-audit-publish in orchestrated pipelines.

## Core concepts

### What this note owns

Retries, backoff and jitter, timeouts and circuit breakers as general resilience mechanisms are owned by The-Distinguished-Engineer, and poison messages and DLQs in event consumers likewise; those notes are linked below.
In one sentence each: exponential backoff with jitter spreads retries so a recovering dependency is not stampeded, and a circuit breaker stops calling a failing dependency for a cool-down period instead of piling on more failing calls.
This note covers how those ideas, plus fan-out, branching, quarantine and write-audit-publish, are expressed in data pipelines and orchestrators.

### Fan-out and fan-in

```mermaid
flowchart LR
    L[list partitions or files] --> M1[process shard 1]
    L --> M2[process shard 2]
    L --> M3[process shard N]
    M1 --> G[gather: combine results, counts, reconciliation]
    M2 --> G
    M3 --> G
    G --> P[publish]
```

Fan-out runs one unit of work per shard: per source table, per partner, per file, per date.
Fan-in waits for all of them and combines their outputs or metadata.
In Airflow this is dynamic task mapping (`.expand()` and a downstream task receiving the list), in Dagster a partitioned asset or a dynamic graph, in Prefect `task.map()` with futures.
[Airflow DAG Authoring](03-Airflow-DAG-Authoring.md) shows a mapped extraction over three shards and a fan-in that sums their row counts, run on Airflow 3.4.0.

Design rules:

- **Bound the width by the bottleneck.**
  A 3,000-way fan-out against an API that allows 10 concurrent requests just queues 2,990 tasks; set per-task concurrency limits (`max_active_tis_per_dag`) or pools to the bottleneck's capacity, and chunk items when the count can exceed the mapping cap (1,024 by default in Airflow).
- **Make each shard idempotent and independent.**
  A shard writes its own partition or object, so one shard's retry cannot affect another, and the fan-in reads what exists rather than trusting in-memory results.
- **Decide partial-failure semantics up front.**
  Should 1 failed shard of 50 block publication?
  For financial totals, yes: fan-in requires all shards (`all_success`).
  For a best-effort enrichment, publish the 49 and record the gap, using a trigger rule that tolerates failures plus an explicit completeness metric.
- **Fan-in on metadata, not data.**
  Gather paths, counts and checksums through XCom or a control table; the data stays in storage.

### Branching and conditional execution

Branching chooses a path from data or context: full reload on Sundays and incremental otherwise, skip the publish if the audit fails, route large inputs to Spark and small ones to the warehouse.
Express the decision as its own small task (`@task.branch` in Airflow, a conditional in Prefect or Dagster's Python) so the choice is logged and testable.
Short-circuiting (`@task.short_circuit`) skips everything downstream, for example when a source reports no new data.

Joins after branches are the trap.
Airflow's default trigger rule `all_success` treats a skipped upstream as unsatisfied, so the join is skipped too; use `none_failed_min_one_success` for "continue if whichever branch ran succeeded".
Prefer branching that changes parameters over branching that changes graph shape when you can: one task that takes `mode="full"` or `mode="incremental"` is easier to backfill and reason about than two parallel paths.

### Retries, backoff and timeouts in tasks

Retries belong where the failure is transient and the work is idempotent:

- Task-level retries with growing delays absorb outages of seconds to minutes.
  In Airflow, `retries`, `retry_delay`, `retry_exponential_backoff` (which accepts a numeric multiplier since 3.2) and `max_retry_delay`; since 3.3, pluggable retry policies (AIP-105) can decide per exception whether and when to retry.
  In Prefect, `retries` and `retry_delay_seconds` (a list for growing delays); in Temporal, an activity `RetryPolicy`.
- Client-level retries inside the task (an HTTP library honoring `Retry-After`) handle per-request blips without re-running the whole task.
- Every task has a timeout (`execution_timeout` in Airflow), so a hung call becomes a failure that can be retried, and every sensor has a `timeout`.

Do not retry what will not heal: authentication failures, schema violations, a `400 Bad Request` or a failed data audit.
Retrying those multiplies cost and delays the alert.
Classify exceptions into retryable and terminal in the task, and fail fast on the terminal ones.

### Circuit breakers in pipelines

A pipeline-level circuit breaker stops a pipeline from making things worse when an upstream is broken:

- **Volume breaker.**
  If today's extracted row count is below 50% or above 200% of the trailing median, stop before loading, because either the source is broken or something upstream changed.
- **Error-rate breaker.**
  If more than 2% of records fail validation, stop and quarantine the batch instead of publishing 98% of the data with a silent gap.
- **Dependency breaker.**
  After N consecutive failed runs against an external API, pause the DAG or skip runs until a health check passes, instead of hammering it every 15 minutes.

The thresholds are examples; derive real ones from history and the consumer's tolerance.
Breakers turn silent data corruption into a visible stop, which is almost always the better failure.
Implement them as explicit check tasks (or blocking asset checks) whose failure stops publication, and alert the owner with the measured value and the threshold.

### Quarantine tables and dead-letter queues

When individual records are bad but the batch is usable, separate them:

- **Quarantine table (batch).**
  Rows that fail validation are written to a quarantine table with the run id, the source position, the failed rules and the raw record; clean rows continue.
  Example 1 builds one.
- **Dead-letter queue (streaming).**
  Messages that cannot be processed go to a separate topic with headers describing the error, so the main consumer keeps moving; [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) covers DLQs for serialization failures.
- **Quarantine area (files).**
  Whole files that fail integrity or schema checks are moved aside, as in [File Based Ingestion](../07-Ingestion-and-Integration/06-File-Based-Ingestion.md).

A quarantine is only useful if it is operated: an owner, an alert on the quarantine rate (not only on its existence), a replay path that reprocesses fixed records idempotently, and a retention policy.
The error-rate breaker above is what stops a quarantine from becoming a hiding place for a broken source.

### Write-audit-publish in orchestrated pipelines

WAP makes publication conditional on an audit: write the new data where consumers cannot see it, audit it, and publish atomically only when the audit passes.
[Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) owns the storage-level mechanics (staging tables, Iceberg branches, Delta and Nessie patterns) and the reconciliation methods.
The orchestration concerns are:

```mermaid
flowchart LR
    W[write: staging table or branch for this run] --> A[audit: counts, reconciliation, contract tests]
    A -->|pass| P[publish: atomic swap or branch fast-forward]
    A -->|fail| Q[keep staging, quarantine, alert owner]
    P --> N[notify downstream: asset event]
    Q --> N2[downstream not triggered]
```

- **The audit is a task that can fail.**
  It must stop publication, not just log; in Airflow a branch or a failing task before `publish`, in Dagster a blocking asset check, in Prefect a failure inside a transaction that triggers rollback hooks.
- **Publish is atomic and idempotent.**
  A view switch, table rename, partition exchange or branch fast-forward, safe to re-run.
- **Staging is per run.**
  Name staging locations by run or interval so retries and concurrent backfills do not collide.
- **Downstream triggers fire only on publish.**
  The asset outlet sits on the publish task, so consumers never start on unaudited data.

Each orchestrator in this section was run with a version of this pattern: the Airflow DAG in Example 2 (parsed on 3.4.0), Dagster's blocking check that stopped `daily_revenue` from materializing on a bad partition, and Prefect's transaction that rolled back a staging write when the audit failed; see [Dagster and Asset Based Orchestration](05-Dagster-and-Asset-Based-Orchestration.md) and [Prefect, Temporal and Other Orchestrators](06-Prefect-Temporal-and-Other-Orchestrators.md).

### Other patterns worth knowing

| Pattern | Problem it solves | Sketch |
| :--- | :--- | :--- |
| Sentinel or control table | Downstream needs to know a load finished, across systems | Producer writes a completion row with counts; consumers wait on it |
| Setup and teardown | Ephemeral resources (a cluster, a temp schema) must be cleaned up even on failure | Airflow setup and teardown tasks, or `try/finally` in a flow |
| Saga with compensation | Multi-step changes across systems must be undone on failure | Each step registers a compensating action, as Prefect rollback hooks or Temporal activities do |
| Human approval gate | A publish needs sign-off (financial restatement) | Airflow 3.1 human-in-the-loop operators such as `ApprovalOperator` |
| Lookback reprocessing | Late data must reach closed partitions | Each run recomputes the last L partitions, see [Deduplication and Late Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) |

## Worked examples

### Example 1: a quarantine table with reasons

Five staged orders are checked against three rules; failing rows go to a quarantine table with every violated rule and the run id (DuckDB v2.0.1).

```sql
CREATE TABLE staged AS SELECT * FROM (VALUES
 (1, 'c1', 25.00, 'EUR'), (2, NULL, 10.00, 'USD'), (3, 'c3', -5.00, 'USD'),
 (4, 'c4', 12.50, 'XXX'), (5, 'c5', 99.90, 'USD')) t(order_id, customer_id, amount, currency);

CREATE TABLE checked AS
SELECT *,
       list_filter([
         CASE WHEN customer_id IS NULL THEN 'customer_id is null' END,
         CASE WHEN amount < 0 THEN 'negative amount' END,
         CASE WHEN currency NOT IN ('EUR', 'USD', 'GBP') THEN 'unknown currency' END
       ], lambda x: x IS NOT NULL) AS violations
FROM staged;

CREATE TABLE orders_clean AS SELECT order_id, customer_id, amount, currency FROM checked WHERE len(violations) = 0;
CREATE TABLE orders_quarantine AS SELECT order_id, violations, 'run-2026-03-01' AS run_id FROM checked WHERE len(violations) > 0;

SELECT * FROM orders_quarantine ORDER BY order_id;
SELECT count(*) AS clean_rows,
       (SELECT count(*) FROM orders_quarantine) AS quarantined_rows,
       round(100.0 * (SELECT count(*) FROM orders_quarantine) / (SELECT count(*) FROM staged), 1) AS quarantine_pct
FROM orders_clean;
```

| order_id | violations | run_id |
| ---: | :--- | :--- |
| 2 | [customer_id is null] | run-2026-03-01 |
| 3 | [negative amount] | run-2026-03-01 |
| 4 | [unknown currency] | run-2026-03-01 |

| clean_rows | quarantined_rows | quarantine_pct |
| ---: | ---: | ---: |
| 2 | 3 | 60.0 |

A 60% quarantine rate is not a data-quality footnote; it is a broken source.
An error-rate breaker with a 2% threshold would fail this run before publishing two orders and hiding three.
DuckDB 2.0.1 rejected the older `x -> ...` lambda syntax with a binder error asking for `lambda x: ...`, a reminder that example SQL should be run on the version you document.

### Example 2: write-audit-publish with branching, a deferrable sensor and a deadline

This Airflow DAG was parsed on Airflow 3.4.0 with no import errors and seven tasks.

```python
@dag(
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": 2.0,
        "max_retry_delay": timedelta(minutes=30),
        "execution_timeout": timedelta(hours=1),
    },
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=2),
        callback=AsyncCallback(notify_late, kwargs={"channel": "#data-oncall"}),
    ),
)
def orders_wap():
    wait_for_export = FileSensor(
        task_id="wait_for_export",
        filepath="/landing/orders/{{ ds }}/_SUCCESS",
        deferrable=True,  # waits in the triggerer, not in a worker slot
        timeout=6 * 3600,
    )

    @task(pool="warehouse", priority_weight=10)
    def write_staging(ds=None) -> str:
        return f"staging.orders__{ds.replace('-', '')}"

    @task
    def audit(table: str) -> dict:
        # row counts, null checks, reconciliation against the source; see the WAP note
        return {"table": table, "rows": 1000, "null_keys": 0}

    @task.branch
    def decide(result: dict) -> str:
        return "publish" if result["null_keys"] == 0 and result["rows"] > 0 else "quarantine"

    @task(pool="warehouse")
    def publish() -> None:
        print("atomic swap: staging partition -> production")

    @task
    def quarantine() -> None:
        print("keep staging table, alert owner, do not publish")

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def notify_done() -> None:
        print("run finished")

    staged = write_staging()
    wait_for_export >> staged
    branch = decide(audit(staged))
    branch >> [publish(), quarantine()] >> notify_done()
```

Patterns in one place:

- The deferrable sensor waits for the producer's completion marker without holding a worker slot, with a 6-hour timeout.
- Default retries use exponential backoff capped at 30 minutes, and every task has a one-hour timeout.
- Staging is named per interval, so retries and backfills never collide.
- The branch makes the audit decision explicit; exactly one of `publish` and `quarantine` runs, and `notify_done` uses a trigger rule that tolerates the skipped path.
- Warehouse-heavy tasks share a pool, and the deadline alert pages on-call if the run has not finished two hours after it was queued.

In production the staging name should come from `data_interval_start` rather than `ds`, for the reasons in [Scheduling, Backfills and Dependencies](07-Scheduling-Backfills-and-Dependencies.md), and `publish` would carry the asset outlet so consumers trigger only on audited data.

### Example 3: choosing partial-failure semantics for a fan-out

A nightly job extracts from 40 regional databases and builds a global sales table.
One region's database is in maintenance.
If finance consumes the table for consolidated revenue, the fan-in must require all 40 (`all_success`) and the deadline alert fires; publishing 39 regions would understate revenue silently.
If marketing consumes it for trend dashboards, the pipeline can publish 39 regions with an `all_done_min_one_success` fan-in, record `regions_loaded = 39` in a completeness table, and show the gap on the dashboard.
`none_failed_min_one_success` would not do here: it tolerates skipped upstreams, not failed ones, so the failed region marks the fan-in `upstream_failed` and nothing is published.
The same DAG can serve both by publishing two assets with different completeness contracts.

## Pitfalls

- Unbounded fan-out that overwhelms a source or warehouse.
- Fan-in that passes data through XCom or memory instead of reading from storage.
- Joins after branches left on the default trigger rule, so they are always skipped.
- Retrying terminal errors such as authentication failures, schema violations or failed audits.
- No timeouts, so hung tasks never fail and never retry.
- Quarantine tables with no owner, no alert on the rate and no replay path.
- An audit that logs failures but lets the publish task run anyway.
- Shared staging names across runs, so a backfill overwrites the staging data of a running daily job.
- Asset outlets or downstream triggers on the write step instead of the publish step.

## Interview questions

> [!question]- orch-pattern-fanout-width | How wide should a fan-out be?
> As wide as the tightest bottleneck allows, such as source connection limits, API quotas or warehouse slots, not as wide as the item count.
> Bound it with per-task concurrency limits or pools, and chunk when items can exceed the mapping cap.

> [!question]- orch-pattern-partial-failure | One shard of a 40-shard fan-out failed. Should the pipeline publish?
> It depends on the consumer's contract: totals that must be complete require every shard, while best-effort analytics can publish with an explicit completeness record.
> Decide and encode it in the fan-in trigger rule before it happens.

> [!question]- orch-pattern-retry-terminal | Which failures should not be retried?
> Terminal ones: authentication errors, schema or contract violations, bad requests and failed data audits.
> Retrying them wastes time and delays the alert; classify exceptions and fail fast.

> [!question]- orch-pattern-breaker | What is a pipeline circuit breaker?
> A check that stops the pipeline when an upstream looks broken, such as volume far outside the trailing range or a validation error rate above threshold.
> It turns silent corruption into a visible stop.

> [!question]- orch-pattern-quarantine | What must a quarantine table record, and how is it operated?
> The run id, source position, failed rules and raw record.
> It needs an owner, an alert on the quarantine rate, an idempotent replay path and a retention policy.

> [!question]- orch-pattern-wap | How does write-audit-publish map onto an orchestrated pipeline?
> Write to a per-run staging location, run an audit task that can fail, publish atomically only if it passes, and attach downstream triggers to the publish step.
> In Dagster a blocking asset check, and in Prefect a transaction with rollback hooks, express the same idea.

> [!question]- orch-pattern-branch-join | Why do joins after branches need a special trigger rule?
> The default `all_success` rule treats the skipped branch as unsatisfied, so the join is skipped as well.
> `none_failed_min_one_success` continues when the branch that ran succeeded.

## Further reading

- Apache Airflow documentation, [Dynamic Task Mapping](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html) - fan-out and fan-in.
- Dagster documentation, [Asset checks](https://dagster.io/docs/guides/test/asset-checks) - blocking checks as an audit gate.
- Prefect documentation, [Transactions](https://www.prefect.io/docs/v3/advanced/transactions) - rollback hooks for staged writes.
- [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) - storage mechanics and reconciliation for WAP.
- [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md) - what the audit step should test.

## Related in the library

- [The-Distinguished-Engineer: Retries, Exponential Backoff and Jitter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/16-Resilience-Rate-Limiting-and-Idempotency/Retries-Exponential-Backoff-Full-vs-Decorrelated-Jitter-and-Stamina.md) - full and decorrelated jitter and retry budgets.
- [The-Distinguished-Engineer: Resilient Communication](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_07_Reliability_and_SRE/Chapter_03_Resilient_Communication_Retries_Jitter_and_Circuit_Breakers.md) - retries, timeouts and circuit breakers in distributed systems.
- [The-Distinguished-Engineer: Circuit Breaker](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/04-Architecture-Patterns/Circuit-Breaker.md) - the pattern's state machine and tuning.
- [The-Distinguished-Engineer: Idempotent Event Consumers and Poison Message DLQs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/Idempotent-Event-Consumers-Inbox-Pattern-and-Poison-Message-DLQs.md) - dead-letter queues for event consumers.
