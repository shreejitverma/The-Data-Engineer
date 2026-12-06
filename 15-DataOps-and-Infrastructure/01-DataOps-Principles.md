---
type: concept
track: [platform, pipelines]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 1
aliases: [DataOps, Functional data engineering, Data downtime]
sources: [The DataOps Manifesto https://dataopsmanifesto.org/en/, DORA - DORA's software delivery performance metrics https://dora.dev/guides/dora-metrics/, Beauchemin - Functional Data Engineering a modern paradigm for batch data processing 2018, Forsgren Humble Kim - Accelerate 2018, Reis and Housley - Fundamentals of Data Engineering ch. 2, Beyer et al. - Site Reliability Engineering ch. 15 Postmortem Culture, Moses - The Rise of Data Downtime https://montecarlodata.com/the-rise-of-data-downtime, Examples executed on DuckDB v2.0.1]
---

# DataOps Principles

## TL;DR

- DataOps applies DevOps automation, agile delivery and lean quality control to data, so changes to pipelines ship small, often and safely, and bad data is caught before consumers see it.
- Data systems change in two ways, through code deploys and through the data itself, so DataOps needs both delivery metrics (DORA) and data reliability metrics (incidents, time to detect, time to resolve, share caught before consumers).
- Functional data engineering is the design discipline underneath: pure, idempotent tasks that overwrite whole immutable partitions from a persistent raw layer, so any output can be recomputed and any retry is safe.
- Automation, tests at every stage, observability and blameless incident response are the operating practices; environments, CI/CD, testing and monitoring each have their own note in this section.

## Learning objectives

- Explain DataOps and its roots in DevOps, agile and lean manufacturing.
- Apply automation, observability and incident response to data pipelines.
- Measure delivery with lead time, deployment frequency, change failure rate, recovery time and rework, adapted to data.
- Explain functional data engineering and why it makes pipelines reproducible and safe to retry.

## Core concepts

### Where DataOps comes from

DataOps borrows from three traditions, each solving a problem data teams have:

- **DevOps** removed the wall between writing and running software with version control, automated testing, continuous delivery and shared on-call.
  Data teams adopt it because hand-deployed SQL and notebook pipelines fail the same ways hand-deployed software did.
- **Agile** delivers in small increments with fast feedback from users.
  Data teams adopt it because a six-month warehouse project that delivers the wrong metrics is the classic data failure.
- **Lean manufacturing and statistical process control** treat the pipeline as a factory line: measure the output at every station and stop the line when a measurement goes out of control.
  This is the part that is specific to data, because the "product" is a stream of batches whose quality varies even when the code does not change.

The DataOps Manifesto states the practice as 18 principles plus a bonus one, including "analytics is code", "make it reproducible", "disposable environments", "analytics is manufacturing", "quality is paramount", "monitor quality and performance", "reduce heroism", "improve cycle times" and "start with data testing".
The list is less important than the consequence: every principle is a reason to automate something that data teams historically did by hand.

### Why data is harder than application code

An application's behavior changes when its code changes.
A pipeline's output changes when its code changes, when its input data changes, when upstream schemas change, and when time passes (late data, backfills, a new month).
Three consequences shape DataOps:

- **Tests must run in production, not only in CI.**
  Code tests in CI catch logic bugs; only data tests on each run catch a source that started sending nulls; see [Testing Data Pipeline Code](04-Testing-Data-Pipeline-Code.md) and [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md).
- **State is large and durable.**
  Rolling back code does not roll back the tables it already wrote, so recovery needs versioned data and recomputation, covered in [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md).
- **Environments are expensive to copy.**
  A faithful staging environment needs production-scale data, which is why zero-copy clones and branches matter; see [Environments and Data Versioning](06-Environments-and-Data-Versioning.md).

### The DataOps loop

```mermaid
flowchart LR
    P[Plan small change] --> C[Code in git: SQL, Python, config, infra]
    C --> CI[CI: lint, unit tests, build, data diff on clone]
    CI --> CD[Deploy through environments]
    CD --> RUN[Scheduled runs]
    RUN --> DT{Data tests and checks pass?}
    DT -->|yes| PUB[Publish to consumers]
    DT -->|no| STOP[Stop the line: quarantine and alert]
    PUB --> OBS[Observe: freshness, volume, quality, cost]
    STOP --> INC[Incident response]
    OBS -->|anomaly| INC
    INC --> PM[Blameless postmortem]
    PM --> P
```

Two gates matter.
The CI gate protects production from bad code; the publish gate (write-audit-publish, see [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md)) protects consumers from bad data.
"Stop the line" is the lean idea applied literally: a failed check prevents the batch from being published rather than logging a warning while wrong numbers flow to dashboards.

### Functional data engineering

Maxime Beauchemin's 2018 essay "Functional Data Engineering" gives the design rules that make the loop workable.
They are functional programming ideas applied to batch pipelines:

- **Pure tasks.**
  A task's output depends only on its declared inputs and parameters (such as the logical date), not on wall-clock time or hidden state, so rerunning it gives the same output.
- **Idempotent, overwrite-by-partition writes.**
  A task replaces exactly the partition it owns (`INSERT OVERWRITE` for a date, or delete-then-insert in a transaction) instead of appending, so a retry cannot double count.
- **Immutable partitions as the unit of change.**
  Data is never updated row by row in place; a partition is recomputed and swapped.
- **A persistent, immutable staging area.**
  Raw extracts are kept unchanged, so with pure tasks the whole warehouse can in principle be recomputed from raw.
- **Snapshotted dimensions.**
  Instead of mutating dimension rows, write a full snapshot per period, because storage is cheaper than the engineering time spent reasoning about mutated history; [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) covers the alternatives.

The payoff is operational: retries are safe, backfills are just reruns over a date range, and debugging means rerunning a pure task on a known partition.
The cost is storage (raw and snapshots kept for a long time) and compute (recomputing whole partitions rather than applying deltas), and the model fits batch partitions better than streaming or mutable sources such as CDC, where merge-based patterns are needed.
Idempotency as a general property is covered in [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md), and backfills in [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md).

### Measuring delivery: DORA metrics for data teams

DORA's research identifies five software delivery metrics, grouped by throughput and instability; The Distinguished Engineer's [Developer Productivity Metrics: DORA, SPACE and GSM](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/09-Engineering-Systems-at-Scale/Developer-Productivity-Metrics-DORA-SPACE-and-GSM.md) covers their research basis and misuse.
As defined on dora.dev (checked December 2026):

| Metric | Group | Definition | Data-team adaptation |
| :--- | :--- | :--- | :--- |
| Change lead time | Throughput | Time from commit to deployed in production | Commit to the change being live in the production pipeline; some teams also track request to data available |
| Deployment frequency | Throughput | Deployments per period | dbt, DAG, schema and infrastructure deployments |
| Failed deployment recovery time | Throughput | Time to recover from a deployment that needs immediate intervention | Includes repairing data the bad deploy wrote, not only redeploying code |
| Change fail rate | Instability | Share of deployments needing immediate intervention | Count deploys that caused a data incident, even if the job succeeded |
| Deployment rework rate | Instability | Share of deployments that are unplanned and caused by a production incident | Hotfixes to models or DAGs after a data incident |

The adaptation in the last column is the important part.
A dbt change that runs green but silently doubles revenue is a failed change, even though no job failed, so change failure must be linked to data incidents, not only to job status.

### Measuring data reliability

Because data breaks without deploys, track incidents directly:

- **Time to detect (TTD):** from when bad data landed to when someone knew.
- **Time to resolve (TTR):** from detection to corrected data published.
- **Data downtime:** the total time data was wrong or late, summed over incidents; Barr Moses of Monte Carlo defined it as the number of incidents times the sum of average TTD and average TTR.
- **Share caught before consumers:** incidents detected by tests and monitors rather than reported by users, the most direct measure of whether DataOps controls work.
- **Freshness and quality SLO attainment** for the datasets with SLAs; see [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md).

### Incident response for data

Data incidents differ from service incidents in one way that changes the playbook: the damage persists after the fix.
A service that returned errors for an hour is healthy once fixed; a table that was wrong for an hour stays wrong, and so does everything computed from it.
The response therefore has extra steps:

1. **Detect and declare**, with an owner and a severity based on which consumers are affected.
2. **Contain:** stop downstream propagation by pausing dependent jobs or holding publication, and tell consumers which data is suspect.
3. **Fix the cause** in code or upstream.
4. **Repair the data:** backfill affected partitions and every downstream dataset, found through [lineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md).
5. **Verify** with reconciliation against a trusted source before announcing resolution.
6. **Postmortem**, blameless, with action items that add a test or monitor so the same class of failure is caught earlier; Google's SRE book chapter on postmortem culture is the standard reference.

"Reduce heroism" is the manifesto's name for the anti-pattern this replaces: one engineer who knows how to hand-fix the pipeline at 2 a.m.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1) on synthetic logs.

### Example 1: DORA metrics from a deployment log

```sql
CREATE TABLE deploys AS SELECT * FROM (VALUES
  ('d1', TIMESTAMP '2026-03-02 09:00', TIMESTAMP '2026-03-02 15:00', false, NULL, false),
  ('d2', TIMESTAMP '2026-03-03 10:00', TIMESTAMP '2026-03-05 11:00', true,  TIMESTAMP '2026-03-05 13:30', false),
  ('d3', TIMESTAMP '2026-03-05 12:00', TIMESTAMP '2026-03-05 13:30', false, NULL, true),
  ('d4', TIMESTAMP '2026-03-09 08:00', TIMESTAMP '2026-03-10 09:00', false, NULL, false),
  ('d5', TIMESTAMP '2026-03-11 14:00', TIMESTAMP '2026-03-11 16:00', false, NULL, false),
  ('d6', TIMESTAMP '2026-03-12 09:00', TIMESTAMP '2026-03-16 10:00', true,  TIMESTAMP '2026-03-16 18:00', false),
  ('d7', TIMESTAMP '2026-03-16 15:00', TIMESTAMP '2026-03-16 18:00', false, NULL, true),
  ('d8', TIMESTAMP '2026-03-18 11:00', TIMESTAMP '2026-03-18 12:00', false, NULL, false)
) AS t(deploy_id, first_commit_ts, deployed_ts, failed, recovered_ts, unplanned_fix);

SELECT
  count(*) AS deploys,
  round(count(*) / (date_diff('day', min(deployed_ts), max(deployed_ts)) / 7.0), 1) AS deploys_per_week,
  round(median(date_diff('minute', first_commit_ts, deployed_ts)) / 60.0, 1) AS median_lead_time_h,
  round(100.0 * count(*) FILTER (failed) / count(*), 1) AS change_fail_pct,
  round(median(date_diff('minute', deployed_ts, recovered_ts)) FILTER (failed) / 60.0, 1) AS median_recovery_h,
  round(100.0 * count(*) FILTER (unplanned_fix) / count(*), 1) AS rework_pct
FROM deploys;
```

| deploys | deploys_per_week | median_lead_time_h | change_fail_pct | median_recovery_h | rework_pct |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 3.5 | 4.5 | 25.0 | 5.3 | 25.0 |

The eight deploys span 16 days, so 3.5 per week.
Lead times are 1, 1.5, 2, 3, 6, 25, 49 and 97 hours, and the median of 4.5 hides the two changes that waited two and four days; report a high percentile too, because those slow changes are where process problems live.
Two deploys failed (`d2`, `d6`) and were fixed by unplanned deploys `d3` and `d7`, which is why change fail rate and rework rate are both 25%.
`d6` is the data-specific case: its job succeeded but it wrote wrong numbers, so it only counts as failed if incidents are linked to the deploy that caused them.

### Example 2: data downtime and detection source

```sql
CREATE TABLE data_incidents AS SELECT * FROM (VALUES
  ('i1', TIMESTAMP '2026-03-04 06:00', TIMESTAMP '2026-03-04 06:20', TIMESTAMP '2026-03-04 09:00', 'pipeline_test'),
  ('i2', TIMESTAMP '2026-03-07 02:00', TIMESTAMP '2026-03-08 10:00', TIMESTAMP '2026-03-08 16:00', 'consumer_report'),
  ('i3', TIMESTAMP '2026-03-13 05:00', TIMESTAMP '2026-03-13 06:30', TIMESTAMP '2026-03-13 08:00', 'freshness_monitor'),
  ('i4', TIMESTAMP '2026-03-17 09:00', TIMESTAMP '2026-03-17 09:15', TIMESTAMP '2026-03-17 11:15', 'pipeline_test'),
  ('i5', TIMESTAMP '2026-03-18 01:00', TIMESTAMP '2026-03-19 16:00', TIMESTAMP '2026-03-20 12:00', 'consumer_report')
) AS t(incident_id, started_ts, detected_ts, resolved_ts, detected_by);

SELECT detected_by IN ('pipeline_test', 'freshness_monitor') AS caught_before_consumers,
       count(*) AS incidents,
       round(avg(date_diff('minute', started_ts, detected_ts)) / 60.0, 1) AS avg_ttd_h,
       round(avg(date_diff('minute', detected_ts, resolved_ts)) / 60.0, 1) AS avg_ttr_h,
       round(sum(date_diff('minute', started_ts, resolved_ts)) / 60.0, 1) AS data_downtime_h
FROM data_incidents
GROUP BY ALL
ORDER BY caught_before_consumers DESC;
```

| caught_before_consumers | incidents | avg_ttd_h | avg_ttr_h | data_downtime_h |
| :--- | ---: | ---: | ---: | ---: |
| true | 3 | 0.7 | 2.1 | 8.3 |
| false | 2 | 35.5 | 13.0 | 97.0 |

Three of five incidents were caught by tests or monitors, but the two found by consumers account for 97 of the 105.3 hours of data downtime.
Detection time is the difference: 0.7 hours on average when a check fired, 35.5 hours when a person noticed.
Each consumer-reported incident should end with a postmortem action that adds the missing check, which over time moves incidents from the second row to the first.
Resolution also took longer for consumer-found incidents, because by then more downstream data had been built on the bad input and needed repair.

### Example 3: a pure task versus an impure one

```sql
CREATE TABLE raw_events AS SELECT * FROM (VALUES
  (DATE '2026-03-01', 'u1', 3), (DATE '2026-03-01', 'u2', 5),
  (DATE '2026-03-02', 'u1', 4)) t(ds, user_id, clicks);

-- impure task: appends, so a retry double counts
CREATE TABLE daily_clicks_append (ds DATE, clicks BIGINT);
INSERT INTO daily_clicks_append SELECT ds, sum(clicks) FROM raw_events WHERE ds = DATE '2026-03-01' GROUP BY ds;
INSERT INTO daily_clicks_append SELECT ds, sum(clicks) FROM raw_events WHERE ds = DATE '2026-03-01' GROUP BY ds; -- retry

-- pure task: replaces exactly its own partition, so a retry is a no-op
CREATE TABLE daily_clicks (ds DATE, clicks BIGINT);
BEGIN;
DELETE FROM daily_clicks WHERE ds = DATE '2026-03-01';
INSERT INTO daily_clicks SELECT ds, sum(clicks) FROM raw_events WHERE ds = DATE '2026-03-01' GROUP BY ds;
COMMIT;
-- the same transaction run a second time, as a retry would

SELECT 'append' AS task, ds, sum(clicks) AS clicks, count(*) AS rows FROM daily_clicks_append GROUP BY ds
UNION ALL
SELECT 'overwrite partition', ds, sum(clicks), count(*) FROM daily_clicks GROUP BY ds
ORDER BY task;
```

| task | ds | clicks | rows |
| :--- | :--- | ---: | ---: |
| append | 2026-03-01 | 16 | 2 |
| overwrite partition | 2026-03-01 | 8 | 1 |

The appending task reports 16 clicks for a day that had 8, because the orchestrator's retry ran it twice.
The pure task owns the partition `ds = 2026-03-01`, so running it once or ten times leaves the same 8.
The task takes `ds` as a parameter rather than computing "yesterday" from the clock, which is what lets a backfill run it for any past date.
In a lakehouse, the same idea is `INSERT OVERWRITE ... PARTITION` or a table format's dynamic partition overwrite, which replaces the partition atomically instead of with a delete and insert.

## Pitfalls

- Adopting DataOps tools (an orchestrator, a CI service) without changing the practices: manual deploys, no tests, no on-call.
- Counting only failed jobs as failed changes, so deploys that silently corrupt data look healthy in delivery metrics.
- Treating data tests as warnings that log and continue instead of gates that stop publication.
- Appending in tasks that orchestrators will retry, and calling the double counts "rare".
- Computing the partition date from the wall clock inside the task, which breaks backfills and makes reruns non-reproducible.
- Deleting raw data after loading it, which removes the ability to recompute anything.
- Closing a data incident when the code is fixed, before the affected partitions and downstream tables are repaired.
- Using DORA metrics to rank individuals or teams; DORA's guide says they are for improving one application's delivery over time, not for competing with other teams.
- Relying on one engineer's knowledge to fix recurring failures instead of encoding the fix as a test, monitor or runbook.

## Interview questions

> [!question]- ops-dataops-definition | What is DataOps, and what does it add to DevOps?
> DevOps practices (version control, CI/CD, automation, shared operations) applied to data, plus lean quality control of the data itself.
> The addition is testing and monitoring every batch in production, because data changes without any deploy.

> [!question]- ops-dataops-two-change-sources | Why do data teams need data reliability metrics in addition to DORA metrics?
> Pipelines break when input data changes, not only when code is deployed.
> DORA measures delivery of code changes; incidents, time to detect, time to resolve and data downtime measure the data.

> [!question]- ops-dataops-change-failure | A dbt deploy runs green but doubles a revenue metric. Does it count toward change fail rate?
> Yes; it required intervention after deployment.
> Link data incidents to the deploys that caused them, or change fail rate only counts crashes.

> [!question]- ops-dataops-pure-task | What makes a batch task pure in functional data engineering?
> Its output depends only on its declared inputs and parameters such as the logical date, and it overwrites exactly the partition it owns.
> Reruns then give the same result, so retries and backfills are safe.

> [!question]- ops-dataops-persistent-staging | Why keep a persistent immutable staging area?
> With pure tasks, any downstream table can be recomputed from raw data.
> Deleting raw after loading removes that option, so bugs in transformations become permanent.

> [!question]- ops-dataops-append-retry | Why is an appending task dangerous under an orchestrator?
> Orchestrators retry failed or timed-out tasks, and each retry appends again.
> Overwriting the task's partition makes retries idempotent.

> [!question]- ops-dataops-caught-before-consumers | Which single metric best shows whether data quality controls are working?
> The share of incidents detected by tests and monitors rather than reported by consumers.
> Consumer-found incidents have much longer detection times and account for most data downtime.

> [!question]- ops-dataops-incident-difference | How does a data incident differ from a service incident when it comes to recovery?
> Fixing the code does not fix data already written; wrong partitions and everything derived from them stay wrong.
> Recovery includes containment, backfilling affected partitions through lineage, and reconciliation before closing.

## Further reading

- [The DataOps Manifesto](https://dataopsmanifesto.org/en/) - the 18 principles plus one.
- DORA, [software delivery performance metrics](https://dora.dev/guides/dora-metrics/) - current definitions of the five metrics.
- Maxime Beauchemin, "Functional Data Engineering: a modern paradigm for batch data processing", 2018.
- Nicole Forsgren, Jez Humble and Gene Kim, *Accelerate* (IT Revolution, 2018) - the research behind the delivery metrics.
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), ch. 2 - DataOps as an undercurrent of the lifecycle.
- Betsy Beyer et al., *Site Reliability Engineering* (O'Reilly, 2016), ch. 15 - postmortem culture.
- [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) - the monitoring half of the loop.

## Related in the library

- [Developer Productivity Metrics: DORA, SPACE and GSM](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/09-Engineering-Systems-at-Scale/Developer-Productivity-Metrics-DORA-SPACE-and-GSM.md) - DORA and SPACE research, measurement and anti-patterns.
