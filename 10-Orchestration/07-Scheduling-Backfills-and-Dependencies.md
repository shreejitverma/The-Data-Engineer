---
type: concept
track: [pipelines, platform, analytics]
tier: core
status: solid
prereqs: [airflow-dag-authoring, backfills-and-reprocessing]
est_hours: 2
aliases: [Logical date, Data interval, Timetables, Cross-DAG dependencies, Deadline alerts, Pipeline SLA]
sources: [Apache Airflow 3.4 documentation - Upgrading to Airflow 3 https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html, Apache Airflow documentation - Backfill https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html, Apache Airflow documentation - Deadline Alerts https://airflow.apache.org/docs/apache-airflow/stable/howto/deadline-alerts.html, Apache Airflow documentation - Asset-aware scheduling https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html, Dagster documentation - Declarative Automation https://dagster.io/docs/guides/automate/declarative-automation, Examples run on Apache Airflow 3.4.0]
---

# Scheduling, Backfills and Dependencies

## TL;DR

- A scheduled run has a logical date and usually a data interval; the interval, not the wall-clock time the run starts, defines which data it owns, and confusing the two is the classic off-by-one-period bug.
- In Airflow 3 a plain cron string creates a `CronTriggerTimetable` whose interval has zero length, while `CronDataIntervalTimetable` gives each run the period that just ended; choose explicitly and template on the interval.
- Cross-DAG and cross-team dependencies should be expressed on data (assets, partitions, freshness) rather than on another team's schedule; time offsets and external-task sensors break whenever someone else changes a schedule.
- Backfills are bounded loops over runs: set run-level concurrency, protect shared systems with pools, choose which existing runs to redo, and reconcile afterwards.
- A pipeline SLA is a deadline on data, not on a task: measure when data became available against when consumers need it, and alert early; Airflow 3 replaced SLA misses with Deadline Alerts (experimental since 3.1).

## Learning objectives

- Explain logical dates, data intervals, run types and their semantics in Airflow 3.
- Manage cross-DAG and cross-team dependencies.
- Run safe backfills with bounded concurrency.
- Define and monitor pipeline SLAs and deadlines.

## Core concepts

### Logical date versus run time

A daily pipeline that runs at 02:00 on 2 March usually processes 1 March.
Orchestrators therefore separate three times:

- **Run after (trigger time):** when the run may start, 2026-03-02 02:00.
- **Data interval:** the period whose data the run owns, [2026-03-01 02:00, 2026-03-02 02:00).
- **Logical date:** a label for the run; for interval timetables it is the start of the interval, 2026-03-01 02:00.

The naming history explains much confusion: Airflow 1 called the logical date `execution_date` even though execution happened one interval later, Airflow 2 renamed it `logical_date` while keeping the old name as a deprecated alias, and Airflow 3 removed `execution_date` from the context entirely.
The rule that survives every version: a task's scope is its data interval, read from the context, and never `datetime.now()`.

### Timetables in Airflow 3, with real output

Three timetables were asked for their first two runs from 2026-03-01 on Airflow 3.4.0:

```python
tables = {
    "CronDataIntervalTimetable('0 2 * * *')": CronDataIntervalTimetable("0 2 * * *", timezone=UTC),
    "CronTriggerTimetable('0 2 * * *')": CronTriggerTimetable("0 2 * * *", timezone=UTC),
    "CronTriggerTimetable('0 2 * * *', interval=1 day)": CronTriggerTimetable("0 2 * * *", timezone=UTC, interval=timedelta(days=1)),
}
# for each: tt.next_dagrun_info(last_automated_data_interval=last, restriction=TimeRestriction(earliest=start, latest=None, catchup=True))
```

```text
CronDataIntervalTimetable('0 2 * * *')
  logical_date=2026-03-01 02:00  interval=[03-01 02:00, 03-02 02:00)  runs_after=03-02 02:00
  logical_date=2026-03-02 02:00  interval=[03-02 02:00, 03-03 02:00)  runs_after=03-03 02:00
CronTriggerTimetable('0 2 * * *')
  logical_date=2026-03-01 02:00  interval=[03-01 02:00, 03-01 02:00)  runs_after=03-01 02:00
  logical_date=2026-03-02 02:00  interval=[03-02 02:00, 03-02 02:00)  runs_after=03-02 02:00
CronTriggerTimetable('0 2 * * *', interval=1 day)
  logical_date=2026-02-28 02:00  interval=[02-28 02:00, 03-01 02:00)  runs_after=03-01 02:00
  logical_date=2026-03-01 02:00  interval=[03-01 02:00, 03-02 02:00)  runs_after=03-02 02:00
```

What the output shows:

- `CronDataIntervalTimetable` is the Airflow 2 behavior: the run for interval [03-01, 03-02) is labeled 03-01 and runs after the interval closes, on 03-02.
- `CronTriggerTimetable` without an interval fires at each cron time with a zero-length interval; it is the Airflow 3 default for cron strings (`[scheduler] create_cron_data_intervals = False`) and suits jobs that are about "now", not about a period.
- `CronTriggerTimetable` with `interval=1 day` fires at the cron time and owns the day that just ended, so the run at 03-01 02:00 covers [02-28 02:00, 03-01 02:00).

Pick the one whose interval matches the data, then bound queries with `data_interval_start` and `data_interval_end`.
Manual runs add one more twist covered in [Airflow DAG Authoring](03-Airflow-DAG-Authoring.md): they keep the requested logical date and infer the last complete interval ending at it, so `ds` and `data_interval_start` disagree.
Asset-triggered runs have no data interval at all and take their scope from the triggering events.

### Time zones and daylight saving time

Schedules should be in UTC unless the business deadline is local.
When it is local, give the timetable a time zone and know what happens on transition days.
A `CronTriggerTimetable("30 2 * * *", timezone="Europe/Berlin")` on Airflow 3.4.0 around the 2026 spring transition:

```text
local=2026-03-27 02:30 CET  utc=2026-03-27 01:30
local=2026-03-28 02:30 CET  utc=2026-03-28 01:30
local=2026-03-29 03:30 CEST  utc=2026-03-29 01:30
local=2026-03-30 02:30 CEST  utc=2026-03-30 00:30
```

On 29 March 02:30 does not exist in Berlin, and the run happened once at 03:30 local; from the next day, the same local time is an hour earlier in UTC.
Daily partitions keyed by local date therefore have 23 and 25 hour days twice a year, which matters for any per-hour metric; [Dates, Times and Time Zones in SQL](../02-SQL/09-Dates-Times-and-Time-Zones-in-SQL.md) covers the data side.

### Missed runs and catchup

If the scheduler is down or a DAG is paused for three days, what happens to the missed intervals?
With `catchup=False` (the Airflow 3 default) the scheduler creates only the most recent interval; with `catchup=True` it creates every missed interval in order, subject to `max_active_runs`.
The general theory of overlap prevention and missed-run policies for cron-like schedulers is owned by The-Distinguished-Engineer and linked below.
For data pipelines the choice follows the data: catch up when each interval's output must exist (daily partitions of a fact table); skip when only the latest state matters (a snapshot of current inventory).
Prevent overlapping runs of the same DAG with `max_active_runs=1` when runs share state, for example when each run reads the previous run's output.

### Cross-DAG and cross-team dependencies

Most real dependencies cross DAG boundaries: the finance mart needs the orders fact owned by another team.
Options, from most to least robust:

| Mechanism | How it works | Failure mode |
| :--- | :--- | :--- |
| Assets (Airflow) or asset dependencies (Dagster) | Producer declares an output; consumer schedules on it | Consumer must take scope from asset events, not from a time interval |
| Partition-aware assets | Consumer partition waits for the matching upstream partition | Needs consistent partitioning across teams |
| Freshness checks in the consumer | Consumer starts on time but first asserts upstream `max(loaded_at)` is recent enough | Delayed rather than wrong, plus an alert |
| `ExternalTaskSensor` | Consumer waits for a specific task in another DAG at a matching logical date | Breaks when either schedule changes; occupies slots unless deferrable |
| Fixed time offset | Consumer runs two hours after producer | Silent wrong data whenever the producer is late |

The deeper fix is organizational: the producer publishes a contract (schema, freshness, completeness signal) and the consumer depends on the contract, see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).
Within one orchestrator, assets make the contract executable; across orchestrators or companies, a completion marker (a manifest, a `_SUCCESS` file, a row in a control table, an asset event pushed through an API) does the same job.

### Running safe backfills

[Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) owns the method (idempotent partitions, shadow tables, reconciliation).
In the orchestrator the job is to bound and track the runs.
Airflow 3 backfills are created through the UI, the REST API or the CLI and executed by the scheduler like other runs:

```bash
airflow backfill create --dag-id orders_daily_pipeline \
    --from-date 2026-01-01 --to-date 2026-03-31 \
    --reprocess-behavior failed \
    --max-active-runs 6 \
    --dry-run
```

Shown for illustration; the flags are those printed by `airflow backfill create --help` on 3.4.0.

- `--dry-run` prints the logical dates the backfill would create; always run it first.
- `--reprocess-behavior` chooses what happens to intervals that already have runs: `none` (default) creates only missing runs, `failed` also redoes failed ones, `completed` redoes everything; runs still queued or running are never duplicated.
- `--max-active-runs` bounds concurrency within the backfill, independently of the DAG's own `max_active_runs`; the scheduler does not otherwise deprioritize backfill tasks, so use pools and priority weights to protect production runs.
- `--run-backwards` processes the latest intervals first (not supported with `depends_on_past`).
- `--run-on-latest-version` (experimental) chooses whether backfill runs use the latest bundle version; the default for backfills is the latest version.

Budget the duration before starting: 90 daily runs of 25 minutes at 6 concurrent runs take $\lceil 90/6 \rceil \times 25 = 375$ minutes, about 6.3 hours, if nothing else competes for the same pool.
In Dagster the equivalent is a partition-range backfill, launched as one run per partition or as a single run for assets with a single-run backfill policy, see [Dagster and Asset Based Orchestration](05-Dagster-and-Asset-Based-Orchestration.md).

### SLAs, deadlines and freshness

A pipeline SLA is a promise about data: "the orders mart for day D is complete by 06:00 on D+1".
Measure it on the data, as availability time versus deadline, not on task durations; a task can finish on time and publish incomplete data.
SLIs, SLOs and incident handling for data products are owned by [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md); the orchestration side is how to get early warning.

Airflow 3 removed the old `sla` parameter and SLA-miss callbacks.
Their replacement is Deadline Alerts, new in 3.1 and documented as experimental: a DAG declares a `DeadlineAlert` with a reference point, an interval and a callback.
References include `DAGRUN_QUEUED_AT`, `DAGRUN_LOGICAL_DATE`, `FIXED_DATETIME` and `AVERAGE_RUNTIME`; callbacks are `AsyncCallback` (runs in the triggerer) or, since 3.2, `SyncCallback` (runs on the executor).
This DAG fragment was parsed on Airflow 3.4.0:

```python
from datetime import timedelta

from airflow.sdk import AsyncCallback, DeadlineAlert, DeadlineReference, dag


async def notify_late(**kwargs) -> None:  # runs in the triggerer when the deadline is missed
    print("orders_wap missed its deadline", kwargs)


@dag(
    schedule="0 3 * * *",
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=2),
        callback=AsyncCallback(notify_late, kwargs={"channel": "#data-oncall"}),
    ),
    # start_date, default_args and tasks omitted
)
def orders_wap(): ...
```

Use a `timedelta` for `interval`: Airflow 3.4 deprecated numeric intervals and validates callbacks at parse time.
Because the feature is experimental, pair it with an independent freshness check on the published table (Dagster freshness policies, a data observability tool, or a scheduled query), which also catches the case where the DAG never started.
Set alerts with headroom: if the business deadline is 06:00 and recovery takes an hour, alert at 04:30.
Duration estimates should use observed distributions rather than averages; The-Quant-Prep's EOD batch note shows why plans built from expected task durations are systematically optimistic.

## Worked examples

### Example 1: diagnosing an off-by-one-day report

A team migrates a DAG from Airflow 2 to 3 without changes.
Its SQL filters `WHERE event_ts >= '{{ data_interval_start }}' AND event_ts < '{{ data_interval_end }}'` and the schedule is `"0 2 * * *"`.
After the upgrade the report is empty every day.
The timetable output above explains it: the cron string now creates a `CronTriggerTimetable` whose interval is zero length, so the filter selects nothing.
Two fixes: declare `schedule=CronTriggerTimetable("0 2 * * *", timezone="UTC", interval=timedelta(days=1))` so each run owns the day that just ended, or set `create_cron_data_intervals = True` to restore the Airflow 2 timetable deployment-wide.
The first is explicit and local to the DAG, which is better for a mixed estate.

### Example 2: a cross-team dependency done three ways

Finance's mart needs Sales' `fct_orders` for day D.

1. Time offset: the mart runs at 05:00 because Sales "usually finishes by 04:00"; on a day Sales finishes at 05:30 the mart publishes partial revenue and nobody is alerted.
2. `ExternalTaskSensor` on Sales' final task for the same logical date: correct until Sales moves its schedule to 01:30, after which logical dates no longer match and the sensor waits until it times out.
3. Asset dependency: Sales' publish task declares `fct_orders` as an outlet; Finance schedules on it and recomputes the event dates the triggering run covered.
   Finance also adds a Deadline Alert at 04:30 so a late upstream pages someone before 06:00.

Only the third survives schedule changes on either side.

### Example 3: sizing a quarter's backfill against a shared pool

The `orders_daily_pipeline` must be rerun for Q1 2026 after a fix: 90 runs, each with a 20-minute extraction that uses the `source_db` pool (8 slots) and a 5-minute transform.
Production DAGs use 4 of those slots between 01:00 and 04:00.
With `--max-active-runs 6` the backfill alone would want 6 pool slots, but between 01:00 and 04:00 only 4 are free, so its effective concurrency is 4 in that window and 6 at other times.
Starting it at 08:00 gives about $\lceil 90/6 \rceil \times 25 = 375$ minutes, finishing around 14:15 if no slot contention arises; starting at 01:00 would stretch the first three hours and compete with production.
The dry run confirms the 90 logical dates before anything is created.

## Pitfalls

- Filtering by `ds` or `datetime.now()` instead of the data interval.
- Upgrading to Airflow 3 without checking which timetable cron strings now produce.
- Local-time schedules without considering daylight saving transitions and 23 or 25 hour days.
- Turning on catchup for a DAG with a distant `start_date`.
- Cross-team dependencies on time offsets or on another team's schedule.
- `ExternalTaskSensor` in poke mode waiting for hours.
- Backfills with no concurrency limit, competing with production for pools and warehouse capacity.
- SLAs defined on task durations instead of data availability.
- Relying only on in-orchestrator deadline alerts, which cannot fire for a DAG that never started.

## Interview questions

> [!question]- orch-sched-logical-date | For a daily interval schedule at 02:00, which data does the run that starts on 2 March process, and what is its logical date?
> It processes the interval [1 March 02:00, 2 March 02:00) and its logical date is 1 March 02:00, the start of the interval.
> The run starts after the interval closes.

> [!question]- orch-sched-cron-trigger | What is the difference between CronDataIntervalTimetable and CronTriggerTimetable in Airflow 3?
> `CronDataIntervalTimetable` gives each run the period between cron ticks and runs after it closes.
> `CronTriggerTimetable` fires at each tick with a zero-length interval unless an `interval` is given, and is the Airflow 3 default for cron strings.

> [!question]- orch-sched-cross-team | How should one team's pipeline depend on another team's table?
> On the data, not the schedule: schedule on an asset or partition the producer publishes, or check upstream freshness before running.
> Time offsets and external-task sensors break when either schedule changes.

> [!question]- orch-sched-backfill-flags | Which Airflow 3 backfill options bound and scope a backfill?
> `--from-date` and `--to-date` scope it, `--reprocess-behavior` decides which existing runs are redone, and `--max-active-runs` bounds concurrency; `--dry-run` lists the dates first.
> Pools and priority weights protect production, since backfill tasks are not deprioritized.

> [!question]- orch-sched-sla | What replaced SLA misses in Airflow 3, and why is it not enough on its own?
> Deadline Alerts, experimental since 3.1, which fire a callback when a run exceeds an interval from a reference such as queue time.
> They cannot fire for a run that never started, so pair them with an independent freshness check on the published data.

> [!question]- orch-sched-dst | What happens to a daily 02:30 Europe/Berlin schedule on the spring DST change?
> 02:30 local does not exist that day, and Airflow 3.4 ran it once at 03:30 local, still 01:30 UTC.
> From the next day the same local time is an hour earlier in UTC, and local-date partitions have a 23-hour day.

> [!question]- orch-sched-catchup-choice | When should a DAG catch up missed intervals?
> When every interval's output must exist, such as daily partitions of a fact table.
> When only the latest state matters, such as a current-inventory snapshot, skip missed intervals.

## Further reading

- Apache Airflow documentation, [Upgrading to Airflow 3](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html) - timetable and catchup default changes.
- Apache Airflow documentation, [Backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html) and [Deadline Alerts](https://airflow.apache.org/docs/apache-airflow/stable/howto/deadline-alerts.html).
- Apache Airflow documentation, [Asset-aware scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html) - cross-DAG dependencies on data.
- [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) - the data side of every backfill.

## Related in the library

- [The-Distinguished-Engineer: Overlap Prevention and Missed Runs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/15-Concurrency-and-Scheduling/Overlap-Prevention-and-Missed-Runs.md) - overlap policies, locks and missed-run catch-up semantics across schedulers.
- [The-Quant-Prep: EOD Risk Batch](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/13-EOD-Risk-Batch.md) - applied in finance: deadline SLAs, PERT duration bias and late-trade reruns.
