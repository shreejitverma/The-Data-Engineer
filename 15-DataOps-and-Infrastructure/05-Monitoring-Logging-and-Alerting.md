---
type: concept
track: [platform, pipelines]
tier: core
status: solid
prereqs: [dataops-principles]
est_hours: 2
aliases: [Pipeline monitoring, Pipeline observability, Data pipeline alerting]
sources: [Prometheus documentation - Instrumentation best practices https://prometheus.io/docs/practices/instrumentation/, Prometheus documentation - When to use the Pushgateway https://prometheus.io/docs/practices/pushing/, Prometheus Pushgateway README - not an aggregator or distributed counter https://github.com/prometheus/pushgateway/blob/master/README.md, Prometheus documentation - Unit testing for rules https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/, Prometheus documentation - Alertmanager inhibition https://prometheus.io/docs/alerting/latest/alertmanager/, OpenTelemetry documentation - Traces https://opentelemetry.io/docs/concepts/signals/traces/, Beyer et al. - Site Reliability Engineering ch. 6 Monitoring Distributed Systems, Examples executed with prometheus_client 0.26.0 and promtool 3.16.0 and DuckDB v2.0.1]
---

# Monitoring, Logging and Alerting

## TL;DR

- Monitor pipelines by what consumers experience: data freshness, completeness and correctness of published datasets, then by the run-level signals that explain them (status, duration, rows in and out, rejects, cost).
- Alert on data age, not job status: a freshness alert on the watermark fires whether the job failed, hung, was never scheduled or succeeded on empty input.
- Batch jobs are short-lived, so expose results as timestamps and last-run values that outlive the run (gauges pushed to a Pushgateway, or rows in a run log), never as "is it running now" gauges; the Pushgateway caches the last push instead of summing runs, so cumulative counters belong in long-lived scraped processes.
- Logs are structured JSON with `run_id`, `dataset`, `partition` and `git_sha` on every line, so a bad number can be traced to the run, code and input that produced it.
- Alert rules are code: test them with `promtool test rules`, attach a runbook, route to the owner, and inhibit downstream alerts when the upstream cause is already firing.
- Track cost per run and per million rows beside health, because a regression that triples cost is an incident even when every row is correct.

## Learning objectives

- Emit metrics, structured logs and traces from pipelines, choosing the right signal for each question.
- Use Prometheus and Grafana for pipeline monitoring, including batch-job patterns.
- Design actionable alerts and on-call runbooks, and test alert rules before deploying them.
- Monitor cost alongside health.

## Core concepts

### What is different about monitoring pipelines

Service monitoring centres on requests: rate, errors and duration (RED) for services and utilization, saturation and errors (USE) for resources, with SLOs and burn-rate alerts on top.
Those are covered in The Distinguished Engineer's [RED and USE Metrics and OpenTelemetry HTTP Semantic Conventions](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/RED-and-USE-Metrics-and-OpenTelemetry-HTTP-Semantic-Conventions.md) and [SLIs, SLOs, Error Budgets and Multi-Window Burn-Rate Alerting](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/SLIs-SLOs-Error-Budgets-and-Multi-Window-Burn-Rate-Alerting.md).
Pipelines need a different vocabulary, for three reasons:

- **The product is a dataset, not a response.**
  A consumer does not see a request fail; they see yesterday's numbers, or today's numbers missing a region.
- **Work is periodic and short-lived.**
  A nightly job exists for twenty minutes; a scraper polling every 30 seconds sees it briefly or not at all.
- **Success does not mean correct.**
  The most damaging failures are green runs that wrote wrong or partial data.

So pipeline monitoring has two layers.
The **data layer** describes the published dataset: freshness, volume, schema and quality, owned in depth by [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) and [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md).
The **run layer**, the subject of this note, describes the jobs that produce it, and explains data-layer symptoms.

```mermaid
flowchart LR
    subgraph Job[Pipeline run]
        T1[Extract] --> T2[Transform] --> T3[Validate] --> T4[Publish]
    end
    Job -->|timestamps and last-run values| PG[Pushgateway or run log table]
    Job -->|JSON logs with run_id| LOGS[Log store]
    Job -->|spans per task| TR[Trace backend]
    Job -->|lineage events| OL[OpenLineage]
    PG --> PROM[Prometheus]
    PROM --> RULES[Tested alert rules]
    RULES --> AM[Alertmanager: route, group, inhibit]
    AM --> ONCALL[Owner on-call with runbook]
    PROM --> GRAF[Grafana dashboards]
    LOGS --> GRAF
    WH[(Warehouse billing and query history)] --> COST[Cost per run and per million rows]
    COST --> GRAF
```

### The pipeline metrics that matter

| Signal | Metric shape | Question it answers |
| :--- | :--- | :--- |
| Data watermark | Gauge: max event time in the published data, as a Unix timestamp | How old is the data consumers see? |
| Last success | Gauge: Unix time of the last successful run | When did the job last finish correctly? |
| Run duration | Histogram per pipeline | Is it getting slower; will it miss its deadline? |
| Rows by stage | Counter labelled `stage` = read, rejected, written | Did volume drop; did rejects spike? |
| Consumer lag (streaming) | Gauge: records or seconds behind per consumer group or partition | Is the stream job keeping up? See [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Checkpoint duration and failures (streaming) | Histogram and counter | Is state growing or storage struggling? |
| Retries and task failures | Counter by task | Is a flaky dependency hiding behind retries? |
| Cost | Counter in currency or credits per pipeline | What does each run cost, and is it drifting? |

Two design rules follow from the batch-job problem.
First, express state as **timestamps**, not booleans: `last_success_timestamp_seconds` lets an alert compute "how long since" at any time, while a `job_succeeded` gauge is meaningless between runs.
Second, keep **labels low-cardinality**: `pipeline`, `dataset`, `stage` and `tier` are fine, while `run_id`, `partition` or `customer_id` as labels create a new time series per run and eventually overload Prometheus; put those in logs.
Prometheus's instrumentation guide makes the same point for any label with unbounded values.

### Getting batch metrics into Prometheus

Prometheus pulls metrics by scraping, which suits long-running services.
For batch jobs there are three patterns:

- **Pushgateway.**
  The job pushes its final metrics before exiting, and Prometheus scrapes the gateway.
  Prometheus documents this for service-level batch jobs, those not tied to a particular machine, and warns that the gateway never forgets a series unless deleted, so push stable series such as last-success timestamps rather than per-run ones.
  The gateway is a metrics cache, not an aggregator: each push replaces the cached values for its grouping key, so a counter or histogram created fresh in every run shows only the last run, and `increase()` or `rate()` over it measures the difference between two runs rather than either run.
  Push last-run row counts, duration and cost as gauges, and keep counters and histograms in long-lived processes that are scraped directly.
- **Long-running workers.**
  Streaming jobs and orchestrator components (Airflow, Dagster, Flink) run long enough to be scraped directly, and most expose Prometheus or OpenTelemetry metrics.
- **Run log table.**
  The job writes one row per run (status, timings, row counts, cost) to a table, and dashboards or SQL checks read it.
  This is often the most useful store because it supports history, joins and ad hoc questions, as Example 4 shows.

### Structured logs

Logs answer "what happened in this run" after metrics have said "something is wrong".
For pipelines that means every line is a JSON object carrying the identifiers that connect it to everything else: `run_id`, `pipeline`, `dataset`, `partition` or logical date, `git_sha`, and the task name.
Log decisions, not just errors: rows rejected with the reason and a few sample keys, schema changes detected, partitions skipped, retries taken.
Never log full rows or PII, and keep per-row logging out of hot loops; aggregate and log counts.
General structured logging practice, including canonical log lines, is in [Structured Logging with structlog and Stripe Canonical Log Lines](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/Structured-Logging-with-Structlog-and-Stripe-Canonical-Log-Lines.md).

### Traces and lineage

A trace with one span per task (and child spans per query or file batch) shows where a run spent its time and which dependency was slow, and propagating the trace context into warehouse query tags or job names connects the warehouse's own query history to the run.
OpenTelemetry provides the API and exporters for this.
Lineage events are the complementary signal: they record which datasets a run read and wrote, which is what impact analysis during an incident needs; see [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md).

### Designing alerts people act on

An alert should mean "a human must do something now or a consumer will be hurt".
For pipelines that leads to a short list of paging alerts and a longer list of tickets:

- **Page on symptoms consumers feel:** a tier-one dataset is staler than its SLA, a publish was blocked by a failed quality gate, a streaming job's lag is growing past its freshness SLO.
- **Ticket on causes and trends:** a run took twice its median, rejects crossed 1%, cost per run doubled, retries are rising.
- **Alert on absence:** if the metrics themselves disappear, a freshness rule has nothing to evaluate; Prometheus `absent()` catches a pipeline that was deleted, renamed or never deployed.
- **Use `for:` to absorb noise**, so one late scrape does not page anyone.
- **Inhibit downstream alerts** when an upstream alert is firing: when the raw ingestion is stale, every downstream dataset is stale too, and one page with the root cause beats twenty; Alertmanager's inhibition rules express this.
- **Route by ownership**, with `team` or `owner` labels from the pipeline's metadata, so the page reaches someone who can fix it.
- **Every alert links a runbook**: what it means, how to confirm, how to mitigate, who to escalate to; [Runbooks as Tested Scripts](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/20-Observability-and-Incident-Response/Runbooks-as-Tested-Scripts.md) covers making them executable.

Alert rules are code with the same failure modes as code: wrong thresholds, wrong labels, expressions that never fire.
`promtool test rules` evaluates rules against synthetic series and asserts which alerts fire when, so rules get unit tests in CI like any other logic.

### Dashboards

A pipeline dashboard in Grafana answers, top to bottom: is the data fresh (watermark age per dataset against its SLA), did the latest runs succeed (status timeline), is anything trending badly (duration, rows and rejects over 30 days with the median), and what does it cost (cost per run and per million rows).
Link each panel to logs filtered by `pipeline` and the time range, and to the runbook.
Avoid per-run labels in panel queries for the cardinality reasons above; use the run log table for per-run drill-down.

### Cost as a monitored signal

Cost regressions are slow incidents: a changed join, a lost partition filter or a full refresh accidentally left on multiplies spend without failing anything.
Attribute cost to pipelines by tagging compute (warehouse query tags, cluster tags, Kubernetes labels), join billing or query-history data to the run log, and track cost per run and per unit of output.
A cost-per-million-rows metric is robust to growth: volume growth raises total cost but not unit cost, so a unit-cost jump points at a code or plan change.
Cost levers themselves are covered in [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).

## Worked examples

### Example 1: pipeline metrics in Prometheus format

The script registers the run-level metrics from the table above after one daily run and prints the exposition that a long-lived worker or orchestrator exporter would serve to a scrape (prometheus_client 0.26.0).
Counters and the histogram here only make sense in a process that outlives the run; a short-lived job pushing to a Pushgateway would replace them with last-run gauges, because each push overwrites the previous one.

```python
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

registry = CollectorRegistry()
LABELS = ["pipeline", "dataset"]
rows = Counter("pipeline_rows_total", "Rows handled by a pipeline step", LABELS + ["stage"], registry=registry)
duration = Histogram("pipeline_run_duration_seconds", "Wall-clock duration of a run", LABELS,
                     buckets=(60, 300, 900, 1800, 3600, 7200), registry=registry)
last_success = Gauge("pipeline_last_success_timestamp_seconds", "Unix time of the last successful run", LABELS,
                     registry=registry)
watermark = Gauge("pipeline_data_watermark_timestamp_seconds", "Max event time in the published data", LABELS,
                  registry=registry)
cost = Counter("pipeline_cost_usd_total", "Estimated compute cost attributed to the pipeline", LABELS,
               registry=registry)

ids = {"pipeline": "orders_daily", "dataset": "fct_orders"}
rows.labels(**ids, stage="read").inc(1_204_331)
rows.labels(**ids, stage="rejected").inc(1_877)
rows.labels(**ids, stage="written").inc(1_202_454)
duration.labels(**ids).observe(1312.4)
last_success.labels(**ids).set(1772766000)   # 2026-03-06T03:00:00Z
watermark.labels(**ids).set(1772755199)      # 2026-03-05T23:59:59Z
cost.labels(**ids).inc(3.84)
print(generate_latest(registry).decode())
```

Output, with the `_created` timestamp lines the client adds to counters and histograms omitted:

```text
# HELP pipeline_rows_total Rows handled by a pipeline step
# TYPE pipeline_rows_total counter
pipeline_rows_total{dataset="fct_orders",pipeline="orders_daily",stage="read"} 1.204331e+06
pipeline_rows_total{dataset="fct_orders",pipeline="orders_daily",stage="rejected"} 1877.0
pipeline_rows_total{dataset="fct_orders",pipeline="orders_daily",stage="written"} 1.202454e+06
# HELP pipeline_run_duration_seconds Wall-clock duration of a run
# TYPE pipeline_run_duration_seconds histogram
pipeline_run_duration_seconds_bucket{dataset="fct_orders",le="60.0",pipeline="orders_daily"} 0.0
pipeline_run_duration_seconds_bucket{dataset="fct_orders",le="300.0",pipeline="orders_daily"} 0.0
pipeline_run_duration_seconds_bucket{dataset="fct_orders",le="900.0",pipeline="orders_daily"} 0.0
pipeline_run_duration_seconds_bucket{dataset="fct_orders",le="1800.0",pipeline="orders_daily"} 1.0
pipeline_run_duration_seconds_bucket{dataset="fct_orders",le="3600.0",pipeline="orders_daily"} 1.0
pipeline_run_duration_seconds_bucket{dataset="fct_orders",le="7200.0",pipeline="orders_daily"} 1.0
pipeline_run_duration_seconds_bucket{dataset="fct_orders",le="+Inf",pipeline="orders_daily"} 1.0
pipeline_run_duration_seconds_count{dataset="fct_orders",pipeline="orders_daily"} 1.0
pipeline_run_duration_seconds_sum{dataset="fct_orders",pipeline="orders_daily"} 1312.4
# HELP pipeline_last_success_timestamp_seconds Unix time of the last successful run
# TYPE pipeline_last_success_timestamp_seconds gauge
pipeline_last_success_timestamp_seconds{dataset="fct_orders",pipeline="orders_daily"} 1.772766e+09
# HELP pipeline_data_watermark_timestamp_seconds Max event time in the published data
# TYPE pipeline_data_watermark_timestamp_seconds gauge
pipeline_data_watermark_timestamp_seconds{dataset="fct_orders",pipeline="orders_daily"} 1.772755199e+09
# HELP pipeline_cost_usd_total Estimated compute cost attributed to the pipeline
# TYPE pipeline_cost_usd_total counter
pipeline_cost_usd_total{dataset="fct_orders",pipeline="orders_daily"} 3.84
```

The run succeeded at 03:00 but its data ends at 23:59:59 the previous day, so the two timestamps answer different questions: "did the job run" and "how old is the data".
Duration buckets are chosen around the job's real range (minutes to two hours), not the default sub-second buckets designed for HTTP latency.
No label carries `run_id` or `partition`; those go to logs.

### Example 2: structured logs with run identifiers

```python
class JsonFormatter(logging.Formatter):
    def format(self, record):
        doc = {"ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"), "level": record.levelname,
               "event": record.getMessage()}
        doc.update(getattr(record, "ctx", {}))
        return json.dumps(doc, sort_keys=True)

run = {"pipeline": "orders_daily", "dataset": "fct_orders", "partition": "2026-03-05",
       "run_id": str(uuid.UUID(int=42)), "git_sha": "3f9c2e1"}
log.info("extract_finished", extra={"ctx": {**run, "rows_read": 1204331}})
log.warning("rows_rejected", extra={"ctx": {**run, "rows_rejected": 1877, "reason": "null_customer_id",
                                            "sample_keys": [99812, 99907, 100433]}})
```

Output (`TZ=UTC`, timestamps from the actual run):

```text
{"dataset": "fct_orders", "event": "extract_finished", "git_sha": "3f9c2e1", "level": "INFO", "partition": "2026-03-05", "pipeline": "orders_daily", "rows_read": 1204331, "run_id": "00000000-0000-0000-0000-00000000002a", "ts": "2026-12-06T09:34:59+0000"}
{"dataset": "fct_orders", "event": "rows_rejected", "git_sha": "3f9c2e1", "level": "WARNING", "partition": "2026-03-05", "pipeline": "orders_daily", "reason": "null_customer_id", "rows_rejected": 1877, "run_id": "00000000-0000-0000-0000-00000000002a", "sample_keys": [99812, 99907, 100433], "ts": "2026-12-06T09:34:59+0000"}
{"dataset": "fct_orders", "duration_ms": 0, "event": "publish_finished", "git_sha": "3f9c2e1", "level": "INFO", "partition": "2026-03-05", "pipeline": "orders_daily", "rows_written": 1202454, "run_id": "00000000-0000-0000-0000-00000000002a", "ts": "2026-12-06T09:34:59+0000"}
```

The event names are stable identifiers, not sentences, so they can be counted and alerted on.
The reject line carries the reason and a few keys, enough to start an investigation without logging 1,877 rows of customer data.
The same counts appear in the metrics, so a dashboard spike links straight to the run and partition through `run_id`.
`ts` is the time the line was written; the data's own time is in `partition`, and conflating the two is a common source of confusion during backfills.

### Example 3: alert rules with unit tests

```yaml
# pipeline_rules.yml
groups:
  - name: pipeline-freshness
    rules:
      - alert: DatasetStale
        # data age, not job status: fires whether the job failed, hung, or never started
        expr: time() - pipeline_data_watermark_timestamp_seconds{tier="gold"} > 30 * 3600
        for: 15m
        labels:
          severity: page
        annotations:
          summary: "{{ $labels.dataset }} data is {{ $value | humanizeDuration }} old"
          runbook_url: "https://runbooks.example.com/pipelines/dataset-stale"
      - alert: PipelineMetricsMissing
        expr: absent(pipeline_last_success_timestamp_seconds{pipeline="orders_daily"})
        for: 1h
        labels:
          severity: ticket
      - alert: RejectRateHigh
        expr: |
          sum by (pipeline, dataset) (increase(pipeline_rows_total{stage="rejected"}[1d]))
            /
          sum by (pipeline, dataset) (increase(pipeline_rows_total{stage="read"}[1d])) > 0.01
        labels:
          severity: ticket
```

The test simulates a daily dataset whose watermark advances to day 1 at hour 24 and then stops, plus a reject rate that jumps from 0.2% on day 1 to 4% on day 2:

```yaml
# pipeline_rules_test.yml
rule_files: [pipeline_rules.yml]
evaluation_interval: 1m
tests:
  - interval: 1m
    input_series:
      - series: 'pipeline_data_watermark_timestamp_seconds{pipeline="orders_daily",dataset="fct_orders",tier="gold"}'
        values: '0x1439 86400x2000'
      - series: 'pipeline_last_success_timestamp_seconds{pipeline="orders_daily",dataset="fct_orders"}'
        values: '3600x1439 90000x2000'
    alert_rule_test:
      - eval_time: 30h
        alertname: DatasetStale
        exp_alerts: []
      - eval_time: 54h10m
        alertname: DatasetStale
        exp_alerts: []
      - eval_time: 54h20m
        alertname: DatasetStale
        exp_alerts:
          - exp_labels: {severity: page, pipeline: orders_daily, dataset: fct_orders, tier: gold}
            exp_annotations:
              summary: "fct_orders data is 1d 6h 20m 0s old"
              runbook_url: "https://runbooks.example.com/pipelines/dataset-stale"
  - interval: 1h
    input_series:
      - series: 'pipeline_rows_total{pipeline="orders_daily",dataset="fct_orders",stage="read"}'
        values: '0+50000x48'
      - series: 'pipeline_rows_total{pipeline="orders_daily",dataset="fct_orders",stage="rejected"}'
        values: '0+100x24 2400+2000x24'
    alert_rule_test:
      - eval_time: 24h
        alertname: RejectRateHigh
        exp_alerts: []
      - eval_time: 48h
        alertname: RejectRateHigh
        exp_alerts:
          - exp_labels: {severity: ticket, pipeline: orders_daily, dataset: fct_orders}
```

```text
$ promtool check rules pipeline_rules.yml
Checking pipeline_rules.yml
  SUCCESS: 3 rules found

$ promtool test rules pipeline_rules_test.yml
Processing test file: pipeline_rules_test.yml
  SUCCESS
```

The data from day 1 becomes 30 hours old at hour 54, so the alert is pending at 54h10m and firing at 54h20m once the 15-minute `for:` has elapsed, with a summary computed from the real age.
Writing the test exposed a real trap: the first version sampled the series hourly, and at 54h20m the latest sample was 20 minutes old, beyond Prometheus's default 5-minute lookback, so the series was invisible and the alert never fired.
The same thing happens in production when a batch job pushes once and its series goes stale; it is why last-success and watermark metrics must stay exposed between runs (a Pushgateway keeps them) rather than disappear when the job exits.

### Example 4: anomaly checks and unit cost over a run log

A run log table with one row per daily run, queried in the `duckdb` CLI (v2.0.1); each run is compared with the median of the previous seven.

```sql
SELECT ds::DATE AS ds, rows_written, duration_s, cost_usd,
       round(rows_written / median(rows_written) OVER w, 2) AS rows_vs_median,
       round(duration_s / median(duration_s) OVER w, 2) AS duration_vs_median,
       round(cost_usd / (rows_written / 1e6), 2) AS usd_per_million_rows,
       CASE WHEN rows_written < 0.5 * median(rows_written) OVER w THEN 'volume_drop'
            WHEN duration_s > 2 * median(duration_s) OVER w THEN 'slow_run'
            ELSE 'ok' END AS status
FROM runs
WINDOW w AS (ORDER BY ds ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING)
QUALIFY ds >= DATE '2026-03-08'
ORDER BY ds;
```

| ds | rows_written | duration_s | cost_usd | rows_vs_median | duration_vs_median | usd_per_million_rows | status |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| 2026-03-08 | 1205900 | 1259 | 3.50 | 1.01 | 0.94 | 2.9 | ok |
| 2026-03-09 | 1209600 | 1396 | 3.65 | 1.01 | 1.04 | 3.02 | ok |
| 2026-03-10 | 1213300 | 3950 | 9.80 | 1.01 | 2.83 | 8.08 | slow_run |
| 2026-03-11 | 1217000 | 1370 | 3.20 | 1.01 | 0.98 | 2.63 | ok |
| 2026-03-12 | 412000 | 1207 | 3.35 | 0.34 | 0.86 | 8.13 | volume_drop |
| 2026-03-13 | 1184400 | 1344 | 3.50 | 0.98 | 0.98 | 2.96 | ok |
| 2026-03-14 | 1188100 | 1481 | 3.65 | 0.99 | 1.08 | 3.07 | ok |

Both flagged runs "succeeded", so job-status monitoring would show fourteen green days.
On 10 March the run took 2.83 times its median and cost 9.80 instead of about 3.5; on 12 March it finished on time but wrote a third of the usual rows, the signature of a partial upstream extract.
Unit cost flags both: 8.08 and 8.13 dollars per million rows against a normal band near 3, so a unit-cost alert would have caught the expensive run and the partial one with one rule.
The window excludes the current row (`1 PRECEDING`), so an anomaly cannot pull its own baseline toward itself; [Anomaly Detection for Data](../13-Data-Quality-and-Observability/07-Anomaly-Detection-for-Data.md) covers seasonality-aware baselines.

## Pitfalls

- Alerting on job failure only, so hung jobs, unscheduled jobs and green runs with empty input go unnoticed.
- Exposing "currently running" gauges from batch jobs, which no scrape catches and which mean nothing between runs.
- Putting `run_id`, partition dates or entity ids in metric labels, creating unbounded cardinality.
- Letting batch metrics vanish when the job exits, so freshness rules see no data and silently never fire.
- Paging on causes (CPU, retries, a slow task) instead of consumer-facing symptoms, which trains on-call to ignore pages.
- Paging for every downstream dataset when one upstream source is late, instead of inhibiting downstream alerts.
- Alert rules that have never been tested and contain a label typo or a threshold that cannot be reached.
- Alerts without runbooks or owners.
- Logging full rows or PII to explain rejects.
- Tracking total cost only, so volume growth hides unit-cost regressions.

## Interview questions

> [!question]- ops-monitoring-freshness-vs-status | Why alert on data freshness rather than job failure?
> Freshness of the published data catches failed, hung, unscheduled and empty-input runs alike.
> Job status misses everything except a crash.

> [!question]- ops-monitoring-timestamps | Why should a batch job export its last success as a timestamp rather than a success boolean?
> A timestamp lets a rule compute time since success at any moment, including between runs.
> A boolean is meaningless once the job exits and cannot express "late".

> [!question]- ops-monitoring-pushgateway | How do short-lived batch jobs get metrics into Prometheus, and what is the Pushgateway's caveat?
> They push final metrics to a Pushgateway that Prometheus scrapes, or write a run log table.
> The gateway keeps every series until deleted, so push stable series such as last-success timestamps, not per-run ones.
> It is a cache, not an aggregator: each push replaces the last, so push per-run counts as gauges and leave counters to long-lived processes.

> [!question]- ops-monitoring-cardinality | Why not label pipeline metrics with run_id or partition?
> Each new value creates a new time series, so cardinality grows without bound and overloads the metrics backend.
> Put high-cardinality identifiers in logs and run tables.

> [!question]- ops-monitoring-absent | What does absent() protect against in pipeline alerting?
> A pipeline whose metrics no longer exist, because it was deleted, renamed or never deployed.
> Without it, freshness rules have no series to evaluate and never fire.

> [!question]- ops-monitoring-inhibit | Upstream ingestion is late and twenty downstream datasets breach freshness. How should alerting behave?
> Page once for the upstream cause and inhibit the downstream freshness alerts while it fires.
> Alertmanager inhibition rules express that dependency.

> [!question]- ops-monitoring-rule-tests | Why unit-test alert rules, and how?
> Rules are logic that can silently never fire because of a typo, a threshold or staleness.
> `promtool test rules` feeds synthetic series and asserts which alerts fire at which times.

> [!question]- ops-monitoring-unit-cost | Why track cost per million rows instead of only total cost?
> Total cost rises with volume growth, hiding code or plan regressions.
> Unit cost stays flat under growth and jumps when a run becomes inefficient or processes partial input.

> [!question]- ops-monitoring-log-fields | What fields belong on every pipeline log line?
> `run_id`, pipeline, dataset, partition or logical date, task and `git_sha`, plus a stable event name.
> They link a bad number to the run, input and code that produced it.

## Further reading

- Prometheus documentation, [Instrumentation](https://prometheus.io/docs/practices/instrumentation/), [When to use the Pushgateway](https://prometheus.io/docs/practices/pushing/) and [Unit testing for rules](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/).
- Prometheus documentation, [Alertmanager](https://prometheus.io/docs/alerting/latest/alertmanager/) - grouping, routing and inhibition.
- OpenTelemetry documentation, [Traces](https://opentelemetry.io/docs/concepts/signals/traces/).
- Betsy Beyer et al., *Site Reliability Engineering* (O'Reilly, 2016), ch. 6 - symptoms versus causes and alerting philosophy.
- [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) - the data-layer signals this note's run layer explains.

## Related in the library

- [RED and USE Metrics and OpenTelemetry HTTP Semantic Conventions](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/RED-and-USE-Metrics-and-OpenTelemetry-HTTP-Semantic-Conventions.md) - service metrics and Prometheus histograms.
- [Structured Logging with structlog and Stripe Canonical Log Lines](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/Structured-Logging-with-Structlog-and-Stripe-Canonical-Log-Lines.md) - structured logging technique.
- [SLIs, SLOs, Error Budgets and Multi-Window Burn-Rate Alerting](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/SLIs-SLOs-Error-Budgets-and-Multi-Window-Burn-Rate-Alerting.md) - SLO maths and burn-rate alerts.
- [Observability: CloudWatch Metrics, Logs and X-Ray](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_14_Observability_CloudWatch_Metrics_Logs_and_X_Ray.md) - the same signals on AWS's managed stack.
- [Runbooks as Tested Scripts](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/20-Observability-and-Incident-Response/Runbooks-as-Tested-Scripts.md) - executable runbooks.
- [SLOs and Observability](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/SLOs-and-Observability.md) - SLO signals in system design.
- [Metrics Platform design](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/16-Metrics-Platform/design.md) - cardinality and storage of a metrics backend.
