---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-quality-dimensions]
est_hours: 2
aliases: [Data observability, Five pillars of data observability, Data monitoring]
sources: [Snowflake documentation - INFORMATION_SCHEMA TABLES view https://docs.snowflake.com/en/sql-reference/info-schema/tables, Elementary documentation - volume_anomalies https://docs.elementary-data.com/data-tests/anomaly-detection-tests/volume-anomalies, Datadog press release - Datadog acquires Metaplane (April 2025) https://www.datadoghq.com/newsroom/press-releases/datadog-metaplane-aquistion/, Moses and Gavish and Vorwerck - Data Quality Fundamentals (O'Reilly 2022) ch. 1 and ch. 4, OpenLineage documentation https://openlineage.io/docs/, Examples executed on DuckDB v2.0.1]
---

# Data Observability

## TL;DR

- Tests check the failures you predicted; observability watches cheap, always-on signals about every table so you also notice the failures you did not predict.
- The five standard signals are freshness (is it current), volume (is the row count plausible), schema (did the structure change), distribution (did values shift, such as a null rate jumping) and lineage (what is upstream and downstream).
- Most signals come from metadata the platform already has (table row counts, last-modified times, query and job logs, schema snapshots), which is far cheaper than profiling every column with queries.
- An observability alert is only actionable when lineage attaches its blast radius and probable upstream cause; otherwise it is another notification.
- Buy versus build is a trade between coverage and cost: commercial platforms give broad automatic coverage and anomaly models, in-house monitoring gives control and lower spend on the few tables that matter.

## Learning objectives

- Monitor freshness, volume, schema, distribution and lineage, and say what failure each catches.
- Compare observability platforms with in-house monitoring.
- Design metadata collection for observability at reasonable cost.
- Triage incidents from observability signals.

## Core concepts

### Testing versus observability

A data test is an explicit rule written by someone who anticipated a failure: `order_id` is unique.
It is precise and cheap to interpret, but it only covers what someone thought of, and writing rules for every column of thousands of tables does not scale.
Observability inverts the approach: collect a small set of generic signals about every asset continuously, learn what normal looks like, and alert on departures.
It catches the unanticipated failure, such as a partner silently sending half the usual rows, at the cost of statistical alerts that are less precise than rules.
The two are complementary: tests protect the critical invariants of critical tables, observability gives broad, shallow coverage of everything else.
The vocabulary below is the "five pillars" framing popularized by Monte Carlo's founders (Data Quality Fundamentals, O'Reilly 2022); it maps onto the dimensions in [Data Quality Dimensions](01-Data-Quality-Dimensions.md).

### The five signals

| Signal | Question | Typical metric | Cheapest source |
| :--- | :--- | :--- | :--- |
| Freshness | When did this table last receive data, and is that late? | time since last load, or event-time lag | warehouse last-modified metadata, orchestrator run logs |
| Volume | Is the number of rows added plausible? | rows per load or per partition, versus a baseline | table row-count metadata, load job statistics |
| Schema | Did columns or types change? | added, removed or retyped columns | `information_schema` snapshots, DDL logs |
| Distribution | Did the values change shape? | null rate, distinct count, mean, quantiles, category shares | profiling queries on the new partition |
| Lineage | What feeds this table and what reads it? | upstream and downstream assets, column mappings | query logs, SQL parsing, OpenLineage events |

- **Freshness** catches stalled jobs, broken schedules and upstream outages; it is the single most valuable signal because staleness is the most common silent failure.
- **Volume** catches partial loads, duplicated loads and filters gone wrong; a baseline must account for weekly seasonality, which is the subject of [Anomaly Detection for Data](07-Anomaly-Detection-for-Data.md).
- **Schema** catches upstream changes before they become query failures or, worse, silent NULLs; a rename shows up as one removed and one added column.
- **Distribution** catches semantic breakage that leaves row counts and schema intact, such as a field arriving NULL for one platform or amounts switching units.
- **Lineage** is not a failure detector but the context that makes the other four actionable; it lives in [Data Lineage and OpenLineage](06-Data-Lineage-and-OpenLineage.md).

### Metadata collection

The cost of observability is dominated by how signals are collected.

```mermaid
flowchart LR
    subgraph Sources
        WM[Warehouse metadata: row counts, last altered, DDL]
        QL[Query and job history]
        OR[Orchestrator run events]
        OL[OpenLineage events]
        PR[Profiling queries on new partitions]
    end
    WM --> C[Collector]
    QL --> C
    OR --> C
    OL --> C
    PR --> C
    C --> TS[(Metrics history: one row per asset per run)]
    TS --> M[Baselines and monitors]
    M --> A[Alert with lineage context]
    TS --> DB[Dashboards and SLO reports]
```

- **Pull from metadata first.**
  Warehouses expose row counts and modification times without scanning data; Snowflake's `INFORMATION_SCHEMA.TABLES`, for example, has `ROW_COUNT`, `LAST_ALTERED` and `LAST_DDL`.
  Read the definitions carefully: Snowflake's `LAST_ALTERED` also moves on background metadata operations, so it can report a table as fresh when no new data arrived.
- **Push from pipelines.**
  Jobs know exactly what they wrote; emitting rows written, max event time and run status at the end of each task (as orchestrator events or OpenLineage facets) is cheap and precise.
- **Profile only where it pays.**
  Distribution metrics need a query per table, so scope them to the new partition and to columns that matter, and sample large partitions.
  Profiling every column of every table hourly can cost more warehouse compute than the pipelines it watches.
- **Store history.**
  Every monitor needs a baseline, so the collector writes one row per asset per run into a metrics table, which also feeds freshness and completeness SLOs in [SLAs, SLOs and Data Incident Management](08-SLAs-SLOs-and-Data-Incident-Management.md).

### Platforms versus in-house monitoring

| | Commercial platform | Open-source add-on | In-house |
| :--- | :--- | :--- | :--- |
| Examples | Monte Carlo, Bigeye, Anomalo, Sifflet, Metaplane (acquired by Datadog in April 2025) | Elementary (dbt package and CLI), Soda checks | SQL metrics table plus orchestrator checks |
| Coverage | automatic across the warehouse from metadata and query logs | models in the dbt project | what you build |
| Anomaly models | learned baselines out of the box | configurable statistical tests, for example Elementary's `volume_anomalies` with a 14-day training period by default | your own |
| Lineage | built in, usually from query logs | from the dbt graph | separate tool such as Marquez or a catalog |
| Cost | subscription, often by asset count, plus warehouse queries | warehouse queries and engineering time | engineering time |
| Risk | vendor lock-in, noisy defaults if untuned | tied to dbt | maintenance burden, gaps in coverage |

A common path is to start in-house with freshness and volume for critical tables, add an open-source dbt-native monitor when the project grows, and buy a platform when the number of assets and teams makes hand-built coverage impossible.
Vendor feature lists change quickly; evaluate on your own data with a trial that measures alert precision, not on a feature matrix.

### Triage from signals

An alert starts an investigation, and observability data shortens it.

```mermaid
flowchart TD
    A[Alert: volume on fct_events down 59 percent] --> B{Which signals moved together?}
    B --> C[Freshness late, volume low, null rate high]
    C --> D[Walk lineage upstream to the first asset with the same anomaly]
    D --> E{What changed there?}
    E --> F[Deploy, schema change, source outage, late partner file]
    D --> G[Walk lineage downstream for blast radius]
    G --> H[Notify owners of affected dashboards and models]
    F --> I[Fix, backfill, verify signals return to baseline]
```

- **Correlate signals.**
  Freshness late plus volume low plus a new null-rate spike on the same load points to one partial, broken upstream delivery, not three problems.
- **Find the first anomalous ancestor.**
  The root cause is usually at the most upstream asset that shows the anomaly; everything below it is a symptom.
- **Check recent changes.**
  Most incidents follow a deploy, a schema change or a source-side change; recent schema snapshots and deploy logs answer this quickly.
- **Segment the anomaly.**
  A null rate that is 50 percent overall but 100 percent for one platform or partner localizes the cause.
- **Size the blast radius.**
  Downstream lineage lists the dashboards, models and exports that consumed the bad data, which drives severity and communication.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1) on seven daily loads of an `events` table; on 2026-03-07 the load is late, partial, and has a broken `user_id` field for one platform:

```sql
CREATE TABLE events AS
SELECT d AS load_date,
       i AS event_id,
       CASE WHEN d = DATE '2026-03-07' OR i % 10 <> 0 THEN 'web' ELSE 'ios' END AS platform,
       CASE WHEN d = DATE '2026-03-07' AND i % 2 = 0 THEN NULL ELSE 'u' || (i % 97) END AS user_id,
       (i % 50) + 1.0 AS revenue,
       d + CASE WHEN d = DATE '2026-03-07' THEN INTERVAL 7 HOUR ELSE INTERVAL 2 HOUR END
         + to_minutes((i % 60)::BIGINT) AS loaded_at
FROM (SELECT CAST(d0 AS DATE) AS d FROM range(DATE '2026-03-01', DATE '2026-03-08', INTERVAL 1 DAY) r(d0)) days,
     LATERAL range(0, CASE WHEN d = DATE '2026-03-07' THEN 410
                           ELSE 960 + (dayofmonth(d) * 37) % 80 END) s(i);
```

### Example 1: a metrics history for volume and distribution

```sql
CREATE TABLE dq_metrics AS
SELECT load_date,
       COUNT(*)                                        AS row_count,
       MAX(loaded_at)                                  AS max_loaded_at,
       ROUND(AVG((user_id IS NULL)::INT), 3)           AS user_id_null_rate,
       COUNT(DISTINCT platform)                        AS platform_distinct,
       ROUND(AVG(revenue), 2)                          AS revenue_mean
FROM events
GROUP BY load_date;

SELECT load_date, row_count,
       ROUND(row_count / AVG(row_count) OVER w, 2)     AS vs_trailing_avg,
       user_id_null_rate, platform_distinct, revenue_mean
FROM dq_metrics
WINDOW w AS (ORDER BY load_date ROWS BETWEEN 6 PRECEDING AND 1 PRECEDING)
ORDER BY load_date;
```

| load_date | row_count | vs_trailing_avg | user_id_null_rate | platform_distinct | revenue_mean |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 2026-03-01 | 997 | NULL | 0.0 | 2 | 25.43 |
| 2026-03-02 | 1034 | 1.04 | 0.0 | 2 | 25.24 |
| 2026-03-03 | 991 | 0.98 | 0.0 | 2 | 25.31 |
| 2026-03-04 | 1028 | 1.02 | 0.0 | 2 | 25.2 |
| 2026-03-05 | 985 | 0.97 | 0.0 | 2 | 25.23 |
| 2026-03-06 | 1022 | 1.01 | 0.0 | 2 | 25.2 |
| 2026-03-07 | 410 | 0.41 | 0.5 | 1 | 25.01 |

On 2026-03-07 three signals move together: volume falls to 41 percent of the trailing average, the `user_id` null rate jumps from 0 to 0.5, and the `ios` platform disappears.
The revenue mean barely moves (25.20 to 25.01), which is the point of watching several signals: a single aggregate metric can look healthy while the data underneath is broken.
The trailing window excludes the current row (`1 PRECEDING`), so today's anomaly does not dilute its own baseline.
A production version would compare against the same weekday, as [Anomaly Detection for Data](07-Anomaly-Detection-for-Data.md) shows.

### Example 2: freshness against a deadline

```sql
SELECT load_date,
       MAX(loaded_at)                                         AS load_completed_at,
       MAX(loaded_at) <= load_date + INTERVAL 4 HOUR          AS met_04_00_deadline,
       date_diff('minute', load_date + INTERVAL 4 HOUR, MAX(loaded_at)) AS minutes_late
FROM events
GROUP BY load_date
ORDER BY load_date DESC
LIMIT 3;
```

| load_date | load_completed_at | met_04_00_deadline | minutes_late |
| :--- | :--- | :--- | ---: |
| 2026-03-07 | 2026-03-07 07:59:00 | false | 239 |
| 2026-03-06 | 2026-03-06 02:59:00 | true | -61 |
| 2026-03-05 | 2026-03-05 02:59:00 | true | -61 |

The load finished 239 minutes after its 04:00 deadline, while earlier days finished with 61 minutes of headroom.
Freshness here is measured from the data's own `loaded_at`, which is more trustworthy than a warehouse last-modified timestamp that background maintenance can move.
A freshness monitor also has to fire when no load happens at all, so in production it runs on a schedule and compares the current time with the latest `loaded_at`, rather than running only after a load.

### Example 3: schema drift from snapshots

```sql
CREATE TABLE schema_snapshots AS
SELECT DATE '2026-03-06' AS snapshot_date, table_name, column_name, data_type, ordinal_position
FROM information_schema.columns WHERE table_name = 'events';
-- upstream change on 2026-03-07: revenue arrives as text, a column is added, another renamed
ALTER TABLE events ALTER revenue TYPE VARCHAR;
ALTER TABLE events ADD COLUMN session_id VARCHAR;
ALTER TABLE events RENAME COLUMN platform TO device_platform;
INSERT INTO schema_snapshots
SELECT DATE '2026-03-07', table_name, column_name, data_type, ordinal_position
FROM information_schema.columns WHERE table_name = 'events';

WITH prev AS (SELECT * FROM schema_snapshots WHERE snapshot_date = DATE '2026-03-06'),
     curr AS (SELECT * FROM schema_snapshots WHERE snapshot_date = DATE '2026-03-07')
SELECT COALESCE(c.column_name, p.column_name) AS column_name,
       CASE WHEN p.column_name IS NULL THEN 'added'
            WHEN c.column_name IS NULL THEN 'removed'
            WHEN p.data_type <> c.data_type THEN 'type changed'
       END AS change,
       p.data_type AS old_type, c.data_type AS new_type
FROM prev p FULL OUTER JOIN curr c USING (table_name, column_name)
WHERE p.column_name IS NULL OR c.column_name IS NULL OR p.data_type <> c.data_type
ORDER BY column_name;
```

| column_name | change | old_type | new_type |
| :--- | :--- | :--- | :--- |
| device_platform | added | NULL | VARCHAR |
| platform | removed | VARCHAR | NULL |
| revenue | type changed | DECIMAL(21,1) | VARCHAR |
| session_id | added | NULL | VARCHAR |

The rename appears as one removal and one addition, because metadata has no notion of identity across names; only the producer knows it was a rename, which is an argument for [Data Contracts](04-Data-Contracts.md).
The type change from decimal to text is the most dangerous row: downstream `SUM(revenue)` will fail loudly in some engines and, after an implicit cast, succeed with wrong results in others.
An added column is usually harmless, so a monitor should page on removals and type changes and only log additions.

### Example 4: triaging the 2026-03-07 incident

Putting the three signals together with lineage gives a short investigation:

- All three signals fire on the same load, so treat it as one incident.
- The null rate is concentrated in one platform (`ios` vanished, half of `user_id` is NULL), which points to the mobile event collector rather than the warehouse.
- Upstream lineage shows `events` is loaded from the collector's export; the export landed late with a new schema, matching the schema-drift result.
- Downstream lineage lists the daily active users dashboard and a churn feature table, which set the severity and the stakeholder list.
- Remediation is to fix the export mapping, re-run the 2026-03-07 load, and confirm all three signals return to baseline before closing the incident.

## Pitfalls

- Equating observability with "more tests" and writing rules for every column instead of collecting cheap generic signals.
- Measuring freshness from a metadata timestamp that background operations can move, such as Snowflake's `LAST_ALTERED`.
- Running freshness checks only after a load, so a load that never starts never alerts.
- Profiling every column of every table on a schedule and paying more in warehouse compute than the pipelines cost.
- Baselines that ignore weekly seasonality, which makes every Monday and every holiday an alert.
- Alerting without lineage context, so each downstream table raises its own alert for one upstream cause.
- Buying a platform and leaving its defaults untuned, which floods channels and trains teams to ignore it.
- Monitoring only tables, not the jobs that write them, so a skipped run with no error is invisible.

## Interview questions

> [!question]- dq-obs-vs-testing | How does data observability differ from data testing?
> Tests are explicit rules for failures someone predicted, precise but narrow.
> Observability collects generic signals for every asset and alerts on departures from learned normal, catching failures nobody predicted.
> Use tests for critical invariants and observability for broad coverage.

> [!question]- dq-obs-pillars | Name the five observability signals and a failure each one catches.
> Freshness catches stalled jobs, volume catches partial or duplicated loads, schema catches upstream structural changes.
> Distribution catches semantic breakage such as a null-rate spike, and lineage gives the upstream cause and downstream blast radius.
> Lineage is context rather than a detector.

> [!question]- dq-obs-metadata-first | Why should observability collect metadata before profiling data?
> Row counts, modification times, DDL and job logs are already recorded by the platform and cost almost nothing to read.
> Profiling queries scan data and can cost more than the pipelines being watched.
> Profile only critical columns on new partitions.

> [!question]- dq-obs-last-altered | Why can a warehouse last-modified timestamp be a misleading freshness signal?
> It can move for reasons other than new data, such as background reclustering or metadata operations.
> A table can look fresh while no new rows arrived.
> Prefer max event or load time from the data itself, or the writing job's own report.

> [!question]- dq-obs-no-load | How do you detect a load that never ran?
> Run the freshness check on its own schedule, comparing now with the latest loaded timestamp.
> A check triggered only after a load cannot fire when the load is skipped.
> The absence of an event is the failure, so something must be watching the clock.

> [!question]- dq-obs-rename | How does a column rename appear in schema monitoring, and why does it matter?
> As one removed column and one added column, because metadata has no identity across names.
> Downstream queries that reference the old name break or silently return NULL.
> Only the producer knows it was a rename, which is why contracts complement monitoring.

> [!question]- dq-obs-triage | Volume, freshness and a null rate all alert on the same table at once. How do you triage?
> Treat it as one incident and walk lineage upstream to the first asset that shows the same anomaly.
> Check recent deploys and schema changes there, and segment the anomaly by dimensions such as platform or partner.
> Walk lineage downstream to size the blast radius and notify affected owners.

> [!question]- dq-obs-build-vs-buy | When would you buy a data observability platform instead of building monitoring?
> When the number of assets and teams makes hand-built coverage infeasible and automatic metadata-based coverage with lineage is worth the subscription.
> Build when a few critical tables need precise, cheap monitoring and you can maintain it.
> In both cases measure alert precision on your own data before committing.

## Further reading

- Barr Moses, Lior Gavish and Molly Vorwerck, Data Quality Fundamentals (O'Reilly, 2022) - the five-pillar framing and incident workflow.
- Snowflake, [INFORMATION_SCHEMA TABLES view](https://docs.snowflake.com/en/sql-reference/info-schema/tables) - an example of metadata that observability reads without scanning data.
- Elementary, [volume_anomalies](https://docs.elementary-data.com/data-tests/anomaly-detection-tests/volume-anomalies) - a dbt-native volume monitor and its training and detection periods.
- [OpenLineage documentation](https://openlineage.io/docs/) - the event model for pushing run and lineage metadata.
- [Monitoring, Logging and Alerting](../15-DataOps-and-Infrastructure/05-Monitoring-Logging-and-Alerting.md) - infrastructure and job-level monitoring that sits beneath data observability.

## Related in the library

- [The-Quant-Prep: ML Production and Monitoring](https://github.com/shreejitverma/The-Quant-Prep/blob/main/10-Machine-Learning-for-Finance/10-ML-Production-and-Monitoring.md) - applied in finance: layered monitoring of schema, nulls, staleness, counts and drift for production models.
