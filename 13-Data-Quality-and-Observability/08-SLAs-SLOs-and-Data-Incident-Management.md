---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-observability]
est_hours: 1.5
aliases: [Data SLA, Data SLO, Freshness SLO, Data downtime, Data incident response, Data postmortem]
sources: [Google - Site Reliability Engineering ch. 4 Service Level Objectives https://sre.google/sre-book/service-level-objectives/, Google - The Site Reliability Workbook ch. 2 Implementing SLOs https://sre.google/workbook/implementing-slos/, Google - Site Reliability Engineering ch. 15 Postmortem Culture https://sre.google/sre-book/postmortem-culture/, Moses and Gavish and Vorwerck - Data Quality Fundamentals (O'Reilly 2022) ch. 8, Bitol - Open Data Contract Standard v3.2.0 slaProperties https://github.com/bitol-io/open-data-contract-standard, Examples executed on DuckDB v2.0.1]
---

# SLAs, SLOs and Data Incident Management

## TL;DR

- An SLI is a measured ratio of good events to all events, an SLO is the target for that ratio over a window, and an SLA is the external promise with consequences; the error budget is the share of bad events the SLO allows.
- Data products need data-specific SLIs: freshness (delivered by the deadline, or data age within a bound), completeness (rows loaded versus rows at the source), and correctness (reconciliation and blocking checks passed).
- Measure the SLI the way the consumer experiences it: event-based "loads delivered by 06:00" and time-based "hours the data was fresh" give very different numbers for the same month.
- Data incidents differ from service incidents because bad data persists and propagates: containment means stopping publication and downstream syncs, and remediation always includes a backfill and a correction notice to consumers who acted on the bad data.
- A data postmortem must record the impact window of the data (not just of the outage), the consumers and decisions affected, and the detection gap, because time-to-detect is usually the largest part of data downtime.

## Learning objectives

- Define SLIs, SLOs and SLAs for data products, and compute them from pipeline metadata.
- Run incident response for data incidents, from detection to backfill.
- Write blameless postmortems with the data-specific sections that service postmortems lack.
- Communicate data incidents to stakeholders before, during and after the fix.

## Core concepts

### The SRE vocabulary, recapped

Site reliability engineering defines a service level indicator (SLI) as a ratio of good events to valid events, a service level objective (SLO) as a target for an SLI over a rolling window, and the error budget as $1 - \text{SLO}$, the amount of unreliability the team may spend on change before freezing risky work; burn-rate alerts page when the budget is being consumed too fast.
The general theory, multi-window burn-rate alerting and incident command are owned by The-Distinguished-Engineer notes linked at the end; this note covers what changes when the "service" is a dataset.

An SLA is an SLO written into an agreement with consequences, such as credits for an external data feed or an escalation path for an internal regulatory report.
Set internal SLOs tighter than any SLA so you breach your own target, and act, before you breach the promise.
[Data Contracts](04-Data-Contracts.md) are where a dataset's service levels are written down; ODCS, for example, has `slaProperties` such as `latency`, `frequency` and `timeOfAvailability`.

### Data SLIs

| SLI | Good event | Source of the measurement | Typical SLO |
| :--- | :--- | :--- | :--- |
| Freshness, event-based | a scheduled load completed by its deadline | load log or orchestrator run metadata | 95 percent of daily loads by 06:00 over 30 days |
| Freshness, time-based | a probe found the newest data within the allowed age | scheduled probe of max event or load time | data at most 30 hours old 99 percent of the time |
| Completeness | loaded rows within tolerance of source rows | control totals from source and target | 99 percent of loads with at least 99.9 percent of source rows |
| Correctness | the load passed reconciliation and blocking checks | check results | 98 percent of loads passing |
| Availability | the table was queryable | query probes or warehouse status | rarely the binding one for data |

Three design choices matter more than the numbers:

- **Event-based or time-based.**
  A daily load three hours late is one bad event out of 30 (3.3 percent), but only three bad hours out of 720 (0.4 percent).
  A finance team that opens its report at 07:00 experiences the event-based view; a dashboard viewed all day experiences something closer to the time-based one.
  Choose the one that matches how consumers use the data, and say which one you report.
- **Granularity of the window and the probe.**
  An hourly freshness probe cannot see a load that is 37 minutes late, as the worked example shows; probe at least as finely as the lateness you care about.
- **Per data product, not per table.**
  Consumers care about "the revenue mart is fresh and correct", not about each of its 40 intermediate tables; define SLIs on the published outputs and use internal metrics only for diagnosis.

The measurements come from the metrics history described in [Data Observability](05-Data-Observability.md) and the control totals of [Reconciliation and Write-Audit-Publish](09-Reconciliation-and-Write-Audit-Publish.md).

### Error budgets for data

An error budget turns reliability into a decision rule.
With a 90 percent on-time SLO over 30 daily loads, the budget is 3 late loads; after 2 have been spent in the first three weeks, the team defers risky migrations on that pipeline until the window rolls forward, and invests in the cause of the lateness instead.
Data teams use budgets less formally than service teams, but the conversation they force is the same: "how reliable must this be, and what are we willing to trade for it?"
An SLO that is never close to its budget is too loose or measures the wrong thing; one that is always blown is a fiction that nobody acts on.

### What makes a data incident different

A service incident ends when the service recovers.
A data incident leaves artifacts behind:

- **Bad data persists.**
  Wrong rows stay in tables, snapshots, extracts and caches until someone repairs them.
- **It propagates.**
  Downstream models, reverse-ETL syncs, ML features and emailed reports copy it within hours, so the blast radius grows with time to detection.
- **Consumers act on it.**
  A pricing decision, a customer email or a regulatory filing made on wrong data is not undone by fixing the table.
- **Detection is slow.**
  Services fail loudly with errors; data usually fails silently with plausible-looking numbers, and is often reported by a consumer.

Data downtime is commonly summarized as the number of incidents times the sum of time to detect and time to resolve; of the two, time to detect is the one observability and checks shrink.

### Severity

| Severity | Definition | Example | Response |
| :--- | :--- | :--- | :--- |
| SEV1 | wrong or missing data reaching customers, regulators, financial statements or automated actions | invoices computed from duplicated orders | page immediately, incident commander, executive comms |
| SEV2 | a tier-one data product wrong or stale beyond its SLO, internal impact | revenue dashboard 2 percent low for a day | page in business hours, owner-led, stakeholder updates |
| SEV3 | non-critical data degraded, workaround available | a marketing attribution table one day late | ticket, fix in normal priority |

Severity depends on the consumers, which is why [Data Lineage and OpenLineage](06-Data-Lineage-and-OpenLineage.md) and an asset criticality tier are inputs to triage.

### The incident lifecycle

```mermaid
stateDiagram-v2
    [*] --> Detected: check, monitor or consumer report
    Detected --> Triaged: severity, owner, blast radius
    Triaged --> Contained: stop publication and downstream syncs, mark data as suspect
    Contained --> Mitigated: restore last good version or ship a workaround
    Mitigated --> Remediated: root cause fixed and affected partitions backfilled
    Remediated --> Verified: checks and reconciliation pass on the repaired data
    Verified --> Closed: correction notice sent, postmortem scheduled
    Closed --> [*]
```

- **Triage.**
  Assign an owner, set severity from the consumers affected, and use lineage to list the blast radius.
- **Contain first.**
  Pause the downstream jobs and reverse-ETL syncs that would spread the bad data, and flag the affected tables as suspect in the catalog or dashboard banners.
  Containment is cheap and buys time; it is the step data teams most often skip.
- **Mitigate.**
  If the platform supports it, restore the last good version (time travel, a previous snapshot, or simply not swapping a staging table in) so consumers see stale but correct data.
- **Remediate.**
  Fix the cause, then backfill exactly the affected partitions, idempotently; see [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md).
- **Verify.**
  Re-run the checks and reconciliation that should have caught it, on the repaired data.
- **Close.**
  Tell consumers what was wrong, for which period, and what they may need to redo.

### Communicating with stakeholders

A data incident update answers five questions, in this order, in plain language:

1. What is affected: the data products and dashboards, by name.
2. What is wrong and since when: "orders from 14 April are about 2.3 percent low".
3. What consumers should do now: "do not use April revenue for the board deck; the 13 April snapshot is correct".
4. What we are doing and when the next update comes.
5. When it is resolved, what was corrected and whether anything they produced needs redoing.

Proactive communication preserves trust far better than silent fixes; consumers who discover a silently corrected number stop trusting every number.

### Postmortems for data incidents

Blameless postmortems follow the SRE practice: focus on how the system allowed the failure, not who triggered it.
A data postmortem adds sections a service template lacks:

- **Data impact window**: which partitions, from when to when, and how many rows or how much money.
- **Consumers and decisions affected**: reports sent, models trained, customers contacted, filings made.
- **Detection**: how it was found, how long after the data went bad, and which check could have caught it earlier.
- **Propagation**: which downstream assets copied the bad data before containment.
- **Repair**: the backfill performed, how it was verified, and correction notices sent.
- **Action items**: usually a new blocking check, a contract with the producer, or containment automation, each with an owner.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1) on a load log for April 2026: one row per daily partition, which should land by 06:00 the next day, with source and loaded row counts and a reconciliation result.

```sql
CREATE TABLE load_log AS
SELECT d AS partition_date,
       d + INTERVAL 1 DAY + INTERVAL 4 HOUR + to_minutes(((dayofmonth(d) * 17) % 50)::BIGINT)
         + CASE dayofmonth(d) WHEN 9 THEN INTERVAL 5 HOUR      -- upstream outage
                              WHEN 21 THEN INTERVAL 150 MINUTE -- warehouse queueing
                              WHEN 22 THEN INTERVAL 30 MINUTE
                              ELSE INTERVAL 0 MINUTE END AS completed_at,
       100000 + (dayofmonth(d) * 7919) % 5000 AS source_rows,
       100000 + (dayofmonth(d) * 7919) % 5000
         - CASE dayofmonth(d) WHEN 14 THEN 2300 WHEN 27 THEN 40 ELSE 0 END AS loaded_rows,
       dayofmonth(d) NOT IN (14, 15) AS recon_passed
FROM (SELECT CAST(x AS DATE) AS d FROM range(DATE '2026-04-01', DATE '2026-05-01', INTERVAL 1 DAY) r(x));
```

### Example 1: which loads were late

```sql
SELECT partition_date, completed_at,
       date_diff('minute', partition_date + INTERVAL 1 DAY + INTERVAL 6 HOUR, completed_at) AS minutes_late
FROM load_log
WHERE completed_at > partition_date + INTERVAL 1 DAY + INTERVAL 6 HOUR
ORDER BY partition_date;
```

| partition_date | completed_at | minutes_late |
| :--- | :--- | ---: |
| 2026-04-09 | 2026-04-10 09:03:00 | 183 |
| 2026-04-21 | 2026-04-22 06:37:00 | 37 |

### Example 2: three SLIs and their error budgets

```sql
WITH per_load AS (
  SELECT partition_date,
         completed_at <= partition_date + INTERVAL 1 DAY + INTERVAL 6 HOUR AS on_time,
         loaded_rows >= 0.999 * source_rows                                 AS complete,
         recon_passed                                                       AS correct
  FROM load_log
)
SELECT sli, good, total, ROUND(100.0 * good / total, 2) AS attainment_pct, slo_pct,
       total - CEIL(total * slo_pct / 100)::INT                            AS budget_loads,
       total - good                                                        AS bad_loads,
       ROUND(100.0 * (total - good) / (total - CEIL(total * slo_pct / 100)), 0) AS budget_used_pct
FROM (
  SELECT 'on-time delivery by 06:00' AS sli, COUNT(*) FILTER (WHERE on_time) AS good, COUNT(*) AS total, 90.0 AS slo_pct FROM per_load
  UNION ALL
  SELECT 'completeness >= 99.9%', COUNT(*) FILTER (WHERE complete), COUNT(*), 95.0 FROM per_load
  UNION ALL
  SELECT 'reconciliation passed', COUNT(*) FILTER (WHERE correct), COUNT(*), 95.0 FROM per_load
)
ORDER BY sli;
```

| sli | good | total | attainment_pct | slo_pct | budget_loads | bad_loads | budget_used_pct |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| completeness >= 99.9% | 29 | 30 | 96.67 | 95.0 | 1 | 1 | 100.0 |
| on-time delivery by 06:00 | 28 | 30 | 93.33 | 90.0 | 3 | 2 | 67.0 |
| reconciliation passed | 28 | 30 | 93.33 | 95.0 | 1 | 2 | 200.0 |

- On-time delivery met its 90 percent SLO with one late load of budget left.
- Completeness spent its whole budget on 14 April, when 2,300 rows (about 2.3 percent) went missing; the 40-row shortfall on 27 April (0.04 percent) is inside the 99.9 percent tolerance and counts as good.
- Correctness breached its SLO: reconciliation failed on 14 and 15 April.
  In this scenario the 14 April shortfall also broke the next day's running totals, so one upstream defect spent budget in two SLIs and on two days, which is why postmortems count incidents, not just bad events.

### Example 3: the same month, measured by time

```sql
WITH probes AS (
  SELECT p AS probe_at
  FROM range(TIMESTAMP '2026-04-03 00:00', TIMESTAMP '2026-05-01 00:00', INTERVAL 1 HOUR) t(p)
),
state AS (
  SELECT probe_at,
         (SELECT MAX(partition_date) FROM load_log WHERE completed_at <= probe_at) AS newest_partition
  FROM probes
)
SELECT COUNT(*) AS probes,
       COUNT(*) FILTER (WHERE probe_at - (newest_partition + INTERVAL 1 DAY) <= INTERVAL 30 HOUR) AS fresh,
       ROUND(100.0 * fresh / probes, 2) AS freshness_pct,
       probes - fresh AS stale_hours
FROM state;
```

| probes | fresh | freshness_pct | stale_hours |
| ---: | ---: | ---: | ---: |
| 672 | 669 | 99.55 | 3 |

The time-based SLI reports 99.55 percent for the same month in which 2 of 30 loads (6.7 percent) were late.
Only the 9 April load is visible: its 183-minute delay leaves the 07:00, 08:00 and 09:00 probes stale.
The 37-minute delay on 21 April is invisible because no hourly probe fell between 06:00 and 06:37, and the 06:00 probe is exactly at the 30-hour bound.
Neither number is wrong; they answer different questions, and the SLO document must say which one is promised.

### Example 4: a postmortem summary for the 14 April incident

A reasoned example of the data-specific sections:

- **Data impact window**: partition 2026-04-14, 2,300 of 100,866 orders missing (2.3 percent); in this scenario the shortfall also broke running totals, so reconciliation failed for 14 and 15 April.
- **Detection**: the load completed at 04:38 on 15 April, the post-load reconciliation failed 3 minutes later and paged the owner, and a dashboard banner went up before the 06:00 consumer deadline.
- **Containment**: the daily reverse-ETL sync of customer lifetime value was paused before its 07:00 run, so no customer-facing system received the bad totals.
- **Root cause**: a source-side export timed out and wrote a truncated file that the loader accepted, because the file arrived with a valid header and no row-count manifest.
- **Repair**: the source re-exported the file, the 14 April partition was reloaded idempotently, and 15 April was recomputed; both reconciled.
- **Action items**: require a manifest with expected row count from the source (completeness check at ingestion, blocking); make reconciliation a pre-publish audit instead of a post-load check; add the truncated-file case to the loader's fixture tests.

## Pitfalls

- Defining SLOs on every internal table instead of on the data products consumers use.
- Reporting a time-based freshness percentage to a team that experiences lateness as missed morning deadlines.
- Probing freshness more coarsely than the lateness that matters.
- Setting an SLO without an error-budget policy, so a breached SLO changes nothing.
- Fixing the data silently, which teaches consumers that every number might change without notice.
- Skipping containment and letting reverse-ETL or exports copy bad data while the root cause is investigated.
- Closing the incident when the pipeline is green again, before the backfill is verified and consumers are told.
- Postmortems that record the outage duration but not the data impact window and the decisions made on bad data.

## Interview questions

> [!question]- dq-slo-definitions | Define SLI, SLO, SLA and error budget for a daily revenue table.
> The SLI is the fraction of daily loads delivered complete and correct by 06:00.
> The SLO is a target such as 95 percent over 30 days, and the error budget is the remaining 5 percent, about 1.5 loads.
> An SLA is the external promise with consequences, set looser than the internal SLO.

> [!question]- dq-slo-data-slis | What SLIs make sense for a data product that do not exist for a web service?
> Freshness of the newest data, completeness against source row counts, and correctness as reconciliation or blocking checks passing.
> Availability is rarely the binding constraint for data.
> Each needs a precise definition of a good event.

> [!question]- dq-slo-event-vs-time | One of 30 daily loads is three hours late. What freshness do you report?
> It depends on the SLI: event-based it is 29 of 30 loads, 96.7 percent, while time-based it is about 3 stale hours of 720, 99.6 percent.
> Choose the definition that matches how consumers use the data.
> Always state which one the SLO uses.

> [!question]- dq-slo-why-different | Why are data incidents harder to close than service incidents?
> Bad data persists in tables and copies, propagates to downstream systems, and has already driven decisions.
> Recovery requires a verified backfill and correction notices, not just a green pipeline.
> Detection is also slower, because bad data rarely throws errors.

> [!question]- dq-slo-containment | What does containment mean for a data incident?
> Stop the bad data from spreading: pause downstream jobs and reverse-ETL syncs, and flag affected assets as suspect.
> If possible, serve the last good version instead.
> It is cheap and reduces blast radius while the root cause is investigated.

> [!question]- dq-slo-downtime | What drives data downtime, and which part do you attack first?
> Number of incidents times the sum of time to detect and time to resolve.
> Time to detect is usually the largest share because data fails silently.
> Blocking checks, monitors and SLO alerts on critical products shrink it.

> [!question]- dq-slo-postmortem | What does a data postmortem need that a service postmortem template lacks?
> The data impact window, the consumers and decisions affected, how far the bad data propagated, and how the repair was verified.
> It also needs the detection gap and which check would have caught it.
> Action items are usually new checks, contracts or containment automation.

> [!question]- dq-slo-comms | What should the first stakeholder update for a data incident say?
> Which data products are affected, what is wrong and since when, what consumers should do now, and when the next update comes.
> Plain language, named assets, a safe workaround such as a known-good snapshot.
> Silence or silent fixes cost more trust than the incident.

## Further reading

- Google, [Site Reliability Engineering, ch. 4: Service Level Objectives](https://sre.google/sre-book/service-level-objectives/) and [ch. 15: Postmortem Culture](https://sre.google/sre-book/postmortem-culture/).
- Google, [The Site Reliability Workbook, ch. 2: Implementing SLOs](https://sre.google/workbook/implementing-slos/).
- Barr Moses, Lior Gavish and Molly Vorwerck, Data Quality Fundamentals (O'Reilly, 2022) - data downtime and incident management for data teams.
- [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) - the remediation step of most data incidents.
- [Monitoring, Logging and Alerting](../15-DataOps-and-Infrastructure/05-Monitoring-Logging-and-Alerting.md) - alert routing and on-call runbooks.

## Related in the library

- [The-Distinguished-Engineer: SLIs, SLOs and Error Budget Engineering](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_07_Reliability_and_SRE/Chapter_01_SLIs_SLOs_and_Error_Budget_Engineering.md) - SLI selection, SLO math and error-budget policy in depth.
- [The-Distinguished-Engineer: SLIs, SLOs, Error Budgets and Multi-Window Burn-Rate Alerting](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/SLIs-SLOs-Error-Budgets-and-Multi-Window-Burn-Rate-Alerting.md) - burn-rate alerts for services.
- [The-Distinguished-Engineer: SLOs and Observability](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/SLOs-and-Observability.md) - a short system-design recap.
- [The-Distinguished-Engineer: Incident Response, Blameless Postmortems and RCA](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_07_Reliability_and_SRE/Chapter_06_Incident_Response_Blameless_Postmortems_and_RCA.md) - incident command, roles and postmortem practice.
- [The-Quant-Prep: EOD Risk Batch](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/13-EOD-Risk-Batch.md) - applied in finance: batch SLA headroom for end-of-day risk.
- [The-Quant-Prep: Non-Functional Design](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/16-Non-Functional-Design.md) - applied in finance: availability, RPO and RTO and latency budgets.
