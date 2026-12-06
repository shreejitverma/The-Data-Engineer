---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [delivery-semantics-and-idempotency]
est_hours: 2
aliases: [Deduplication, Late data, Lookback window, Late-arriving facts]
sources: [Akidau et al. - Streaming Systems (O'Reilly 2018) ch. 2 and ch. 3, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 19, Segment documentation - Handling duplicate data https://segment.com/docs/guides/duplicate-data/, DuckDB documentation - QUALIFY clause https://duckdb.org/docs/stable/sql/query_syntax/qualify, Examples executed on DuckDB v2.0.1]
---

# Deduplication and Late Arriving Data

## TL;DR

- At-least-once delivery is the norm, so duplicates are a property of the input, not a bug to be fixed upstream; every pipeline needs a deduplication key and a deduplication scope.
- The key decides what "the same record" means (a producer-assigned event id, a natural key plus version, or a content hash); the scope decides how far apart two copies can be and still be caught (one batch, a time window, or all history).
- Late data is data whose event time belongs to a partition you already published; batch pipelines handle it by reprocessing a trailing lookback window of event-time partitions on every run.
- Choose the lookback from the measured lateness distribution, not from intuition: the share of events arriving after each candidate cut-off is the data you lose or must correct some other way.
- Measure and alert on duplicate rate, late rate and completeness-at-publication per source, because changes in those rates are early signs of upstream incidents.

## Learning objectives

- Deduplicate with natural keys, event ids and windowed state, and choose the deduplication scope.
- Handle late-arriving facts and dimensions in batch pipelines.
- Choose lookback windows from observed lateness distributions.
- Measure duplicate and late rates.

## Core concepts

### Why duplicates and late data are inevitable

Every reliable transport retries, and a retry after a lost acknowledgment delivers the same record twice.
Mobile clients buffer offline and send hours later, partners resend corrected files, CDC connectors replay from their last committed offset, and backfills re-emit history.
[Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) owns the theory of at-least-once delivery and idempotent writes; this note owns the pipeline mechanics of removing duplicates and absorbing late records.
Streaming engines handle lateness with watermarks and allowed lateness, covered in [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md); the techniques here are for batch and micro-batch pipelines, which is where most warehouse data is built.

### Choosing a deduplication key

| Key | Definition of "same record" | Strength | Weakness |
| :--- | :--- | :--- | :--- |
| Producer-assigned event id | Same id means same event | Exact; survives payload changes such as enrichment | Requires the producer to generate it once per event, before any retry |
| Natural key plus version | Same entity and same version, for example `(order_id, updated_at)` or `(id, lsn)` | Fits CDC and entity snapshots | Ties when the version column is coarse |
| Content hash | Identical payload bytes or selected fields | Works when producers give you nothing else | Two genuinely different events with identical content collapse; a re-serialized duplicate does not |

Prefer the event id, then the natural key with a precise version, and use content hashes as a last resort with the hashed fields chosen deliberately (exclude ingestion timestamps and transport metadata, include everything that defines the event).
Whatever the key, decide which copy wins: usually the first arrival for immutable events, and the highest version for mutable entities, with a unique tiebreaker such as an ingestion sequence so reruns pick the same row.

### Choosing a deduplication scope

Duplicates can be seconds or days apart, and the scope must cover the gap.

```mermaid
flowchart LR
    A[Batch scope: dedup within one load] --> B[Window scope: dedup against the last N days of the target]
    B --> C[Global scope: dedup against every id ever seen]
    A -. misses retries that cross the batch boundary .-> X[Duplicate leaks]
    B -. misses replays older than N days .-> X
    C -. cost grows with history .-> Y[State size and merge cost]
```

- **Batch scope** removes copies inside one load with `ROW_NUMBER() ... = 1` or `QUALIFY`.
  Cheap and necessary, but it misses a retry that lands in the next batch, as Example 1 shows.
- **Window scope** merges each batch against the target's recent partitions, for example an anti-join or `MERGE` on the event id restricted to event dates in the last 7 days.
  The restriction keeps the merge cheap via partition pruning, and the window should exceed the longest plausible redelivery delay.
- **Global scope** keeps a table of every id ever seen, or merges against the whole target.
  It is exact and its cost grows with history; reserve it for low-volume, high-value data such as payments.

A useful compromise for high-volume events is window scope on ingestion plus a periodic global check that measures, and alerts on, duplicates older than the window.
Vendors make the same trade: Segment documents deduplicating on `messageId` within a window of at least 24 hours at ingestion, with additional deduplication in warehouses for copies further apart.

### Late-arriving facts

A fact is late when its event time falls into a partition that has already been computed and published.
In a batch pipeline partitioned by event date there are three options:

1. **Drop it.**
   Acceptable only when the loss is measured, small and documented.
2. **Reprocess a lookback window.**
   Each run recomputes the last `L` event-date partitions, replacing them, so a fact up to `L` days late is absorbed.
   Cost grows linearly with `L`, so choose it from the lateness distribution.
3. **Route very late data to a correction path.**
   Facts older than the lookback land in a late-arrivals table and trigger a targeted backfill of their partitions, or are attributed to the arrival period by business rule (common in finance, where closed periods must not change).

Partitioning the raw layer by ingestion date and the modeled layer by event date, as [Ingestion Patterns](01-Ingestion-Patterns.md) recommends, makes option 2 straightforward: each run reads the newly ingested raw partitions, finds the event dates they touch, and recomputes those.
The modeling consequences, such as joining a late fact to the dimension version valid at its event time, are in [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md); dbt's version of the lookback is in [dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md).

### Late-arriving dimensions

The mirror case is a fact that references a dimension member not yet loaded, such as a sale for a product whose master record arrives tomorrow.
Joining naively drops the fact or maps it to "unknown" forever.
The standard fix is an inferred member: insert a placeholder dimension row for the unseen natural key so the fact gets a real surrogate key, and fill in its attributes when the master record arrives.
[Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) owns the pattern and a worked example.
The pipeline responsibilities are to run the inferred-member step before the fact load, to count how many inferred members are created per run, and to alert when they stay unfilled beyond an agreed time.

### Measuring lateness

Lateness is arrival time minus event time, and it needs both timestamps on every record: the event time (corrected for clock skew where possible, see [Event Collection and Tracking](09-Event-Collection-and-Tracking.md)) and the ingestion time stamped by your platform.
The useful views of the distribution are:

- **Percentiles of lateness** (p50, p95, p99, max) per source, to see the typical and tail behavior.
- **Completeness after a cut-off**: for each event date, the share of its events that had arrived by `L` days after the date closed.
  This directly answers "what does a lookback of `L` days cost us?".
- **Trend over time**, because a source whose p99 doubles overnight has an incident (a stuck queue, an offline fleet, a broken uploader).

Lateness distributions are usually heavy-tailed: most events arrive within seconds, a small share takes hours, and a long tail of offline devices takes days.
That is why "p95 latency is 5 minutes" says little about the lookback you need; the tail decides it.

### Choosing a lookback window

The decision is a cost curve: each extra day of lookback costs one more partition recomputed per run, and buys the share of events that arrive in that day.
Pick the smallest `L` whose completeness meets the consumer's requirement, and send the rest to the correction path.
Then monitor: if the completeness at `L` drops below the requirement, either the source degraded or the requirement needs a larger `L`.
Example 2 works through the numbers.

### Metrics to publish per source

| Metric | Definition | What a change means |
| :--- | :--- | :--- |
| Duplicate rate | (rows landed minus distinct keys) / rows landed | Retries upstream, a connector replay, a resent file |
| Late rate at `L` | Share of events arriving after their partition's lookback closed | Offline clients, stuck queues, a degraded uploader |
| Completeness at publication | Share of an event date's final count present when first published | How much consumers' early numbers will move |
| Inferred-member backlog | Dimension members still inferred after the agreed time | Master-data feed broken or lagging |

Publish them alongside the data, alert on change rather than on absolute levels, and connect them to the freshness and completeness SLOs in [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md).

## Worked examples

All examples ran on DuckDB v2.0.1.

### Example 1: duplicate rate and the batch-boundary leak

Six landed rows for four events: `e2` was retried by the producer two minutes later, and `e1` was replayed a day later by a connector restart.

```sql
CREATE TABLE landed AS SELECT * FROM (VALUES
 ('e1', 'u1', TIMESTAMP '2026-03-01 10:00:00', TIMESTAMP '2026-03-01 10:00:05', 1),
 ('e2', 'u2', TIMESTAMP '2026-03-01 10:01:00', TIMESTAMP '2026-03-01 10:01:02', 2),
 ('e2', 'u2', TIMESTAMP '2026-03-01 10:01:00', TIMESTAMP '2026-03-01 10:03:40', 3),  -- producer retry
 ('e3', 'u1', TIMESTAMP '2026-03-01 23:58:00', TIMESTAMP '2026-03-02 00:00:30', 4),  -- crosses midnight
 ('e4', 'u3', TIMESTAMP '2026-03-01 12:00:00', TIMESTAMP '2026-03-03 08:00:00', 5),  -- offline mobile client
 ('e1', 'u1', TIMESTAMP '2026-03-01 10:00:00', TIMESTAMP '2026-03-02 02:00:00', 6)   -- replay a day later
) t(event_id, user_id, event_ts, ingested_at, ingest_seq);

SELECT count(*) AS landed_rows, count(DISTINCT event_id) AS distinct_events,
       round(100.0 * (count(*) - count(DISTINCT event_id)) / count(*), 1) AS dup_pct
FROM landed;
```

| landed_rows | distinct_events | dup_pct |
| ---: | ---: | ---: |
| 6 | 4 | 33.3 |

Deduplicating across all landed data, first arrival wins:

```sql
SELECT event_id, user_id, event_ts, ingested_at
FROM landed
QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY ingested_at, ingest_seq) = 1
ORDER BY event_id;
```

| event_id | user_id | event_ts | ingested_at |
| :--- | :--- | :--- | :--- |
| e1 | u1 | 2026-03-01 10:00:00 | 2026-03-01 10:00:05 |
| e2 | u2 | 2026-03-01 10:01:00 | 2026-03-01 10:01:02 |
| e3 | u1 | 2026-03-01 23:58:00 | 2026-03-02 00:00:30 |
| e4 | u3 | 2026-03-01 12:00:00 | 2026-03-03 08:00:00 |

Deduplicating only within each daily ingestion batch keeps more rows:

```sql
SELECT ingested_at::DATE AS batch_day, count(*) AS rows_kept
FROM (SELECT * FROM landed
      QUALIFY row_number() OVER (PARTITION BY ingested_at::DATE, event_id ORDER BY ingest_seq) = 1)
GROUP BY ALL ORDER BY batch_day;
```

| batch_day | rows_kept |
| :--- | ---: |
| 2026-03-01 | 2 |
| 2026-03-02 | 2 |
| 2026-03-03 | 1 |

That is 5 rows for 4 events: the same-day retry of `e2` was caught, but the next-day replay of `e1` leaked through because it landed in a different batch.
A window-scoped merge against the target's recent event dates would have caught it.
Note also that every event here has event date 2026-03-01, yet they arrived over three ingestion days, which is exactly the late-data problem.

### Example 2: picking a lookback from a measured lateness distribution

20,000 synthetic events over 10 days with a heavy-tailed delay (most within minutes, a tail up to 5 days), generated deterministically:

```sql
CREATE TABLE ev AS
WITH base AS (
  SELECT i,
         TIMESTAMP '2026-03-01' + to_minutes((i * 37) % 14400) AS event_ts,
         ((i * 7919) % 10007) / 10007.0 AS u
  FROM range(20000) t(i)
)
SELECT i AS event_id, event_ts,
       event_ts + to_minutes(CAST(2 + power(u, 60) * 7200 AS INT)) AS arrived_at
FROM base;

SELECT round(quantile_cont(epoch(arrived_at - event_ts) / 60, 0.50), 1) AS p50_min,
       round(quantile_cont(epoch(arrived_at - event_ts) / 60, 0.95), 1) AS p95_min,
       round(quantile_cont(epoch(arrived_at - event_ts) / 3600, 0.99), 1) AS p99_hours,
       round(max(epoch(arrived_at - event_ts)) / 3600, 1) AS max_hours
FROM ev;
```

| p50_min | p95_min | p99_hours | max_hours |
| ---: | ---: | ---: | ---: |
| 2.0 | 332.1 | 65.3 | 119.3 |

The median is two minutes, but p99 is almost three days.
The share of each event date still missing `N` days after the date closed:

```sql
SELECT n_days_after_close,
       round(100.0 * count(*) FILTER (WHERE arrived_at >= event_ts::DATE + INTERVAL 1 DAY + to_days(n_days_after_close))
             / count(*), 3) AS pct_still_missing
FROM ev, (SELECT unnest([0, 1, 2, 3, 4]) AS n_days_after_close)
GROUP BY n_days_after_close ORDER BY n_days_after_close;
```

| n_days_after_close | pct_still_missing |
| ---: | ---: |
| 0 | 4.415 |
| 1 | 2.03 |
| 2 | 1.16 |
| 3 | 0.595 |
| 4 | 0.165 |

Now simulate a daily job at 02:00 that recomputes the last `L` event dates; an event date's final value is fixed by the last run that included it, at 02:00 on day `event_date + L`:

```sql
WITH lookbacks AS (SELECT unnest([1, 2, 3, 4]) AS L),
final_counts AS (
  SELECT L, e.event_ts::DATE AS event_date,
         count(*) FILTER (WHERE e.arrived_at < e.event_ts::DATE + to_days(L) + INTERVAL 2 HOUR) AS counted
  FROM ev e, lookbacks
  GROUP BY ALL
)
SELECT L AS lookback_days, sum(counted) AS events_counted,
       (SELECT count(*) FROM ev) - sum(counted) AS events_lost,
       round(100.0 * sum(counted) / (SELECT count(*) FROM ev), 3) AS completeness_pct
FROM final_counts GROUP BY L ORDER BY L;
```

| lookback_days | events_counted | events_lost | completeness_pct |
| ---: | ---: | ---: | ---: |
| 1 | 19244 | 756 | 96.22 |
| 2 | 19617 | 383 | 98.085 |
| 3 | 19777 | 223 | 98.885 |
| 4 | 19889 | 111 | 99.445 |

If consumers need 99% completeness, a 3-day lookback falls just short and 4 days meets it, at the cost of recomputing four partitions per run instead of one.
The remaining 111 events (0.555%) go to the late-arrivals path, which either triggers targeted backfills or is accepted as documented loss.
With real data, rerun this analysis monthly: the curve moves when client behavior or infrastructure changes.

## Pitfalls

- Deduplicating only within a batch and assuming the problem is solved.
- `ROW_NUMBER()` deduplication without a unique tiebreaker, so reruns keep different copies.
- Content-hash deduplication that includes ingestion timestamps, so no two copies ever match.
- Event ids generated at send time rather than at event creation, which makes retries look like new events.
- Choosing a lookback from the median or p95 lateness of a heavy-tailed source.
- Partitioning raw data by event date, so late data rewrites raw partitions and arrival time is lost.
- Silently dropping data later than the lookback instead of routing it to a correction path and measuring it.
- Joining late facts to current dimension attributes instead of the version valid at the event time.
- Alerting on absolute duplicate or late rates instead of changes, so the alerts are either always firing or never.

## Interview questions

> [!question]- ingest-dedup-key-choice | Rank the common deduplication keys and explain the ranking.
> A producer-assigned event id is best because it is exact and survives payload changes.
> A natural key plus a precise version suits CDC and entity snapshots.
> A content hash is a last resort, because different events with identical content collapse and re-serialized copies do not match.

> [!question]- ingest-dedup-scope | Why can batch-scoped deduplication leave duplicates in the target?
> A retry or replay that lands in a later batch is never compared with the earlier copy.
> Deduplicate against the target's recent partitions with a window larger than the longest redelivery delay, and measure duplicates beyond it.

> [!question]- ingest-dedup-late-fact | How does a daily batch pipeline absorb facts that arrive days late?
> Each run recomputes the last L event-date partitions with replace semantics.
> Facts later than L go to a late-arrivals path that triggers targeted backfills or is attributed by business rule.

> [!question]- ingest-dedup-lookback-choice | How do you choose the lookback window L?
> Measure, for each candidate L, the share of events that arrive after their partition's last recomputation.
> Pick the smallest L that meets the consumer's completeness requirement, since cost grows linearly with L, and re-measure periodically.

> [!question]- ingest-dedup-tail | Median lateness is two minutes. Why might a one-day lookback still lose several percent of events?
> Lateness is heavy-tailed: offline devices and stuck uploads arrive days later.
> The tail, not the median, decides completeness, as the example's 96.22% at one day shows.

> [!question]- ingest-dedup-late-dimension | A fact references a customer the warehouse has not loaded yet. What should the pipeline do?
> Create an inferred dimension member for the natural key so the fact gets a real surrogate key, then fill in attributes when the master record arrives.
> Count inferred members per run and alert when they stay unfilled.

> [!question]- ingest-dedup-metrics | Which per-source metrics reveal ingestion problems early?
> Duplicate rate, late rate at the lookback, completeness at first publication and the inferred-member backlog.
> Alert on changes in them, because a sudden shift usually means an upstream incident.

> [!question]- ingest-dedup-tiebreak | Why does deduplication with ROW_NUMBER need a unique tiebreaker?
> Copies often share the ordering column, and ROW_NUMBER breaks ties arbitrarily.
> Without a unique tiebreaker such as an ingestion sequence, reruns can keep different copies and results change.

## Further reading

- Tyler Akidau, Slava Chernyak and Reuven Lax, *Streaming Systems* (O'Reilly, 2018), chapters 2 and 3 - event time, processing time and why completeness is a heuristic.
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed., chapter 19 - late-arriving facts and dimensions in the ETL subsystems.
- Segment documentation, [Handling duplicate data](https://segment.com/docs/guides/duplicate-data/) - a vendor's deduplication window and warehouse deduplication.
- [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) - the streaming counterpart of lookback windows.
- [Backfills and Reprocessing](10-Backfills-and-Reprocessing.md) - the correction path for data later than the lookback.

## Related in the library

- [The-Distinguished-Engineer: Idempotent Event Consumers and the Inbox Pattern](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/Idempotent-Event-Consumers-Inbox-Pattern-and-Poison-Message-DLQs.md) - event-id deduplication tables in services and poison-message handling.
- [The-Distinguished-Engineer: Cloud Pub/Sub and Dataflow](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_14_Messaging_and_Streaming_Cloud_Pub_Sub_and_Dataflow.md) - managed streaming deduplication and late-data handling.
- [The-Quant-Prep: Front-to-Back Architecture](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/01-Front-to-Back-Architecture.md) - applied in finance: duplicate and reordered trade events with idempotent consumers.
- [The-Quant-Prep: EOD Risk Batch](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/13-EOD-Risk-Batch.md) - applied in finance: handling a late trade in a closed batch.
- [The-Data-Scientist: Deduplication and Entity Resolution](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/09-Deduplication-and-Entity-Resolution.md) - exact and fuzzy deduplication of a dataset during analysis; this note covers deduplication inside pipelines by event id and windowed state.
