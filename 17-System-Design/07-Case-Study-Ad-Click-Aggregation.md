---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework, exactly-once-processing]
est_hours: 2.5
aliases: [Ad click aggregator, Ad event counting, Click billing pipeline]
sources: [Apache Kafka 4.4 documentation - Broker configs transaction.max.timeout.ms https://kafka.apache.org/44/configuration/broker-configs/, Apache Kafka 4.4 documentation - Producer configs transaction.timeout.ms https://kafka.apache.org/44/configuration/producer-configs/, Apache Flink documentation - Kafka connector exactly-once sink https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/, Media Rating Council - Invalid Traffic Detection and Filtration Guidelines Addendum (GIVT and SIVT), Akidau et al. - The Dataflow Model (PVLDB 2015), Examples executed on DuckDB v2.0.1]
---

# Case Study: Ad Click Aggregation

## TL;DR

- Ad clicks are money: every billable click must be counted once, invalid traffic must be removed, and every invoice line must be explainable from raw events.
- Use two paths over one immutable event log: a Flink job with exactly-once semantics produces per-ad minute counts in seconds for dashboards and budget pacing, and a batch job over the closed hour produces the billing counts that invoices use.
- Deduplicate by a click id derived from the impression id (one billable click per impression), not by event content, and make every sink idempotent so retries and replays converge.
- Late events and offline invalid-traffic decisions mean the streaming count is provisional; the batch count is final and the difference is published as adjustments, never as silent overwrites.
- Avoid the impression-click stream join on the billing path by carrying impression attributes in a signed click token; a naive 24-hour join would hold about 3 TB of state.

## Learning objectives

- Aggregate ad clicks and impressions in real time.
- Guarantee exactly-once counts for billing.
- Handle late events, fraud filtering and reconciliation.
- Design attribution joins.

## Requirements

### Functional

- Ingest impression and click events from ad servers and the click redirect service.
- Produce per-ad, per-campaign and per-advertiser counts of impressions, clicks and spend at minute grain.
- Feed budget pacing so campaigns stop serving when their budget is spent.
- Filter invalid traffic (bots, click farms, accidental double clicks) in real time where possible and offline where needed.
- Produce billing counts per advertiser per day that invoices use, with an audit trail to raw events.
- Attribute conversions to clicks (last click within a lookback window) for advertiser reporting.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Dashboard and pacing freshness | p95 under 30 s from click to count |
| Billing correctness | Exactly one billable count per valid click; final counts by T+6 hours for the previous hour |
| Durability | No accepted click lost; raw events retained 13 months for disputes |
| Late data | Clicks up to 24 hours late still counted in billing for their event-time hour |
| Query latency for advertisers | p95 under 1 s for a 30-day report on one advertiser |
| Availability of click redirect | 99.99 percent; the redirect never waits on the analytics path |

### Out of scope

- Ad selection, auctions and bidding.
- The click redirect service internals beyond the event it emits.
- Statistical modelling of invalid traffic; the platform hosts the models' outputs and replays them.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Impressions per day | 50 billion |
| Click-through rate | 0.5 percent |
| Peak factor | 3x |
| Impression and click event size | 300 and 500 bytes |
| Active ad ids | 5 million |
| Ads with a click in a given minute | 20 percent |
| Dedup state per click id | 48 bytes |
| Compact impression record for a join | 60 bytes |
| Average cost per click | $0.50 |

The script `adclick_estimates.py` computes:

```text
impressions/s avg         578,704
impressions/s peak        1,736,111
clicks/day                250,000,000
clicks/s avg              2,894
clicks/s peak             8,681
impression MB/s peak      521
click MB/s peak           4.3
impression TB/day raw     15.0
click dedup state GB (24h) 12.0
impression join state TB (24h) 3.0
aggregate rows per minute  1,000,000
aggregate rows/day         1,440,000,000
daily click revenue $      125,000,000
$ at risk per 0.1% count error/day 125,000
```

What the numbers say:

- Impressions dominate bandwidth (521 MB/s at peak, 15 TB per day), clicks are small (8,681 per second at peak) but carry the money.
- Dedup state for 24 hours of click ids is $2.5 \times 10^8 \times 48 \approx 12$ GB, which fits comfortably in RocksDB state.
- Joining every click to its impression in the stream would hold 24 hours of impressions, $5 \times 10^{10} \times 60 = 3$ TB of state, which is why the billing path avoids that join.
- At $125 million of click revenue per day, a 0.1 percent counting error is $125,000 per day, which justifies a separate, slower, exact billing path.

## Design

```mermaid
flowchart LR
    AS[Ad servers] -->|impression events| KI[(Kafka impressions)]
    AS -->|signed click URL with impression attributes| CR[Click redirect service]
    CR -->|click event, acks=all| KC[(Kafka clicks, key click_id)]
    CR -->|302 redirect| ADV[Advertiser landing page]
    KC --> FL[Flink: validate token, dedup, real-time IVT, 1-min windows]
    KI --> FI[Flink: impression counts per ad and minute]
    FL -->|transactional sink| KA[(Kafka ad-minute-counts)]
    FI --> KA
    KA --> OL[ClickHouse or Pinot: advertiser dashboards]
    KA --> PC[Budget pacing service]
    KC --> RAW[(Iceberg raw clicks and impressions)]
    KI --> RAW
    IVT[Offline IVT models] --> RAW
    RAW --> BB[Hourly Spark billing job: exact dedup, IVT, final counts]
    BB --> BILL[(Iceberg billable_clicks and adjustments)]
    BILL --> INV[Invoicing]
    BILL --> OL
    CONV[Conversion postbacks] --> RAW
    RAW --> ATT[Daily attribution job]
    ATT --> OL
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Click capture | Redirect service validates a signed token, emits a click event, then redirects | The click id and impression attributes come from the token, so dedup and attribution need no lookup | Client-side beacons, which ad blockers and page unloads drop | [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md) |
| Log | Kafka 4.x, clicks keyed by `click_id`, idempotent producers with `acks=all` | Durable acceptance before redirect returns, per-key ordering, replay | Kinesis, Pub/Sub | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Real-time aggregation | Flink with RocksDB state, event-time tumbling windows, Kafka transactional sink | Keyed dedup state, watermarks, two-phase commit to Kafka | Spark Structured Streaming with idempotent sinks; Kafka Streams with exactly-once v2 | [Exactly Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) |
| Advertiser serving | ClickHouse (ReplacingMergeTree keyed by ad and minute) or Pinot with upserts | Fast aggregates per advertiser over months, idempotent re-delivery of a minute row | Druid; a warehouse for reports only | [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md) |
| Raw store | Iceberg on object storage, partitioned by event hour | Immutable audit trail and replay source for billing and disputes | Warehouse tables | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Billing computation | Hourly Spark job over closed hours, plus a recompute for late data | Exact `COUNT(DISTINCT click_id)` with offline IVT applied | Treating the streaming count as final | [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) |
| Orchestration | Airflow or Dagster with event-hour partitions and sensors on completeness | Re-runs per hour, explicit dependencies on IVT model outputs | Cron | [Scheduling, Backfills and Dependencies](../10-Orchestration/07-Scheduling-Backfills-and-Dependencies.md) |
| Reconciliation | Stream versus batch per ad-hour, batch versus invoice totals | Detects pipeline bugs and quantifies provisional error | None, which leaves billing errors to customer complaints | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |

### Data model

| Dataset | Key and partitioning | Notes |
| :--- | :--- | :--- |
| `clicks` topic | key `click_id` | `click_id` = hash of `impression_id` (one billable click per impression), `ad_id`, `campaign_id`, `advertiser_id`, `price`, `event_ts`, `received_ts`, signals for IVT |
| `ad_minute_counts` topic and OLAP table | key (`ad_id`, `minute`) | `impressions`, `clicks`, `spend`, `version`; upserted, latest version wins |
| `raw_clicks` Iceberg | `hours(event_ts)` | Never modified; IVT labels live in a separate table joined by `click_id` |
| `billable_clicks` Iceberg | `hours(event_ts)`, `advertiser_id` | One row per billable click with the IVT model version used |
| `billing_adjustments` | (`advertiser_id`, `event_hour`, `run_id`) | Signed differences between provisional and final, and between successive final runs |

## Deep dives

### What exactly-once means here

"Exactly once" is a property of an end-to-end pipeline, not of a component, and the click path has three boundaries.
At capture, the redirect service writes to Kafka with an idempotent producer and `acks=all`, so a producer retry does not duplicate within the partition, but a client double-click or a browser retry still produces two click events, at-least-once by nature.
In processing, Flink keeps dedup state keyed by `click_id` and window state in checkpoints, and its Kafka sink writes inside Kafka transactions that commit only when a checkpoint completes, so after a failure the job restores state and the uncommitted outputs are aborted.
Downstream consumers must read with `isolation.level=read_committed` or they see aborted output.
At the serving sink, rows are upserts keyed by (`ad_id`, `minute`) with a version, so a re-delivered row overwrites instead of adding.

Transactions add latency equal to the checkpoint interval, and their timeout must outlive checkpoint plus recovery time: Flink's `KafkaSink` sets `transaction.timeout.ms` to 1 hour unless overridden (the plain Kafka 4.4 producer default is 1 minute), while brokers cap it with `transaction.max.timeout.ms`, default 15 minutes, so one of the two must be changed before the sink can start.
A transaction that times out during a long recovery is aborted by the broker, and the output it held is lost, because the checkpointed source offsets have already moved past those records.
So the timeout must exceed the longest checkpoint plus the longest restart, and the broker cap must be raised to allow it.
[Exactly Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) covers the protocol; [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) the general principle.

### Deduplication keys

Content-based dedup (same ad, same user, same second) is wrong in both directions: two genuine clicks in one second are merged, and a retry a second later is counted twice.
The robust key is a click id the system controls.
The ad server mints an `impression_id` per served impression and embeds it in the signed click URL; the redirect service derives `click_id` from it, so every click on one impression has the same id and at most one is billable.
Flink holds seen `click_id`s with a state TTL of 24 hours (about 12 GB, per the estimate), and the billing job deduplicates exactly over all retained data, so a duplicate arriving after the TTL is caught in batch.
See [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) for the general patterns.

### Late data, invalid traffic and the two counts

Two things make the streaming count provisional.
Clicks arrive late (mobile clients, retries from a failed collector, a backlog after a Kafka partition outage), and the streaming window has already fired.
Invalid traffic (IVT) has two classes in the Media Rating Council guidelines: general IVT (known bots, data-centre traffic) that rules can filter in real time, and sophisticated IVT that needs models over hours of behaviour, so its decisions come after the window.
The DuckDB run below has seven click events: a retry of `k2`, a click `k3` that the offline model later marks invalid, and a click `k5` that arrives 8 minutes late against a 2-minute allowed lateness.

```sql
CREATE TABLE stream_counts AS
WITH first_arrival AS (
  SELECT * FROM clicks
  WHERE arrival_ts <= time_bucket(INTERVAL 1 MINUTE, event_ts) + INTERVAL 3 MINUTE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY click_id ORDER BY arrival_ts) = 1
)
SELECT ad_id, time_bucket(INTERVAL 1 MINUTE, event_ts) AS minute, count(*) AS stream_clicks
FROM first_arrival GROUP BY ALL;

CREATE TABLE batch_counts AS
SELECT ad_id, time_bucket(INTERVAL 1 MINUTE, event_ts) AS minute, count(DISTINCT click_id) AS billable_clicks
FROM clicks WHERE NOT ivt_flag GROUP BY ALL;
```

| ad_id | minute | stream_clicks | billable_clicks | adjustment |
| :--- | :--- | ---: | ---: | ---: |
| ad1 | 2026-04-01 10:00:00 | 3 | 2 | -1 |
| ad2 | 2026-04-01 10:00:00 | 1 | 2 | 1 |
| ad2 | 2026-04-01 10:01:00 | 1 | 1 | 0 |

Both paths removed the retry of `k2`.
The stream counted `k3` because its real-time rules missed it, and dropped `k5` because it was too late; batch did the opposite on both.
The adjustments (-1 and +1) are published as rows in `billing_adjustments`, so the dashboard advertisers saw can be explained against the invoice rather than silently changing.

```mermaid
sequenceDiagram
    participant C as Click
    participant F as Flink (provisional)
    participant O as OLAP dashboards and pacing
    participant B as Hourly billing job (final)
    participant I as Invoice
    C->>F: event at 10:00:50, arrives 10:09:00
    F-->>F: window 10:00 already fired, event to late side output
    F->>O: provisional count for 10:00 without it
    B->>B: 10:00 hour closed at T+1h, recompute exact distinct with IVT labels
    B->>O: final count and adjustment row
    B->>I: billable clicks per advertiser per day
    Note over B: a 24h-late click triggers a recompute of its hour and a new adjustment
```

The billing job runs for an event hour once the hour is closed and the IVT model for it has run, and re-runs when late data or a new IVT decision arrives for that hour, each run producing a versioned result.
Invoices are generated from the final daily totals after a cut-off, and anything after the cut-off becomes a credit or debit on the next invoice, which is how finance wants corrections anyway.

### Budget pacing

Pacing needs spend now, not exact spend later, so it reads the provisional stream and stops serving a campaign slightly before its budget, keeping a safety margin proportional to the expected provisional error.
Under-delivery and over-delivery both cost money, so the pacing service tracks the measured stream-versus-batch error per advertiser and sets the margin from it, which is a direct use of the reconciliation output.

### Attribution joins

Attribution links a conversion (a purchase reported by the advertiser's pixel or server postback) to the click that preceded it, typically the last click within a lookback window such as 7 days.
Doing that in the stream needs click state for the whole lookback window, so it runs as a daily batch over the lake, with a provisional streaming version only where advertisers need same-day numbers.
The impression-click join is avoided entirely on the billing path: the signed click token already carries the impression's ad, campaign, placement and price.
Where analytics does need impression-level joins (view-through attribution, frequency), they run in batch on `impression_id` with partition pruning by hour, instead of 3 TB of streaming join state.
Interval-join semantics in streams are covered in [Stream-Table Duality and Streaming Joins](../09-Stream-Processing/11-Stream-Table-Duality-and-Streaming-Joins.md).

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Billing source of truth | Batch over the closed hour | Streaming count | Late data and offline IVT make the stream provisional; cost is billing latency of hours |
| Stream semantics | Exactly-once with Kafka transactions | At-least-once plus idempotent upserts only | Provisional numbers stay close to final; cost is latency equal to the checkpoint interval |
| Dedup key | `click_id` derived from `impression_id` | Content-based dedup | Correct in both directions; cost is a signed-token scheme in the ad server |
| Impression-click join | Carried in the click token | Stream interval join | Avoids 3 TB of state; cost is a larger click URL and token verification |
| Corrections | Versioned adjustments | Overwrite past counts | Explainable to advertisers and auditors; cost is an extra table and reporting logic |
| Serving store | ClickHouse or Pinot with upserts | Warehouse only | Sub-second advertiser reports; cost is another system to operate |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Redirect cannot write to Kafka | Produce error rate, redirect latency | Local disk spool with replay, and redirect anyway; losing a click costs less than breaking the redirect |
| Flink restart | Checkpoint age, restarts | Restore from checkpoint; uncommitted transactions aborted; consumers read committed only |
| Transaction timeout during long recovery | Producer fencing errors | Raise `transaction.timeout.ms` within the broker maximum; size checkpoints for fast recovery |
| Click flood from a bot farm | Clicks per device, IP or ad far above baseline | Real-time rules drop obvious cases; batch IVT removes the rest from billing |
| Late backlog after an outage | Late side-output volume | Billing recomputes affected hours; adjustments published |
| Stream and batch diverge beyond tolerance | Reconciliation per ad-hour | Alert, investigate pipeline bug before invoicing |
| IVT model regression | Shift in invalid share per publisher | Model versions recorded per billable click; re-run billing with the previous version |

## Interview questions

> [!question]- sd-ad-click-two-paths | Why compute billing in batch when the stream already counts clicks?
> The stream must emit before late clicks arrive and before offline invalid-traffic models have run.
> Billing needs counts that include late data and exclude invalid clicks, so it waits for the hour to close.
> The stream serves pacing and dashboards, the batch serves invoices, and the difference is published as adjustments.

> [!question]- sd-ad-click-exactly-once-boundaries | Where can duplicates enter an ad click pipeline, and what removes each?
> At the client (double clicks, retries), at the producer (network retries), in processing (restarts) and at the sink (re-delivery).
> A controlled click id removes client duplicates, idempotent producers handle producer retries, checkpointed state with transactions handles restarts, and keyed upserts handle re-delivery.
> No single component gives end-to-end exactly-once.

> [!question]- sd-ad-click-dedup-key | Why derive the click id from the impression id?
> It makes all clicks on one impression share an id, so at most one is billable.
> Content-based keys merge genuine clicks and miss retries that differ by a second.
> The ad server controls the id, so it is stable across retries and replays.

> [!question]- sd-ad-click-join-state | Why avoid a streaming join between impressions and clicks?
> Holding a day of impressions as join state is about 3 TB in the example.
> The click token can carry the impression's attributes, so billing needs no lookup.
> Impression-level analytics joins run in batch on the lake with partition pruning.

> [!question]- sd-ad-click-transaction-timeout | What does the Kafka transaction timeout have to do with a Flink exactly-once sink?
> Transactions stay open until the checkpoint completes, so the timeout must exceed the checkpoint interval plus recovery time.
> If it is too short the broker aborts the transaction and the pending output is lost, because the checkpointed offsets are already past it.
> Flink's `KafkaSink` defaults it to 1 hour, above the brokers' default 15-minute cap, so set it explicitly between recovery time and the broker cap.

> [!question]- sd-ad-click-ivt | How does invalid-traffic filtering affect the architecture?
> General invalid traffic can be filtered by rules in real time, but sophisticated invalid traffic needs models over hours of data.
> So the streaming count cannot be final for billing.
> Record the model version per billable click so billing can be re-run when a model changes.

> [!question]- sd-ad-click-corrections | How do you correct a count advertisers have already seen?
> Publish versioned adjustment rows instead of overwriting history.
> The dashboard total plus adjustments equals the invoice, which can be explained line by line.
> Corrections after the invoice cut-off become credits or debits on the next invoice.

> [!question]- sd-ad-click-pacing | Why does budget pacing read provisional counts, and how does it stay safe?
> Pacing needs current spend, and final counts arrive hours later.
> It stops serving slightly early, with a margin set from the measured stream-versus-batch error per advertiser.
> Reconciliation therefore feeds an operational control, not just a report.

## Further reading

- [Apache Flink Kafka connector](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/) - exactly-once sink and transaction timeout guidance.
- [Kafka 4.4 broker configuration](https://kafka.apache.org/44/configuration/broker-configs/) - transaction limits.
- Tyler Akidau et al., "The Dataflow Model", PVLDB 8(12), 2015 - triggers, accumulation and retractions for revised results.
- Media Rating Council, *Invalid Traffic Detection and Filtration Guidelines Addendum* - the GIVT and SIVT classes.
- [Case Study: Clickstream Analytics Platform](03-Case-Study-Clickstream-Analytics-Platform.md) - the same provisional-versus-final pattern for sessions.

## Related in the library

- [The Distinguished Engineer: Idempotency and Delivery](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Idempotency-and-Delivery.md) - delivery guarantees and idempotency keys in services.
- [The Distinguished Engineer: Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - transactions, idempotent producers and broker internals.
- [The Distinguished Engineer: Probabilistic Structures](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Probabilistic-Structures.md) - sketches for unique-reach metrics alongside exact billing counts.
