---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework, event-collection-and-tracking]
est_hours: 2.5
aliases: [Clickstream platform, Web analytics pipeline, Product analytics platform]
sources: [Apache Flink documentation - Windows (session windows and allowed lateness) https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/, Apache Iceberg table spec https://iceberg.apache.org/spec, Apache Kafka 4.0 release announcement https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/, Apache Pinot documentation - Star-tree index https://docs.pinot.apache.org/basics/indexing/star-tree-index, AWS Price List API - AmazonS3 us-east-1 published 2026-11-29, Akidau et al. - The Dataflow Model (PVLDB 2015), Examples executed on DuckDB v2.0.1]
---

# Case Study: Clickstream Analytics Platform

## TL;DR

- Clickstream is high-volume, append-only, untrusted client data: the design is a durable collector and a Kafka log first, then everything downstream is a replayable derivation.
- Enrichment, bot filtering and sessionization run once in a stream job (Flink) that writes both a real-time rollup for live dashboards and clean event and session tables in an Iceberg lake.
- Sessions are revisable: a late mobile event can merge two sessions, so streaming sessions are provisional and a daily batch recomputation over the closed partition is the published truth.
- Real-time questions (last 15 minutes by country and page) go to a real-time OLAP engine over pre-aggregated rows; historical and ad hoc questions go to SQL over the lake or a warehouse.
- At 20 million DAU the platform ingests about 3 billion events per day, peaking near 104 thousand per second and 83 MB/s, and keeps about 95 TB of Parquet for 13 months.

## Learning objectives

- Design collection, streaming, storage and serving for clickstream data.
- Handle sessionization and late data.
- Serve both real-time and historical analytics.
- Estimate cost and capacity.

## Requirements

### Functional

- Collect page views, clicks and custom product events from web, iOS and Android clients and from server-side producers.
- Validate events against a tracking plan, enrich them (geo from IP, parsed user agent, campaign parameters) and drop or quarantine bots and malformed events.
- Stitch identity: link anonymous device ids to logged-in user ids so funnels span login.
- Produce sessions (30-minute inactivity gap) and session-level metrics.
- Serve live dashboards (active users, events and conversions over the last hours) and historical analysis (funnels, retention, cohorts) over 13 months.
- Support user erasure requests and replay of any day from raw data.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Collector availability | 99.95 percent of client requests accepted |
| Live dashboard freshness | p95 under 60 seconds from event to queryable rollup |
| Historical freshness | Daily partitions final by 03:00 UTC with at least 99.5 percent of events |
| Event loss | Under 0.01 percent after the collector acknowledges |
| Duplicates in published tables | Zero per `event_id` |
| Live query latency | p95 under 500 ms at 100 concurrent dashboard users |
| Historical query latency | p95 under 30 s for a 90-day funnel |
| Erasure | Within 30 days of request across raw and curated data |
| Replay | Any day rebuilt within 6 hours |

### Out of scope

- The client SDK internals and consent UI, which [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md) covers.
- Personalization and recommendation serving, covered in [Case Study: Recommendation Feature Pipeline](11-Case-Study-Recommendation-Feature-Pipeline.md).
- Ad billing, which needs exactly-once financial counts and is covered in [Case Study: Ad Click Aggregation](07-Case-Study-Ad-Click-Aggregation.md).

## Estimates

| Assumption | Value |
| :--- | ---: |
| Daily active users | 20 million |
| Events per user per day | 150 |
| Peak-hour factor | 3x |
| Bytes per JSON event on the wire | 800 |
| Kafka producer compression | 4x |
| Kafka replication factor and retention | 3, 3 days |
| Parquet with Zstd versus JSON | 10x smaller |
| Event retention in the lake | 13 months |
| Sessions per user per day | 2.5 |
| Bot share of events | 15 percent |
| Users in an open session at the peak | 8 percent of DAU |

The script `clickstream_estimates.py` computes:

```text
events/day            3,000,000,000
avg events/s          34,722
peak events/s         104,167
peak ingress MB/s     83
raw JSON TB/day       2.40
Kafka disk TB (3d RF3 4x) 5.4
Parquet TB/day        0.24
13-month event lake TB 95
S3 Standard tiered $/month 2,138
events after bot filter/day 2,550,000,000
sessions/day          50,000,000
session table GB/day  10.0
open sessions at peak 1,600,000
session window state GB 1.6
rollup rows/min upper bound 150,000
rollup rows 30 days 6,480,000,000
rollup rows 30 days at 10% occupancy 648,000,000
```

The arithmetic, step by step:

- $20 \times 10^6 \times 150 = 3 \times 10^9$ events per day, $3 \times 10^9 / 86{,}400 \approx 34{,}722$ per second on average and $104{,}167$ at a 3x peak.
- Peak ingress is $104{,}167 \times 800$ bytes $\approx 83$ MB/s, which a Kafka cluster of a handful of brokers absorbs comfortably.
- Kafka disk is $2.4\ \text{TB} / 4 \times 3 \times 3 = 5.4$ TB; three days of retention is the replay buffer for the stream job, while the lake holds long-term history.
- The lake grows $2.4\ \text{TB} / 10 = 0.24$ TB per day, about 95 TB over 13 months, about $2,138 per month in S3 Standard at the tiered price (first 51,200 GB at $0.023, the rest at $0.022).
- Session window state is $1.6 \times 10^6$ open sessions times about 1 KB, 1.6 GB, small enough for any state backend.
- Real-time rollups at minute grain over a 150,000-combination dimension space would be 6.5 billion rows over 30 days if fully occupied; at a 10 percent occupancy about 648 million, which a real-time OLAP engine serves well, while 30 days of raw events (about 76 billion rows) would not be worth the cost.

The estimate says storage is cheap and the hard constraints are peak ingest, late data and query latency, not volume.

## Design

```mermaid
flowchart LR
    W[Web and mobile SDKs] -->|HTTPS batch| C[Collector fleet behind load balancer]
    SS[Server-side events] --> C
    C -->|acks after write| K1[(Kafka raw-events)]
    K1 --> F[Flink: validate, enrich, bot filter, identity, dedup, sessionize]
    F -->|invalid| DLQ[(Kafka quarantine)]
    F --> K2[(Kafka clean-events)]
    F --> K3[(Kafka minute-rollups)]
    K3 --> P[Pinot real-time tables]
    K1 --> RAW[Raw sink: Iceberg raw_events]
    K2 --> CLEAN[Iceberg events and sessions_provisional]
    RAW --> B[Daily Spark batch: final sessions, identity backfill, compaction]
    B --> GOLD[Iceberg gold: sessions, funnels, daily aggregates]
    GOLD --> T[Trino or warehouse SQL]
    P --> D1[Live dashboards]
    T --> D2[BI and ad hoc analysis]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| SDK and collector | Stateless HTTP collector writing to Kafka, clients batch and retry with an `event_id` | Durable acknowledgement as close to the edge as possible; idempotent retries | Snowplow, RudderStack or Segment pipelines; cloud ingestion endpoints such as Kinesis | [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md) |
| Event log | Kafka 4.x (KRaft) with 3 days retention, keyed by device id | Replay buffer, fan-out to many consumers, per-key ordering | Amazon Kinesis, Google Pub/Sub, Redpanda | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Stream processing | Flink 2.x with RocksDB state | Event-time session windows, keyed state for dedup and identity, side outputs for late and invalid events | Spark Structured Streaming (simpler if the team already runs Spark, micro-batch latency), Kafka Streams | [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) |
| Schema management | Schema registry with a tracking plan enforced at the collector and in Flink | Breaks fail fast at the producer instead of in dashboards | Validation only in batch, which finds breaks a day late | [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md) |
| Lake tables | Apache Iceberg on S3, partitioned by `days(event_ts)` | Atomic commits, hidden partitioning, row-level deletes for erasure, readable by Spark, Trino, Flink and warehouses | Delta Lake, Hudi, warehouse-native storage | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Real-time serving | Apache Pinot with star-tree indexes over minute rollups | Sub-second aggregations at high concurrency on fresh data | ClickHouse, Apache Druid, StarRocks | [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md) |
| Batch processing | Spark on the lake for final sessions, identity backfill and compaction | Recomputes closed partitions deterministically | dbt on a warehouse if the gold layer lives there | [Spark SQL, Catalyst and Tungsten](../08-Batch-Processing/03-Spark-SQL-Catalyst-and-Tungsten.md) |
| Historical SQL | Trino over Iceberg, or a warehouse reading Iceberg | One copy of the data for many engines | Loading gold tables into Snowflake or BigQuery for BI concurrency | [Distributed Query Engines: Trino and Presto](../08-Batch-Processing/09-Distributed-Query-Engines-Trino-and-Presto.md) |
| Orchestration | Airflow or Dagster triggering daily batch after the completeness check | Publishes only closed partitions | Cron, which cannot express "wait for completeness" | [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) |

### Data model

| Dataset | Key and partitioning | Notes |
| :--- | :--- | :--- |
| `raw-events` topic | key `device_id`, 128 partitions | Exactly what the collector received, plus receive timestamp |
| `raw_events` Iceberg | `days(received_ts)` | Immutable replay source; 30-day retention after gold is built, then deleted |
| `events` Iceberg | `days(event_ts)`, sorted by `user_key, event_ts` | Validated, enriched, deduplicated by `event_id`, bots flagged |
| `identity_map` Iceberg | key `device_id` | `device_id -> user_id` with first and last seen; a slowly changing mapping |
| `sessions` Iceberg | `days(session_start)` | Final sessions from the daily batch; `sessions_provisional` from Flink |
| `minute_rollups` Pinot | time column `minute`, dimensions country, platform, page group, event type | Counts, distinct-user sketches, conversions |

The event schema follows [Event and Activity Modeling](../04-Data-Modeling/11-Event-and-Activity-Modeling.md): an envelope (`event_id`, `event_name`, `event_ts` from the client, `sent_ts`, `received_ts`, `device_id`, `user_id` nullable, `session_hint`, `schema_version`) plus a typed properties struct per event name.

## Deep dives

### Collection and the first durable write

Clickstream loss usually happens before Kafka: browsers close tabs, phones go offline, and collectors crash with buffered events.
Clients batch events, persist them locally until acknowledged, and retry with the same `event_id`, which makes delivery at-least-once and pushes deduplication downstream.
The collector acknowledges only after Kafka acknowledges the write with `acks=all`, so an accepted event survives a broker failure; idempotent producers (the default since Kafka 3.0) stop producer retries from duplicating within a partition.
Three timestamps travel with every event: the client's `event_ts` (may be wrong by minutes or days), `sent_ts` (client clock at upload) and `received_ts` (server clock).
The collector can correct client clock skew with $event\_ts + (received\_ts - sent\_ts)$, which removes most of the skew because upload latency is small compared with typical clock error; [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md) explains why event time and processing time must stay separate.

### Enrichment, bot filtering and identity in the stream

Running these once, centrally, is cheaper and more consistent than every consumer reapplying them.
The Flink job deduplicates by `event_id` with keyed state and a TTL of a few hours, which catches client retries without unbounded state; deeper duplicates are removed by the batch pass (see [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md)).
Bot filtering combines a user-agent list, data-center IP ranges and behavioural rules such as more than a threshold of events per second per device; bots are flagged, not deleted, so the rules can be changed and replayed.
Identity stitching keeps `device_id -> user_id` in keyed state when a login event arrives, and annotates later events with a `user_key`.
Events from before the login in the same session get their `user_key` only in the batch pass, because the stream cannot rewrite what it already emitted; this is the first reason the batch layer exists.

### Sessionization and late data

A session is a run of a user's events separated by less than 30 minutes of inactivity, which is a session window in Flink and a gaps-and-islands query in SQL ([SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md)).
The catch is that session windows merge: an event that arrives late and falls into a gap can join two sessions into one.
The DuckDB run below shows it, with the same query before and after a mobile client uploads an offline event from 10:32.

```sql
CREATE MACRO sessions() AS TABLE
WITH marked AS (
  SELECT *, CASE WHEN ts - LAG(ts) OVER (PARTITION BY user_id ORDER BY ts) <= INTERVAL 30 MINUTE
                 THEN 0 ELSE 1 END AS new_session
  FROM ev
), numbered AS (
  SELECT *, SUM(new_session) OVER (PARTITION BY user_id ORDER BY ts ROWS UNBOUNDED PRECEDING) AS session_no
  FROM marked
)
SELECT user_id, session_no, MIN(ts) AS session_start, MAX(ts) AS session_end, COUNT(*) AS events
FROM numbered GROUP BY user_id, session_no ORDER BY user_id, session_no;
```

| state | user_id | session_no | session_start | session_end | events |
| :--- | :--- | ---: | :--- | :--- | ---: |
| before late event | u1 | 1 | 2026-03-01 10:00:00 | 2026-03-01 10:10:00 | 2 |
| before late event | u1 | 2 | 2026-03-01 10:55:00 | 2026-03-01 11:05:00 | 2 |
| before late event | u2 | 1 | 2026-03-01 10:02:00 | 2026-03-01 10:02:00 | 1 |
| after late event | u1 | 1 | 2026-03-01 10:00:00 | 2026-03-01 11:05:00 | 5 |
| after late event | u2 | 1 | 2026-03-01 10:02:00 | 2026-03-01 10:02:00 | 1 |

User `u1` had two sessions and now has one, so any session count already published is wrong.
The design accepts this explicitly:

- Flink uses event-time session windows with a bounded-out-of-orderness watermark of a few minutes and an allowed lateness of about an hour, emitting updated session results when late events merge windows; events later than that go to a side output.
- `sessions_provisional` and the live dashboards tolerate these revisions.
- The daily batch recomputes sessions from the closed `events` partition (with a lookback across midnight for sessions that span days) and writes `sessions`, which is what funnels and finance-facing KPIs read.

Watermark choice is a trade-off between latency and completeness, covered in depth in [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).

```mermaid
sequenceDiagram
    participant App as Mobile app (offline)
    participant Col as Collector
    participant Fl as Flink session window
    participant Pv as sessions_provisional
    participant Bt as Daily batch
    participant Gd as sessions (final)
    App->>Col: 10:00 and 10:10 events (online)
    Col->>Fl: events
    Fl->>Pv: session A emitted after 30 min gap passes the watermark
    App->>Col: 10:55 and 11:05 events
    Fl->>Pv: session B emitted
    App->>Col: 10:32 event uploaded at 11:20 (late)
    Fl->>Pv: within allowed lateness, A and B merged and re-emitted
    Bt->>Gd: 03:00 next day, recompute from closed events partition
```

### Serving real-time and historical analytics

The two query classes have different physics, so they get different stores fed from the same clean stream.
Live dashboards ask small aggregations over the last minutes or hours with many concurrent users; Pinot ingests the `minute-rollups` topic directly and a star-tree index pre-aggregates over the dashboard's dimension combinations, keeping p95 well under a second.
Distinct users in a rollup are stored as mergeable sketches (HyperLogLog or Theta), so a dashboard can sum minutes into hours without double counting users; exact distincts are left to the batch layer.
Historical questions (a 90-day funnel, a retention cohort) scan large ranges with joins, which suits Trino or a warehouse over Iceberg with partition pruning on `event_ts` and sort order on `user_key`.
Each metric has one definition in the semantic layer ([Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md)), and the live and historical numbers are labelled provisional and final so nobody reconciles them by hand.

### Erasure, replay and compaction

Erasure requests arrive keyed by `user_id`, but raw events may only carry `device_id`, so the identity map resolves all device ids for a user first.
Iceberg row-level deletes (deletion vectors in format v3) remove those rows from `events` and `sessions` without rewriting whole partitions immediately; a later compaction makes the deletion physical, and snapshot expiry removes the old files, which is what the regulation actually requires ([Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md)).
Raw events are kept for only 30 days after gold is built, which bounds the erasure surface and is enough to replay any recent day.
The Flink sink commits every few minutes, so a daily compaction job merges small files toward the target file size (Iceberg's `write.target-file-size-bytes`), as sized in [Back of the Envelope Estimation](02-Back-of-the-Envelope-Estimation.md).

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Processing model | Flink stream plus daily batch recompute | Stream only (Kappa) | Batch makes late merges and identity backfill exact; cost is two code paths to keep consistent |
| Session truth | Batch-final sessions, stream-provisional sessions | Stream sessions as final | Late events merge sessions; publishing provisional as final gives drifting KPIs |
| Real-time store | Pinot over minute rollups | Raw events in ClickHouse | Rollups cut 30-day storage from tens of billions of rows to hundreds of millions; cost is that new dimensions need a rollup change |
| Lake format | Iceberg | Delta Lake | Broad multi-engine support including Trino and Flink; Delta is equally valid on Databricks |
| Dedup | Stream TTL dedup plus batch full dedup | Exactly-once end to end | Analytics tolerates a short provisional window; exactly-once at the collector is impossible with client retries |
| Bots | Flag, do not drop | Drop at the collector | Rules change; flagged events can be reclassified by replay |
| Distinct users live | HLL sketches | Exact sets | Mergeable and small; about 1 percent error is acceptable on live dashboards |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Collector or load balancer outage | Synthetic probes, request error rate, drop in events per second by platform | Multi-zone collectors; clients hold and retry locally |
| Tracking-plan break from a new app release | Schema validation failures by `app_version` in the quarantine topic | Block at registry, quarantine and alert the owning team, replay after the fix |
| Flink job down or lagging | Consumer lag in seconds, checkpoint age | Kafka retention of 3 days covers recovery; size headroom for catch-up |
| Late-event surge (app backlog upload) | Share of events behind the watermark, side-output rate | Batch pass absorbs them; dashboards show provisional labels |
| Bot attack inflates metrics | Events per device per second, sudden country or user-agent shifts | Update rules, replay the affected window, republish gold |
| Small-file explosion | Files per partition and average file size | Compaction job and longer commit intervals |
| Erasure missed in a derived table | Lineage-driven erasure audit, sampled verification queries | Erasure runs per lineage graph, not per table list |
| Silent drop in volume | Volume anomaly detection per event name and platform | [Anomaly Detection for Data](../13-Data-Quality-and-Observability/07-Anomaly-Detection-for-Data.md) on daily and hourly counts |

## Interview questions

> [!question]- sd-clickstream-why-log-first | Why put a durable log between the collector and all processing?
> It decouples a spiky, untrusted edge from every consumer and makes processing replayable.
> The collector acknowledges once Kafka has the event, so a crashed stream job loses nothing.
> New consumers and bug fixes can reread days of history from the log.

> [!question]- sd-clickstream-late-session-merge | How can a late event change sessions that were already reported?
> A late event inside the gap between two sessions bridges them into one.
> Session windows merge, so the count of sessions and their durations change after emission.
> Treat stream sessions as provisional and recompute final sessions from the closed partition.

> [!question]- sd-clickstream-dedup-where | Where do you deduplicate clickstream events and why there?
> In the stream with keyed state and a TTL for client retries, and fully in the daily batch.
> Client retries make delivery at-least-once, so the collector cannot guarantee uniqueness.
> TTL bounds state, and the batch pass catches duplicates outside the TTL.

> [!question]- sd-clickstream-two-serving-stores | Why serve live and historical analytics from different stores?
> Their access patterns differ: small fresh aggregations at high concurrency versus large scans with joins.
> A real-time OLAP engine with pre-aggregation serves the first in milliseconds.
> SQL over the lake or a warehouse serves the second without paying to keep raw history in the real-time store.

> [!question]- sd-clickstream-client-clock | How do you handle wrong client clocks in clickstream data?
> Carry event, sent and received timestamps and correct skew with $event\_ts + (received\_ts - sent\_ts)$.
> Upload latency is small relative to typical clock error, so the correction removes most skew.
> Keep the raw values so the correction can be revised.

> [!question]- sd-clickstream-identity-stitching | Why is identity stitching finished in batch even with a streaming pipeline?
> Events before the login in the same session were emitted before the stream learned the user id.
> A stream cannot rewrite what it already emitted without revisions downstream.
> The batch pass rewrites the closed partition with the identity map applied to all of a device's events.

> [!question]- sd-clickstream-bots-flag | Why flag bots instead of dropping them at the collector?
> Bot rules change, and flagged events can be reclassified by replay.
> Dropped events are gone, so a false positive is permanent data loss.
> Downstream tables filter on the flag, so the cost is only storage.

> [!question]- sd-clickstream-erasure | How do you honour a deletion request across a clickstream lake?
> Resolve all device ids for the user, apply row-level deletes in every derived table found through lineage, then compact and expire snapshots.
> Row-level deletes hide rows immediately, but old files still hold the data until snapshot expiry.
> Short raw retention limits how much data must be searched.

## Further reading

- Tyler Akidau et al., "The Dataflow Model", PVLDB 8(12), 2015 - sessions, watermarks and triggers as first-class concepts.
- [Apache Flink windows documentation](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/) - session windows, merging and allowed lateness.
- [Apache Pinot star-tree index](https://docs.pinot.apache.org/basics/indexing/star-tree-index) - how pre-aggregation keeps real-time queries fast.
- [Apache Iceberg table spec](https://iceberg.apache.org/spec) - snapshots, row-level deletes and format v3 deletion vectors.
- [Data System Design Framework](01-Data-System-Design-Framework.md) - the method this case study follows.

## Related in the library

- [The Distinguished Engineer: Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - broker internals, replication and partitioning.
- [The Distinguished Engineer: Probabilistic Structures](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Probabilistic-Structures.md) - HyperLogLog and other sketches used for live distinct counts.
- [The Distinguished Engineer: Time, Clocks and Ordering](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Time-Clocks-and-Ordering.md) - clock skew and ordering theory behind event-time correction.
