---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework, time-series-databases]
est_hours: 2
aliases: [Device telemetry platform, Industrial IoT data platform, Sensor data pipeline]
sources: [Pelkonen et al. - Gorilla - A Fast Scalable In-Memory Time Series Database (PVLDB 8(12) 2015), OASIS - MQTT Version 5.0 (2019), ClickHouse documentation - CREATE TABLE column codecs https://clickhouse.com/docs/sql-reference/statements/create/table, ClickHouse documentation - TTL for hot warm cold and rollups https://clickhouse.com/docs/guides/developer/ttl, Apache Iceberg table spec https://iceberg.apache.org/spec, Examples executed on DuckDB v2.0.1]
---

# Case Study: IoT Telemetry Platform

## TL;DR

- Ten million devices reporting 20 metrics every 10 seconds produce 1 million messages and 20 million points per second; the platform is an MQTT edge, a Kafka buffer, a stream processor, a hot time-series store and a cold lake.
- The device side is what makes IoT different from server metrics: intermittent connectivity, store-and-forward backlogs, reconnect storms, drifting clocks, and replays that arrive hours late and out of order.
- Every message carries a per-device sequence number and both device and receive timestamps, so the pipeline can deduplicate replays, detect gaps and correct clock drift.
- Tiering is driven by arithmetic: 1-minute rollups of 10-second data are larger than the Gorilla-compressed raw points, so the hot store keeps raw for 7 days, 5-minute rollups for 90 days and hourly rollups for 2 years, and raw goes to a 90-day Parquet lake.
- Real-time alerting runs in the stream on event time with per-device state, and uses the sequence gap and last-seen time to tell "device is fine" from "device went silent".

## Learning objectives

- Ingest high-volume device telemetry.
- Store hot, warm and cold telemetry.
- Downsample and alert in real time.
- Handle intermittent connectivity and clock drift.

## Requirements

### Functional

- Accept telemetry from 10 million devices over MQTT, with device authentication by X.509 certificates.
- Store per-device time series for interactive charts and fleet-wide aggregates.
- Downsample into coarser rollups and expire raw data on a schedule.
- Raise alerts on thresholds, rate of change and silence (no data), with notification to operations.
- Join telemetry with the device registry (model, firmware, site, customer) for analysis.
- Accept backlogs from devices that were offline for up to 72 hours.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Ingest | 1 million messages per second sustained, 2x for reconnect storms |
| Alert latency | p95 under 30 s from measurement to notification for connected devices |
| Interactive query | p95 under 1 s for one device over 7 days, under 5 s for a site over 90 days |
| Data loss | None after the broker acknowledges a QoS 1 message |
| Late data | Backlogs up to 72 hours ingested and placed at their event time |
| Retention | Raw 7 days hot and 90 days cold; 5-minute rollups 90 days; hourly rollups 2 years |
| Multi-tenancy | Customers see only their devices |

### Out of scope

- Firmware updates and device command and control.
- Server and application metrics, which The Distinguished Engineer's metrics-platform design covers.
- Predictive-maintenance model training, which reads the cold lake.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Devices | 10 million |
| Reporting interval and metrics per message | 10 s, 20 |
| Message size with envelope | 200 bytes (Protobuf) |
| Hot compressed size per point | 1.37 bytes (Gorilla paper average) |
| Cold Parquet size per point | 3 bytes |
| Rollup row (min, max, sum, count, last) | 14 bytes |
| Offline scenario | 1 million devices offline 72 hours |
| Spare ingest capacity for catch-up | 300 MB/s |
| Per-device backlog upload rate | 10 KB/s |

The script `iot_estimates.py` computes:

```text
messages/s                1,000,000
points/s                  20,000,000
ingress MB/s              200
points/day                1,728,000,000,000
active series             200,000,000
hot TSDB 7d TB (1.37 B/pt, before replication) 16.6
cold raw Parquet TB/year  1,892
cold raw Parquet TB for 90 days 467
rollup row bytes          14
raw bytes per series-minute in TSDB 8.2
1-min rollups 90d TB (no saving vs raw)  362.9
raw TSDB 90d TB (for comparison) 213.1
5-min rollups 90d TB      72.6
1-hour rollups 2y TB      49.1
backlog TB after 72h outage of 1M devices 5.2
drain hours at 300 MB/s spare 4.8
per-device backlog MB 5.2
per-device drain minutes at 10 KB/s 8.6
aggregate rate if all reconnect at once MB/s 10,000
```

What the numbers say:

- $10^7 / 10 = 10^6$ messages per second, $2 \times 10^7$ points per second, 200 MB/s of ingress, 1.7 trillion points per day across 200 million series.
- Seven days of raw points at 1.37 bytes is 16.6 TB before replication, which a clustered hot store holds on SSD.
- A one-minute series of 10-second data is 6 points, $6 \times 1.37 = 8.2$ bytes compressed, while one rollup row is about 14 bytes, so 1-minute rollups save nothing; downsampling only pays when the factor is large (5-minute rollups are 72.6 TB for 90 days versus 213.1 TB of raw at the same retention).
- Cold raw Parquet is 1.9 PB per year at 3 bytes per point, so raw is kept 90 days (467 TB) and long history lives in rollups, unless a product need justifies more.
- A 72-hour outage of 1 million devices leaves 5.2 TB of backlog; at 300 MB/s of spare capacity it drains in 4.8 hours, but if every device uploads at 10 KB/s at once the edge would see 10 GB/s, so reconnects must be throttled.

## Design

The metrics-platform pattern applies here in brief: a Kafka buffer absorbs high-rate numeric ingest, a time-series store keeps compressed chunks, and series cardinality is the main scaling limit.
This case study spends its words on the device side and the tiering policy, and links The Distinguished Engineer's metrics-platform design for the rest.

```mermaid
flowchart LR
    D[Devices with local buffer] -->|MQTT 5 over TLS, QoS 1| LB[Load balancer]
    LB --> BR[MQTT broker cluster]
    BR -->|bridge, key device_id| K[(Kafka telemetry-raw)]
    REG[(Device registry: Postgres)] -->|CDC| KR[(Kafka device-registry)]
    K --> FL[Flink: decode, dedup by seq, clock correction, enrich]
    KR --> FL
    FL --> KC[(Kafka telemetry-clean)]
    FL --> AL[Alert operators: thresholds, rate, silence]
    AL --> NT[Notification service]
    KC --> CH[(ClickHouse hot store: raw 7d, rollups via materialized views)]
    KC --> ICE[(Iceberg cold lake: raw 90d)]
    CH --> API[Query API with tenant filter]
    API --> UI[Dashboards and customer apps]
    ICE --> ML[Batch analytics and model training]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Device protocol | MQTT 5 with QoS 1, persistent sessions, TLS client certificates | Small overhead on constrained networks, at-least-once delivery, session resumption | HTTPS batches (simpler, heavier), CoAP, AMQP | [Ingestion Patterns](../07-Ingestion-and-Integration/01-Ingestion-Patterns.md) |
| Broker | Clustered MQTT broker (EMQX, HiveMQ) or a managed service (AWS IoT Core, Azure IoT Hub) | Millions of concurrent connections, bridge to Kafka | Self-built gateways | [Managed Streaming Services](../09-Stream-Processing/12-Managed-Streaming-Services.md) |
| Buffer | Kafka 4.x, `telemetry-raw` keyed by `device_id` | Decouples broker from processing, per-device ordering, replay for backfills | Kinesis, Pulsar | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Stream processing | Flink with keyed state per device | Sequence dedup, drift correction, silence timers, broadcast registry join | Kafka Streams, Spark Structured Streaming | [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) |
| Hot store | ClickHouse MergeTree ordered by (`tenant_id`, `device_id`, `metric`, `ts`) with `DoubleDelta` and `Gorilla` codecs, rollups by materialized views, TTL | Columnar time-series compression, fast per-device range scans and fleet aggregates, SQL | TimescaleDB, InfluxDB, Apache IoTDB, QuestDB | [Time Series Databases](../03-Database-Internals/09-Time-Series-Databases.md) |
| Cold store | Iceberg on object storage, partitioned by `days(event_ts)`, sorted by `device_id` | Cheap long retention, replay, ML training with Spark | Raw Parquet without a table format | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Registry | PostgreSQL with CDC into Kafka | Device metadata is relational and changes slowly; CDC keeps the stream join current | Static lookup files | [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) |

### Data model

| Dataset | Key | Notes |
| :--- | :--- | :--- |
| MQTT topic `tenants/{tenant}/devices/{device}/telemetry` | device | Protobuf: `seq`, `device_ts`, `sent_ts`, metrics array, firmware |
| `telemetry-raw` (Kafka) | `device_id` | Adds `broker_received_ts`; partitioned so one device stays ordered |
| `telemetry` (ClickHouse) | (`tenant_id`, `device_id`, `metric`, `ts`) | Raw values for 7 days |
| `telemetry_5m`, `telemetry_1h` | Same key, bucketed `ts` | `min`, `max`, `sum`, `count`, `last`; average is `sum / count` so rollups re-aggregate correctly |
| `telemetry` (Iceberg) | `days(event_ts)`, sorted by `device_id` | Raw for 90 days, including corrected and original timestamps |
| `device_state` (Flink state) | `device_id` | Last `seq`, last seen, clock offset estimate, alert state |

Rollups store `sum` and `count` rather than `avg` because averages of averages are wrong when buckets have different counts, which they will after gaps and backlogs.

## Deep dives

### Store-and-forward and reconnect storms

Devices on cellular or factory networks lose connectivity routinely, so each device buffers messages locally (bounded by flash size, here 72 hours) and uploads them when it reconnects.
MQTT QoS 1 gives at-least-once delivery: the broker acknowledges each message, and the device resends anything unacknowledged, so the pipeline must expect duplicates.
When a cell tower or regional network recovers, a million devices reconnect within minutes, which is the platform's real peak.
The estimate shows the problem: 5.2 TB of backlog, 10 GB/s of demand if every device uploaded at full speed, against 300 MB/s of spare capacity.
Three controls handle it:

- Devices reconnect with randomized exponential backoff and jitter, so connection attempts spread out instead of arriving in one second.
- Devices send live data first and backlog at a throttled rate (here 10 KB/s per device, about 8.6 minutes per device), and the broker can enforce per-client rate limits.
- Kafka absorbs the burst and Flink drains it at its own pace; the hot store accepts out-of-order inserts by event time.

Separating live from backlog matters for alerting: a backlog reading from yesterday should not page anyone today.

### Sequence numbers, deduplication and gap detection

Each device increments a sequence number per message, persisted across reboots.
That one field does three jobs: deduplicate replays (same `device_id` and `seq`), order messages whose timestamps are unreliable, and detect loss (a gap in `seq`).
The DuckDB run below has a replayed message (seq 103 twice) and a message still buffered on the device (seq 105), and computes the 1-minute rollup a hot store would hold:

```sql
WITH dedup AS (
  SELECT * FROM readings QUALIFY ROW_NUMBER() OVER (PARTITION BY device_id, seq ORDER BY ts) = 1
)
SELECT device_id, time_bucket(INTERVAL 1 MINUTE, ts) AS minute,
       count(*) AS n, min(temp_c) AS min_c, max(temp_c) AS max_c, round(avg(temp_c), 2) AS avg_c,
       max(seq) - min(seq) + 1 - count(*) AS missing_seq
FROM dedup GROUP BY ALL ORDER BY device_id, minute;
```

| device_id | minute | n | min_c | max_c | avg_c | missing_seq |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| dev-7 | 2026-02-10 08:00:00 | 5 | 21.4 | 35.9 | 24.5 | 1 |
| dev-7 | 2026-02-10 08:01:00 | 2 | 22.0 | 22.1 | 22.05 | 0 |
| dev-9 | 2026-02-10 08:00:00 | 2 | 19.0 | 19.1 | 19.05 | 0 |

The replay did not inflate the count, and `missing_seq = 1` records that the 08:00 bucket is incomplete, so a consumer knows the average may move when seq 105 arrives.
In production Flink keeps a per-device window of recently seen sequence numbers for deduplication within the stream, and the hot store uses a deduplicating engine or idempotent inserts keyed by (`device_id`, `seq`) for anything later; [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) covers the general patterns.
Rollups that are already written are recomputed for buckets that receive late points, which ClickHouse handles by re-aggregating partial aggregate states at merge and query time.

### Clock drift and event time

Cheap device clocks drift by seconds per day, and devices that reboot without network time may report 1970 or a date years ahead.
Each message carries `device_ts` (when measured, device clock), `sent_ts` (when sent, device clock) and the broker adds `received_ts` (server clock).
Flink estimates each device's offset as $received\_ts - sent\_ts$ minus a small transit allowance, smooths it per device, and computes $event\_ts = device\_ts + offset$.
For backlog messages the offset at send time still applies, because measurement and send used the same drifting clock, as long as the device did not reboot in between, which the firmware signals with a boot counter.
Readings with implausible timestamps (before the device was manufactured, or in the future after correction) go to a quarantine topic instead of polluting partitions.
The theory of physical clocks and why event time must be separated from processing time is in [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md).

```mermaid
sequenceDiagram
    participant Dev as Device (clock 40 s fast)
    participant Br as MQTT broker
    participant Fl as Flink
    Dev->>Dev: measure at device_ts 12:00:40 (true 12:00:00)
    Dev->>Br: send at sent_ts 12:00:41
    Br->>Fl: received_ts 12:00:01.2
    Fl->>Fl: offset = 12:00:01.2 - 12:00:41 = -39.8 s
    Fl->>Fl: event_ts = 12:00:40 - 39.8 s = 12:00:00.2
```

### Real-time alerting

Alerts run in Flink on event time, keyed by device, so a threshold rule ("temperature above 80 for 2 minutes") is a keyed state machine, and rate-of-change rules compare consecutive readings in order of `seq`.
Silence detection is the subtle one: an alert for "no data for 5 minutes" must not fire for a device that is merely offline and buffering, and must not fire on stream restart for every device at once.
The job keeps a processing-time timer per device that is reset on every live message, and suppresses the alert if the device's network session is known to be down (from broker connection events), escalating only after a longer threshold.
Backlog messages update state and rollups but are flagged so they never trigger real-time notifications.
Alert definitions are per-tenant configuration broadcast to the job (Flink broadcast state), so customers can change thresholds without a redeploy.
Watermarks are per-partition, and a few silent partitions can stall them; idleness detection on sources keeps event time moving, see [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).

### Hot, warm and cold tiers

The tiering policy follows from the estimate, not from habit:

| Tier | Data | Store | Retention | Size |
| :--- | :--- | :--- | :--- | ---: |
| Hot | Raw points | ClickHouse on SSD | 7 days | 16.6 TB before replication |
| Warm | 5-minute rollups | ClickHouse, TTL to cheaper volume | 90 days | 72.6 TB |
| Long | Hourly rollups | ClickHouse | 2 years | 49.1 TB |
| Cold | Raw points | Iceberg on object storage | 90 days | 467 TB |

ClickHouse implements this with materialized views that write rollup tables on insert and TTL rules that delete raw rows after 7 days or move parts `TO VOLUME` on cheaper disks.
Queries route by range: under 7 days read raw, up to 90 days read 5-minute rollups, beyond that hourly, and the API does this routing so dashboards do not.
Retention and deletion policy, including customer offboarding, is in [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md).

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Device protocol | MQTT QoS 1 | QoS 2 exactly-once | QoS 2 doubles round trips per message; sequence dedup gives the same result cheaply |
| Ordering and dedup | Per-device sequence numbers | Timestamps | Clocks drift and reset; sequence numbers do not |
| Hot store | ClickHouse | A dedicated TSDB (InfluxDB, TimescaleDB) | SQL joins with registry data and fleet aggregates; cost is tuning MergeTree keys and merges |
| Downsampling | 5-minute and hourly | 1-minute | 1-minute rollups are larger than compressed raw at 10-second resolution |
| Cold raw retention | 90 days | Years | Raw is 1.9 PB per year; long history lives in rollups unless a product need pays for it |
| Backlog handling | Throttled upload, live first | Upload everything on reconnect | Prevents reconnect storms from starving live data |
| Alert semantics | Event time with silence suppression | Processing time | Avoids false alerts from backlogs and restarts; cost is more state and connection-event plumbing |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Reconnect storm after regional outage | Connection rate, broker CPU, Kafka produce latency | Jittered backoff in firmware, per-client rate limits, live-first uploads |
| Broker node loss | Broker cluster health, session takeovers | Persistent sessions on surviving nodes; devices retry unacknowledged messages |
| Device clock reset | Implausible `event_ts`, boot counter change | Quarantine, recompute offset after next live message |
| Duplicate replays inflate rollups | Sequence duplicates per device | Dedup by (`device_id`, `seq`) in stream and store |
| Cardinality explosion from a firmware bug emitting new metric names | Series count per tenant and firmware | Per-tenant series limits, reject unknown metric names |
| Mass silence alerts on job restart | Alert rate spike | Restore timers from state, suppress for a grace period after restart |
| Hot store merges fall behind | Parts per partition, insert latency | Larger insert batches from Kafka, tune merges, add shards |
| Stale registry join | Registry CDC lag | Alert on lag; treat unknown devices as quarantined rather than dropping |

## Interview questions

> [!question]- sd-iot-seq-numbers | Why should each device send a sequence number?
> It deduplicates at-least-once replays, orders messages when clocks are wrong and detects lost messages.
> Timestamps cannot do any of these reliably because device clocks drift and reset.
> The cost is persisting the counter across reboots in firmware.

> [!question]- sd-iot-reconnect-storm | What is a reconnect storm and how do you design for it?
> After a network outage, many devices reconnect at once and upload their backlogs, creating the platform's real peak.
> In the example 1 million devices hold 5.2 TB and would demand 10 GB/s if uploads were unthrottled.
> Use jittered backoff, live-first throttled backlog uploads, broker rate limits and Kafka as the buffer.

> [!question]- sd-iot-clock-drift | How do you correct device clock drift?
> Send device measurement and send timestamps, add the broker receive time, and estimate offset as receive minus send.
> Apply that offset to the measurement time, including for buffered messages if the device did not reboot.
> Quarantine readings whose corrected time is implausible.

> [!question]- sd-iot-rollup-size | Why can 1-minute rollups of 10-second data take more space than the raw data?
> Each rollup row holds several aggregates, about 14 bytes, while 6 raw points compress to about 8 bytes with Gorilla-style encoding.
> Downsampling saves space only when the reduction factor is large.
> Choose rollup resolutions by computing sizes, not by convention.

> [!question]- sd-iot-rollup-sum-count | Why store sum and count in rollups instead of the average?
> Averages of averages are wrong when buckets contain different numbers of points.
> Gaps and late backlogs make counts uneven.
> Sum and count re-aggregate correctly to any coarser bucket.

> [!question]- sd-iot-silence-alert | How do you alert on a device going silent without paging for every offline device?
> Keep a per-device timer reset by live messages and check broker connection events before alerting.
> A device known to be disconnected is buffering, so escalate only after a longer threshold.
> Restore timers from state and apply a grace period after job restarts.

> [!question]- sd-iot-qos | Why use MQTT QoS 1 rather than QoS 2?
> QoS 2 adds a multi-step handshake per message, which costs battery, bandwidth and latency on constrained devices.
> QoS 1 duplicates are removed cheaply with sequence-number deduplication downstream.
> End-to-end exactly-once needs downstream dedup anyway because devices also replay after reboots.

> [!question]- sd-iot-tiering | How do you decide hot, warm and cold retention for telemetry?
> Compute the bytes per tier from points per second, compression and retention, then match tiers to query patterns.
> Recent raw data serves per-device debugging, rollups serve trends, and the cold lake serves replay and training.
> In the example raw is 1.9 PB per year in Parquet, so long history lives in rollups.

## Further reading

- Tuomas Pelkonen et al., "Gorilla: A Fast, Scalable, In-Memory Time Series Database", PVLDB 8(12), 2015 - delta-of-delta timestamps and XOR value compression.
- OASIS, *MQTT Version 5.0*, 2019 - QoS levels, persistent sessions and session expiry.
- [ClickHouse column codecs](https://clickhouse.com/docs/sql-reference/statements/create/table) and [TTL for tiering and rollups](https://clickhouse.com/docs/guides/developer/ttl) - the mechanics of the hot and warm tiers.
- [Time Series Databases](../03-Database-Internals/09-Time-Series-Databases.md) - storage engines and their trade-offs.
- [Case Study: Log Analytics Platform](12-Case-Study-Log-Analytics-Platform.md) - a similar ingest and tiering problem with text instead of numbers.

## Related in the library

- [The Distinguished Engineer: Design a Metrics Platform](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/16-Metrics-Platform/design.md) - high-rate numeric ingest, Kafka buffering, compressed TSDB chunks and cardinality.
- [The Distinguished Engineer: Time, Clocks and Ordering](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Time-Clocks-and-Ordering.md) - clock theory behind drift correction.
- [The Distinguished Engineer: Backpressure and Tail Latency](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Backpressure-and-Tail-Latency.md) - load shedding and backpressure for reconnect storms.
