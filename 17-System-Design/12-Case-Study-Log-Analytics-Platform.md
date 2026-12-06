---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework, real-time-olap-engines]
est_hours: 2
aliases: [Centralized logging platform, Observability data pipeline, Log pipeline]
sources: [OpenTelemetry documentation - Collector https://opentelemetry.io/docs/collector/, Vector documentation - Buffering model https://vector.dev/docs/architecture/buffering-model/, Grafana Loki documentation - Labels https://grafana.com/docs/loki/latest/get-started/labels/, ClickHouse documentation - TTL for hot warm cold and rollups https://clickhouse.com/docs/guides/developer/ttl, AWS Price List API - AmazonS3 us-east-1 published 2026-11-29, Examples executed on DuckDB v2.0.1]
---

# Case Study: Log Analytics Platform

## TL;DR

- A log platform is a high-volume, bursty, mostly write-only pipeline whose few reads are urgent: an engineer searching during an incident, exactly when log volume spikes.
- The design separates three access patterns into three tiers fed from one Kafka buffer: a search index for the last 7 days, a columnar store for 30 days of aggregations, and a compressed archive in object storage for a year.
- Backpressure is planned, not improvised: agents buffer on local disk, Kafka absorbs bursts and downstream outages, and the pipeline sheds or samples low-value logs (DEBUG) before it drops anything important.
- Parsing, enrichment, PII redaction and routing happen once in a stream processing layer, so every tier receives structured, policy-compliant records.
- At 20 TB of raw logs per day, the full-text index is the cost driver (about 179 TB for 7 days with one replica, after sampling), so what gets indexed, for how long and at which sampling rate are the central decisions.

## Learning objectives

- Ingest logs from many services at high volume.
- Index logs for search and aggregate for metrics.
- Tier storage for retention and cost.
- Handle bursty load and backpressure.

## Requirements

### Functional

- Collect application, system, audit and access logs from about 5,000 services on Kubernetes and VMs.
- Parse unstructured and structured (JSON) logs into a common schema with service, environment, level, trace id and attributes.
- Full-text and field search over recent logs, with live tail.
- Aggregations over longer periods (error rates, latency distributions from access logs, top endpoints) and log-derived metrics.
- Retention per log class: application logs 30 days queryable, audit logs 1 year, with legal hold.
- Redact secrets and personal data before storage; restrict access per team.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Ingestion delay | p95 under 30 s from emission to searchable |
| Search latency | p95 under 5 s for a 1-hour query over one service; under 30 s for 24 hours across services |
| Aggregation latency | p95 under 10 s for 30-day error-rate queries |
| Burst handling | 5x peak for 1 hour without losing WARN and above |
| Durability | No loss of audit logs; best-effort sampling allowed only for DEBUG |
| Cost | Under an agreed cost per GB ingested, reported per team |
| Isolation | One noisy service cannot degrade search for others |

### Out of scope

- Metrics and traces pipelines (the same collector and Kafka can carry them; the stores differ).
- Managed log service internals and incident triage workflows, which The Distinguished Engineer covers.
- Search-cluster internals such as shard allocation and sizing.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Raw logs per day | 20 TB |
| Average line | 500 bytes |
| Peak factor, incident burst on top of peak | 3x, 5x |
| DEBUG share of volume, DEBUG sampling rate | 40 percent, 10 percent |
| Search index size per copy relative to raw | 1.0x (measure with your mappings) |
| Search retention and copies | 7 days, primary plus one replica |
| Columnar compression versus raw, retention | 10x, 30 days |
| Archive | Parquet at 10x, 365 days, unsampled, S3 Standard-IA |
| Kafka | 24 hours, 4x compression, RF 3 |

The script `logs_estimates.py` computes:

```text
lines/day                    40,000,000,000
lines/s avg                  462,963
lines/s peak                 1,388,889
lines/s incident burst       6,944,444
ingress MB/s avg             231
ingress MB/s incident burst  3,472
TB/day after DEBUG sampling  12.8
search tier TB (7d, 2 copies) 179
columnar tier TB (30d)       38.4
archive TB (365d, unsampled, Parquet) 730
archive $/month in Standard-IA 9,125
Kafka TB (24h, 4x, RF3)      15
backlog TB from a 1h incident burst above peak capacity 10.00
```

What the numbers say:

- $20 \times 10^{12} / 500 = 4 \times 10^{10}$ lines per day, 463,000 per second on average, 1.39 million at peak, and 6.9 million per second (3.5 GB/s) in an incident burst.
- Sampling DEBUG at 10 percent cuts indexed volume from 20 to 12.8 TB per day, and with 7 days and one replica the search tier is about 179 TB, the most expensive tier by far because it lives on fast disks with an inverted index.
- The columnar tier holds 30 days of the same data in 38.4 TB, almost five times less than 7 days of search index, which is why long-range analytics should not run on the search cluster.
- A year of unsampled archive is 730 TB, about $9,125 per month in S3 Standard-IA at $0.0125 per GB-month.
- If the processing layer is sized for peak, a 1-hour incident burst leaves a 10 TB uncompressed backlog, which the 24-hour Kafka buffer absorbs (about 2.5 TB compressed per copy) and drains after the burst.

## Design

```mermaid
flowchart LR
    subgraph Hosts[Kubernetes nodes and VMs]
      APP[Services write stdout and files] --> AG[Agent: Vector, Fluent Bit or OTel Collector with disk buffer]
    end
    AG -->|batches, compressed| K[(Kafka logs-raw, keyed by service)]
    K --> PR[Processing: parse, enrich, redact, sample, route]
    PR -->|unparsed| DLQ[(Kafka logs-unparsed)]
    PR --> KS[(Kafka logs-structured)]
    KS --> OS[(OpenSearch: 7 days, per-team indices)]
    KS --> CH[(ClickHouse: 30 days, log analytics and derived metrics)]
    KS --> ARC[(Iceberg on S3: 365 days archive)]
    OS --> UI[Search UI and live tail]
    CH --> DB[Dashboards and alert rules]
    ARC --> RH[Rehydrate or query with Trino for investigations and audits]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Agent | Vector or Fluent Bit as a DaemonSet, or the OpenTelemetry Collector | Low overhead, disk buffering, Kubernetes metadata, batching to Kafka | Vendor agents tied to one backend | [Monitoring, Logging and Alerting](../15-DataOps-and-Infrastructure/05-Monitoring-Logging-and-Alerting.md) |
| Buffer | Kafka 4.x, 24 hours, keyed by service | Absorbs bursts and downstream outages, fans out to three tiers, replay after parser fixes | Direct agent-to-backend shipping (no burst absorption), Kinesis | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Processing | Vector aggregators or Flink for parse, enrich, redact, sample and route | Policy applied once; stateless and horizontally scalable | Ingest pipelines inside the search engine, which couple parsing to indexing load | [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) |
| Search tier | OpenSearch or Elasticsearch, daily indices per team, 7 days | Full-text search, live tail, familiar query UI | Grafana Loki (indexes labels only, much cheaper, slower grep-style search) | [NoSQL Databases for Data Engineers](../03-Database-Internals/07-NoSQL-Databases-for-Data-Engineers.md) |
| Analytics tier | ClickHouse MergeTree ordered by (`service`, `level`, `ts`), with TTL and materialized views for log-derived metrics | Columnar compression and fast aggregations over weeks | Apache Pinot, Apache Druid, a warehouse | [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md) |
| Archive | Iceberg tables of Parquet with Zstd on S3, partitioned by day and service | Cheapest durable storage, queryable with Trino or Spark, schema evolution | Compressed raw files in object storage without a table format | [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) |
| Ad hoc archive queries | Trino over Iceberg | Investigations and audits without rehydrating into search | Rehydrating a time range into a temporary search index | [Distributed Query Engines: Trino and Presto](../08-Batch-Processing/09-Distributed-Query-Engines-Trino-and-Presto.md) |

### Data model

| Field | Type | Notes |
| :--- | :--- | :--- |
| `ts` | timestamp with ms precision | Parsed from the line; `ingest_ts` kept separately |
| `service`, `env`, `cluster`, `namespace`, `pod` | low-cardinality strings | From agent metadata, indexed everywhere |
| `level` | enum | Drives sampling and retention |
| `trace_id`, `span_id` | strings | Links to traces; indexed as exact-match only |
| `message` | text | Full-text indexed in the search tier only |
| `attributes` | map of string to string | Structured fields from JSON logs; only allow-listed keys are indexed |
| `log_class` | enum | application, access, audit, security; decides retention |

High-cardinality fields (request ids, user ids, URLs with ids) are stored but not indexed as aggregatable keywords in the search tier, because each distinct value adds to index size and heap use; in ClickHouse they are ordinary columns.

## Deep dives

### Backpressure from the host to the stores

Log volume is highest exactly when something is wrong, and the platform must not lose the logs that explain the incident.
Each hop handles overload explicitly:

- **Agent.** Vector and Fluent Bit buffer in memory or on local disk and, by default, apply backpressure to their sources when the buffer is full; the buffer is sized for minutes of peak output per node, and DEBUG is routed through a separate pipeline whose buffer drops new events when full, so it is shed before WARN and above ever block.
- **Kafka.** Sized for throughput at peak with headroom, and 24 hours of retention so that a slow or failed store does not push back on agents at all; the estimate shows a 1-hour burst leaves about 10 TB of uncompressed backlog, which Kafka holds comfortably.
- **Processing.** Autoscales on consumer lag; under sustained overload it switches to a degraded mode that samples DEBUG and INFO from the noisiest services harder.
- **Stores.** Each tier consumes independently, so a slow OpenSearch cluster delays search but not the archive, and recovery is a lag drain.

```mermaid
sequenceDiagram
    participant S as Noisy service
    participant A as Agent with disk buffer
    participant K as Kafka
    participant P as Processing
    participant O as OpenSearch
    S->>A: 5x log volume during incident
    A->>K: forwards at network speed, buffer absorbs short stalls
    K->>P: lag grows, autoscaling adds consumers
    P->>P: degrade: sample DEBUG to 1 percent for top talkers
    P->>O: indexing throttled by cluster, lag held in Kafka
    Note over K,O: WARN and above never sampled, and lag drains after the burst
```

Per-team quotas enforce isolation: each team has an ingest budget, and a service that exceeds it is sampled harder or rate-limited at the processor, with an alert to the owner, so one runaway debug flag cannot fill the search cluster.

### Parsing, enrichment and redaction once

Parsing at query time is flexible but slow and repeated; parsing at ingest is fast to query but must handle format drift.
The processing layer parses known formats (JSON, access logs, language-specific formats) with per-service rules, enriches with Kubernetes metadata and ownership, redacts secrets and personal data with pattern and allow-list rules, and routes by `log_class`.
Lines that fail to parse are not dropped: they go to an unparsed topic and are still indexed as raw text, and the unparsed rate per service is a monitored metric.
The DuckDB run below shows the shape of the parse and the first aggregation, including one malformed line:

```sql
CREATE TABLE parsed AS
SELECT line,
       try_strptime(regexp_extract(line, '^(\S+)', 1), '%Y-%m-%dT%H:%M:%S.%gZ') AS ts,
       regexp_extract(line, '^\S+\s+(\S+)', 1) AS service,
       regexp_extract(line, '^\S+\s+\S+\s+(\w+)', 1) AS level,
       TRY_CAST(regexp_extract(line, 'status=(\d+)', 1) AS INTEGER) AS status,
       TRY_CAST(regexp_extract(line, 'latency_ms=(\d+)', 1) AS INTEGER) AS latency_ms
FROM raw_lines;
```

| unparsed_lines | total_lines |
| ---: | ---: |
| 1 | 7 |

| service | minute | requests | errors_5xx | max_latency_ms |
| :--- | :--- | ---: | ---: | ---: |
| checkout-api | 2026-09-14 10:00:00 | 4 | 2 | 1203 |
| search-api | 2026-09-14 10:00:00 | 1 | 0 | 18 |
| search-api | 2026-09-14 10:01:00 | 1 | 0 | 2 |

`try_strptime` and `TRY_CAST` turn malformed values into NULLs instead of failing the batch, and the unparsed count makes that visible rather than silent.
The per-minute error counts are a log-derived metric; computing them in ClickHouse materialized views on ingest means dashboards and alerts never scan raw logs.
Redaction must happen before any store, including Kafka topics with long retention, because deleting personal data from an inverted index and an archive later is far harder; see [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md).

### Search index versus columnar store

The two stores answer different questions, and using one for both is the classic cost mistake.
A search engine builds an inverted index over tokens, which makes "find lines containing `upstream timeout` for this trace id" fast, but every indexed field and token costs disk, memory and indexing CPU, so 7 days of indexed logs is the most expensive data in the platform.
A columnar store keeps logs as sorted, compressed columns, which makes "5xx rate per endpoint per hour over 30 days" fast and cheap, while substring search over the message column is a scan.
So the search tier holds recent data with indexed fields restricted to an allow-list, and the analytics tier holds a longer window for aggregations and derived metrics.
Grafana Loki takes a third approach, indexing only a small set of labels and scanning compressed chunks for content, which is much cheaper per GB but slower for needle-in-haystack queries over large ranges; it suits teams whose searches are mostly "this service, this time window".
Search-cluster internals and shard sizing are covered in The Distinguished Engineer's Elasticsearch note.

### Tiering, retention and cost per GB

Retention is set per `log_class`, not globally: application DEBUG may live 3 days in search and nowhere else, application INFO 7 days in search and 30 in ClickHouse, audit logs 1 year in the archive with legal hold and never sampled.
ClickHouse TTL clauses delete or move parts as they age, and Iceberg snapshot expiry plus S3 lifecycle rules manage the archive.
Investigations older than 7 days query the archive with Trino, or rehydrate a time range into a temporary search index when full-text search is needed.
Cost is reported as dollars per GB ingested per team, broken down by tier, which makes the trade-off visible to the teams that generate the logs: halving DEBUG volume or moving a chatty access log to the columnar tier only shows up in their numbers.
Retention and deletion policy mechanics are in [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md), and storage pricing levers in [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Buffer | Kafka between agents and stores | Agents ship directly to stores | Burst absorption, fan-out and replay; cost is a Kafka cluster sized for log volume |
| Tiers | Search 7 days, columnar 30 days, archive 1 year | Everything in the search engine for 30 days | 30 days of search index would be about 768 TB, 20 times the 38.4 TB columnar tier; cost is two query surfaces |
| Indexing | Allow-listed fields and full-text message | Index every field | Bounded index size and heap; cost is reindexing when a new field becomes important |
| Sampling | DEBUG sampled at 10 percent, never WARN and above | No sampling | 36 percent less indexed volume; cost is missing some DEBUG lines |
| Parsing location | Stream processor before storage | Search-engine ingest pipelines | Parse once for all tiers and isolate indexing load; cost is another processing layer |
| Search engine | OpenSearch or Elasticsearch | Loki | Fast full-text search across services; Loki is much cheaper when label-scoped search is enough |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Incident log storm | Ingest rate per service, consumer lag | Kafka absorbs; degraded sampling for top talkers; WARN and above protected |
| Search cluster overloaded or red | Indexing rejections, cluster health | Indexing lag held in Kafka; shed DEBUG; scale data nodes |
| Mapping explosion from dynamic fields | Field count per index | Allow-list fields, map the rest to a flattened attributes field |
| Parser breaks after a format change | Unparsed rate per service | Index raw text, alert owner, replay from Kafka after the fix |
| Secrets or PII leaked into logs | Redaction rule hits, scanners on samples | Redact before Kafka retention where possible; purge affected indices and archive partitions |
| Agent disk buffer full on a node | Agent buffer metrics | Drop DEBUG first; alert; investigate the noisy pod |
| Runaway cost from one team | Cost per GB per team | Quotas and showback; sampling or tier changes for that team |

## Interview questions

> [!question]- sd-log-analytics-why-kafka | Why put Kafka between log agents and the stores?
> It absorbs bursts and downstream outages so agents do not push back on applications.
> It fans out to several tiers that consume at their own pace.
> It allows replay after a parser or redaction fix.

> [!question]- sd-log-analytics-tiers | Why not keep 30 days of logs in the search engine?
> The inverted index makes search data the most expensive storage in the platform.
> In the example 7 days of search index is about 179 TB while 30 days in a columnar store is 38.4 TB.
> Keep search for recent needle-in-haystack queries and use the columnar store for longer aggregations.

> [!question]- sd-log-analytics-backpressure | How does the platform behave when log volume jumps 5x during an incident?
> Agents buffer on disk, Kafka holds the backlog, processing autoscales and samples low-value logs from top talkers.
> WARN and above are never sampled, so the logs that explain the incident survive.
> The backlog drains after the burst, delaying search rather than losing data.

> [!question]- sd-log-analytics-parse-once | Why parse and redact logs in a stream layer instead of in each store?
> Policies apply once, so every tier receives the same structured and redacted records.
> Parsing load does not compete with indexing in the search cluster.
> Redacting before storage avoids purging personal data from indices and archives later.

> [!question]- sd-log-analytics-cardinality | Why should high-cardinality fields not be indexed as keywords in the search tier?
> Every distinct value adds terms to the index and memory to aggregations, so request ids and user ids inflate cost.
> They remain stored and searchable in the message or as exact-match fields if needed.
> In the columnar store they are ordinary columns without that penalty.

> [!question]- sd-log-analytics-loki | When is a label-indexed store such as Loki a better choice than a full-text search engine?
> When most queries are scoped by service and time and full-text search across everything is rare.
> Indexing only labels makes storage and ingest much cheaper.
> The cost is slower content search over large time ranges because chunks are scanned.

> [!question]- sd-log-analytics-sampling | Which logs can be sampled and which never?
> DEBUG and high-volume INFO from noisy services can be sampled, ideally per service with quotas.
> WARN, ERROR, audit and security logs are never sampled.
> Sampling decisions are recorded so counts derived from sampled logs can be scaled correctly.

> [!question]- sd-log-analytics-cost | How do you make log cost visible and controllable?
> Report dollars per GB ingested per team, broken down by tier.
> Teams then see the effect of DEBUG volume, retention and indexing choices.
> Quotas and per-class retention turn that visibility into control.

## Further reading

- [OpenTelemetry Collector documentation](https://opentelemetry.io/docs/collector/) - receivers, processors and exporters for logs.
- [Vector buffering model](https://vector.dev/docs/architecture/buffering-model/) - memory and disk buffers and backpressure behaviour.
- [Grafana Loki labels](https://grafana.com/docs/loki/latest/get-started/labels/) - label-only indexing and cardinality guidance.
- [ClickHouse TTL guide](https://clickhouse.com/docs/guides/developer/ttl) - moving and expiring data by age.
- [Case Study: IoT Telemetry Platform](08-Case-Study-IoT-Telemetry-Platform.md) - the same buffer-and-tier pattern for numeric telemetry.

## Related in the library

- [The Distinguished Engineer: Elasticsearch and Apache Solr](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Elasticsearch-and-Apache-Solr.md) - search-cluster internals and shard sizing.
- [The Distinguished Engineer: Design a Metrics Platform](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/16-Metrics-Platform/design.md) - the metrics pipeline that runs alongside logs.
- [The Distinguished Engineer: AWS Observability with CloudWatch and X-Ray](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_14_Observability_CloudWatch_Metrics_Logs_and_X_Ray.md) - managed log pipeline internals on AWS.
- [The Distinguished Engineer: GCP Cloud Monitoring, Logging and Trace](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_16_Observability_Cloud_Monitoring_Logging_and_Trace.md) - managed log pipeline internals on Google Cloud.
- [The Distinguished Engineer: Log Triage Pipelines](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/20-Observability-and-Incident-Response/Log-Triage-Pipelines.md) - command-line log triage during incidents.
- [The-Data-Scientist archive: MapReduce](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/MapReduce) - optional practice parsing S3 access logs with mrjob.
