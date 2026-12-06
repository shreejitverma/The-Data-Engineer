---
type: concept
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [lsm-tree-storage-engines]
est_hours: 1.5
aliases: [TSDB, TimescaleDB, InfluxDB, Prometheus TSDB, Downsampling, Continuous aggregates, Cardinality]
sources: [Pelkonen et al. - Gorilla A Fast Scalable In-Memory Time Series Database (PVLDB 2015), Tiger Data documentation - CREATE TABLE for hypertables https://www.tigerdata.com/docs/api/latest/hypertable/create_table, Tiger Data documentation - Hypercore https://www.tigerdata.com/docs/use-timescale/latest/hypercore, Tiger Data documentation - add_continuous_aggregate_policy https://www.tigerdata.com/docs/api/latest/continuous-aggregates/add_continuous_aggregate_policy, Tiger Data documentation - Real-time aggregates https://www.tigerdata.com/docs/use-timescale/latest/continuous-aggregates/real-time-aggregates, Tiger Data documentation - add_retention_policy https://www.tigerdata.com/docs/api/latest/data-retention/add_retention_policy, InfluxData - InfluxDB 3 Core documentation https://docs.influxdata.com/influxdb3/core/, InfluxData - FDAP architecture blog https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/, Prometheus documentation - Storage https://prometheus.io/docs/prometheus/latest/storage/, Examples executed on DuckDB v2.0.1]
---

# Time Series Databases

## TL;DR

- Time-series workloads are append-mostly, arrive roughly in time order, are queried by time range and aggregated, and lose value with age; time-series databases (TSDBs) exploit every one of those properties.
- Storage is partitioned by time (chunks, blocks, partitions), so recent data stays hot, old data is compressed columnar, and retention is a cheap drop of whole partitions rather than a slow `DELETE`.
- TimescaleDB extends PostgreSQL with hypertables (automatic time chunks), a hybrid row-columnar engine for older chunks, continuous aggregates and retention policies; InfluxDB 3 stores data as Parquet on object storage with Arrow and DataFusion; Prometheus keeps two-hour blocks with a write-ahead-logged in-memory head.
- Downsampling must store mergeable aggregates (count, sum, min, max), never averages alone, or re-aggregation gives wrong answers whenever sample counts differ.
- Cardinality, the number of distinct series, is the dominant cost: series count is the product of tag cardinalities, so a single high-cardinality tag such as a user id or request id can multiply it by millions.

## Learning objectives

- Explain time-series workload characteristics and the storage layouts that exploit them.
- Describe TimescaleDB hypertables and InfluxDB-style engines, and how Prometheus stores data.
- Design retention, downsampling and continuous aggregates that stay correct when re-aggregated.
- Handle high-cardinality tags and estimate their cost.

## Core concepts

### What makes time-series data different

| Property | Consequence for storage |
| :--- | :--- |
| Writes are appends of new timestamps, mostly in order | Write path can be log-structured and partitioned by time; late data is the exception to handle |
| Updates and deletes of individual points are rare | Compressed, immutable blocks are acceptable |
| Queries filter by series and time range, then aggregate | Sort by series then time; prune by time partition |
| Recent data is queried far more than old data | Tier storage: hot row-oriented recent data, compressed columnar older data, object storage for archives |
| Value decays with age | Retention and downsampling are first-class features |
| Many series share a structure (metric name plus tags) | An inverted index from tags to series ids |

A relational row store with a B-tree on `(device_id, ts)` handles small time-series workloads well, which is why TimescaleDB builds on PostgreSQL.
It breaks down at high ingest rates and long retention because random index maintenance, row-per-point storage overhead and `DELETE`-based retention all scale badly; see [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md).

### Storage layouts

All mature TSDBs converge on the same shape: time partitions, a recent mutable region, older immutable compressed columnar data, and an index from tags to series.

```mermaid
flowchart LR
    W[Writes: metric, tags, timestamp, value] --> WAL[Write-ahead log]
    W --> HEAD[Recent data: in-memory head or row-oriented chunk]
    HEAD -->|time window closes| BLK[Immutable time block: columnar, compressed per series]
    BLK -->|compaction| BIG[Larger blocks]
    BIG -->|retention| DROP[Drop whole old blocks]
    BIG -->|downsample| ROLL[Rollups: count, sum, min, max per bucket]
    IDX[Inverted index: tag value to series ids] --> Q[Query: select series, prune by time, decode]
    BLK --> Q
    ROLL --> Q
```

Compression is where TSDBs earn their keep.
Facebook's Gorilla (2015) encoded timestamps as delta-of-delta (regular intervals compress to almost nothing) and floats as the XOR with the previous value (slowly changing values share most bits); variants of both are used in Prometheus and many others.
The encoding details and tick-data applications are covered in The-Quant-Prep's [Tick Data Storage and Time-Series Databases](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md); the general columnar encodings are in [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md).
Many TSDBs are LSM-like underneath: a write-optimized recent region flushed into sorted immutable files and merged in the background, as in [LSM-Tree Storage Engines](03-LSM-Tree-Storage-Engines.md).

### TimescaleDB

TimescaleDB, developed by Tiger Data (formerly Timescale), is a PostgreSQL extension, so tables, SQL, joins, indexes and the PostgreSQL ecosystem all still apply.

- **Hypertables.**
  A hypertable looks like one table but is partitioned into chunks, each a normal PostgreSQL table covering one time range.
  Since TimescaleDB 2.20, `CREATE TABLE ... WITH (tsdb.hypertable)` creates one directly, the chunk interval defaults to 7 days (`tsdb.chunk_interval`), and from 2.23 the partition column defaults to the first timestamp column; older versions call `create_hypertable()`, which remains for backward compatibility.
- **Hypercore (columnstore).**
  Recent chunks stay in PostgreSQL's row format for fast inserts and updates; as chunks age, a columnstore policy converts them to a compressed columnar format.
  `tsdb.segmentby` chooses columns that group rows into segments (typically the device or series id) and `tsdb.orderby` the order within them (typically time descending); both default to automatic choices.
  The vendor documentation cites 90 to 98% compression in the columnstore for typical data.
- **Continuous aggregates.**
  A materialized view declared with `WITH (timescaledb.continuous)` over a `time_bucket` aggregate is refreshed incrementally by a policy, for example `add_continuous_aggregate_policy('conditions_summary', start_offset => INTERVAL '1 month', end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 hour')`.
  Since 2.13, real-time aggregation (combining materialized buckets with not-yet-materialized raw data at query time) is disabled by default and is enabled with `timescaledb.materialized_only = false`.
- **Retention.**
  `add_retention_policy('conditions', drop_after => INTERVAL '6 months')` drops whole chunks once they are entirely older than the interval, so retention is a metadata operation instead of a mass `DELETE`, and a chunk that straddles the cutoff waits until it fully qualifies.

```sql
-- Illustrative TimescaleDB 2.23+ DDL; not executed here
CREATE TABLE conditions (
  time        TIMESTAMPTZ NOT NULL,
  device_id   TEXT        NOT NULL,
  temperature DOUBLE PRECISION
) WITH (tsdb.hypertable, tsdb.segmentby = 'device_id', tsdb.orderby = 'time DESC');

CREATE MATERIALIZED VIEW conditions_hourly WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS bucket, device_id,
       count(*) AS n, sum(temperature) AS sum_temp, min(temperature) AS min_temp, max(temperature) AS max_temp
FROM conditions GROUP BY bucket, device_id;

SELECT add_continuous_aggregate_policy('conditions_hourly',
  start_offset => INTERVAL '3 days', end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 hour');
SELECT add_retention_policy('conditions', drop_after => INTERVAL '30 days');
SELECT add_retention_policy('conditions_hourly', drop_after => INTERVAL '2 years');
```

The last two lines are the standard tiered-retention pattern: raw data for 30 days, hourly rollups for two years.

### InfluxDB 3

InfluxDB 3 is a rewrite in Rust on the "FDAP" stack: Arrow Flight for transport, DataFusion as the SQL engine, Arrow as the in-memory format and Parquet as the storage format, persisted to object storage or local disk.
InfluxDB 3 Core is the open-source edition; Enterprise adds features such as historical query capability and single-series indexing.
Writes use the line protocol and remain compatible with the InfluxDB 1.x and 2.x write APIs, queries use SQL or InfluxQL, and last-value and distinct-value caches serve the "current value" and "list tag values" queries that dashboards issue constantly.
Because data lands as Parquet, other engines (DuckDB, Spark, a lakehouse) can read it, which changes the integration story from "export from the TSDB" to "share files".

### Prometheus

Prometheus's local TSDB keeps incoming samples in an in-memory head block protected by a write-ahead log, cuts two-hour blocks, each with compressed chunks, an index from labels to series and tombstone files for deletions, and compacts them into larger blocks of up to 10% of the retention time or 31 days, whichever is smaller.
Default retention is 15 days, and the documentation gives an average of 1 to 2 bytes per sample for capacity planning.
Long-term storage and global querying are delegated to remote-write systems (Thanos, Cortex, Mimir and others), which is the usual reason data engineers meet Prometheus data.
The metrics-platform design is covered in TDE's [Metrics Platform case study](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/16-Metrics-Platform/design.md).

### Retention and downsampling

A tiered retention plan answers three questions per tier: what resolution, for how long, and in what storage.

| Tier | Resolution | Retention | Storage |
| :--- | :--- | :--- | :--- |
| Raw | Every sample | Days to weeks | Hot TSDB, row or recent columnar chunks |
| Rollup | 1 minute to 1 hour | Months | Columnar chunks or continuous aggregates |
| Archive | Hourly or daily | Years | Parquet on object storage |

Downsampling rules that keep rollups correct:

- **Store mergeable aggregates.**
  Keep `count`, `sum`, `min` and `max` per bucket (plus sum of squares if you need variance); derive the average at query time as `sum / count`.
  An average of averages is wrong whenever buckets hold different numbers of samples, which is the normal case with gaps, outages or mixed sampling rates (Example 1).
- **Percentiles do not merge.**
  Store a mergeable sketch (t-digest, DDSketch, HDR histogram, or Prometheus native histograms) instead of a precomputed p99 per bucket.
- **Counters need rates, not averages.**
  Monotonic counters reset on restart; compute increases with reset handling before rolling up.
- **Late data must re-trigger the bucket.**
  Refresh windows (`start_offset` and `end_offset` in TimescaleDB) must cover the lateness you accept; see [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).

### High-cardinality tags

A series is one unique combination of metric name and tag values.
Every TSDB keeps per-series state (index entries, an in-memory head chunk or a series key), so cost scales with the number of series, not just the number of points.
The number of series is bounded by the product of tag cardinalities:

$$\text{series} \le \prod_{\text{tags}} |\text{values of tag}|$$

Tags such as `method` (5 values), `status` (8), `endpoint` (200) and `pod` (300) already allow 2,400,000 series; adding a `user_id` tag with 1,000,000 values raises the bound to $2.4 \times 10^{12}$.
Pod names add churn as well: every deployment creates new pod values, so the set of series that existed during a query window keeps growing even when the number active at any moment does not.

Remedies, in order:

1. Do not put unbounded identifiers (user, session, request, trace ids, raw URLs) in tags; keep them in fields or in a log or event store.
2. Normalize values that encode identifiers, for example templating `/users/123` to `/users/{id}`.
3. Drop or aggregate labels at ingestion (relabeling in Prometheus) for dimensions nobody queries.
4. Route high-cardinality analytical questions to a columnar engine built for them, where an id is just another column; see [Real-Time OLAP Engines](10-Real-Time-OLAP-Engines.md).
5. Enforce per-tenant series limits so one bad deployment cannot take down the shared TSDB.

## Worked examples

### Example 1: downsampling correctly

DuckDB v2.0.1 with `SET TimeZone = 'UTC'` and a fixed random seed; the output was identical on two runs.
Twelve devices at three sites report a temperature every 10 seconds for two days; one device at `site-1` runs 10 degrees hotter and reports only once a minute:

```sql
SELECT setseed(0.25);
CREATE TABLE readings AS
SELECT 'site-' || s AS site, 'dev-' || s || '-' || d AS device,
       TIMESTAMPTZ '2026-06-01 00:00:00+00' + to_seconds(10 * i) AS ts,
       round(20 + 5 * sin(i / 360.0) + s + random(), 2) AS temp_c
FROM range(1, 4) a(s), range(1, 5) b(d), range(0, 17280) c(i);
UPDATE readings SET temp_c = temp_c + 10 WHERE device = 'dev-1-4';
DELETE FROM readings WHERE device = 'dev-1-4' AND epoch(ts)::BIGINT % 60 <> 0;

CREATE TABLE readings_1h AS
SELECT time_bucket(INTERVAL '1 hour', ts) AS bucket, site, device,
       count(*) AS n, sum(temp_c) AS sum_temp, min(temp_c) AS min_temp, max(temp_c) AS max_temp
FROM readings GROUP BY ALL;
```

The raw table has 192,960 rows in 12 series; the hourly rollup has 576 rows (12 series times 48 hours), a 335-fold reduction.
Re-aggregating the hourly rollup to a daily average per site in two ways, and comparing with the true average from raw data:

```sql
WITH per_site_day AS (
  SELECT time_bucket(INTERVAL '1 day', bucket) AS day, site,
         round(sum(sum_temp) / sum(n), 4) AS avg_from_sums,
         round(avg(sum_temp / n), 4) AS avg_of_hourly_avgs,
         round(min(min_temp), 2) AS min_temp, round(max(max_temp), 2) AS max_temp
  FROM readings_1h GROUP BY ALL
), truth AS (
  SELECT time_bucket(INTERVAL '1 day', ts) AS day, site, round(avg(temp_c), 4) AS avg_raw
  FROM readings GROUP BY ALL
)
SELECT p.day, p.site, t.avg_raw, p.avg_from_sums, p.avg_of_hourly_avgs, p.min_temp, p.max_temp
FROM per_site_day p JOIN truth t USING (day, site) ORDER BY p.day, p.site;
```

| day | site | avg_raw | avg_from_sums | avg_of_hourly_avgs | min_temp | max_temp |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 2026-06-01 00:00:00+00 | site-1 | 22.1475 | 22.1475 | 24.1201 | 16.0 | 36.97 |
| 2026-06-01 00:00:00+00 | site-2 | 22.6217 | 22.6217 | 22.6217 | 17.01 | 27.99 |
| 2026-06-01 00:00:00+00 | site-3 | 23.6214 | 23.6214 | 23.6214 | 18.0 | 29.0 |
| 2026-06-02 00:00:00+00 | site-1 | 22.2486 | 22.2486 | 24.2228 | 16.0 | 36.98 |
| 2026-06-02 00:00:00+00 | site-2 | 22.7217 | 22.7217 | 22.7217 | 17.0 | 28.0 |
| 2026-06-02 00:00:00+00 | site-3 | 23.7227 | 23.7227 | 23.7227 | 18.0 | 29.0 |

`sum / count` reproduces the raw average exactly at every site.
The average of hourly averages is right at sites 2 and 3, where every device reports equally often, and about 2 degrees too high at `site-1`, because each hourly average of the hot, sparse device gets the same weight as the averages of devices with six times more samples.
`min` and `max` merge correctly by taking the min of mins and the max of maxes.

### Example 2: cardinality and storage estimate

```python
import math
labels = {"method": 5, "status": 8, "endpoint": 200, "pod": 300}
series = math.prod(labels.values())
print(f"series without user_id: {series:,}")
print(f"series if user_id (1,000,000 values) is added as a label: {series * 1_000_000:,}")
samples_per_series = 15 * 86400 // 15        # 15 s scrape interval, 15 days retention
for bps in (1, 2):                            # Prometheus' documented 1-2 bytes per sample
    print(f"{bps} B/sample: {series * samples_per_series * bps / 2**30:,.0f} GiB for {series:,} series over 15 days")
```

```text
series without user_id: 2,400,000
series if user_id (1,000,000 values) is added as a label: 2,400,000,000,000
1 B/sample: 193 GiB for 2,400,000 series over 15 days
2 B/sample: 386 GiB for 2,400,000 series over 15 days
```

These are upper bounds, since not every combination occurs, but they set the scale: 2.4 million series is already a large Prometheus, and the `user_id` label makes the metric impossible to store at any price.
The answer is not a bigger TSDB but moving per-user analysis to an event table in a columnar store.

## Pitfalls

- Storing averages, percentiles or rates in rollups and re-aggregating them as if they were sums.
- Using `DELETE ... WHERE ts < now() - interval` for retention instead of dropping partitions or chunks.
- Choosing a chunk or block interval without regard to ingest rate; chunks should be small enough that recent ones fit in memory and large enough to avoid thousands of tiny partitions.
- Putting user, session, request or trace ids, or raw URLs, in tags.
- Setting continuous-aggregate refresh windows shorter than the lateness of incoming data, so late points never reach the rollup.
- Converting chunks to the columnstore while they still receive frequent updates or late inserts.
- Treating a TSDB as the system of record for business events; it is built for numeric measurements with tags, not for joins and history.
- Comparing compression ratios across engines without the same data, sampling regularity and value precision.

## Interview questions

> [!question]- dbi-tsdb-workload | Which properties of time-series workloads do TSDBs exploit?
> Mostly in-order appends, rare updates, queries by series and time range with aggregation, and value that decays with age.
> They partition by time, compress older data columnar, drop old partitions for retention and keep rollups.

> [!question]- dbi-tsdb-retention-drop | Why is retention by dropping partitions better than DELETE?
> Dropping a chunk or block is a metadata operation that frees space immediately.
> A mass `DELETE` writes tombstones or dead tuples, generates WAL and needs vacuum or compaction to reclaim space.

> [!question]- dbi-tsdb-hypertable | What is a TimescaleDB hypertable?
> A PostgreSQL table automatically partitioned into chunks by time, each chunk a normal table, presented as one table for SQL.
> Recent chunks stay row-oriented and older chunks can be converted to a compressed columnstore.

> [!question]- dbi-tsdb-avg-of-avg | Why must rollups store sum and count instead of the average?
> An average of averages weights every bucket equally, which is wrong when buckets hold different numbers of samples.
> `sum / count` re-aggregates exactly at any coarser level.

> [!question]- dbi-tsdb-percentiles | How do you downsample latency percentiles?
> Store a mergeable sketch or histogram per bucket and compute percentiles from the merged sketch.
> Precomputed per-bucket p99 values cannot be combined into a correct p99.

> [!question]- dbi-tsdb-cardinality | What is cardinality in a TSDB and why is it the main cost driver?
> The number of distinct series, which is bounded by the product of tag cardinalities.
> Each series carries index entries and in-memory state, so one unbounded tag multiplies memory and index size.

> [!question]- dbi-tsdb-high-card-fix | A team wants per-user request latency in Prometheus. What do you recommend?
> Keep `user_id` out of labels and record per-request events in a columnar event store or real-time OLAP engine.
> Keep aggregated latency histograms by low-cardinality labels in the TSDB.

> [!question]- dbi-tsdb-prometheus-blocks | How does Prometheus store data on disk?
> Incoming samples go to an in-memory head block protected by a WAL.
> Every two hours a block with compressed chunks, a label index and tombstones is written, and blocks are compacted into larger ones.

> [!question]- dbi-tsdb-influx3 | What changed architecturally in InfluxDB 3?
> It was rebuilt on Arrow, DataFusion and Parquet, storing data as Parquet files on object storage or local disk and querying with SQL or InfluxQL.
> Other engines can read the same Parquet files directly.

## Further reading

- Tuomas Pelkonen et al., "Gorilla: A Fast, Scalable, In-Memory Time Series Database", PVLDB 8(12), 2015.
- Tiger Data documentation, [Hypertables (CREATE TABLE)](https://www.tigerdata.com/docs/api/latest/hypertable/create_table), [Hypercore](https://www.tigerdata.com/docs/use-timescale/latest/hypercore) and [Real-time aggregates](https://www.tigerdata.com/docs/use-timescale/latest/continuous-aggregates/real-time-aggregates).
- InfluxData, [InfluxDB 3 Core](https://docs.influxdata.com/influxdb3/core/) and the [FDAP architecture](https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/).
- Prometheus documentation, [Storage](https://prometheus.io/docs/prometheus/latest/storage/).
- [Case Study: IoT Telemetry Platform](../17-System-Design/08-Case-Study-IoT-Telemetry-Platform.md) - tiered telemetry storage and downsampling at scale.

## Related in the library

- [Metrics Platform case study](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/16-Metrics-Platform/design.md) - metrics TSDB design, label cardinality and compressed chunks.
- [Tick Data Storage and Time-Series Databases (The-Quant-Prep)](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - applied in finance: kdb+tick, as-of joins and Gorilla compression.
- [Storage and Compute (The-Quant-Prep)](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/14-Storage-and-Compute.md) - applied in finance: matching stores to access patterns.
- [The-Data-Scientist: Time Series Data Fundamentals](https://github.com/shreejitverma/The-Data-Scientist/blob/main/14-Time-Series-and-Forecasting/01-Time-Series-Data-Fundamentals.md) - analyzing the series these databases store.
