---
type: problem-set
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [computer-systems-for-data-engineers]
est_hours: 2
aliases: [Capacity estimation, Fermi estimates for data systems, Sizing]
sources: [AWS Price List API - AmazonS3 offer file us-east-1 published 2026-11-29, Google Cloud - BigQuery pricing https://cloud.google.com/bigquery/pricing, Snowflake documentation - Overview of warehouses https://docs.snowflake.com/en/user-guide/warehouses-overview, Snowflake documentation - Parameters MAX_CONCURRENCY_LEVEL https://docs.snowflake.com/en/sql-reference/parameters, Flajolet et al. - HyperLogLog (AofA 2007), Kleppmann - Designing Data-Intensive Applications ch. 1, Calibration measured with DuckDB v2.0.1 on an Apple M3 Pro]
---

# Back of the Envelope Estimation

## TL;DR

- A data-system estimate needs five numbers: event rate (average and peak), bytes per event, retention, replication or copy factor, and a per-core processing rate for the workload you have, not a generic one.
- Bytes change shape as they move: JSON on the wire, compressed batches in Kafka, columnar Parquet in the lake, and each stage has its own ratio; carry the ratio explicitly instead of one "data size".
- Per-core throughput varies by two orders of magnitude with query shape; the calibration below measured 52 million rows per second for a dictionary `GROUP BY` and 0.59 million for a `COUNT(DISTINCT)` on high-cardinality strings, on the same file and core.
- Warehouse cost is bytes scanned (BigQuery on-demand, $6.25 per TiB) or compute time (Snowflake credits per hour by size), so partition pruning and concurrency, not storage, dominate the bill.
- Always finish with a sanity check: invert the estimate into a per-user or per-device number and ask whether a human or a sensor could plausibly produce it.

## Learning objectives

- Estimate event rates, storage growth and bandwidth for pipelines from product numbers.
- Estimate cluster size from throughput and per-core rates, and say where the per-core rate came from.
- Estimate query cost on cloud warehouses under bytes-scanned and compute-time pricing.
- Sanity-check estimates against known numbers and by inverting them.

## Core concepts

### Why estimate at all

An estimate decides the architecture before anyone writes code.
Two hundred thousand events per second fits on a modest Kafka cluster and one Flink job; twenty million needs a different partitioning story, a different budget and probably a different team.
The goal is the right order of magnitude and the dominant cost, not three significant figures.
General capacity-estimation technique (the four numbers of a request-serving system, Little's law and fan-out) is covered in The Distinguished Engineer; this note covers the data-engineering quantities those notes do not: event volumes, byte transformations across storage layers, cluster sizing from rows per core, and warehouse query cost.

### The pipeline of bytes

The same event has a different size at every stage, and confusing them is the most common estimation error.

```mermaid
flowchart LR
    A[Client JSON ~1 KB] -->|producer batch compression ~4x| B[Kafka log segment]
    B -->|x replication factor x retention days| C[Broker disk]
    B -->|decode and re-encode columnar ~8-11x vs JSON| D[Parquet in object storage]
    D -->|x retention x snapshot overhead| E[Lake footprint]
    D -->|columns read x partitions pruned| F[Bytes scanned per query]
```

| Stage | Multiplier to carry | Typical source of the number |
| :--- | :--- | :--- |
| Wire | bytes per event | Sample real payloads; do not guess field sizes |
| Kafka | compression ratio, replication factor, retention | Producer metrics `compression-rate-avg`, topic config |
| Lake | Parquet ratio versus raw, overhead for metadata and unexpired snapshots | Write a sample day and measure |
| Query | fraction of columns read, fraction of partitions read | `EXPLAIN` or the warehouse's bytes-processed estimate |

### Calibration on real hardware

Per-core rates in blog posts are useless without the query shape and the data, so the numbers below were measured for this note.
A Python script generated 2,000,000 synthetic clickstream events (ten fields, a random 128-bit event id, 200,000 users) and wrote them as JSON lines and as Parquet with DuckDB v2.0.1 on an Apple M3 Pro.

| Measurement | Result |
| :--- | ---: |
| JSON bytes per event | 336 |
| Parquet Snappy bytes per event | 52.7 (6.4x smaller than JSON) |
| Parquet Zstd bytes per event | 30.6 (11.0x smaller than JSON) |
| `GROUP BY event_type, country` with `count(*)`, one thread | 51,865,202 rows/s |
| Same plus `count(DISTINCT user_id)`, one thread | 588,364 rows/s |
| Same distinct query, 12 threads | 535,469 rows/s per thread |

Three lessons generalise.
The random event id was the least compressible column, so real data with more repeated values usually compresses at least this well, but measure your own.
The 88x gap between the two queries is the difference between reading two dictionary-encoded columns and hashing 2 million strings into a distinct set; estimate with the rate for the operation your job actually does.
Scaling from one to twelve threads kept the per-thread rate within about 10 percent, so for embarrassingly parallel scans "rate per core times cores" is a fair model, while shuffles and skew (see [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md)) break it.

### Rules for a defensible estimate

- Write every assumption as a named number with a unit, so a reviewer can change one and recompute.
- Use averages for storage and cost, peaks for throughput and partition counts, and say which peak factor you used.
- Round at the end, not at each step, and keep units through the arithmetic (events/s times bytes/event is bytes/s).
- Check which unit a price uses: S3 bills storage in binary GB of 1,073,741,824 bytes (a GiB under its usual label), and BigQuery quotes per TiB; the decimal-binary gap is 7 percent at the gigabyte scale and 10 percent at the terabyte scale.
- State the bottleneck the estimate reveals, because that is what the interviewer or reviewer actually wants.

The latency and throughput constants (disk, network, memory) live in [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md); hardware background is in [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md).

### Prices used in this note

| Item | Price | Source and date |
| :--- | ---: | :--- |
| S3 Standard, first 50 TB per month | $0.023 per GB-month | AWS price list, us-east-1, published 2026-11-29 |
| S3 Standard, next 450 TB | $0.022 per GB-month | same |
| S3 Standard, over 500 TB | $0.021 per GB-month | same |
| S3 Standard-IA | $0.0125 per GB-month, plus $0.01 per GB retrieved, 30-day minimum | same |
| S3 PUT, COPY, POST, LIST | $0.005 per 1,000 requests | same |
| BigQuery on-demand analysis | $6.25 per TiB scanned, first 1 TiB per month free, 10 MB minimum per table per query | BigQuery pricing page, checked 2026-12-06 |
| Snowflake standard warehouse | X-Small 1 credit/hour, doubling per size to 6X-Large 512; per-second billing with a 60-second minimum per start | Snowflake warehouse docs, checked 2026-12-06 |

The price per Snowflake credit depends on edition, cloud, region and contract, so problems that need it state an assumed value.

## Worked examples

Every number below comes from one script, `estimation_problems.py`, run with `uv run python estimation_problems.py`; the outputs are pasted verbatim per problem.
The running scenario is a consumer app with 50 million daily active users, so later problems reuse earlier answers the way a real design session does.

### Problem 1: clickstream event rate

50 million DAU, 120 tracked events per user per day, peak hour at 3x the daily average.

```text
P01 events/day: 6,000,000,000
P01 avg events/s: 69,444
P01 peak events/s (3x): 208,333
```

$50 \times 10^6 \times 120 = 6 \times 10^9$ events per day, divided by 86,400 seconds gives about 69 thousand per second.
Design for the peak, about 208 thousand per second, plus headroom.
The peak factor is a product fact, so ask for it; 2x to 4x is common for consumer traffic with a daily cycle, and launches or sports events can be far higher.

### Problem 2: Kafka bandwidth and broker disk

1 KB per JSON event, producer-side compression 4x, replication factor 3, retention 7 days.

```text
P02 ingress avg MB/s: 69.4
P02 ingress peak MB/s: 208.3
P02 raw bytes/day TB: 6.0
P02 Kafka disk for 7d RF3 after 4x compression TB: 31.5
P02 replication egress between brokers at peak MB/s (compressed): 104.2
```

Disk is $6\ \text{TB} / 4 \times 3 \times 7 = 31.5$ TB before free-space headroom, so provision roughly 45 to 50 TB at 65 to 70 percent fill.
Replication traffic is the compressed peak ingress times $(RF - 1)$ because each of the two followers fetches a copy.
The bottleneck here is disk and network per broker, not CPU, which argues for fewer, larger disks per broker or tiered storage for the tail of retention.

### Problem 3: partition count

The slowest consumer (a Flink job that parses and enriches) sustains 5 MB/s of uncompressed input per partition; target 2x headroom.

```text
P03 partitions needed at peak: 41.7
P03 partitions with 2x headroom (power of two): 128
```

$208.3 / 5 = 41.7$ partitions at peak, doubled to 83, rounded up to 128.
Rounding to a power of two is a convention, not a law; what matters is that the partition count caps consumer parallelism and is painful to raise later for keyed topics, because adding partitions remaps keys.
See [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) for the per-broker partition limits that bound the other direction.

### Problem 4: lake storage growth

Parquet with Zstd at 8x smaller than JSON (more conservative than the 11x measured above), retained 2 years, plus 10 percent for metadata, unexpired snapshots and compaction slack.

```text
P04 Parquet bytes/day TB: 0.75
P04 two-year lake size PB (with 10% overhead): 0.60
```

$6\ \text{TB} / 8 = 0.75$ TB per day, times 730 days, times 1.1, is about 0.60 PB.
The table-format overhead is real: every Iceberg or Delta commit that rewrites files keeps the old files until snapshot expiry and orphan cleanup run, so a missing expiry job can double the footprint (see [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md)).

### Problem 5: object storage cost and lifecycle tiering

Price the 0.60 PB lake at the end of year two, all in S3 Standard versus the last 90 days in Standard and the rest in Standard-IA.

```text
P05 lake GB: 602,250
P05 all Standard $/month: 13,210
P05 90 days Standard + rest Standard-IA $/month: 8,285
```

Standard is tiered: 51,200 GB at $0.023, the next 460,800 GB at $0.022 and the rest at $0.021.
The script treats the lake's decimal GB as billed GB; S3 bills binary GB of 1,073,741,824 bytes, so the lake is 560,889 billed GB, the two bills are about $12,342 and $7,719, and the 37 percent saving holds.
The lifecycle version keeps $0.75 \times 1.1 \times 90 = 74.25$ TB hot and moves 528,000 GB to IA at $0.0125.
The saving is 37 percent, $13,210 - $8,285 = $4,925 a month, but IA charges $0.01 per GB retrieved, so a monthly full-history backfill of 528,000 GB would cost about $5,280, more than the whole saving, and tiering would then cost more than staying in Standard.
Tiering decisions depend on read patterns, which is why [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) starts with access logs, not prices.

### Problem 6: small files from a streaming sink

A streaming job writes the lake with 200 parallel writers and commits every 60 seconds.

```text
P06 files/day: 288,000
P06 average file MB: 2.6
P06 PUT cost/day $ (data files only): 1.44
P06 files/day with 32 writers and 5-min commits: 9,216
P06 average file MB then: 81
```

The PUT bill is trivial; the damage is 288,000 files of 2.6 MB per day, which multiplies planning time, manifest size and per-file open cost for every reader.
Cutting writers to 32 and committing every 5 minutes yields 81 MB files at the price of 5 minutes more latency, and a compaction job (Problem 17) handles the rest.

### Problem 7: Spark cluster for a 30-day rebuild

Rebuild a 30-day aggregate over $6 \times 10^9$ events per day within 1 hour.
Assume Spark sustains 500,000 rows per second per core for this scan, join and aggregate, slightly below DuckDB's distinct-count rates and about 100 times below its simple-scan rate, and assume 60 percent cluster efficiency for scheduling, stragglers and shuffle waits.

```text
P07 rows: 180,000,000,000
P07 core-hours of work: 100
P07 cores for 1h at 60% efficiency: 167
P07 16-core nodes: 11
P07 cores if per-core rate were 5M rows/s: 17
```

The last line is the point: a 10x error in the per-core rate is a 10x error in cluster size.
Run the job on one day of data on a small cluster, read rows per core-second from the Spark UI, and scale that, instead of trusting any constant including this one.

### Problem 8: shuffle partition count

The job shuffles 3 TB; target about 200 MB per shuffle partition; 1,000 executor cores.

```text
P08 shuffle partitions for 200 MB each: 15,000
P08 waves on 1,000 cores: 15
```

$3\ \text{TB} / 200\ \text{MB} = 15{,}000$ partitions, executed in 15 waves.
Spark's default `spark.sql.shuffle.partitions` of 200 would give 15 GB partitions and spill; adaptive query execution coalesces small partitions but does not split a too-coarse initial setting unless skew handling applies.

### Problem 9: Flink keyed state for fraud velocity features

100 million cards, 30 percent active in a day, 24 hourly counters of 8 bytes per key plus about 64 bytes of key and RocksDB overhead; parallelism 64.

```text
P09 active keys: 30,000,000
P09 bytes per key: 256
P09 state GB: 7.7
P09 per-subtask state GB at parallelism 64: 0.12
```

7.7 GB of state is small enough that heap state would fit, but RocksDB with incremental checkpoints keeps recovery and checkpoint size flat as keys grow; see [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md).
The estimate also tells you state TTL matters: without expiry, inactive cards accumulate until state is 100M keys and 25.6 GB.

### Problem 10: exact distinct counts versus HyperLogLog

Unique users per campaign for 1 million campaigns, about 50,000 unique users each.

```text
P10 HLL p=12 registers: 4096
P10 HLL p=12 std error %: 1.62
P10 HLL p=12 dense memory GB: 3.07
P10 HLL p=14 registers: 16384
P10 HLL p=14 std error %: 0.81
P10 HLL p=14 dense memory GB: 12.29
P10 exact 64-bit id sets GB: 400
```

Exact sets need $10^6 \times 5 \times 10^4 \times 8$ bytes $= 400$ GB, while dense HyperLogLog with $m = 2^{14}$ six-bit registers needs 12 KB per campaign and has standard error $1.04/\sqrt{m} \approx 0.81$ percent.
HLL sketches also merge, so daily sketches roll up to weekly uniques without rescanning, which exact counts cannot do.
Use exact counts where money or compliance depends on the number (billing), sketches for dashboards.

### Problem 11: BigQuery query cost

A 40 TiB event table; a dashboard query reads 5 percent of the bytes by column; 500 runs per day.

```text
P11 TiB scanned per query, columns only: 2.00
P11 $ per query, columns only: 12.50
P11 $ per month at 500 q/day, columns only: 187,500
P11 $ per query with 7-day partition filter: 0.2397
P11 $ per month with partition filter: 3,596
```

Column pruning alone still scans 2 TiB, $12.50 per run and $187,500 per month.
A date-partitioned table with a 7-day filter reads $7/365$ of that and costs $3,596 per month, and a pre-aggregated table read by the dashboard would cost cents.
Setting `require_partition_filter` on the table and a maximum-bytes-billed limit on the dashboard queries turns this from a review comment into a guarantee.

### Problem 12: Snowflake warehouse sizing with Little's law

A BI workload arrives at 300 queries per minute with a mean runtime of 4 seconds on a Medium warehouse; the business day is 12 hours on 22 days; assume $3 per credit.

```text
P12 average concurrent queries: 20
P12 Medium clusters for 1.5x peak headroom: 4
P12 credits/hour: 16
P12 credits/month at 12h x 22 business days: 4,224
P12 $ per month at $3/credit: 12,672
```

Little's law gives $L = \lambda W = 5\ \text{q/s} \times 4\ \text{s} = 20$ queries in flight on average.
With the default `MAX_CONCURRENCY_LEVEL` of 8 per cluster and 1.5x headroom, a multi-cluster Medium warehouse needs up to 4 clusters, 16 credits per hour.
A larger size shortens each query (lowering $W$ and therefore $L$), while more clusters raise concurrency; size for runtime first and scale out for concurrency.

### Problem 13: cross-region backfill transfer time

Copy 200 TB to another region over a 10 Gbps link at 70 percent efficiency.

```text
P13 hours: 63.5
P13 days: 2.6
```

$200 \times 10^{12} \times 8 / (10^{10} \times 0.7) \approx 228{,}571$ seconds, about 2.6 days.
That rules out "copy it during the maintenance window" and argues for incremental replication or moving compute to the data.
Inter-region transfer is also billed per GB on every major cloud, so price it before planning it.

### Problem 14: CDC volume and copy-on-write amplification

An OLTP database makes 5,000 row changes per second with 500-byte rows; a Debezium envelope carries before and after images plus about 300 bytes of metadata.
The target is a 2 TB lakehouse table in 256 MB files, merged every 15 minutes, with updated keys spread uniformly.

```text
P14 change events/day: 432,000,000
P14 CDC envelope bytes/day GB (uncompressed): 562
P14 files in table: 7,812
P14 updates per 15-min merge: 4,500,000
P14 files touched per merge (uniform keys): 7,812
P14 copy-on-write bytes rewritten per merge TB: 2.00
P14 write amplification (rewritten bytes / changed row bytes): 889x
```

With 4.5 million random updates over 7,812 files, the expected number of untouched files is $7812 \times (1 - 1/7812)^{4.5 \times 10^6} \approx 0$, so copy-on-write rewrites the whole 2 TB every 15 minutes.
That 889x amplification is why high-churn CDC tables use merge-on-read (delete files or deletion vectors) with periodic compaction, or cluster the table so updates land in few files; see [Case Study: CDC to Lakehouse](05-Case-Study-CDC-to-Lakehouse.md).

### Problem 15: consumer lag catch-up time

A consumer was down for 2 hours while 100,000 events per second arrived; it can process 150,000 per second.

```text
P15 lag events: 720,000,000
P15 catch-up hours: 4.0
```

Catch-up time is lag divided by spare capacity, $7.2 \times 10^8 / (150{,}000 - 100{,}000) = 14{,}400$ seconds, so a 2-hour outage costs 4 more hours of staleness.
At 110,000 per second of capacity the same outage would take 20 hours to recover, which is why headroom is sized for recovery, not steady state.
Also check that retention exceeds outage plus catch-up time, or the backlog is deleted before it is read.

### Problem 16: inverse sanity check

A proposal claims 1 PB per day of events for 10 million users.

```text
P16 implied bytes per user per day MB: 100
P16 implied 1 KB events per user per day: 100,000
P16 implied events per user per second over 16 waking hours: 1.7
```

No human taps 1.7 times per second for 16 hours, so either the event is far bigger than 1 KB (session replays, video), the users are devices, or the estimate is wrong by about 100x.
Inverting into per-entity rates is the fastest way to catch a dropped factor of 1,000.

### Problem 17: compaction compute budget

Compact each day's 0.75 TB of new Parquet within a 4-hour nightly window, assuming 30 MB/s per core for read, decode, re-encode and write.

```text
P17 compaction cores for 4h window: 2
```

$0.75 \times 10^{12} / (30 \times 10^6 \times 14{,}400) \approx 1.7$ cores, so compaction is cheap relative to the cost of not doing it (Problem 6).
The estimate changes sharply for copy-on-write CDC tables (Problem 14), where the rewrite volume is the table, not the day.

## Pitfalls

- Using one "data size" for wire, broker, lake and scanned bytes, which mixes numbers that differ by 10x or more.
- Sizing throughput from averages, then discovering the peak hour is 3x and consumer lag never recovers.
- Quoting a per-core rate without the operation it was measured on; the calibration shows an 88x spread on one file.
- Forgetting replication factor, unexpired snapshots and free-space headroom when sizing disks and lakes.
- Mixing GB and GiB, or TB and TiB, when the price is quoted in the other unit.
- Ignoring retrieval and minimum-duration charges when moving data to infrequent-access tiers.
- Estimating cluster size without leaving capacity for recovery after an outage or a backfill.
- Stopping at the number instead of naming the bottleneck and the decision it drives.

## Interview questions

> [!question]- sd-estimation-five-numbers | What inputs does a data-pipeline capacity estimate need?
> Event rate (average and peak), bytes per event at each stage, retention, copy factor (replication, snapshots) and a measured per-core rate.
> Storage and cost come from averages times retention times copies.
> Partitions and cluster size come from the peak divided by the per-core or per-partition rate.

> [!question]- sd-estimation-peak-vs-average | When do you size from the peak and when from the average?
> Throughput, partition counts and cluster size from the peak; storage and monthly cost from the average.
> A system sized for the average falls behind every peak hour and may never catch up.
> Storage integrates over time, so the peak barely moves it.

> [!question]- sd-estimation-byte-stages | Why should an estimate carry separate sizes for wire, Kafka and lake bytes?
> Because compression, replication and encoding change the size by large factors at each stage.
> Kafka holds compressed batches times the replication factor, the lake holds columnar data often 8x or more smaller than JSON, and queries scan only the columns and partitions they touch.
> One number for all stages can be off by an order of magnitude in either direction.

> [!question]- sd-estimation-per-core-rate | How do you get a per-core rate you can defend?
> Measure it on a sample of your data with your query shape, then scale.
> Rates differ by about 88x between a dictionary GROUP BY and a high-cardinality COUNT DISTINCT on the same file.
> Read rows per core-second from a one-day run in the Spark UI or the warehouse profile and multiply out.

> [!question]- sd-estimation-partition-count | How do you choose a Kafka partition count for a new topic?
> Peak ingress divided by the measured per-partition throughput of the slowest consumer, times headroom.
> Partitions cap consumer parallelism, and adding them later remaps keys for keyed topics.
> Per-broker partition limits bound the count from above, so do not round up without reason.

> [!question]- sd-estimation-small-files | A streaming sink with 200 writers commits every minute; what goes wrong and how do you fix it?
> It creates 288,000 files a day of about 2.6 MB in the running example.
> Readers pay per-file planning and open costs, and manifests bloat.
> Fewer writers, longer commit intervals and a scheduled compaction job bring files to tens or hundreds of MB.

> [!question]- sd-estimation-cow-amplification | Why does copy-on-write struggle with high-churn CDC tables?
> Random updates touch nearly every file, so each merge rewrites almost the whole table.
> With 4.5 million updates over 7,812 files, the expected number of untouched files is close to zero.
> Merge-on-read with periodic compaction, or clustering by the update key, cuts the rewrite volume.

> [!question]- sd-estimation-bigquery-cost | What dominates BigQuery on-demand cost and how do you control it?
> Bytes scanned, at $6.25 per TiB, so column and partition pruning dominate.
> A 2 TiB scan costs $12.50 per run, while a 7-day partition filter cut the example to about $0.24.
> Require partition filters, cap maximum bytes billed and point dashboards at pre-aggregated tables.

> [!question]- sd-estimation-littles-law-warehouse | How does Little's law size a warehouse for BI concurrency?
> Concurrent queries equal arrival rate times mean runtime, $L = \lambda W$.
> At 5 queries per second and 4 seconds each, 20 queries are in flight, which needs several clusters at 8 concurrent statements each.
> Shortening runtime with a bigger size lowers $L$, while adding clusters raises the ceiling.

> [!question]- sd-estimation-catch-up | A consumer that handles 150k events/s was down 2 hours at 100k events/s; how long until it is current?
> Four more hours.
> Lag is 720 million events and spare capacity is 50,000 per second.
> Recovery time is lag divided by spare capacity, so thin headroom turns short outages into long ones.

> [!question]- sd-estimation-hll | When would you replace exact distinct counts with HyperLogLog?
> When an error near 1 percent is acceptable and the exact sets are too large or must be rolled up.
> One million campaigns with 50,000 uniques needs 400 GB of exact ids but about 12 GB of $2^{14}$-register sketches.
> Sketches merge across days; exact billing numbers still need exact counts.

> [!question]- sd-estimation-tiering-tradeoff | When does moving lake data to an infrequent-access tier fail to save money?
> When the data is still read in bulk.
> Standard-IA halves the storage price but charges $0.01 per GB retrieved and has a 30-day minimum.
> In the example one monthly full-history backfill costs about $5,280 in retrieval, more than the $4,925 monthly saving, so decide from access logs.

> [!question]- sd-estimation-inverse-check | How do you sanity-check a volume estimate quickly?
> Invert it into a per-user or per-device rate and judge plausibility.
> 1 PB per day for 10 million users is 100,000 one-kilobyte events per user per day, almost 2 per second while awake.
> That exposes a missing factor or a misunderstood payload in seconds.

> [!question]- sd-estimation-transfer-time | Why estimate network transfer time before planning a migration or cross-region backfill?
> Because bulk transfer often takes days, not hours.
> 200 TB over 10 Gbps at 70 percent efficiency takes about 2.6 days.
> That pushes the design toward incremental replication, physical transfer appliances or moving compute to the data.

> [!question]- sd-estimation-state-ttl | What does a state-size estimate tell you beyond memory needs in a streaming job?
> Whether state needs a TTL and which backend to use.
> Thirty million active cards at 256 bytes is 7.7 GB, but without expiry it grows toward all 100 million keys.
> Large or growing state argues for RocksDB with incremental checkpoints so checkpoint and recovery time stay bounded.

## Further reading

- Martin Kleppmann, *Designing Data-Intensive Applications*, ch. 1 - describing load and performance with percentiles.
- Philippe Flajolet, Eric Fusy, Olivier Gandouet and Frederic Meunier, "HyperLogLog: the analysis of a near-optimal cardinality estimation algorithm", AofA 2007 - the $1.04/\sqrt{m}$ error bound.
- [Google Cloud BigQuery pricing](https://cloud.google.com/bigquery/pricing) and [Snowflake warehouse overview](https://docs.snowflake.com/en/user-guide/warehouses-overview) - the pricing models behind Problems 11 and 12.
- [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md) - the constants to keep in your head.
- [Data System Design Framework](01-Data-System-Design-Framework.md) - where estimation fits in a design session.
- [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) - turning these estimates into budgets and guardrails.

## Related in the library

- [The Distinguished Engineer: Capacity Estimation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Capacity-Estimation.md) - the four numbers for request-serving systems with a worked feed example.
- [The Distinguished Engineer: Backpressure and Tail Latency](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Backpressure-and-Tail-Latency.md) - Little's law and fan-out for services.
- [The Distinguished Engineer: Capacity Planning with Little's Law and the USL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/18-Observability-Profiling-and-Operations/Capacity-Planning-with-Littles-Law-and-the-Universal-Scalability-Law.md) - queueing and scalability laws in depth.
- [The Distinguished Engineer: Cloud AI Numbers Every Staff Engineer Must Know](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_14_Staff_Plus_Interview_Arena/Chapter_06_Cloud_AI_Numbers_Every_Staff_Engineer_Must_Know.md) - cloud limits and reference numbers.
- [The-Quant-Prep: Estimation and Fermi Problems](https://github.com/shreejitverma/The-Quant-Prep/blob/main/13-Interview-Playbook/04-Estimation-and-Fermi-Problems.md) - Fermi decomposition and interval estimates, applied in finance interviews.
- [The-Quant-Prep: Tick Data Storage and Time Series Databases](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/12-Tick-Data-Storage-and-Time-Series-Databases.md) - tick-capacity and ten-year storage sizing, applied in finance.
