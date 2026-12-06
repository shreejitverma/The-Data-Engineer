---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework]
est_hours: 2.5
aliases: [Ride-hailing data platform, Mobility analytics platform]
sources: [H3 documentation - Tables of cell statistics across resolutions https://h3geo.org/docs/core-library/restable/, DuckDB h3 community extension https://duckdb.org/community_extensions/extensions/h3, Apache Flink documentation - Windows https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 4 (accumulating snapshot fact tables), Regulation (EU) 2016/679 (GDPR) Articles 17 and 44-49, Examples executed on DuckDB v2.0.1 with the h3 community extension]
---

# Case Study: Ride-Sharing Data Platform

## TL;DR

- The dispatch, location-tracking and pricing services are the OLTP side; this case study designs the data platform that consumes their events for real-time geospatial aggregates, operations, finance and regulatory reporting.
- Location pings dominate volume (750,000 driver pings per second at peak, about 26 billion per day), while trips are low volume but high value, so they get different paths, retention and correctness rules.
- Supply and demand per H3 cell per minute are computed once in Flink and fanned out to the surge service, the ops dashboards (real-time OLAP) and the lake, with neighbour smoothing so cell boundaries do not create fake shortages.
- The warehouse models a trip as an accumulating snapshot fact and reconciles fares, driver payouts and processor settlements to the cent before finance close.
- Data residency shapes the topology: raw trips and locations stay in their region, and only aggregated or pseudonymised data crosses into a global analytics layer.

## Learning objectives

- Design trip, location and pricing data flows.
- Serve geospatial real-time aggregates.
- Build the analytical warehouse for operations and finance.
- Handle scale and regional data rules.

## Requirements

### Functional

- Ingest trip lifecycle events, driver and rider location updates, pricing decisions (quoted fare, surge multiplier and its inputs) and payment events from the services.
- Compute per-cell supply (open drivers), demand (requests and app opens) and derived ratios every minute for surge inputs and operations.
- Serve live city operations dashboards (wait times, cancellations, supply gaps by area).
- Build a warehouse for trips, earnings, payouts, incentives and marketplace metrics, reconciled with the payment processor.
- Support regulators' reports (trip counts and data by city), audits of surge decisions, and data-subject deletion requests.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Cell aggregate freshness | p99 under 30 s from ping to aggregate available to the surge service |
| Ops dashboard latency | p95 under 1 s at 500 concurrent users |
| Location ingest | 1.35 million events per second at peak without loss after acknowledgement |
| Finance correctness | Trip revenue, payouts and settlements reconcile to the cent daily |
| Pricing auditability | Every quoted price reproducible from logged inputs for 2 years |
| Residency | Raw personal data stays in its legal region |
| Deletion | Data-subject erasure across lake and warehouse within 30 days |

### Out of scope

- Geospatial indexing for dispatch, driver-location serving, matching algorithms, surge pricing logic and the trip state machine, which The Distinguished Engineer's ride-sharing service design covers (linked below).
- Mapping and ETA model training pipelines, which reuse the location history this platform stores.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Trips per day | 25 million |
| Trip lifecycle events per trip, bytes each | 12, 1,200 |
| Drivers online at peak, ping interval | 3 million, 4 s |
| Riders with the app open at peak, location interval | 6 million, 10 s |
| Location event size (Avro) | 120 bytes |
| Average online drivers as share of peak | 40 percent |
| Serviced urban area | 600,000 km² |
| H3 resolution 8 and 7 average cell area (H3 docs) | 0.737 km² and 5.161 km² |
| Non-empty res-8 cells per minute | 20 percent |
| Trip fact row | 400 bytes, 4x compression |
| Location Parquet compression versus raw | 8x |

The script `ridesharing_estimates.py` computes:

```text
driver pings/s at peak           750,000
rider location events/s at peak  600,000
location ingress MB/s at peak    162
driver pings/day                 25,920,000,000
driver ping TB/day raw           3.1
trip events/day                  300,000,000
trip events GB/day               360
H3 res-8 cells in service area   813,750
H3 res-7 cells in service area   116,250
res-8 cell aggregates per minute (20% non-empty) 162,750
aggregate rows/s emitted         2,712
aggregate rows/day               234,359,870
trip fact GB/year (compressed 4x) 912
location history TB/year Parquet (8x) 142
payments/day                     25,000,000
payments/s average               289
```

Reading the numbers:

- Peak location ingest is $3 \times 10^6 / 4 + 6 \times 10^6 / 10 = 1.35$ million events per second, $1.35 \times 10^6 \times 120 \approx 162$ MB/s, which needs a dedicated, well-partitioned Kafka cluster per region.
- Location history is $750{,}000 \times 0.4 \times 86{,}400 \approx 25.9$ billion pings, 3.1 TB raw per day and 142 TB per year in Parquet; it is the cost driver, so its retention is a business decision.
- Trips are 300 million events and 360 GB per day, under 1 TB per year as a compressed fact table, so the warehouse is small and correctness, not scale, is the hard part.
- The service area holds about 814,000 res-8 cells; at 20 percent occupancy the aggregation job emits about 163,000 rows per minute (2,712 per second), small enough to serve from a real-time OLAP engine and to store for years.

## Design

The service side, in two sentences: drivers stream locations into a geospatially indexed in-memory store used for matching, and a trip service runs each trip through a state machine while a pricing service computes surge from supply and demand per cell.
The Distinguished Engineer's ride-sharing design covers those services; the platform below consumes their events.

```mermaid
flowchart LR
    subgraph Region[Per legal region, for example EU]
      DRV[Driver and rider apps] --> LOC[Location gateway]
      LOC --> KL[(Kafka: locations, key driver_id)]
      TS[Trip service] -->|outbox| KT[(Kafka: trip-events, key trip_id)]
      PS[Pricing service] --> KP[(Kafka: pricing-decisions)]
      PAY[Payment service] --> KPay[(Kafka: payment-events)]
      KL --> FA[Flink: per-cell supply and demand per minute]
      KT --> FA
      FA --> KA[(Kafka: cell-aggregates)]
      KA --> PS
      KA --> PIN[Pinot: ops dashboards]
      KL --> LAKE[(Regional Iceberg lake)]
      KT --> LAKE
      KP --> LAKE
      KPay --> LAKE
      LAKE --> SP[Spark and dbt: trip fact, earnings, reconciliation]
      SP --> RW[(Regional warehouse marts)]
      PSP[Processor settlement files] --> SP
    end
    RW -->|aggregated or pseudonymised| GW[(Global analytics warehouse)]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Event transport | Kafka per region, locations keyed by `driver_id`, trips keyed by `trip_id` | Per-entity ordering, replay, regional isolation | Kinesis or Pub/Sub per region | [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) |
| Trip events | Transactional outbox from the trip service | Events commit atomically with state transitions, so the platform never sees a trip the database rolled back | CDC on the trip tables with Debezium | [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) |
| Geospatial aggregation | Flink with H3 cell ids, tumbling 1-minute event-time windows | Keyed state per cell, event-time correctness for late pings | Spark Structured Streaming; ksqlDB for simple counts | [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) |
| Spatial index | Uber H3 hexagons, resolution 8 for aggregates, 7 for reporting | Uniform neighbour distances, hierarchical roll-up, integer ids that key Kafka and OLAP tables | S2 cells, geohash | [Choosing a Database](../03-Database-Internals/11-Choosing-a-Database.md) |
| Ops serving | Apache Pinot over the aggregate topic | Fresh, high-concurrency slices by city, cell and time | ClickHouse, Druid | [Real-Time OLAP Engines](../03-Database-Internals/10-Real-Time-OLAP-Engines.md) |
| Lake | Iceberg on object storage per region; locations partitioned by `days(ts)` and region, sorted by res-7 cell | Cheap long retention, spatially clustered files for map-matching and ETA training | Delta Lake | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Warehouse | Snowflake or BigQuery per region for marts, dbt for models | Finance and ops SQL at high concurrency, strong governance | Trino on the lake only | [dbt Fundamentals](../11-Analytics-Engineering/02-dbt-Fundamentals.md) |
| Reconciliation | dbt models plus write-audit-publish gates before finance marts publish | Cent-level parity with processors before close | Manual spreadsheets | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |

### Data model

| Dataset | Grain and key | Notes |
| :--- | :--- | :--- |
| `locations` (lake) | One ping; `driver_id`, `ts` | Partition `days(ts)`, region; sort by `h3_r7`, `driver_id`, `ts`; retention per region policy |
| `cell_minute` (Pinot and lake) | One H3 res-8 cell per minute | `open_drivers`, `requests`, `app_opens`, `k1` smoothed ratios, `surge_multiplier_applied` |
| `fct_trip` (warehouse) | One trip, accumulating snapshot | Milestone timestamps (requested, matched, picked up, completed or cancelled), fare components, pickup and dropoff cells |
| `fct_trip_event` | One lifecycle event | Append-only audit and source for the snapshot |
| `fct_pricing_quote` | One price quote | Inputs (cell, ratio, multiplier, model version) for audit |
| `fct_driver_earnings` and `fct_payout` | One earning line, one payout batch | Reconciled to payments and bank transfers |

## Deep dives

### Supply and demand per cell in real time

Surge and operations need "how many open drivers and requests are in this area right now", which is a keyed, windowed aggregation over two streams.
The Flink job maps each ping and request to an H3 res-8 cell, keys by cell and counts distinct open drivers and requests per 1-minute event-time window.
Distinct matters: a driver pings 15 times a minute, so the job keeps the driver's latest state per window, not a count of pings, and a driver who crosses a boundary mid-minute counts in the cell of their last ping.
Raw per-cell ratios are noisy and boundary-sensitive: a cluster of requests can sit in one hexagon while drivers wait in the next.
The job therefore emits both the cell counts and the counts summed over the cell and its six neighbours (the k=1 disk), which the surge service uses.
The DuckDB run below (h3 community extension) shows the effect on one simulated minute of 60 drivers and 90 requests near downtown San Francisco:

```sql
SELECT h3_h3_to_string(c.cell) AS cell, c.supply, c.demand,
       sum(n.supply) AS supply_k1, sum(n.demand) AS demand_k1,
       round(sum(n.demand) / greatest(sum(n.supply), 1), 2) AS demand_supply_k1
FROM cell_counts c
JOIN cell_counts n ON list_contains(h3_grid_disk(c.cell, 1), n.cell)
GROUP BY ALL
ORDER BY demand_supply_k1 DESC, cell
LIMIT 6;
```

| cell | supply | demand | supply_k1 | demand_k1 | demand_supply_k1 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 8828308285fffff | 3 | 21 | 17 | 84 | 4.94 |
| 88283082abfffff | 2 | 0 | 13 | 64 | 4.92 |
| 8828308287fffff | 3 | 43 | 19 | 90 | 4.74 |
| 8828308281fffff | 4 | 20 | 20 | 88 | 4.4 |
| 8828308283fffff | 2 | 4 | 21 | 69 | 3.29 |
| 88283082bdfffff | 3 | 0 | 14 | 45 | 3.21 |

Cell `8828308287fffff` has a raw ratio of $43/3 \approx 14.3$, which would spike the price in one hexagon, while its smoothed ratio is 4.74, in line with its neighbours.
Cell `88283082abfffff` has zero requests of its own but a high smoothed ratio, so drivers there are correctly nudged toward the demand next door.
The watermark is short (a few seconds) because a minute-old surge input is worse than a slightly incomplete one; pings later than the watermark update the lake copy, not the real-time decision.
Every aggregate row carries its window, watermark lag and job version so that a price quote can later be traced to exactly the inputs it used.

### The trip as an accumulating snapshot

A trip is a process with milestones, so the warehouse models it as an accumulating snapshot fact: one row per trip, a column per milestone timestamp, updated as the trip progresses (see [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md)).
Durations such as wait time and pickup time fall out as differences between milestone columns, which is what operations query most.
The snapshot is rebuilt from the append-only `fct_trip_event` table with a `MERGE` on `trip_id`, so late or replayed events converge, and a trip is marked final once it reaches a terminal state and its payment settles.

```mermaid
stateDiagram-v2
    [*] --> Requested
    Requested --> Matched
    Requested --> Cancelled: rider cancels or no driver
    Matched --> DriverArrived
    Matched --> Cancelled
    DriverArrived --> InProgress
    DriverArrived --> Cancelled: no-show fee applies
    InProgress --> Completed
    Completed --> Settled: payment captured and matched to processor
    Cancelled --> Settled: fee captured or waived
    Settled --> [*]
```

The data platform tracks Settled as its own milestone, which the trip service does not own; it comes from the payment events and the processor's settlement file.

### Finance: earnings, payouts and reconciliation

Finance needs every trip's money to agree across three systems: the fare the trip service computed, what the payment processor captured and settled, and what the platform paid the driver.
The daily reconciliation joins `fct_trip` to payment events and to the processor's settlement file on the payment reference, and classifies each trip as matched, amount mismatch, missing at processor or missing in platform.
Currency is handled in minor units (cents) as integers, never floats, and FX conversion uses the rate table as of the settlement date.
Finance marts publish through write-audit-publish: the day's data is written to a staging branch, the reconciliation and totals checks run, and only a passing day is published, so a bad day blocks close instead of silently corrupting it.
Driver earnings are an append-only ledger (adjustments are new rows, never updates) so that any payout can be explained line by line years later.

### Regional residency and deletion

Location traces are personal data, and many jurisdictions restrict moving it across borders (GDPR Chapter V for the EU), so each legal region runs its own Kafka, lake and warehouse.
Only aggregates (cell-minute counts, city-day metrics) and pseudonymised trip facts with coarse locations flow into the global warehouse used for company-wide reporting.
Deletion requests are resolved per region: the user's trips and locations are deleted from Iceberg tables with row-level deletes, compacted and expired; warehouse marts rebuild from the lake, and aggregates without identifiers stay.
For long location histories, crypto-shredding (encrypting identifiers with a per-user key and destroying the key) is a practical complement because it avoids rewriting petabytes; legal sign-off decides whether it satisfies erasure in each jurisdiction.
The mechanics are in [Privacy Regulations for Data Engineers](../14-Governance-and-Security/05-Privacy-Regulations-for-Data-Engineers.md) and [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md).

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Spatial index | H3 res 8 for real time, res 7 for reporting | Geohash or S2 | Uniform neighbours make k-ring smoothing simple; cost is an extra library in every engine |
| Aggregate placement | One Flink job feeds surge, Pinot and the lake | Each consumer aggregates raw pings | One definition, one cost; cost is that the job is a shared dependency for pricing |
| Watermark for surge inputs | Seconds | Minutes for completeness | Freshness beats completeness for pricing; the lake absorbs late pings |
| Trip model | Accumulating snapshot plus event table | Transaction fact only | Milestone durations are simple column differences; cost is a merge job |
| Location retention | Tiered, raw for a limited period then aggregated | Keep raw forever | Raw traces are the dominant cost and privacy risk |
| Topology | Per-region stacks with a global aggregate layer | One global lake | Residency compliance; cost is duplicated infrastructure and cross-region reporting latency |
| Trip events | Outbox | CDC on trip tables | Business-level events with intent; CDC would expose internal schema changes |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Aggregation job lag | Watermark lag on `cell-aggregates`, consumer lag | Surge service falls back to last good values with a staleness cap, then to no surge |
| Hot cells (stadium exit) | Per-key throughput skew | Pre-aggregate per subtask before keying; cells are small and many, so skew stays bounded |
| GPS noise and spoofed locations | Speed and jump checks, impossible teleports | Filter in the stream, flag drivers for review, exclude from aggregates |
| Duplicate or missing trip events | Snapshot milestone gaps, events out of order | Merge by `trip_id` with event sequence numbers; replay from Kafka or the lake |
| Settlement file late or malformed | File arrival and schema checks | Block finance publish, keep operations marts flowing |
| Region outage | Regional health and freshness SLOs | Regions are independent; global layer shows stale regions explicitly |
| Erasure misses a copy | Lineage-based erasure audit | Drive deletion from lineage, not hand-kept lists |

## Interview questions

> [!question]- sd-ride-sharing-oltp-vs-platform | What is the split between the ride-sharing services and the data platform?
> The services own dispatch, live locations, pricing logic and trip state; the platform consumes their events.
> The platform computes shared real-time aggregates, stores history and builds reconciled analytics.
> Keeping the platform off the request path means a platform outage degrades insight, not rides.

> [!question]- sd-ride-sharing-k-ring | Why smooth supply and demand over a cell's neighbours?
> Raw per-cell ratios are noisy and boundary-sensitive, so a cluster of requests in one hexagon can look like an extreme shortage.
> Summing over the k=1 disk reflects drivers a short drive away.
> In the example a raw ratio of 14.3 smoothed to 4.74, in line with neighbouring cells.

> [!question]- sd-ride-sharing-distinct-drivers | Why count distinct drivers per cell-minute rather than pings?
> A driver pings many times a minute, so ping counts overstate supply by the ping rate.
> The job keeps each driver's latest state per window and counts it in one cell.
> That also stops a driver near a boundary from counting in two cells.

> [!question]- sd-ride-sharing-watermark | Why use a short watermark for surge inputs when it drops late pings?
> A price quoted now must use inputs from now, and a complete aggregate a minute late is useless for pricing.
> Late pings still land in the lake, so historical analysis stays complete.
> The aggregate records its watermark lag so audits can see how complete it was.

> [!question]- sd-ride-sharing-accumulating-snapshot | Why model trips as an accumulating snapshot fact?
> A trip is a process with known milestones, and most questions are durations between them.
> One row per trip with a timestamp per milestone makes wait time a column difference.
> The snapshot is rebuilt from an append-only event table, so late events converge.

> [!question]- sd-ride-sharing-finance-recon | How do you make trip revenue reconcile with the payment processor?
> Join trips to payment events and the processor settlement file on the payment reference and classify every mismatch.
> Use integer minor units and as-of FX rates.
> Publish finance marts only after the checks pass, with write-audit-publish.

> [!question]- sd-ride-sharing-residency | How does data residency change the platform topology?
> Raw personal data stays in per-region stacks, and only aggregates or pseudonymised facts flow to a global layer.
> Cross-border transfer rules make a single global raw lake a compliance risk.
> The cost is duplicated infrastructure and slower global reporting.

> [!question]- sd-ride-sharing-location-cost | What drives storage cost on a ride-sharing data platform, and how do you control it?
> Raw location history, about 142 TB per year of Parquet in the example, far more than trips.
> Keep raw traces for a limited period and then keep aggregates and sampled traces.
> Sort by spatial cell so training and map-matching jobs read few files.

## Further reading

- [H3 cell statistics by resolution](https://h3geo.org/docs/core-library/restable/) - areas and cell counts used in the estimates.
- [DuckDB h3 community extension](https://duckdb.org/community_extensions/extensions/h3) - the functions used in the worked example.
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed., ch. 4 - accumulating snapshot fact tables.
- [Case Study: Real-Time Fraud Detection](04-Case-Study-Real-Time-Fraud-Detection.md) - payment risk scoring that shares the payment events.
- [Data System Design Framework](01-Data-System-Design-Framework.md) - the method this case study follows.

## Related in the library

- [The Distinguished Engineer: Design a Ride-Sharing Service](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/06-Ride-Sharing-Service/design.md) - geospatial indexing, driver-location streaming, dispatch, surge pricing and the trip state machine on the service side.
- [The Distinguished Engineer: Outbox, CDC and Event Sourcing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Outbox-CDC-and-Event-Sourcing.md) - the outbox pattern used for trip events.
- [The Distinguished Engineer: Multi-Region Active-Active](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Multi-Region-Active-Active.md) - multi-region service topologies behind the regional stacks.
