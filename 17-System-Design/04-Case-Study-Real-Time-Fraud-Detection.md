---
type: case-study
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [data-system-design-framework, stateful-stream-processing]
est_hours: 2.5
aliases: [Payment fraud scoring, Real-time risk scoring, Transaction monitoring]
sources: [Apache Flink documentation - State TTL https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/state/, DuckDB documentation - ASOF join https://duckdb.org/docs/stable/guides/sql_features/asof_join, PCI Security Standards Council - PCI DSS document library https://www.pcisecuritystandards.org/document_library/, Sculley et al. - Hidden Technical Debt in Machine Learning Systems (NeurIPS 2015), Calibration with LightGBM 4.7.0 on an Apple M3 Pro, Examples executed on DuckDB v2.0.1]
---

# Case Study: Real-Time Fraud Detection

## TL;DR

- Scoring sits on the payment authorization path, so the design starts from a latency budget (p99 under 100 ms end to end) and a fallback for when any dependency is slow.
- Features come from three places with different freshness: precomputed batch profiles (days), streaming velocity features from Flink (seconds), and request-time features computed in the scoring service (now).
- The scoring service logs every decision with the exact feature values it used; that log, joined to labels later, is the training set, which removes training-serving skew by construction.
- Labels arrive weeks to months late (chargebacks), and declined transactions never get labels, so retraining uses a label-maturity cut-off and evaluation must account for that selection bias.
- At 50 million transactions per day the volume is modest (2,894 per second at peak); the hard parts are tail latency, feature freshness at the second level, point-in-time correctness and availability.

## Learning objectives

- Design a low-latency scoring pipeline.
- Compute streaming features and join with historical profiles.
- Handle feedback labels and retraining.
- Meet latency and availability targets.

## Requirements

### Functional

- Score every card authorization (approve, decline or step-up authentication) before the issuer responds.
- Combine model scores with business rules (block lists, merchant category limits, regulatory rules).
- Compute velocity features per card, device, IP address and merchant over windows from one minute to seven days.
- Look up historical profiles (spending patterns, merchant risk, device reputation).
- Capture labels (chargebacks, confirmed fraud reports, analyst decisions) and retrain models regularly.
- Give analysts an investigation view of a transaction with the features and rules behind its decision.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Scoring latency | p99 under 100 ms measured at the payment service, p50 under 20 ms |
| Availability | 99.99 percent; a degraded decision is always returned within the budget |
| Velocity feature freshness | p99 under 2 s from transaction to feature update |
| Decision audit | Every decision reproducible from logged inputs for 7 years |
| Training-serving consistency | Training features identical to the values served |
| Data protection | No raw card numbers outside the PCI-scoped tokenization service |

### Out of scope

- Model research (algorithms, feature ideas), which belongs to data science.
- Case management tooling beyond the data it needs.
- Generic feature-store internals, covered in [Case Study: Recommendation Feature Pipeline](11-Case-Study-Recommendation-Feature-Pipeline.md) and The Distinguished Engineer.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Transactions per day | 50 million |
| Peak factor | 5x (shopping peaks) |
| Cards on file | 200 million |
| Cards seen within the 7-day state TTL | 100 million |
| Batch profile per card | 2 KB, one replica |
| Velocity state per card | 552 bytes (hourly and daily counters, per-minute counters for the last hour, overhead) |
| Authorization event | 1,500 bytes |
| Decision log record (features, scores, rules) | 4 KB |
| Fraud rate | 0.1 percent |
| Scoring throughput | 400 requests per second per core including feature assembly |

The script `fraud_estimates.py` computes:

```text
avg tx/s                 579
peak tx/s                2,894
online feature reads/s at peak (3 keys per tx) 8,681
profile store GB incl. replica 819
bytes per card velocity state 552
Flink velocity state GB      55.2
input MB/s at peak           4.3
decision log GB/day          200
decision log TB/year         73
fraud labels/day             50,000
latency budget ms {'network in and out': 10, 'request parse and validation': 2, 'online feature fetch (parallel)': 15, 'request-time features': 5, 'model inference (GBDT)': 10, 'rules engine': 5, 'decision log publish (async)': 0, 'headroom': 53} total 100
scoring cores at peak         7.2
scoring cores with 3x headroom and N+2 zones 33
```

What the numbers say:

- $5 \times 10^7 / 86{,}400 \approx 579$ transactions per second on average, 2,894 at peak, 4.3 MB/s of input; throughput is not the problem.
- Online lookups are about 8,700 per second at peak (card, device and merchant keys), trivial for Redis or Aerospike, and the profile store is $2 \times 10^8 \times 2\ \text{KB} \times 2 \approx 819$ GB with one replica, which fits a modest in-memory or SSD-backed cluster.
- Flink velocity state is $10^8 \times 552 \approx 55$ GB, which argues for RocksDB with incremental checkpoints and a 7-day TTL.
- The decision log is 200 GB per day and 73 TB per year; it is the training set and the audit trail, so it goes to the lake, not the online store.
- At an assumed 400 requests per second per core, peak needs about 7 cores; with 3x headroom and capacity to lose a zone, about 33 cores.
- For calibration, a 500-tree LightGBM 4.7.0 model with 300 features scored one row in a median of 0.055 ms on one core of an Apple M3 Pro, while the p99 on the same busy laptop was 30 ms; inference is cheap, and tail latency comes from contention, GC pauses and remote calls, which is why the budget keeps 53 ms of headroom.

## Design

```mermaid
flowchart LR
    PSP[Payment authorization service] -->|gRPC, 100 ms deadline| SC[Scoring service]
    SC -->|parallel multi-get| OS[(Online feature store: Redis or Aerospike)]
    SC --> RE[Rules engine in process]
    SC --> MD[Model in process: GBDT]
    SC -->|decision| PSP
    SC -->|async decision log with served features| KD[(Kafka decisions)]
    PSP -->|authorization events| KT[(Kafka transactions, key card_token)]
    KT --> FL[Flink: velocity features per card, device, IP, merchant]
    FL -->|upserts| OS
    KT --> LAKE[(Iceberg lake)]
    KD --> LAKE
    LBL[Chargebacks, fraud reports, analyst labels] --> LAKE
    LAKE --> SPB[Spark daily: profiles and merchant risk]
    SPB -->|bulk load| OS
    LAKE --> TR[Training set builder: decisions joined to matured labels]
    TR --> ML[Training and evaluation]
    ML -->|registered model, shadow then champion| SC
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Scoring service | Stateless JVM or Go service, model and rules in process | No network hop for inference; deadline propagation from the caller | A separate model server (Triton, KServe), which adds a hop | [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md) |
| Online feature store | Redis Cluster or Aerospike, keys by `card_token`, `device_id`, `ip`, `merchant_id` | Sub-millisecond multi-get at p99, high write rate from Flink | DynamoDB or Cassandra (single-digit ms), Feast with an online store | [NoSQL Databases for Data Engineers](../03-Database-Internals/07-NoSQL-Databases-for-Data-Engineers.md) |
| Streaming features | Flink with RocksDB state, event time, state TTL | Keyed sliding counters with timers, exactly-once state, side outputs | Kafka Streams (simpler, per-key state in the app), Spark Structured Streaming (micro-batch latency) | [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) |
| Event log | Kafka, transactions keyed by `card_token` | Per-card ordering for velocity, replay to rebuild features | Kinesis | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Batch profiles | Spark over the lake, daily, bulk-loaded into the online store | Long windows (90 days) and heavy joins are cheaper in batch | Computing everything in Flink with very long state | [PySpark in Practice](../08-Batch-Processing/07-PySpark-in-Practice.md) |
| Lake | Iceberg, decisions and transactions partitioned by day | Audit retention, point-in-time training sets, replay | Warehouse tables | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Tokenization | PCI-scoped vault issuing `card_token`s | Keeps the data platform out of most PCI DSS scope | Encrypting PANs in place, which keeps them in scope | [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md) |

### Data model

| Dataset | Key | Notes |
| :--- | :--- | :--- |
| `transactions` topic | `card_token` | Amount, currency, merchant, MCC, device, IP, channel, `event_ts` |
| Online `card:{token}` | `card_token` | Batch profile fields plus streaming counters, each with an `as_of` timestamp |
| `decisions` (topic and lake) | `transaction_id` | Every feature value served with its `as_of`, rule hits, score, model version, decision, latency |
| `labels` | `transaction_id` | Label type (chargeback, confirmed fraud, analyst), `label_ts`, reason code |
| `card_profile_daily` | (`card_token`, `valid_from`) | Versioned batch profiles for point-in-time reconstruction |

## Deep dives

### The latency budget and fallbacks

The payment service calls scoring with a 100 ms deadline and must get an answer inside it, so the scoring service works backwards from the deadline:

- Fetch all online features in one parallel multi-get with a 15 ms timeout; missing values become explicit "unknown" features the model was trained to handle, not errors.
- Compute request-time features (amount versus profile average, distance from last location, time since last transaction) in memory.
- Run the model and rules in process, a few milliseconds for a gradient-boosted tree ensemble.
- Publish the decision log asynchronously so a slow Kafka never adds latency; a local buffer absorbs short outages.

If the deadline is close, the service returns a degraded decision: rules plus the batch profile only, or for low amounts a default approve, with the degradation reason logged.
Whether to fail open (approve) or closed (decline) is a business decision per segment, because declining good customers costs revenue and approving fraud costs losses.
Hedged requests to a second replica of the feature store for the slowest few percent of fetches cut the tail further, at the price of a little extra load.

### Streaming velocity features and the freshness gap

Card-testing attacks fire dozens of small authorizations within seconds, so "transactions on this card in the last minute" must include transactions from a second ago.
Flink keys the transaction stream by card, device, IP and merchant and maintains per-key bucketed counters (per minute for the last hour, per hour for the last day, per day for the last week); timers expire buckets, and state TTL drops keys idle for 7 days.
Each update is written to the online store as an upsert with the event time it reflects.
The gap: the transaction being scored is not yet in Flink's counters, and the previous one may still be in flight, so pure stream-computed features lag by the pipeline latency.
Two mitigations combine:

- Keep the pipeline fast (p99 under 2 s), which covers most attacks measured in minutes.
- Have the scoring service maintain a tiny synchronous counter for the shortest window (for example an atomic increment with expiry on a per-card key in the online store), which is exact for the last seconds at the cost of a write on the hot path.

The general patterns for keyed state, timers and TTL are in [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) and [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).

### Point-in-time training data and the decision log

A model trained on features the scorer could not have seen will look great offline and fail in production.
The classic leak is joining each historical transaction to the latest profile, which may have been computed after the fraud was reported.
The DuckDB run below has daily card profiles, one of which (`c1` on 2026-05-03) already reflects the chargeback, and compares a point-in-time `ASOF JOIN` with a naive latest-value join.

```sql
SELECT 'point-in-time' AS join_kind, tx.tx_id, tx.amount, p.prior_chargebacks, p.avg_amount_30d, tx.is_fraud
FROM tx ASOF JOIN card_profile p ON tx.card_id = p.card_id AND tx.tx_ts >= p.valid_from
UNION ALL
SELECT 'latest (leaky)', tx.tx_id, tx.amount, p.prior_chargebacks, p.avg_amount_30d, tx.is_fraud
FROM tx JOIN card_profile p ON tx.card_id = p.card_id
QUALIFY ROW_NUMBER() OVER (PARTITION BY tx.tx_id ORDER BY p.valid_from DESC) = 1
ORDER BY join_kind DESC, tx_id;
```

| join_kind | tx_id | amount | prior_chargebacks | avg_amount_30d | is_fraud |
| :--- | :--- | ---: | ---: | ---: | ---: |
| point-in-time | t1 | 900.0 | 0 | 118.0 | 1 |
| point-in-time | t2 | 40.0 | 0 | 45.0 | 0 |
| point-in-time | t3 | 52.0 | 0 | 47.0 | 0 |
| latest (leaky) | t1 | 900.0 | 1 | 640.0 | 1 |
| latest (leaky) | t2 | 40.0 | 0 | 47.0 | 0 |
| latest (leaky) | t3 | 52.0 | 0 | 47.0 | 0 |

For the fraudulent `t1`, the leaky join shows one prior chargeback and an average amount inflated by the fraud itself, a perfect predictor that never exists at scoring time.
The design goes one step further than point-in-time joins: the scoring service logs the exact feature values it served, and training uses those logged values ("log and wait").
That guarantees training equals serving for every feature that existed at decision time; point-in-time joins over versioned tables are still needed to backfill new features for historical transactions before enough logs accumulate.

### Labels, maturity and retraining

Fraud labels arrive slowly: a confirmed fraud report can come within days, while chargebacks can arrive weeks or months after the transaction.
Training on recent transactions therefore labels many frauds as legitimate, so the training set builder applies a label-maturity cut-off (for example only transactions older than 60 to 90 days are labelled negative), and uses early positive labels for monitoring.
Declined transactions never receive a label, so the training data is biased toward what the current model approved.
Teams counter that with a small, controlled random approval of low-risk, low-amount declines or with counterfactual evaluation, and they evaluate challengers in shadow mode (scored and logged but not acting) before a champion swap.

```mermaid
sequenceDiagram
    participant SC as Scoring service
    participant DL as Decision log (lake)
    participant LB as Label feeds
    participant TB as Training set builder
    participant MR as Model registry
    SC->>DL: decision with served features at T
    LB->>DL: fraud report at T+3 days
    LB->>DL: chargeback at T+45 days
    TB->>DL: weekly, select decisions older than maturity cut-off
    TB->>TB: join labels, sample negatives, split by time
    TB->>MR: train challenger, compare with champion on time-split holdout
    MR->>SC: deploy challenger in shadow, then promote
```

Splits are by time, never random, because random splits leak future fraud patterns into training.
Monitoring watches the score distribution, approval and decline rates by segment, and the share of "unknown" features, which is often the first sign of a broken feature pipeline.

### Data protection and audit

Raw card numbers stay in the tokenization service; the platform handles `card_token`s, which keeps the lake, Kafka and the feature store out of most PCI DSS scope.
The decision log is the audit trail: for any transaction an analyst or regulator can see which features, rules and model version produced the decision, and the log is retained for years with access restricted to the fraud team.
Personal data in the log (IP addresses, device ids) is subject to the same deletion and retention rules as the rest of the platform, see [Privacy Regulations for Data Engineers](../14-Governance-and-Security/05-Privacy-Regulations-for-Data-Engineers.md).

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Inference placement | In process | Remote model server | Saves a network hop on the critical path; cost is coupling model deploys to service deploys |
| Velocity features | Flink plus a synchronous short-window counter | Only Flink | Closes the seconds-level freshness gap for card testing; cost is a write on the hot path |
| Training features | Logged served values | Recomputed in batch | Eliminates training-serving skew; cost is 73 TB per year of logs and slower onboarding of new features |
| Online store | Redis or Aerospike | DynamoDB or Cassandra | Lower tail latency; cost is memory and operations |
| Degradation | Rules-plus-profile fallback within the deadline | Fail the request | Payments must complete; cost is a temporarily weaker decision |
| Label policy | Maturity cut-off and time-based splits | Train on all recent data | Avoids mislabelled negatives; cost is training on older patterns |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Feature store latency spike | p99 fetch latency, timeout rate | Hedged reads, per-fetch timeouts, degrade to profile-only scoring |
| Flink lag | Event-time lag of feature updates, `as_of` age at scoring | Alert; scoring treats stale features as unknown beyond a threshold |
| Stale batch profiles | Profile load date per partition | Block promotion of a failed load; keep the previous day |
| Model regression after deploy | Shadow comparison, approval and decline rate shifts | Champion-challenger with automatic rollback thresholds |
| Feature pipeline bug | Rising share of unknown or default features | Data quality checks on the decision log; page the owning team |
| Decision log loss | Log volume versus transaction volume | Local buffering in the scoring service; reconcile counts daily |
| Card-testing burst | Short-window velocity per merchant and BIN range | Rules for bursts, rate limits at the payment layer |

## Interview questions

> [!question]- sd-fraud-latency-budget | How do you meet a 100 ms p99 for fraud scoring?
> Start from the deadline and allocate it: parallel feature fetch with a tight timeout, in-process model and rules, asynchronous logging.
> Keep most of the budget as headroom because tails come from contention and remote calls, not inference.
> Always return a degraded decision inside the deadline rather than failing.

> [!question]- sd-fraud-feature-freshness | Why are Flink velocity features not enough for card-testing attacks?
> The transaction being scored, and those a second before it, may not have reached Flink's counters yet.
> Card testing fires many authorizations within seconds.
> A synchronous short-window counter in the scoring path closes the gap at the cost of a write per request.

> [!question]- sd-fraud-pit-leakage | What goes wrong if you join historical transactions to the latest card profile for training?
> The profile may already reflect the fraud, for example a chargeback count or an inflated average, so the model learns a leak.
> Offline metrics look excellent and production performance collapses.
> Use point-in-time joins or, better, the feature values logged at decision time.

> [!question]- sd-fraud-log-and-wait | Why train on features logged by the scoring service instead of recomputing them?
> Logged values are exactly what the model saw, so training and serving cannot diverge.
> Recomputation reintroduces skew through different code, timing and late data.
> The cost is storage and waiting for logs to accumulate before a new feature can be trained on.

> [!question]- sd-fraud-label-delay | How do delayed chargebacks affect retraining?
> Recent transactions look legitimate because their labels have not arrived yet.
> Apply a label-maturity cut-off before labelling negatives and split train and test by time.
> Use early fraud reports for monitoring rather than for negatives.

> [!question]- sd-fraud-selection-bias | Why is the fraud training set biased, and what can you do about it?
> Declined transactions never receive outcome labels, so the data reflects only what the current model approved.
> Retraining on it can entrench the current model's blind spots.
> Small controlled random approvals, counterfactual evaluation and shadow testing reduce the bias.

> [!question]- sd-fraud-fail-open-closed | Should fraud scoring fail open or closed when dependencies are down?
> It depends on the segment and is a business decision, usually fail open for low amounts and degrade to rules for higher ones.
> Declining good customers costs revenue and trust, approving fraud costs losses.
> Log every degraded decision so its losses can be measured.

> [!question]- sd-fraud-pci-scope | How does tokenization shape the fraud data platform?
> The platform keys everything by card tokens, so Kafka, the lake and the feature store hold no raw card numbers.
> That keeps most of the platform out of PCI DSS scope and limits breach impact.
> Only the tokenization service handles real card numbers.

## Further reading

- D. Sculley et al., "Hidden Technical Debt in Machine Learning Systems", NeurIPS 2015 - training-serving skew and feedback loops.
- [Apache Flink state and TTL documentation](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/state/) - keyed state and expiry.
- [DuckDB ASOF join guide](https://duckdb.org/docs/stable/guides/sql_features/asof_join) - point-in-time joins used in the example.
- [PCI Security Standards Council document library](https://www.pcisecuritystandards.org/document_library/) - PCI DSS and tokenization guidance.
- [Case Study: Recommendation Feature Pipeline](11-Case-Study-Recommendation-Feature-Pipeline.md) - batch and streaming feature pipelines for ranking.

## Related in the library

- [The Distinguished Engineer: Design a Global Real-Time Feature Store](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_14_Staff_Plus_Interview_Arena/Chapter_04_Design_Global_Real_Time_Feature_Store.md) - feature-store design with point-in-time joins and freshness monitoring.
- [The Distinguished Engineer: Backpressure and Tail Latency](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Backpressure-and-Tail-Latency.md) - hedged requests and tail-latency control.
- [The Distinguished Engineer: Redis Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Redis-Architecture.md) - the online store's internals.
- [The Distinguished Engineer: Payment Ledger](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/15-Payment-Ledger/design.md) - the payment system the scoring service protects.
