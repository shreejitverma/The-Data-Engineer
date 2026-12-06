---
type: case-study
track: [pipelines, platform, streaming]
tier: senior
status: solid
prereqs: [data-system-design-framework, data-engineering-for-machine-learning]
est_hours: 2
aliases: [Recsys feature pipeline, Candidate generation and ranking features, Recommendation data platform]
sources: [Covington Adams and Sargin - Deep Neural Networks for YouTube Recommendations (RecSys 2016), Yi et al. - Sampling-Bias-Corrected Neural Modeling for Large Corpus Item Recommendations (RecSys 2019), Malkov and Yashunin - Efficient and Robust Approximate Nearest Neighbor Search Using HNSW Graphs (IEEE TPAMI 2018), Jegou Douze and Schmid - Product Quantization for Nearest Neighbor Search (IEEE TPAMI 2011), He et al. - Practical Lessons from Predicting Clicks on Ads at Facebook (ADKDD 2014), Examples executed on DuckDB v2.0.1]
---

# Case Study: Recommendation Feature Pipeline

## TL;DR

- A recommender is a funnel: candidate generation narrows millions of items to hundreds, ranking scores those hundreds with rich features, and the data platform feeds both stages with different artefacts.
- Candidate generation needs batch-built artefacts (item embeddings in an approximate nearest neighbour index, item-to-item co-occurrence tables, trending lists) plus a fresh user representation; ranking needs user, item, cross and context features at millisecond latency.
- Item features are shared by every request, so they are replicated into ranker memory; per-request lookups would be 17 million per second at peak in this design.
- Training data is built from what the ranker actually served: log the features at serving time, join engagement labels within an attribution window, and downsample negatives with recorded weights.
- Freshness, skew and drift are monitored per feature group, because a stale embedding index or a broken sequence feature degrades recommendations without any error.

## Learning objectives

- Design batch and streaming feature pipelines for recommendations.
- Generate training data with point-in-time correctness.
- Serve candidate and ranking features.
- Monitor feature freshness and drift.

## Requirements

### Functional

- Produce candidate sources: embedding retrieval, item-to-item similarity, trending by segment, and follow or subscription graphs.
- Produce ranking features: long-term user profile, short-term interaction sequence, item statistics and content attributes, user-item affinities, request context.
- Serve the user embedding and features online, and keep item features and indexes current.
- Log every served impression with its candidate source, position and feature values.
- Build daily training sets with labels (click, watch completion, purchase) joined within attribution windows.
- Monitor freshness, null rates, distribution drift and training-serving skew for every feature group.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Feature fetch latency in ranking | p99 under 10 ms for one user plus 500 candidates |
| Short-term sequence freshness | p95 under 10 s from interaction to feature |
| Item index freshness | New items retrievable within 1 hour; full rebuild daily |
| Training-serving consistency | Training uses logged served values or point-in-time reconstructions |
| Training data latency | Previous day's examples available by 06:00 |
| Monitoring | Freshness and drift alerts per feature group within 15 minutes |

### Out of scope

- Model architectures and training infrastructure (data science and ML engineering).
- The generic feature-store design (registry, online and offline stores, point-in-time joins, freshness monitoring), which The Distinguished Engineer covers in its global real-time feature store design; this case study recaps it only where the recommender needs something different.
- Clickstream collection, covered in [Case Study: Clickstream Analytics Platform](03-Case-Study-Clickstream-Analytics-Platform.md).

## Estimates

| Assumption | Value |
| :--- | ---: |
| Daily active users, monthly users | 50 million, 200 million |
| Ranking requests per user per day, peak factor | 20, 3x |
| Item catalogue | 10 million |
| Candidates ranked per request, items shown | 500, 10 |
| Click-through rate on shown items | 3 percent |
| Negatives kept for training | 10 percent |
| Logged example size | 2 KB |
| Embedding dimension | 128 |
| User feature record, item feature record | 4 KB, 1 KB |
| Item-to-item neighbours per item | 100, 12 bytes per pair |

The script `recsys_estimates.py` computes:

```text
ranking requests/day          1,000,000,000
requests/s avg                11,574
requests/s peak               34,722
item feature lookups/s peak   17,361,111
item feature table GB         10.2
user feature table GB         819  (200M monthly users)
item embeddings float32 GB    5.12
item embeddings PQ 64 B/vec GB 0.64
item-to-item neighbor table GB 12
impressions shown/day         10,000,000,000
positives/day                 300,000,000
negatives kept/day (10%)      970,000,000
training examples/day         1,270,000,000
feature log TB/day (sampled)  2.6
feature log TB/day if logging every ranked candidate 1,024
positive share after sampling 0.236
```

What the numbers say:

- $5 \times 10^7 \times 20 = 10^9$ ranking requests per day, 34,722 per second at peak; fetching 500 item feature records per request from a remote store would be 17.4 million lookups per second, while the whole item feature table is only 10.2 GB, so it belongs in ranker memory.
- User features for 200 million monthly users are 819 GB, a normal remote key-value store fetched once per request (34,722 per second at peak).
- Item embeddings are 5.12 GB in float32 and 0.64 GB with 64-byte product quantization, so the ANN index fits in memory on each retrieval replica.
- Logging every ranked candidate would be about 1 PB per day; logging the 10 shown items with all positives and 10 percent of negatives is 1.27 billion examples and 2.6 TB per day, with positives rising from 3 percent to 23.6 percent of examples, which the sample weights must correct.

## Design

```mermaid
flowchart LR
    EV[Clickstream: impressions and engagements] --> K[(Kafka)]
    K --> FL[Flink: short-term sequences, item counters, trending]
    FL --> OS[(Online KV store: user features and sequences)]
    FL --> TRD[(Trending lists per segment)]
    K --> LAKE[(Iceberg lake: events and served-feature logs)]
    CAT[(Item catalogue via CDC)] --> LAKE
    LAKE --> SPK[Spark daily: profiles, item stats, co-occurrence]
    LAKE --> TT[Two-tower training daily]
    TT --> EMB[Item embeddings]
    EMB --> ANN[ANN index build and validation]
    SPK --> I2I[(Item-to-item table)]
    SPK --> IFS[(Item feature snapshot)]
    SPK --> OS
    subgraph Serving
      REQ[Request] --> RET[Retrieval: user tower, ANN, i2i, trending]
      RET --> RNK[Ranker: in-memory item features plus fetched user features]
      RNK --> RESP[Response]
      RNK -->|served features, source, position| LOG[Feature log]
    end
    ANN --> RET
    I2I --> RET
    TRD --> RET
    OS --> RET
    OS --> RNK
    IFS --> RNK
    LOG --> K
    LAKE --> TS[Training set builder: label join, sampling]
    TS --> MT[Ranker training]
    LAKE --> MON[Freshness, drift and skew monitors]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Event log | Kafka topics for impressions and engagements, keyed by `user_id` | Per-user ordering for sequences, replay for backfills | Kinesis, Pub/Sub | [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) |
| Streaming features | Flink with keyed state per user and per item | Bounded last-N sequences, sliding counters, trending with decay | Spark Structured Streaming, Kafka Streams | [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md) |
| Online user store | Key-value store (Redis, Aerospike, Cassandra or DynamoDB) behind a feature-serving API | One fetch per request at p99 in single-digit ms | Feast or a managed feature store with an online store | [NoSQL Databases for Data Engineers](../03-Database-Internals/07-NoSQL-Databases-for-Data-Engineers.md) |
| Item features | Versioned snapshot loaded into ranker memory, refreshed every few minutes with deltas | Avoids 17 million lookups per second | Remote store with a local cache | [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md) |
| Batch features | Spark over Iceberg | Long windows, co-occurrence counting, joins with the catalogue | Warehouse SQL with dbt | [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |
| Vector retrieval | HNSW or IVF-PQ index built with FAISS or ScaNN, served in process or by a vector database | Sub-10 ms top-K over 10 million items | Milvus, OpenSearch k-NN, pgvector at smaller scale | [Unstructured Data Processing](../16-ML-and-AI-Data-Engineering/03-Unstructured-Data-Processing.md) |
| Training data | Served-feature logs joined to labels in Spark, written to Iceberg | Training equals serving by construction | Recomputing features with point-in-time joins only | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Monitoring | Freshness and distribution checks per feature group on the logs | Detects silent degradation | Model metrics only, which lag | [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md) |

### Data model

| Dataset | Key | Notes |
| :--- | :--- | :--- |
| `impressions` | (`request_id`, `item_id`) | `user_id`, `served_at`, `position`, `candidate_source`, `model_version`, feature log reference |
| `served_features` | (`request_id`, `item_id`) | Feature vector as served, with feature-group versions and `as_of` timestamps |
| `user_sequence` (online) | `user_id` | Last 200 interactions (item, action, timestamp), capped and deduplicated |
| `item_stats` | (`item_id`, `window`) | Impressions, clicks, smoothed CTR, completion rate; snapshot plus 5-minute deltas |
| `item_i2i` | (`item_id`, `neighbor_id`) | Co-occurrence score, top 100 per item |
| `item_embeddings` | (`item_id`, `model_version`) | Vector plus index build id |
| `training_examples` | (`request_id`, `item_id`) | Labels per objective, sample weight, partition by `date(served_at)` |

## Deep dives

### Candidate generation artefacts

Retrieval must cover the catalogue cheaply, so its features are simple and precomputed.
Two-tower models map users and items into one embedding space; the item tower runs in batch over the catalogue, and the index (HNSW graphs or IVF with product quantization) is built, validated and published as a versioned artefact.
Validation before publishing is a data-quality gate: recall at K against exact search on a sample of queries, coverage of the catalogue, and no NaN vectors; a broken index silently returns poor candidates rather than errors.
New items have no engagement history, so they are embedded from content features by the item tower and inserted incrementally every hour, with a full rebuild daily.
The user tower runs at request time from the user's recent sequence and profile, which is why the user features must be fresh even for retrieval.
Item-to-item tables come from co-occurrence counting in Spark ("users who engaged with A also engaged with B within a session"), normalised to dampen popular items, and capped at the top 100 neighbours; co-occurrence is a skewed self-join on popular items, so it is computed with salting or per-user sampling (see [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md)).
Trending lists per segment come from Flink as exponentially decayed counts, refreshed every minute.

### Ranking features and how they are served

Ranking features fall into four groups with different sources and freshness:

| Group | Examples | Source | Freshness |
| :--- | :--- | :--- | :--- |
| User long-term | Category affinities over 90 days, subscription tier | Spark daily | 1 day |
| User short-term | Last 200 interactions, session dwell, recent categories | Flink | Seconds |
| Item | Smoothed CTR, completion rate, age, content embedding | Spark snapshot plus Flink deltas | Minutes |
| Cross and context | User affinity to the item's category, time of day, device | Computed in the ranker from the above | Request time |

The ranker fetches the user record once per request and reads item features from memory, then computes cross features locally, which keeps the p99 budget.
Item CTR features use Bayesian smoothing (add prior clicks and impressions) so that new items with 1 click out of 2 impressions do not rank as 50 percent CTR.
Short-term sequences are bounded (last N, deduplicated, with timestamps) because unbounded per-user state grows without limit and the model only uses a fixed window.
The generic online and offline store mechanics are the feature store's job; what is specific here is the split between per-request user fetches and shared, in-memory item state.

### Building training data from what was served

The most reliable way to avoid training-serving skew is to train on the features that were served, so the ranker logs, per shown item, its feature vector, candidate source, position and model version.
Labels come later: a click within 30 minutes of the impression, a completed watch, a purchase within a day.
The label join must use the impression time as the anchor, count only engagements after it and within the window, and treat everything else as a negative.
The DuckDB run below has a click and a completion on `i11`, a click on `i12` outside the window, and a click on `i10` by `u2` one minute before the impression:

```sql
WITH labelled AS (
  SELECT i.request_id, i.item_id, i.position,
         coalesce(max(e.action = 'click'), false) AS clicked,
         coalesce(max(e.action = 'watch_complete'), false) AS completed
  FROM impressions i
  LEFT JOIN engagements e
    ON e.user_id = i.user_id AND e.item_id = i.item_id
   AND e.ts >= i.served_at AND e.ts < i.served_at + INTERVAL 30 MINUTE
  GROUP BY i.request_id, i.item_id, i.position
)
SELECT request_id, item_id, position, clicked::INT AS label_click, completed::INT AS label_complete,
       hash(request_id || item_id) % 10 AS bucket,
       CASE WHEN clicked THEN 1.0 WHEN hash(request_id || item_id) % 10 = 0 THEN 10.0 ELSE 0.0 END AS sample_weight
FROM labelled
ORDER BY request_id, position;
```

| request_id | item_id | position | label_click | label_complete | bucket | sample_weight |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| r1 | i10 | 1 | 0 | 0 | 8 | 0.0 |
| r1 | i11 | 2 | 1 | 1 | 9 | 1.0 |
| r1 | i12 | 3 | 0 | 0 | 9 | 0.0 |
| r2 | i10 | 1 | 0 | 0 | 2 | 0.0 |
| r2 | i13 | 2 | 0 | 0 | 1 | 0.0 |

The late click on `i12` and the pre-impression click on `i10` are correctly negatives, and none of the four negatives fell into hash bucket 0 in this tiny sample, so all are dropped (weight 0); at scale 10 percent survive with weight 10.
Hash-based sampling is deterministic, so a rerun of the job produces the same training set, and the recorded weight lets the trainer (or a calibration step) undo the shift from 3 percent to 23.6 percent positives.
Because labels mature over the window, the builder waits until the latest attribution window has closed before writing a day, and the label definitions are versioned like features.
Position bias is real (items at position 1 are clicked more regardless of relevance), so `position` is logged and used in training as a feature that is fixed at serving time, a standard correction.

```mermaid
sequenceDiagram
    participant R as Ranker
    participant L as Feature log (Kafka to lake)
    participant E as Engagement events
    participant B as Training set builder
    participant T as Trainer
    R->>L: impression with features, source, position at 20:00
    E->>L: click at 20:00:40, completion at 20:20
    B->>L: after the day's last window closes, join labels by request and item
    B->>B: deterministic negative sampling with weights
    B->>T: training_examples partition for the day
    T->>R: new model after offline evaluation and shadow test
```

New features have no serving logs, so they are backfilled with point-in-time joins against versioned feature tables (`ASOF` on the impression time) and then switched to logging once deployed; [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md) covers point-in-time correctness.

### Freshness, skew and drift monitoring

Recommendation quality degrades quietly, so monitoring watches the data, not only model metrics.
Freshness: every feature group carries an `as_of`, and the ranker reports the age distribution of what it served; an alert fires when the short-term sequence age p95 exceeds its target or the item snapshot is older than its refresh interval.
Skew: a daily job recomputes a sample of logged features offline from source tables and compares them with the served values; mismatches point to a bug in one path.
Drift: population stability index or simple quantile comparisons per feature, today versus a trailing baseline, catch upstream changes such as a client release that stops sending a field.
Index health: candidate-source mix (share of impressions from each retrieval source) and recall checks after each index publish; a sudden drop in embedding-sourced impressions is a strong signal of a bad index.
Anomaly detection methods for these signals are in [Anomaly Detection for Data](../13-Data-Quality-and-Observability/07-Anomaly-Detection-for-Data.md).

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Item feature serving | Replicated in ranker memory with delta refresh | Remote lookups per candidate | Removes 17 million lookups per second; cost is memory per replica and a refresh protocol |
| Training features | Logged served values | Recompute with point-in-time joins | No skew by construction; cost is log volume and slower onboarding of new features |
| Logging scope | Shown items, all positives, 10 percent negatives | Every ranked candidate | 2.6 TB per day instead of about 1 PB; cost is weights and no logs for unshown candidates |
| Index refresh | Hourly incremental, daily full rebuild | Full rebuild only | New items appear within an hour; cost is incremental index complexity |
| Short-term features | Flink keyed state with bounded sequences | Batch hourly | Seconds-level freshness for session intent; cost is a stateful stream job |
| Co-occurrence | Spark daily with skew handling | Streaming co-occurrence | Accurate and cheap; cost is a day of staleness for new associations |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Stale or corrupt ANN index | Recall check at publish, candidate-source mix shift | Gate publishing, keep the previous index for instant rollback |
| Short-term feature lag | Age of served sequences | Fallback to long-term features; alert the stream owner |
| Training-serving skew | Daily offline recomputation versus logs | Fix the divergent path; retrain if training data was affected |
| Label leakage from engagements before impression | Label audit on a sample | Anchor windows on impression time, as in the example |
| Feature log loss | Logged impressions versus served impressions | Buffer in the ranker; reconcile counts daily |
| Popularity skew in co-occurrence | Task duration skew, inflated scores for popular items | Salting, sampling, normalisation |
| Drift after a client release | Null rate and distribution checks per app version | Block bad data at the contract, coordinate with the client team |

## Interview questions

> [!question]- sd-recsys-features-funnel | Why do candidate generation and ranking need different feature pipelines?
> Retrieval must scan millions of items cheaply, so it uses precomputed embeddings, co-occurrence tables and trending lists.
> Ranking scores only hundreds of candidates, so it can afford rich user, item and cross features.
> The platform builds batch artefacts for the first and low-latency feature serving for the second.

> [!question]- sd-recsys-features-item-in-memory | Why replicate item features into the ranker instead of fetching them per request?
> Every request ranks hundreds of the same shared items, which would be about 17 million lookups per second at peak here.
> The whole item feature table is about 10 GB, small enough for memory.
> The cost is a snapshot-plus-delta refresh protocol and memory per replica.

> [!question]- sd-recsys-features-logging | Why build ranking training data from served-feature logs?
> The logged values are exactly what the model saw at serving time, so training and serving cannot skew.
> Recomputing features later reintroduces timing and code differences.
> New features still need point-in-time backfills until logs accumulate.

> [!question]- sd-recsys-features-label-window | How do you label impressions with engagements correctly?
> Anchor on the impression time and count only engagements after it and within the attribution window.
> Engagements before the impression or after the window are negatives for that impression.
> Write a day only after its last window has closed so labels are mature.

> [!question]- sd-recsys-features-neg-sampling | Why record sample weights when downsampling negatives?
> Sampling shifts the class balance, from 3 percent to about 24 percent positives in the example.
> Weights let training or calibration recover unbiased probabilities.
> Hash-based sampling makes reruns reproducible.

> [!question]- sd-recsys-features-index-gate | How do you stop a bad embedding index from reaching production?
> Validate each build before publishing: recall at K against exact search, catalogue coverage and vector sanity checks.
> Keep the previous index for instant rollback.
> Monitor the share of impressions from embedding retrieval after each publish.

> [!question]- sd-recsys-features-smoothing | Why smooth item CTR features?
> Items with few impressions have extremely noisy observed CTR, such as 1 click in 2 impressions.
> Adding prior clicks and impressions pulls small samples toward the average.
> Without it, new items rank too high or too low by chance.

> [!question]- sd-recsys-features-monitoring | What should you monitor for a recommendation feature pipeline beyond model metrics?
> Freshness of each feature group as served, training-serving skew, distribution drift and candidate-source mix.
> These degrade quietly and show up in model metrics only after damage is done.
> Each has an owner and an alert threshold.

## Further reading

- Paul Covington, Jay Adams and Emre Sargin, "Deep Neural Networks for YouTube Recommendations", RecSys 2016 - the candidate generation and ranking funnel.
- Xinyang Yi et al., "Sampling-Bias-Corrected Neural Modeling for Large Corpus Item Recommendations", RecSys 2019 - two-tower retrieval and streaming frequency estimation.
- Yu. A. Malkov and D. A. Yashunin, "Efficient and Robust Approximate Nearest Neighbor Search Using Hierarchical Navigable Small World Graphs", IEEE TPAMI 2018 - HNSW.
- Herve Jegou, Matthijs Douze and Cordelia Schmid, "Product Quantization for Nearest Neighbor Search", IEEE TPAMI 2011 - compressed vectors for large indexes.
- Xinran He et al., "Practical Lessons from Predicting Clicks on Ads at Facebook", ADKDD 2014 - negative downsampling and recalibration.

## Related in the library

- [The Distinguished Engineer: Design a Global Real-Time Feature Store](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_14_Staff_Plus_Interview_Arena/Chapter_04_Design_Global_Real_Time_Feature_Store.md) - the full feature-store design with point-in-time joins and freshness monitoring.
- [The Distinguished Engineer: Caching and Invalidation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Caching-and-Invalidation.md) - the refresh and invalidation patterns behind in-memory item features.
- [The-Data-Scientist: Machine Learning Foundations](https://github.com/shreejitverma/The-Data-Scientist/blob/main/08-Machine-Learning-Foundations/README.md) - how the models that consume these features are trained and validated.
- [The-Data-Scientist: Recommender Systems](https://github.com/shreejitverma/The-Data-Scientist/blob/main/15-Applied-Domains/01-Recommender-Systems.md) - the recommendation models that consume these features.
