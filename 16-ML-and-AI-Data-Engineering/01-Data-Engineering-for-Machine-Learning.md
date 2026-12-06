---
type: concept
track: [ml]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 2
aliases: [Training data engineering, Point-in-time correctness, Point-in-time join, PIT join]
sources: [Huyen - Designing Machine Learning Systems ch. 4 and ch. 5, Kleppmann - Designing Data-Intensive Applications ch. 11, Sculley et al. - Hidden Technical Debt in Machine Learning Systems NeurIPS 2015, Kaufman et al. - Leakage in Data Mining ACM TKDD 2012, DuckDB documentation - ASOF Join https://duckdb.org/docs/2.0/guides/sql_features/asof_join.html, Feast documentation - Point-in-time joins https://docs.feast.dev/getting-started/concepts/feature-retrieval, Examples executed on DuckDB v2.0.1]
---

# Data Engineering for Machine Learning

## TL;DR

- A model is only as good as the table it was trained on, and that table is a data engineering artifact: a set of labelled examples, each with features computed as of the moment a prediction would have been made.
- Point-in-time correctness means every feature in a training row was available, not merely true, before that row's prediction time; join on publication time, not event time.
- A naive "latest value per entity" join leaks the future into training, so offline metrics look excellent and production metrics collapse.
- Split by entity and by time, never by random row, when the same entity appears in many examples; a random row split put 645 of 647 test users in training in the example below.
- Make training sets reproducible: pin the snapshot of every input table, record the code version, and fingerprint the output so "the same dataset" is checkable.
- Training-serving skew is a data engineering bug: the offline and online feature paths must compute the same function over the same notion of time.

## Learning objectives

- Explain the ML lifecycle and the data engineer's role in it.
- Build point-in-time correct training datasets with ASOF joins and their portable equivalent.
- Prevent leakage across time and across entities with publication timestamps, staleness limits and entity-level splits.
- Version datasets and features so a training run can be reproduced and audited.

## Core concepts

### The data engineer's part of the ML lifecycle

Most ML failures in production are data failures: a feature that silently went null, a join that pulled in the future, a label that was defined differently in training and in serving.
Sculley et al. called this the hidden technical debt of ML systems, and the bulk of it sits in data dependencies and pipeline glue rather than in model code.
The data engineer owns the parts of the lifecycle where those failures are made or prevented.

```mermaid
flowchart LR
    S[Source systems and events] --> R[Raw and history tables]
    R --> F[Feature pipelines]
    R --> L[Label pipelines]
    F --> T[Point-in-time training set build]
    L --> T
    T --> V[Versioned dataset snapshot]
    V --> M[Training and evaluation]
    M --> REG[Model registry]
    F --> O[Online feature serving]
    REG --> P[Prediction service]
    O --> P
    P --> LOG[Prediction and feature logs]
    LOG --> R
```

| Stage | What the data engineer owns | Typical failure |
| :--- | :--- | :--- |
| History | Append-only, timestamped history of the entities the model reasons about | Only current state is kept, so past feature values cannot be reconstructed |
| Labels | A precise label definition with its observation window | Label computed with information from after the prediction time |
| Features | Batch and streaming feature computation, backfills | Offline and online code paths compute different values |
| Training set | Point-in-time joins, splits, sampling, snapshotting | Leakage, duplicated entities across splits |
| Serving logs | Logging the features actually served with each prediction | No way to diagnose skew or rebuild the exact serving inputs |

Model registries, pipeline orchestrators for training and drift monitoring belong to MLOps, which this library covers in The-Distinguished-Engineer; see [MLOps Pipelines](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_04_MLOps_Pipelines_SageMaker_vs_Vertex_AI.md).
Feature stores, which package the offline and online feature planes behind one definition, are covered in [Feature Stores and Real Time Data Serving](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_05_Feature_Stores_and_Real_Time_Data_Serving.md).
This note covers the mechanics a data engineer implements underneath either of them.

### Anatomy of a training example

A supervised training row has four parts:

- **Entity key.**
  Who or what the prediction is about: a user, an order, a card, a device.
- **Prediction time.**
  The moment the model would have been asked, often called the label timestamp or cutoff.
- **Features.**
  Values describing the entity as they were known at the prediction time.
- **Label.**
  The outcome, observed in a window that starts at the prediction time, for example "churned in the next 30 days".

The prediction time is the anchor.
Features must come from strictly before it and the label from after it; mixing the two directions is the root of every temporal leak.
Choosing prediction times is a modelling decision with data consequences: one row per entity per day, one per transaction, or one per event of interest all yield different row counts, class balances and join costs.

### Leakage in one paragraph

Leakage is any information in the training features that would not be available when the model runs in production, which inflates offline metrics and fails silently online.
The full treatment, including purged and embargoed cross-validation for overlapping labels, is in The-Quant-Prep's [Time-Series Cross-Validation, Purging and Embargo](https://github.com/shreejitverma/The-Quant-Prep/blob/main/10-Machine-Learning-for-Finance/02-Time-Series-Cross-Validation-Purging-Embargo.md) and [Point-in-Time Data and Survivorship](https://github.com/shreejitverma/The-Quant-Prep/blob/main/09-Alpha-Research-and-Portfolio/02-Point-in-Time-Data-and-Survivorship.md).
The rest of this note is about the dataset-building mechanics that prevent it.

### Event time versus availability time

Every feature value has at least two timestamps:

- **Event time** is when the fact became true in the world, such as when an order was placed.
- **Availability time** (also called publication, ingestion or `as_of` time) is when your pipeline made the computed value readable.

A daily batch job that aggregates yesterday's orders at 06:00 produces values whose event time is midnight and whose availability time is 06:00 the next day.
A model scoring at 03:00 cannot see that value yet.
Joining on event time therefore leaks up to a full batch interval of future information into every row, and the leak is invisible in code review because the join looks correct.
This is the same distinction as valid time and transaction time in [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md); training sets need the transaction-time axis.

Corrections make it worse.
If a late-arriving event revises yesterday's aggregate, an overwrite-in-place table loses the value the model would actually have seen.
Keep feature history append-only with availability time, or keep the table format's snapshots long enough to reconstruct it, as in [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md).

### The point-in-time join

For each label row with key $k$ and prediction time $t$, a point-in-time join selects the feature row with the greatest availability time $a$ such that $a \le t$ for the same $k$.

$$
\text{feature}(k, t) = f_{k, a^*} \quad\text{where}\quad a^* = \max\{\, a : (k, a) \in F,\ a \le t \,\}
$$

```mermaid
flowchart TD
    L[Label row: user 1 at 2026-04-01] --> C{Feature rows for user 1}
    C --> A1[available 2026-02-21: eligible]
    C --> A2[available 2026-03-26: eligible and latest]
    C --> A3[available 2026-04-06: future, excluded]
    A2 --> OUT[Join this row]
```

Engines implement it in three ways:

- **ASOF join.**
  DuckDB, Snowflake (`ASOF JOIN ... MATCH_CONDITION`), ClickHouse, kdb+ and pandas (`merge_asof`) provide a native operator that sorts both sides and does one merge pass, roughly $O((n + m) \log (n + m))$.
- **Range join plus window.**
  Join every eligible feature row with `available_ts <= label_ts`, then keep the latest with `ROW_NUMBER`.
  It is portable to every SQL engine, but the intermediate result can be as large as labels times feature versions per entity, so it explodes for entities with long histories.
- **Interval join on validity ranges.**
  If feature history is stored as SCD2-style rows with `valid_from` and `valid_to`, the join is an equality on the key plus `label_ts >= valid_from AND label_ts < valid_to`, which returns at most one row per label; see [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md).

Feature stores such as Feast implement the same operation in their `get_historical_features` call, with a per-feature-view TTL that bounds how far back a value may be found.

### Staleness limits

A point-in-time join always finds the latest earlier value, however old.
A user's last known `orders_30d` from eight months ago is not the same signal as one from yesterday, and serving usually treats an expired value as missing.
Apply the same time-to-live offline as the online store applies, or offline rows will contain values that production would have returned as null.
That mismatch is a form of training-serving skew.

### Splits that respect entities and time

Two independent constraints govern how a training set is split:

- **Temporal.**
  Train on earlier prediction times and evaluate on later ones, because production always predicts the future from the past.
- **Entity.**
  When one entity appears in many rows, all its rows must land in the same split, or the model memorises entity identity and the test score measures recall of seen users.

Assign entity splits with a stable hash of the key, not a random number, so the assignment survives reruns, backfills and new rows.
Engine-internal hash functions such as DuckDB's `hash()` are not guaranteed stable across versions; use a cryptographic hash of the canonical string form, which is.

### Reproducibility and dataset versioning

"Retrain the model from March" is only possible if the inputs from March still exist.
A training run is reproducible when it records:

- The snapshot or version of every input table, such as an Iceberg snapshot id, a Delta version or a lakeFS commit; see [Environments and Data Versioning](../15-DataOps-and-Infrastructure/06-Environments-and-Data-Versioning.md).
- The code version of the feature and label logic (a git SHA).
- The parameters: label window, prediction-time grid, TTLs, split seed or hash rule, sampling rate.
- A fingerprint of the produced dataset, so two builds can be compared without diffing them row by row.

Write the training set as an immutable artifact, for example Parquet files under a path keyed by the fingerprint or run id, and register that artifact rather than a query.
A query re-executed later reads tables that have moved on.

### Training-serving skew

Skew is any difference between the features a model saw in training and those it receives at inference.
Its data-engineering causes are concrete:

- Two implementations of one feature, one in SQL for training and one in a service for serving, that disagree on edge cases such as time zones, null handling or window boundaries.
- Training on event time while serving reads values that are only available after a delay.
- Different staleness rules offline and online.
- Backfilled features computed with today's code over historical data, while the deployed model was trained on values from older code.

The robust fix is to log the features actually served with each prediction and train later models on those logs, which makes training and serving inputs identical by construction.
The cost is storage and a cold-start period before enough logs accumulate.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1).
The setup holds churn labels and a daily feature table in which each row carries both its event time and the time the pipeline published it.

```sql
CREATE TABLE labels AS SELECT * FROM (VALUES
  (1, TIMESTAMP '2026-03-01 00:00', 0),
  (1, TIMESTAMP '2026-04-01 00:00', 1),
  (2, TIMESTAMP '2026-03-15 00:00', 0),
  (3, TIMESTAMP '2026-03-10 00:00', 1)
) AS t(user_id, label_ts, churned);

-- event_ts is when the fact became true, available_ts is when the pipeline published it
CREATE TABLE user_features AS SELECT * FROM (VALUES
  (1, TIMESTAMP '2026-02-20 00:00', TIMESTAMP '2026-02-21 06:00', 12, 4.5),
  (1, TIMESTAMP '2026-03-25 00:00', TIMESTAMP '2026-03-26 06:00',  3, 1.0),
  (1, TIMESTAMP '2026-04-05 00:00', TIMESTAMP '2026-04-06 06:00',  0, 0.0),
  (2, TIMESTAMP '2026-03-14 00:00', TIMESTAMP '2026-03-15 06:00',  7, 3.0),
  (2, TIMESTAMP '2026-03-01 00:00', TIMESTAMP '2026-03-02 06:00',  9, 3.5),
  (3, TIMESTAMP '2026-03-12 00:00', TIMESTAMP '2026-03-13 06:00',  0, 0.0)
) AS t(user_id, event_ts, available_ts, orders_30d, sessions_per_week);
```

### Example 1: the naive join leaks

```sql
SELECT l.user_id, l.label_ts, l.churned, f.orders_30d, f.event_ts AS feature_ts
FROM labels l
JOIN (SELECT * FROM user_features
      QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_ts DESC) = 1) f
  USING (user_id)
ORDER BY l.user_id, l.label_ts;
```

| user_id | label_ts | churned | orders_30d | feature_ts |
| ---: | :--- | ---: | ---: | :--- |
| 1 | 2026-03-01 00:00:00 | 0 | 0 | 2026-04-05 00:00:00 |
| 1 | 2026-04-01 00:00:00 | 1 | 0 | 2026-04-05 00:00:00 |
| 2 | 2026-03-15 00:00:00 | 0 | 7 | 2026-03-14 00:00:00 |
| 3 | 2026-03-10 00:00:00 | 1 | 0 | 2026-03-12 00:00:00 |

This is the "join the current feature table" pattern, and every row is wrong.
User 1's March row, a non-churner, gets `orders_30d = 0` from April, after the user had already stopped ordering.
User 3's churn label is explained by a feature computed two days after the prediction time.
A model trained on this learns "zero recent orders means churn" with near-perfect offline accuracy, because the feature was computed from the outcome itself.

### Example 2: ASOF join on event time is still wrong

```sql
SELECT l.user_id, l.label_ts, l.churned, f.orders_30d, f.event_ts AS feature_ts
FROM labels l
ASOF LEFT JOIN user_features f
  ON l.user_id = f.user_id AND l.label_ts >= f.event_ts
ORDER BY l.user_id, l.label_ts;
```

| user_id | label_ts | churned | orders_30d | feature_ts |
| ---: | :--- | ---: | ---: | :--- |
| 1 | 2026-03-01 00:00:00 | 0 | 12 | 2026-02-20 00:00:00 |
| 1 | 2026-04-01 00:00:00 | 1 | 3 | 2026-03-25 00:00:00 |
| 2 | 2026-03-15 00:00:00 | 0 | 7 | 2026-03-14 00:00:00 |
| 3 | 2026-03-10 00:00:00 | 1 | NULL | NULL |

The ASOF join fixes user 1 and user 3: each label now sees only feature rows whose event time precedes it, and user 3 has none.
User 2 is still wrong.
The 2026-03-14 aggregate was published at 2026-03-15 06:00, six hours after the prediction time, so a model scoring at midnight would not have had it.
`ASOF LEFT JOIN` keeps label rows with no eligible feature and fills nulls; an inner `ASOF JOIN` would silently drop user 3 and bias the training set toward entities with long histories.

### Example 3: ASOF join on availability time

```sql
SELECT l.user_id, l.label_ts, l.churned, f.orders_30d, f.available_ts
FROM labels l
ASOF LEFT JOIN user_features f
  ON l.user_id = f.user_id AND l.label_ts >= f.available_ts
ORDER BY l.user_id, l.label_ts;
```

| user_id | label_ts | churned | orders_30d | available_ts |
| ---: | :--- | ---: | ---: | :--- |
| 1 | 2026-03-01 00:00:00 | 0 | 12 | 2026-02-21 06:00:00 |
| 1 | 2026-04-01 00:00:00 | 1 | 3 | 2026-03-26 06:00:00 |
| 2 | 2026-03-15 00:00:00 | 0 | 9 | 2026-03-02 06:00:00 |
| 3 | 2026-03-10 00:00:00 | 1 | NULL | NULL |

User 2 now gets 9, the value that was actually readable at midnight on 2026-03-15.
This is the correct training set: each row contains exactly what a production scorer would have seen.

### Example 4: the portable range-join form

```sql
WITH candidates AS (
  SELECT l.user_id, l.label_ts, l.churned, f.orders_30d, f.available_ts,
         ROW_NUMBER() OVER (PARTITION BY l.user_id, l.label_ts
                            ORDER BY f.available_ts DESC) AS rn
  FROM labels l
  LEFT JOIN user_features f
    ON l.user_id = f.user_id AND f.available_ts <= l.label_ts
)
SELECT user_id, label_ts, churned, orders_30d, available_ts
FROM candidates WHERE rn = 1
ORDER BY user_id, label_ts;
```

| user_id | label_ts | churned | orders_30d | available_ts |
| ---: | :--- | ---: | ---: | :--- |
| 1 | 2026-03-01 00:00:00 | 0 | 12 | 2026-02-21 06:00:00 |
| 1 | 2026-04-01 00:00:00 | 1 | 3 | 2026-03-26 06:00:00 |
| 2 | 2026-03-15 00:00:00 | 0 | 9 | 2026-03-02 06:00:00 |
| 3 | 2026-03-10 00:00:00 | 1 | NULL | NULL |

The result matches Example 3 and runs on any engine with window functions.
The `PARTITION BY` must include the label's full key (`user_id, label_ts`), or one label row's candidates compete with another's.
If two feature rows share an `available_ts`, add a unique tiebreaker such as a sequence number, for the reasons in [Window Functions](../02-SQL/07-Window-Functions.md).
On large data, bound the range (`f.available_ts > l.label_ts - INTERVAL 90 DAY`) so the intermediate join stays proportional to recent history rather than all of it.

### Example 5: enforcing a staleness limit

```sql
SELECT l.user_id, l.label_ts,
       f.orders_30d AS raw_value,
       l.label_ts - f.available_ts AS age,
       CASE WHEN l.label_ts - f.available_ts <= INTERVAL 7 DAY THEN f.orders_30d END AS orders_30d_ttl7d
FROM labels l
ASOF LEFT JOIN user_features f
  ON l.user_id = f.user_id AND l.label_ts >= f.available_ts
ORDER BY l.user_id, l.label_ts;
```

| user_id | label_ts | raw_value | age | orders_30d_ttl7d |
| ---: | :--- | ---: | :--- | ---: |
| 1 | 2026-03-01 00:00:00 | 12 | 7 days 18:00:00 | NULL |
| 1 | 2026-04-01 00:00:00 | 3 | 5 days 18:00:00 | 3 |
| 2 | 2026-03-15 00:00:00 | 9 | 12 days 18:00:00 | NULL |
| 3 | 2026-03-10 00:00:00 | NULL | NULL | NULL |

If the online store expires values after seven days, two of the three matched values would have been served as null.
Training on `raw_value` teaches the model a distribution of inputs it never receives; training on `orders_30d_ttl7d` matches serving.
Store `age` as well, because it is often a useful feature and always a useful diagnostic.

### Example 6: entity-level splits

The setup is 1000 users with five monthly labelled examples each, 5000 rows.

```sql
CREATE TABLE examples AS
SELECT u AS user_id, TIMESTAMP '2026-01-01' + INTERVAL (k * 30) DAY AS label_ts
FROM range(1000) r(u), range(5) s(k);

CREATE TABLE split AS
SELECT *,
  CASE WHEN md5_number(concat(user_id, '|', label_ts)) % 10 < 8 THEN 'train' ELSE 'test' END AS row_split,
  CASE WHEN md5_number(user_id::VARCHAR) % 10 < 8 THEN 'train' ELSE 'test' END AS entity_split
FROM examples;

SELECT 'row split' AS method,
       count(DISTINCT user_id) FILTER (row_split = 'test') AS test_users,
       count(DISTINCT user_id) FILTER (row_split = 'test' AND user_id IN
             (SELECT user_id FROM split WHERE row_split = 'train')) AS test_users_also_in_train
FROM split
UNION ALL
SELECT 'entity hash split',
       count(DISTINCT user_id) FILTER (entity_split = 'test'),
       count(DISTINCT user_id) FILTER (entity_split = 'test' AND user_id IN
             (SELECT user_id FROM split WHERE entity_split = 'train'))
FROM split
ORDER BY method;
```

| method | test_users | test_users_also_in_train |
| :--- | ---: | ---: |
| entity hash split | 202 | 0 |
| row split | 647 | 645 |

Both splits hold out roughly 20% of the data, but splitting by row puts 645 of the 647 test users into training as well.
Hashing the entity key keeps each user wholly on one side, and because `md5` is stable, the same user lands in the same split on every rebuild and every engine that implements MD5.
Combine it with a temporal cutoff when the model will score future periods: train on entity-split training users before the cutoff, evaluate on test users after it.

### Example 7: fingerprinting a training set

```sql
CREATE TABLE training_v1 AS
SELECT l.user_id, l.label_ts, l.churned, f.orders_30d, f.sessions_per_week
FROM labels l
ASOF LEFT JOIN user_features f
  ON l.user_id = f.user_id AND l.label_ts >= f.available_ts;

SELECT count(*) AS n_rows,
       md5(string_agg(concat_ws('|', user_id, label_ts, churned, orders_30d, sessions_per_week), chr(10)
                      ORDER BY user_id, label_ts)) AS fingerprint
FROM training_v1;
```

| n_rows | fingerprint |
| ---: | :--- |
| 4 | 77094652eed24ad05e97514fb9b88c74 |

After a late correction changes one historical feature value upstream (`orders_30d` from 9 to 10 for user 2 on 2026-03-01) and the same query rebuilds the set:

| n_rows | fingerprint |
| ---: | :--- |
| 4 | 91d31beb3cae8ad75a7eeed68095fbdc |

Same row count, different data: a row-count check would have called the rebuild identical.
The ordered aggregate makes the fingerprint deterministic; without `ORDER BY` inside `string_agg` it would depend on scan order.
This illustrates why the correction should have been appended with a new `available_ts` rather than updated in place: the model trained on v1 saw 9, and an overwrite destroys the evidence.
For large sets, fingerprint per partition or per file and hash the list of partition fingerprints, so a rebuild can say which partitions changed.

### Example 8: a leakage audit in CI

```sql
WITH joined AS (
  SELECT l.user_id, l.label_ts, f.available_ts
  FROM labels l
  JOIN (SELECT * FROM user_features
        QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_ts DESC) = 1) f
    USING (user_id)
)
SELECT count(*) AS rows_checked,
       count(*) FILTER (available_ts > label_ts) AS rows_with_future_features
FROM joined;
```

| rows_checked | rows_with_future_features |
| ---: | ---: |
| 4 | 4 |

Carry `available_ts` for every joined feature into the training set build, then assert `rows_with_future_features = 0` as a blocking data test.
Run against the naive join from Example 1, the audit flags all four rows; against Example 3 it returns zero.
The check is cheap and catches the most expensive class of ML data bug before any model is trained.

## Pitfalls

- Building training sets from current-state tables, which cannot answer "what did we know then" for any feature.
- Joining on event time when the feature is published by a delayed batch job; the leak equals the batch latency.
- Updating feature history in place for late corrections, which erases the values earlier models were trained on.
- Using an inner ASOF join and silently dropping labels whose entity has no history yet, which biases the set toward old entities.
- Random row splits when entities repeat, which turns evaluation into a memory test.
- Seeding splits with `random()` or with engine-internal hashes that change across versions or partitionings.
- Computing labels with a window that overlaps the feature window, such as a 30-day churn label and a 30-day activity feature both anchored on the same day without a gap.
- Re-running a training query months later and assuming it reproduces the old dataset, when the underlying tables have been compacted, corrected or expired.
- Backfilling a new feature with today's code and training on it alongside older features computed with older code.
- Letting offline staleness rules drift from the online store's TTL.

## Interview questions

> [!question]- mlde-de4ml-pit-definition | What does point-in-time correct mean for a training row?
> Every feature value in the row was available to the production system before the row's prediction time.
> Available means published by the pipeline, not merely true in the world, so the join uses availability time.

> [!question]- mlde-de4ml-event-vs-available | A daily job publishes yesterday's aggregates at 06:00. Why is an ASOF join on event time still leaky?
> A prediction at midnight joins a value whose event time is midnight but which was only readable at 06:00.
> The leak equals the publication delay; join on availability time instead.

> [!question]- mlde-de4ml-naive-join | Why does joining labels to the current feature table produce excellent offline metrics and a useless model?
> Each label row receives feature values computed after the prediction time, often from the outcome itself.
> The model learns that correlation, which does not exist when it must predict the future.

> [!question]- mlde-de4ml-asof-vs-range | How do you build a point-in-time join on an engine without ASOF JOIN, and what does it cost?
> Join on key with `feature_ts <= label_ts`, then keep the latest candidate per label row with `ROW_NUMBER`.
> The intermediate result is labels times eligible feature versions, so bound the range with a lookback window.

> [!question]- mlde-de4ml-inner-asof | Why prefer ASOF LEFT JOIN over ASOF JOIN when building training sets?
> An inner ASOF join drops label rows whose entity has no earlier feature value.
> That removes new entities from training and biases the model, while serving still sees them.

> [!question]- mlde-de4ml-entity-split | Why split by entity hash rather than random row, and why a hash rather than random()?
> Repeated entities across splits let the model memorise identities, inflating test scores.
> A stable hash of the key keeps every row of an entity together and assigns it identically on every rebuild.

> [!question]- mlde-de4ml-ttl | Why apply the online store's TTL when building offline training data?
> Online, an expired value is served as missing, while an offline point-in-time join returns the latest value however old.
> Without the same TTL the model trains on inputs it never receives in production.

> [!question]- mlde-de4ml-reproducibility | What must be recorded to reproduce a training set months later?
> The snapshot or version of every input table, the git SHA of the feature and label code, the build parameters and a fingerprint of the output.
> Re-running the query alone reads tables that have since been corrected, compacted or expired.

> [!question]- mlde-de4ml-corrections | A late event corrects last week's feature value. Should you update the row in place?
> No; append a new version with a new availability time.
> Models trained earlier saw the old value, and point-in-time joins need both to answer what was known when.

> [!question]- mlde-de4ml-skew-fix | What is the most robust fix for training-serving skew?
> Log the exact feature values served with each prediction and train future models on those logs.
> Training and serving inputs then match by construction, at the cost of storage and a warm-up period.

## Further reading

- Chip Huyen, *Designing Machine Learning Systems* (O'Reilly, 2022), ch. 4 on training data and ch. 5 on feature engineering and leakage.
- D. Sculley et al., "Hidden Technical Debt in Machine Learning Systems", NeurIPS 2015 - data dependencies as the dominant ML debt.
- Shachar Kaufman et al., "Leakage in Data Mining: Formulation, Detection, and Avoidance", ACM TKDD 6(4), 2012.
- DuckDB documentation, [ASOF Join](https://duckdb.org/docs/2.0/guides/sql_features/asof_join.html) - semantics of `ASOF JOIN`, `ASOF LEFT JOIN` and the `USING` form.
- Feast documentation, [Feature retrieval](https://docs.feast.dev/getting-started/concepts/feature-retrieval) - point-in-time joins and TTLs in a feature store.
- [Case Study: Recommendation Feature Pipeline](../17-System-Design/11-Case-Study-Recommendation-Feature-Pipeline.md) - the same mechanics inside a full system design.
- [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) - rebuilding feature history without breaking point-in-time guarantees.

## Related in the library

- [Feature Stores and Real Time Data Serving](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_05_Feature_Stores_and_Real_Time_Data_Serving.md) - offline and online planes, point-in-time joins inside a feature store, bitemporal leakage.
- [MLOps Pipelines SageMaker vs Vertex AI](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_04_MLOps_Pipelines_SageMaker_vs_Vertex_AI.md) - training pipelines, lineage and model registries.
- [High Throughput Data Loaders and Storage IO](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_10_AI_Infrastructure_on_Cloud/Chapter_07_High_Throughput_Data_Loaders_and_Storage_IO.md) - feeding a finished training set to GPUs.
- [Time-Series Cross-Validation, Purging and Embargo](https://github.com/shreejitverma/The-Quant-Prep/blob/main/10-Machine-Learning-for-Finance/02-Time-Series-Cross-Validation-Purging-Embargo.md) - leakage theory and purged validation, applied in finance.
- [Point-in-Time Data and Survivorship](https://github.com/shreejitverma/The-Quant-Prep/blob/main/09-Alpha-Research-and-Portfolio/02-Point-in-Time-Data-and-Survivorship.md) - point-in-time vendor data and survivorship bias, applied in finance.
- [ML Production and Monitoring](https://github.com/shreejitverma/The-Quant-Prep/blob/main/10-Machine-Learning-for-Finance/10-ML-Production-and-Monitoring.md) - versioned artifacts and monitoring, applied in finance.
- [The-Data-Scientist: Data Leakage](https://github.com/shreejitverma/The-Data-Scientist/blob/main/08-Machine-Learning-Foundations/04-Data-Leakage.md) - how leakage inflates model evaluation; this note covers the point-in-time pipelines that prevent it.
- [The-Data-Scientist: Feature Engineering](https://github.com/shreejitverma/The-Data-Scientist/blob/main/08-Machine-Learning-Foundations/06-Feature-Engineering.md) - designing features from a modeler's view.
- [The-Data-Scientist: Monitoring, Drift and Retraining](https://github.com/shreejitverma/The-Data-Scientist/blob/main/17-ML-in-Production/05-Monitoring-Drift-and-Retraining.md) - model-side drift monitoring and retraining triggers.
