---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [data-observability]
est_hours: 2
aliases: [Volume anomaly detection, Metric anomaly detection, Seasonal baselines, Robust z-score]
sources: [Hyndman and Athanasopoulos - Forecasting Principles and Practice 3rd ed. ch. 3 (time series decomposition) https://otexts.com/fpp3/, NIST/SEMATECH e-Handbook of Statistical Methods sec. 1.3.5.17 Detection of Outliers https://www.itl.nist.gov/div898/handbook/eda/section3/eda35h.htm, Iglewicz and Hoaglin - How to Detect and Handle Outliers (ASQC 1993), DuckDB documentation - Aggregate functions (median and mad) https://duckdb.org/docs/stable/sql/functions/aggregates, Elementary documentation - volume_anomalies https://docs.elementary-data.com/data-tests/anomaly-detection-tests/volume-anomalies, Examples executed on DuckDB v2.0.1 and numpy (seed 42)]
---

# Anomaly Detection for Data

## TL;DR

- Volume and metric monitors compare today's value with an expected value learned from history; the whole craft is in building that expectation (trend times seasonality) and a noise scale that is not fooled by the anomalies themselves.
- Daily row counts almost always have weekly seasonality, so a plain trailing z-score fails: weekends inflate the standard deviation and real breakages hide inside it.
- A same-weekday median baseline with a robust z-score on the log ratio (median and MAD instead of mean and standard deviation) is simple, runs in SQL, and caught all 8 injected incidents at one false alarm in 112 days in the worked example, where the trailing z-score caught 1.
- Thresholds trade precision against recall and must be set against an alert budget: at $|z| > 3$ with Gaussian noise, 500 monitored tables produce about 493 false alarms a year.
- Automatic detection cannot tell an error from a real business event, cannot see a bug that has been there from the start, and slowly learns a broken level as normal unless confirmed incidents are excluded from the baseline.

## Learning objectives

- Detect anomalies in row counts and metrics with statistical baselines, in SQL.
- Handle seasonality and trends in those baselines.
- Tune thresholds for precision and recall against an alert budget.
- Explain the limits of automatic anomaly detection and where rules or contracts must take over.

## Core concepts

### What this note covers and what it links

Distribution drift for ML features (population stability index, Kolmogorov-Smirnov tests, CUSUM) and its multiple-testing control are covered in depth by the sibling notes linked at the end; they recap as: compare a recent distribution with a reference one and calibrate the alarm so that the false-alarm rate is controlled.
This note covers the data-engineering case those notes leave out: scalar time series such as rows loaded per day, null rates and daily revenue, where the main enemies are weekly seasonality, growth, small samples and the anomalies contaminating their own baseline.

### The model behind every volume monitor

Every detector, however packaged, assumes a decomposition of the observed value $y_t$:

$$y_t = T_t \times S_t \times \varepsilon_t$$

where $T_t$ is the trend (growth), $S_t$ the seasonal factor (weekday, hour of day), and $\varepsilon_t$ multiplicative noise.
Row counts are multiplicative: a weekend factor of 0.5 halves volume whatever its level, so working on the log scale turns the product into a sum and makes the noise roughly constant.
The detector computes an expected value $\hat{y}_t$, a residual $r_t = \ln y_t - \ln \hat{y}_t$, a noise scale $s$, and a score $z_t = (r_t - \text{center}) / s$, then alerts when $|z_t| > k$.

```mermaid
flowchart LR
    H[History of the metric] --> B[Baseline: trend and seasonality]
    H --> N[Noise scale from past residuals]
    Y[Today's value] --> R[Residual: log of value over baseline]
    B --> R
    R --> Z[Score: residual over noise scale]
    N --> Z
    Z --> T{Absolute score above k}
    T -- yes --> A[Alert with direction and size]
    T -- no --> OK[Record and move on]
    A --> L[Human label: real incident or not]
    L -.->|exclude confirmed incidents| B
```

The feedback edge at the bottom is not optional decoration; the worked example shows what happens without it.

### A ladder of baselines

| Method | Expected value | Handles seasonality | Handles trend | Robust to outliers | Cost |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Static bounds | fixed min and max | no | no | yes | trivial, but stale within weeks |
| Trailing mean and standard deviation | mean of last $n$ days | no | partly | no | one window function |
| Same-period baseline | median of last $m$ same weekdays | yes | lags | yes | one partitioned window |
| Robust z on the log ratio | same-period median, scale from median absolute deviation | yes | the centering absorbs the lag | yes | two window passes |
| Decomposition or forecasting models | STL or a forecasting model with prediction intervals | yes, several periods | yes | depends | a model per series, retraining |

- **Static bounds** are the right tool when the business defines the limit (a currency table should have between 150 and 200 rows), not for organic growth.
- **Trailing z-scores** treat weekday variation as noise, so the standard deviation balloons and only enormous anomalies cross the threshold.
- **Same-period baselines** compare a Sunday with recent Sundays, which removes the dominant seasonal pattern at the cost of fewer points per baseline.
- **Robust statistics** replace the mean with the median and the standard deviation with the median absolute deviation (MAD); scaled by 1.4826, the MAD estimates the standard deviation for Gaussian data, and up to half the points can be outliers before the estimate breaks.
  Iglewicz and Hoaglin's modified z-score uses the same idea.
- **Decomposition models** (STL, or any forecaster with prediction intervals, as covered in Hyndman and Athanasopoulos) handle multiple seasonalities and holidays, and cost a model per series plus its operations.
  Use them for a handful of business-critical metrics, not for every table.

Commercial and open-source monitors package the same ideas; Elementary's dbt `volume_anomalies` test, for example, buckets rows by a timestamp column and compares the detection period (last 2 days by default) with a training period (14 days by default), with optional seasonality.

### Thresholds, precision and the alert budget

The threshold $k$ trades two errors:

- **Precision** (of the alerts fired, how many were real) falls as $k$ falls, and low precision trains people to ignore alerts.
- **Recall** (of real incidents, how many alerted) falls as $k$ rises, and missed incidents are found by consumers.

The false-alarm arithmetic decides where to start.
If residuals were Gaussian, the probability of $|z| > k$ on a normal day is $\operatorname{erfc}(k / \sqrt{2})$:

| $k$ | P(false alarm) per check | Per table per year (365 checks) | 500 tables per year |
| ---: | ---: | ---: | ---: |
| 3.0 | 0.00270 | 0.99 | 493 |
| 3.5 | 0.000465 | 0.17 | 85 |
| 4.0 | 0.0000633 | 0.023 | 12 |

Real residuals have heavier tails than Gaussian, so the true false-alarm rate is higher; measure it on history rather than trusting the table.
Practical tuning levers beyond $k$:

- **Direction.**
  For row counts, drops usually mean lost data and spikes usually mean duplicates; both matter, but a one-sided test for a metric where only one direction hurts halves the false alarms.
- **Minimum effect size.**
  Require both $|z| > k$ and a relative change above, say, 10 percent, so very stable series do not alert on trivially small moves.
- **Tiering.**
  Lower $k$ (higher recall) for tier-one tables with a human on call, higher $k$ for the long tail.
- **Small counts.**
  For a table loading $\lambda$ rows per day, Poisson noise alone has relative standard deviation $1 / \sqrt{\lambda}$: 14 percent at 50 rows, 4.5 percent at 500, 0.45 percent at 50,000; percent-change thresholds that work for big tables are noise for small ones.
- **Cold start.**
  A new table has no baseline; fall back to rules (non-zero, schema matches) until enough history exists, here at least 4 same-weekday points and 8 weeks of residuals.

### The limits of automatic detection

- **Anomalous is not wrong.**
  A marketing campaign, Black Friday or a new market launch is a real volume spike; the detector cannot know, so either feed it a calendar of known events or route such alerts as informational.
- **Persistent bugs are invisible.**
  A transformation that has double-counted refunds since its first deploy produces a perfectly stable, perfectly wrong series; only rules, reconciliation and contracts catch it.
- **Level shifts become normal.**
  After a broken load is accepted, a robust baseline absorbs the new level within weeks and stops alerting; the incident must be fixed or explicitly labelled, not just acknowledged.
- **Contamination.**
  A past anomaly inside the baseline window distorts future expectations, which the worked example shows causing a false alarm one week later.
- **Aggregation hides segments.**
  Total row count can look normal while one partner, country or platform dropped to zero, if another grew; monitor key segments for critical tables.
- **Multiple testing.**
  Monitoring thousands of series guarantees false alarms every day; the budget table above is the reason to monitor fewer, more important series well.

## Worked examples

### Example 1: a synthetic series with labelled incidents

The series is 24 weeks of daily row counts generated with numpy (seed 42): a 0.4 percent per day trend, weekday factors with weekends near half of weekdays, 4 percent multiplicative noise, and 8 injected incidents of different kinds and sizes.

```python
import csv
import datetime as dt
import numpy as np

rng = np.random.default_rng(42)
start = dt.date(2026, 1, 5)  # a Monday
days = 168                   # 24 weeks
weekday_factor = [1.00, 1.03, 1.02, 1.01, 0.97, 0.55, 0.50]  # Mon..Sun
anomalies = {  # day index -> (multiplier, label); day 0 is a Monday
    64: (0.45, "partial load"),        # Tue
    73: (1.95, "duplicate load"),      # Thu
    83: (0.00, "missing load"),        # Sun
    101: (0.70, "silent filter bug"),  # Thu
    118: (1.35, "replayed partition"), # Sun
    136: (0.60, "partial load"),       # Thu
    150: (0.80, "one source missing"), # Thu
    159: (1.30, "replayed partition"), # Sat
}
rows = []
for i in range(days):
    d = start + dt.timedelta(days=i)
    expected = 100_000 * (1 + 0.004 * i) * weekday_factor[d.weekday()]
    value = expected * rng.normal(1.0, 0.04)
    mult, label = anomalies.get(i, (1.0, ""))
    rows.append((d.isoformat(), int(round(value * mult)), 1 if label else 0, label))
with open("row_counts.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["day", "row_count", "is_anomaly", "label"])
    w.writerows(rows)
```

Several incidents are deliberately hard: a replayed Sunday partition at 1.35 times normal Sunday volume is still below an ordinary Monday, and losing one of five sources is only a 20 percent drop.

### Example 2: two detectors in DuckDB SQL

Both detectors run in the `duckdb` CLI (v2.0.1) on the CSV.
Detector A is the naive one; detector B uses a same-weekday median baseline and a robust z-score of the log ratio.

```sql
CREATE TABLE counts AS
SELECT CAST(day AS DATE) AS day, row_count, is_anomaly::BOOLEAN AS is_anomaly, label,
       row_number() OVER (ORDER BY day) - 1 AS idx
FROM read_csv('row_counts.csv', header = true);

-- Detector A: z-score against the trailing 28 days, no seasonality
CREATE TABLE det_a AS
SELECT day, idx, row_count, is_anomaly,
       (row_count - AVG(row_count) OVER w) / STDDEV_SAMP(row_count) OVER w AS score
FROM counts
WINDOW w AS (ORDER BY day ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING);

-- Detector B: same-weekday median baseline, then a robust z-score of the log ratio
CREATE TABLE ratios AS
SELECT day, idx, row_count, is_anomaly,
       ln(greatest(row_count, 1)) - ln(MEDIAN(row_count) OVER (
           PARTITION BY dayofweek(day) ORDER BY day ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING)) AS log_ratio
FROM counts;
CREATE TABLE det_b AS
SELECT day, idx, row_count, is_anomaly,
       (log_ratio - MEDIAN(log_ratio) OVER w) / (1.4826 * MAD(log_ratio) OVER w) AS score
FROM ratios
WINDOW w AS (ORDER BY day ROWS BETWEEN 56 PRECEDING AND 1 PRECEDING);

-- Precision and recall per threshold, scored on days 56..167 so both detectors have history
CREATE TABLE scored AS
SELECT 'A: trailing 28-day z' AS detector, * FROM det_a WHERE idx >= 56
UNION ALL
SELECT 'B: same-weekday robust z', * FROM det_b WHERE idx >= 56;

SELECT detector, k,
       COUNT(*) FILTER (WHERE abs(score) > k AND is_anomaly)      AS tp,
       COUNT(*) FILTER (WHERE abs(score) > k AND NOT is_anomaly)  AS fp,
       COUNT(*) FILTER (WHERE abs(score) <= k AND is_anomaly)     AS fn,
       ROUND(tp / NULLIF(tp + fp, 0), 2)                          AS precision,
       ROUND(tp / (tp + fn), 2)                                   AS recall
FROM scored, (VALUES (2.0), (3.0), (4.0), (5.0)) t(k)
GROUP BY detector, k
ORDER BY detector, k;
```

| detector | k | tp | fp | fn | precision | recall |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| A: trailing 28-day z | 2.0 | 2 | 0 | 6 | 1.0 | 0.25 |
| A: trailing 28-day z | 3.0 | 1 | 0 | 7 | 1.0 | 0.13 |
| A: trailing 28-day z | 4.0 | 1 | 0 | 7 | 1.0 | 0.13 |
| A: trailing 28-day z | 5.0 | 1 | 0 | 7 | 1.0 | 0.13 |
| B: same-weekday robust z | 2.0 | 8 | 11 | 0 | 0.42 | 1.0 |
| B: same-weekday robust z | 3.0 | 8 | 1 | 0 | 0.89 | 1.0 |
| B: same-weekday robust z | 4.0 | 7 | 0 | 1 | 1.0 | 0.88 |
| B: same-weekday robust z | 5.0 | 6 | 0 | 2 | 1.0 | 0.75 |

Output was identical across two runs.
Detector A has perfect precision and useless recall: the weekend dips inflate its standard deviation so much that only the duplicate load crosses $k = 3$.
Detector B at $k = 3$ catches all 8 incidents with 1 false alarm over 112 scored days; at $k = 4$ it has no false alarms and misses one.
The $k = 2$ row shows the cost of chasing recall: 11 false alarms for no extra catches.
`MEDIAN` and `MAD` work as window aggregates in DuckDB, so the whole detector is two queries a warehouse can run on a metrics table.

### Example 3: reading the scores, and baseline contamination

```sql
SELECT c.day, dayname(c.day) AS weekday, c.label, c.row_count,
       ROUND(a.score, 1) AS z_trailing_28d, ROUND(b.score, 1) AS z_same_weekday
FROM counts c JOIN det_a a USING (day) JOIN det_b b USING (day)
WHERE c.is_anomaly OR (c.idx >= 56 AND abs(b.score) > 3)
ORDER BY c.day;
```

| day | weekday | label | row_count | z_trailing_28d | z_same_weekday |
| :--- | :--- | :--- | ---: | ---: | ---: |
| 2026-03-10 | Tuesday | partial load | 59872 | -1.7 | -19.9 |
| 2026-03-19 | Thursday | duplicate load | 259520 | 5.4 | 19.1 |
| 2026-03-29 | Sunday | missing load | 0 | -2.7 | -289.2 |
| 2026-04-16 | Thursday | silent filter bug | 104421 | -0.3 | -8.3 |
| 2026-05-03 | Sunday | replayed partition | 105726 | -0.4 | 9.1 |
| 2026-05-21 | Thursday | partial load | 94740 | -1.1 | -12.4 |
| 2026-06-04 | Thursday | one source missing | 128460 | -0.1 | -3.9 |
| 2026-06-11 | Thursday | NULL | 170892 | 1.1 | 3.2 |
| 2026-06-13 | Saturday | replayed partition | 111430 | -0.6 | 4.6 |

- The missing load on a Sunday scores only $-2.7$ in detector A: zero rows on a day when weekends are already low is "within noise" for a seasonal-blind model.
- The replayed Sunday partition scores $-0.4$ in A, the wrong sign, because 105,726 rows is below the weekly average; only a same-weekday comparison sees it as a 35 percent spike.
- The false alarm on 2026-06-11 is contamination: the previous Thursday (one source missing, 128,460 rows) sits inside the median-of-4 baseline, pulls the expectation down, and makes a normal Thursday look high a week later.

Excluding confirmed incidents from the baseline (`MEDIAN(...) FILTER (WHERE NOT is_anomaly) OVER (...)` in both windows) fixes it:

| k | tp | fp | fn | precision | recall |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2.0 | 8 | 9 | 0 | 0.47 | 1.0 |
| 3.0 | 8 | 1 | 0 | 0.89 | 1.0 |
| 4.0 | 8 | 0 | 0 | 1.0 | 1.0 |
| 5.0 | 6 | 0 | 2 | 1.0 | 0.75 |

The masked detector scores 2026-06-11 at 1.1 instead of 3.2, and 2026-06-04 at $-4.7$ instead of $-3.9$, so $k = 4$ now catches all 8 incidents with no false alarms.
The remaining false alarm at $k = 3$ (2026-04-09, $z = -3.15$) is pure noise, about what the Gaussian table predicts for 112 checks.
This uses the generator's ground-truth labels as "confirmed incidents", which is optimistic; in production the labels come from humans acknowledging alerts, and unlabelled incidents still contaminate the baseline.

## Pitfalls

- Using a trailing mean and standard deviation on data with weekly seasonality, which hides weekend incidents and misses most weekday ones.
- Computing the baseline over a window that includes the current point, so a large anomaly inflates its own expectation.
- Letting confirmed incidents stay in the baseline, which causes echo false alarms a period later and slowly normalizes broken levels.
- Using percent thresholds on low-volume tables, where Poisson noise alone exceeds them.
- Monitoring only totals, so a segment that dropped to zero is offset by growth elsewhere.
- Tuning thresholds on intuition instead of measuring precision and recall on labelled history.
- Treating detection as a substitute for rules and reconciliation; a bug present from day one is perfectly stable and never anomalous.
- Paging on every anomaly, including known business events, instead of routing informational alerts separately.

## Interview questions

> [!question]- dq-anomaly-why-trailing-fails | Why does a trailing 28-day z-score perform badly on daily row counts?
> Weekly seasonality makes weekends look like large deviations, which inflates the standard deviation.
> Real incidents then fall inside that inflated band, especially on weekends.
> Compare each day with the same weekday instead.

> [!question]- dq-anomaly-robust | Why use the median and MAD instead of the mean and standard deviation for a baseline?
> Outliers, including past incidents, pull the mean and inflate the standard deviation, which hides future incidents.
> The median and median absolute deviation tolerate up to half the points being outliers.
> Scaling the MAD by 1.4826 makes it comparable to a standard deviation for Gaussian noise.

> [!question]- dq-anomaly-log | Why score row counts on the log ratio to a baseline rather than the raw difference?
> Volume is multiplicative: seasonality and growth scale it, so noise grows with level.
> The log turns ratios into differences with roughly constant noise across levels and weekdays.
> A 30 percent drop then scores the same on a Sunday as on a Monday.

> [!question]- dq-anomaly-alert-budget | You monitor 500 tables daily with a threshold of three standard deviations. How many false alarms per year should you expect?
> About 493 if residuals were Gaussian, since P(|z| > 3) is about 0.0027 and 500 times 365 times 0.0027 is about 493.
> Real tails are heavier, so expect more.
> Raise the threshold for the long tail, add a minimum effect size and monitor fewer, critical series well.

> [!question]- dq-anomaly-contamination | What is baseline contamination, and how do you prevent it?
> A past anomaly inside the baseline window distorts the expected value, causing echo alerts later and eventually treating a broken level as normal.
> Exclude confirmed incidents from baselines and use robust statistics.
> The worked example's echo alarm a week after an incident disappears when the incident is masked.

> [!question]- dq-anomaly-limits | What can anomaly detection never catch, and what catches it instead?
> A bug present since the start produces a stable, wrong series that never looks anomalous.
> Rules, reconciliation against a source of truth and data contracts catch it.
> Detection finds changes, not wrongness.

> [!question]- dq-anomaly-small-counts | Why do percent-change thresholds fail for low-volume tables?
> Poisson noise has relative standard deviation one over the square root of the count, 14 percent at 50 rows a day.
> A 10 percent threshold that suits a 50,000-row table fires constantly on a 50-row table.
> Scale thresholds by the measured noise of each series.

> [!question]- dq-anomaly-precision-recall | How do you choose the threshold k for a tier-one table?
> Label past incidents, sweep k on history, and plot precision and recall.
> Pick the lowest k whose false-alarm rate fits the on-call team's budget, accepting more alerts for tables where a miss is costly.
> Revisit as labels accumulate.

## Further reading

- Rob Hyndman and George Athanasopoulos, [Forecasting: Principles and Practice, 3rd edition](https://otexts.com/fpp3/), chapter 3 - decomposition, seasonality and STL.
- NIST/SEMATECH, [e-Handbook of Statistical Methods: Detection of Outliers](https://www.itl.nist.gov/div898/handbook/eda/section3/eda35h.htm) - the modified z-score based on the median absolute deviation.
- Boris Iglewicz and David Hoaglin, How to Detect and Handle Outliers (ASQC, 1993).
- DuckDB, [aggregate functions](https://duckdb.org/docs/stable/sql/functions/aggregates) - `median`, `mad` and `quantile` used as window aggregates.
- [Data Observability](05-Data-Observability.md) - where the metrics history comes from.
- [SLAs, SLOs and Data Incident Management](08-SLAs-SLOs-and-Data-Incident-Management.md) - what happens after an alert fires.

## Related in the library

- [The-Distinguished-Engineer: Model Evaluation, Monitoring and Drift Detection](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_06_Model_Evaluation_Monitoring_and_Drift_Detection.md) - Deequ sketches, drift null distributions and multiple-testing control.
- [The-Quant-Prep: ML Production and Monitoring](https://github.com/shreejitverma/The-Quant-Prep/blob/main/10-Machine-Learning-for-Finance/10-ML-Production-and-Monitoring.md) - applied in finance: PSI calibrated to sample size, KS tests and CUSUM detection delay versus false alarms.
- [The-Data-Scientist: Time-Series Anomaly and Change-Point Detection](https://github.com/shreejitverma/The-Data-Scientist/blob/main/14-Time-Series-and-Forecasting/08-Time-Series-Anomaly-and-Change-Point-Detection.md) - the statistical methods in depth; this note applies them to pipeline metrics.
- [The-Data-Scientist: Anomaly Detection](https://github.com/shreejitverma/The-Data-Scientist/blob/main/10-Unsupervised-Learning/09-Anomaly-Detection.md) - general anomaly detection algorithms beyond time series.
