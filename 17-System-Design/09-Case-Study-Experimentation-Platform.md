---
type: case-study
track: [pipelines, platform, streaming]
tier: senior
status: solid
prereqs: [data-system-design-framework, metrics-and-experimentation-data]
est_hours: 2
aliases: [A/B testing platform, Online controlled experiments platform, Experimentation infrastructure]
sources: [Kohavi Tang and Xu - Trustworthy Online Controlled Experiments (2020) ch. 4 and ch. 21, Tang et al. - Overlapping Experiment Infrastructure - More Better Faster Experimentation (KDD 2010), Deng et al. - Improving the Sensitivity of Online Controlled Experiments by Utilizing Pre-Experiment Data (WSDM 2013), Fabijan et al. - Diagnosing Sample Ratio Mismatch in Online Controlled Experiments (KDD 2019), Examples executed on DuckDB v2.0.1 and SciPy for chi-square p-values]
---

# Case Study: Experimentation Platform

## TL;DR

- An experimentation platform is four data systems glued by one contract: deterministic assignment, exposure logging, a governed metric catalog, and a scaled computation that turns them into per-variant statistics.
- Assignment is a pure function of the unit id, experiment salt and traffic allocation, evaluated in the SDK without a network call; the assignment log is for auditing, while exposure (the moment the user actually experienced the variant) defines the analysis population.
- Metrics count only events after each unit's first exposure, and every exposed unit appears in the denominator, including units with zero activity; getting either wrong biases every result silently.
- Scaling to 1,000 concurrent experiments with 40 metrics each is a shared-computation problem: compute unit-day metric facts once from raw events, join them to first exposures incrementally, and reduce to sufficient statistics, instead of 40,000 separate scans.
- Trust checks run before results are shown: sample ratio mismatch (SRM), exposure and assignment consistency, metric freshness and pre-period balance; a failing check blocks the scorecard rather than footnoting it.

## Learning objectives

- Design assignment, exposure logging and metric computation.
- Scale metric computation across many experiments.
- Guarantee statistical correctness and data quality.
- Serve results to decision makers.

## Requirements

### Functional

- Create experiments with variants, traffic allocation, targeting rules and a layer (mutually exclusive group).
- Assign units (users, devices, sessions or accounts) deterministically on every platform, including offline mobile clients.
- Log exposures when a variant is actually rendered or a code path is taken.
- Define metrics once (numerators, denominators, filters, windows, unit of analysis) and reuse them across experiments.
- Produce daily scorecards per experiment: per-variant means, deltas, confidence intervals, guardrail metrics, segment cuts.
- Provide variance-reduction inputs (pre-experiment covariates for CUPED) and data for sequential monitoring.
- Flag and block untrustworthy results.

### Non-functional

| Requirement | Target |
| :--- | :--- |
| Assignment latency | Under 1 ms in process, no network call on the request path |
| Assignment consistency | Same unit gets the same variant on every platform for the experiment's life |
| Scorecard freshness | Daily results by 09:00 local time for all running experiments; intraday guardrails within 1 hour |
| Scale | 1,000 concurrent experiments, 40 metrics each, 100 million daily active users |
| Correctness | Results reproducible from logged exposures and versioned metric definitions |
| Trust | SRM and data-quality checks on every scorecard, blocking on failure |

### Out of scope

- Choice of statistical tests, multiple-comparison corrections and false-discovery control; the data platform delivers the inputs those methods need, and the statistics live with data science (see the linked statistics notes).
- Feature-flag delivery infrastructure beyond what assignment needs.

## Estimates

| Assumption | Value |
| :--- | ---: |
| Daily active users | 100 million |
| Concurrent experiments, metrics per experiment | 1,000, 40 |
| Experiments a user is exposed to per day | 30 (layers allow overlap) |
| Exposure record | 120 bytes |
| Metric catalog | 500 metrics |
| Users with a nonzero value for a metric per day | 50 percent |
| Compressed metric-source events per day | 1 TB |
| Experiment length | 21 days |
| Unit-level aggregate row | 24 bytes compressed |

The script `experimentation_estimates.py` computes:

```text
exposure rows/day (unit x experiment, deduped per day) 3,000,000,000
exposure GB/day                  360
exposure rows/s avg              34,722
experiment-metric pairs          40,000
naive: TB scanned per daily refresh (each pair rescans its window, avg 10.5 days) 420,000
shared: unit-day-metric rows/day 25,000,000,000
shared: unit-day-metric TB/day   0.6
daily exposure join output rows  60,000,000,000
exposed units per experiment (assumed distinct over the run) 3,000,000
cumulative unit-level state rows (all experiments) 120,000,000,000
cumulative unit-level state TB   2.9
result rows (experiment x variant x metric) 80,000
SRM chi2 for 0.1% share imbalance at n=2M: 2.0
SRM chi2 for 0.2% share imbalance at n=2M: 8.0
SRM chi2 for 0.5% share imbalance at n=2M: 50.0
```

What the numbers say:

- Exposures are $10^8 \times 30 = 3 \times 10^9$ rows per day after per-day dedup, a clickstream-sized stream that reuses the event pipeline.
- The naive approach, where each of the 40,000 experiment-metric pairs rescans raw events over its cumulative window (10.5 days on average), would read 420,000 TB per daily refresh, which is not a design.
- Computing unit-day metric facts once is 25 billion rows (0.6 TB) per day from a single 1 TB scan.
- Joining those facts to exposures produces 60 billion rows per day, folded into 120 billion cumulative unit-level rows (2.9 TB) across all experiments, which reduce to only 80,000 result rows.
- SRM is very sensitive at this scale: with 2 million units, a 0.5 percent share imbalance gives $\chi^2 = 50$, far above the 10.83 critical value at $p = 0.001$ with one degree of freedom, while 0.1 percent ($\chi^2 = 2.0$) is indistinguishable from chance.

## Design

```mermaid
flowchart LR
    UI[Experiment console] --> CFG[(Config service: experiments, layers, salts)]
    CFG -->|pushed config| SDK[Client and server SDKs: hash-based assignment]
    SDK -->|exposure events| COL[Event collector and Kafka]
    APP[Product events] --> COL
    COL --> LAKE[(Iceberg: exposures and events)]
    COL --> GR[Flink: intraday guardrails and SRM]
    CAT[(Metric catalog: versioned YAML)] --> MC[Metric compiler to SQL]
    LAKE --> UD[Daily job: unit_day_metrics, one scan of raw events]
    MC --> UD
    LAKE --> FE[Daily job: first_exposures, incremental]
    UD --> JN[Incremental join: experiment x unit x metric cumulative]
    FE --> JN
    JN --> SS[Reduce to sufficient statistics per variant, metric, segment]
    SS --> DQ[Trust checks: SRM, exposure consistency, freshness, pre-period balance]
    DQ --> ST[Stats engine: estimates, intervals, CUPED, sequential]
    ST --> RS[(Results store)]
    RS --> SC[Scorecards and API]
    GR --> AL[Alerts and auto-stop]
```

| Component | Choice | Why | Alternatives | Deep dive |
| :--- | :--- | :--- | :--- | :--- |
| Assignment | Deterministic hashing in SDKs with pushed config | No request-path dependency, consistent across platforms and offline | A remote assignment service (simpler to change, adds latency and an outage mode) | [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) |
| Exposure logging | Events through the clickstream collector and Kafka | Reuses a scaled, deduplicated pipeline | Separate logging service | [Case Study: Clickstream Analytics Platform](03-Case-Study-Clickstream-Analytics-Platform.md) |
| Metric definitions | Versioned catalog compiled to SQL, shared with the semantic layer | One definition per metric across BI and experiments | Per-experiment hand-written SQL | [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md) |
| Storage | Iceberg tables for exposures, unit-day metrics and cumulative state | Incremental processing, time travel for reproducibility, multi-engine | Warehouse-native tables (BigQuery, Snowflake) | [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) |
| Batch compute | Spark (or the warehouse) running incremental daily jobs orchestrated per date partition | Large joins at tens of billions of rows | dbt incremental models on a warehouse | [Metrics and Experimentation Data](../11-Analytics-Engineering/09-Metrics-and-Experimentation-Data.md) |
| Intraday guardrails | Flink over exposures and key events | Stops a harmful experiment within an hour | Hourly batch | [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) |
| Results serving | Precomputed results tables behind an API and UI | Fast scorecards, consistent numbers for every viewer | Ad hoc notebooks | [BI and Dashboard Engineering](../11-Analytics-Engineering/08-BI-and-Dashboard-Engineering.md) |
| Build versus buy | Build on the lakehouse | Data stays in place, custom metrics | Eppo, Statsig, GrowthBook, Optimizely; warehouse-native vendors read your tables | [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) |

### Data model

| Dataset | Key | Notes |
| :--- | :--- | :--- |
| `experiments` | `experiment_id`, `version` | Variants, allocation, layer, salt, start and stop, primary and guardrail metrics; every change creates a version |
| `exposures` | (`experiment_id`, `unit_id`, `exposed_at`) | Partitioned by day; includes `variant`, `assignment_version`, platform |
| `first_exposures` | (`experiment_id`, `unit_id`) | One row per unit per experiment, maintained incrementally |
| `unit_day_metrics` | (`unit_id`, `date`, `metric_id`) | Value, numerator and denominator components; partitioned by date |
| `exp_unit_metrics` | (`experiment_id`, `unit_id`, `metric_id`) | Cumulative post-exposure values plus pre-period covariate |
| `results` | (`experiment_id`, `variant`, `metric_id`, `segment`, `as_of_date`) | $n$, $\sum x$, $\sum x^2$, cross terms for ratio metrics and covariates, estimates and intervals |

## Deep dives

### Deterministic assignment and layers

Assignment computes $bucket = hash(salt \Vert unit\_id) \bmod 10{,}000$ and maps bucket ranges to variants according to the allocation.
Because it is a pure function, every SDK computes the same answer without a network call, offline clients included, and the analysis can recompute assignment to verify the logs.
Each experiment gets its own salt so that buckets are independent across experiments; reusing one hash for all experiments correlates them, so the same users end up in treatment everywhere.
Layers (from Google's overlapping experiment infrastructure) group experiments that must be mutually exclusive, for example two tests that change the same button; within a layer a unit is in at most one experiment, while experiments in different layers overlap independently.
Ramp-ups must only add buckets to treatment, never reshuffle, or units switch variants mid-experiment and carry over effects from both.
The config service versions every change, and exposures record the config version, so an analysis can exclude units exposed under a misconfigured version.

### Exposure, not assignment, defines the population

A unit is assigned the moment the hash is computed, but it experiences the change only when the code path that differs runs, for example when it opens the checkout page.
Analysing all assigned units dilutes the effect with users who never saw the change; analysing only units who triggered the code path in either variant (counterfactual logging in control) keeps the comparison fair and sensitive.
The SDK therefore logs an exposure at the decision point in both control and treatment, and the pipeline reduces exposures to `first_exposures`, the earliest exposure per unit per experiment.
Metrics count only events at or after that time, and exposed units with no events count as zero.
The DuckDB run below has a duplicated exposure for `u1`, purchases before exposure for `u1` and `u3`, and a purchase by never-exposed `u5`:

```sql
WITH first_exposure AS (
  SELECT experiment_id, unit_id, variant, min(exposed_at) AS first_exposed_at
  FROM exposures GROUP BY ALL
), unit_metrics AS (
  SELECT f.experiment_id, f.variant, f.unit_id,
         coalesce(sum(p.amount), 0) AS revenue,
         count(p.amount) AS orders
  FROM first_exposure f
  LEFT JOIN purchases p ON p.unit_id = f.unit_id AND p.ts >= f.first_exposed_at
  GROUP BY ALL
)
SELECT experiment_id, variant, count(*) AS units, sum(orders) AS orders,
       sum(revenue) AS revenue, round(avg(revenue), 2) AS revenue_per_unit,
       round(var_samp(revenue), 2) AS var_revenue
FROM unit_metrics GROUP BY ALL ORDER BY variant;
```

| experiment_id | variant | units | orders | revenue | revenue_per_unit | var_revenue |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| exp42 | control | 2 | 1 | 20.0 | 10.0 | 200.0 |
| exp42 | treatment | 2 | 2 | 50.0 | 25.0 | 1250.0 |

Control counts `u1`'s 20.0 after exposure but not the 50.0 before it, and `u4` contributes a zero; treatment excludes `u3`'s pre-exposure 99.0, and `u5` is in no variant.
An inner join instead of the `LEFT JOIN` would drop `u4` and `u3` and inflate revenue per unit, a bias that looks like a real effect.
The variance is computed over units, the randomization unit; computing it over events or days understates it and produces false positives.

### Computing 40,000 experiment-metrics without 40,000 scans

The estimate rules out per-experiment queries, so the pipeline shares work in three stages, each incremental by date:

1. `unit_day_metrics`: one scan of the day's raw events computes every catalog metric's per-unit daily components (value, numerator, denominator).
2. `exp_unit_metrics`: the new day's unit-day rows join `first_exposures` on `unit_id` and are added to each (experiment, unit, metric) cumulative row, counting only days on or after first exposure (with the first day trimmed to post-exposure events in stage 1 by storing an hourly component or the exposure-day partial value).
3. `results`: a group-by over `exp_unit_metrics` reduces 120 billion unit-level rows to 80,000 rows of sufficient statistics: $n$, $\sum x$, $\sum x^2$, and for ratio metrics $\sum y$, $\sum y^2$ and $\sum xy$ so the stats engine can apply the delta method.

Ratio metrics (revenue per session) need numerator and denominator per unit, not the ratio of per-unit ratios, because the analysis unit (user) differs from the metric's denominator (session).
Segments (platform, country, new versus returning) are extra group-by keys in stage 3, which is cheap because the state is already per unit.
CUPED variance reduction needs a pre-period covariate per unit, usually the same metric in the weeks before first exposure; stage 2 attaches it from `unit_day_metrics` history once, when a unit is first exposed.
Because every stage is keyed and versioned, a metric-definition fix recomputes stage 1 for the affected metric and dates and replays stages 2 and 3, with the old results kept as a prior version.

### Trust checks

A scorecard computed from broken data is worse than none, so checks run before the stats engine and block publication on failure.
Sample ratio mismatch compares observed unit counts per variant with the configured allocation using a chi-square test.
The run below checks two 50/50 experiments with 2 million exposed units each:

```sql
WITH expected AS (
  SELECT experiment_id, sum(units) AS n, sum(units) / 2.0 AS e FROM variant_counts GROUP BY ALL
)
SELECT c.experiment_id, any_value(x.n) AS n,
       round(sum(power(c.units - x.e, 2) / x.e), 2) AS chi2,
       sum(power(c.units - x.e, 2) / x.e) > 10.83 AS srm_alert
FROM variant_counts c JOIN expected x USING (experiment_id)
GROUP BY c.experiment_id ORDER BY c.experiment_id;
```

| experiment_id | n | chi2 | srm_alert |
| ---: | ---: | ---: | :--- |
| exp42 | 2000000 | 6.48 | false |
| exp77 | 2000000 | 33.62 | true |

`exp77` has 50.2 percent in control, a $\chi^2$ of 33.62 ($p \approx 6.7 \times 10^{-9}$ from SciPy), so its results are blocked; `exp42` at $p \approx 0.011$ passes the $p < 0.001$ threshold that platforms commonly use to keep false alarms rare across thousands of checks.
SRM usually means a data bug, not bad luck: a variant that crashes before logging exposure, a redirect that loses tracking, bot filtering that interacts with the treatment, or a triggering condition that depends on the treatment.
Other checks: exposures whose variant disagrees with recomputed assignment, metric partitions that are late or have anomalous volumes, pre-period imbalance of key metrics, and experiments whose exposure counts stop growing.

```mermaid
stateDiagram-v2
    [*] --> Draft
    Draft --> Running: config published
    Running --> Running: daily scorecard passes checks
    Running --> Blocked: SRM or data-quality check fails
    Blocked --> Running: root cause fixed and recomputed
    Running --> Stopped: guardrail breach (auto-stop)
    Running --> Concluded: decision recorded
    Stopped --> Concluded
    Concluded --> [*]
```

### Serving results to decision makers

The results store holds precomputed scorecards per experiment, day, metric and segment, so every viewer sees the same numbers.
Scorecards show the primary metric, guardrails and the trust-check status first, and hide segment cuts behind an explicit action because browsing dozens of segments invites false discoveries.
Each scorecard records the metric-definition versions, exposure snapshot and code version that produced it, which makes a decision auditable months later.
Decisions are recorded in the platform (ship, iterate, abandon, with the rationale), which turns the experiment history into a searchable knowledge base.

## Trade-offs

| Decision | Chosen | Alternative | Why / cost |
| :--- | :--- | :--- | :--- |
| Assignment location | Hashing in SDKs | Central assignment service | No latency or outage on the request path; cost is config distribution and SDK parity across platforms |
| Analysis population | First-exposure (triggered) units | All assigned units | More sensitive and unbiased if exposure is logged in both arms; cost is logging discipline in product code |
| Computation | Shared unit-day facts plus incremental joins | Per-experiment queries | Scales to thousands of experiments; cost is a more complex pipeline and versioned state |
| Ratio metrics | Numerator and denominator per unit with the delta method | Average of per-unit ratios | Correct variance when analysis and metric units differ; cost is more sufficient statistics |
| Trust failures | Block the scorecard | Show with a warning | Prevents decisions on broken data; cost is delays while bugs are fixed |
| Platform | Build on the lakehouse | Buy a vendor | Full control and no data copy; cost is a team to maintain it |

## Failure modes

| Failure | Detection | Mitigation |
| :--- | :--- | :--- |
| Sample ratio mismatch | Daily and intraday chi-square per experiment | Block results, investigate logging and triggering, rerun |
| Exposure logged only in treatment | Exposure counts far apart, SRM | Require exposure logging in both arms in SDK APIs |
| Salt reuse correlating experiments | Overlap analysis of variant membership across experiments | Unique salt per experiment enforced by the config service |
| Ramp-up reshuffles units | Units with exposures in two variants | Ramp by adding buckets only; exclude switched units |
| Late metric partitions | Freshness checks per metric source | Hold scorecards until complete or mark partial |
| Metric definition changed mid-experiment | Catalog version diff | Recompute with the new version, keep the old results as history |
| Bot traffic diluting or biasing | Bot flag rates by variant | Apply the same bot filtering upstream for all experiments |

## Interview questions

> [!question]- sd-experimentation-hash-assignment | Why assign variants with a salted hash in the SDK instead of a central service?
> It is deterministic, consistent across platforms and needs no network call on the request path.
> Analysis can recompute assignment to verify the logs.
> A unique salt per experiment keeps experiments independent.

> [!question]- sd-experimentation-exposure-vs-assignment | Why analyse exposed units instead of all assigned units?
> Units that never reach the changed code path cannot be affected, so including them dilutes the effect.
> Logging exposure at the decision point in both arms keeps the comparison unbiased.
> Logging only in treatment creates a biased population and usually an SRM.

> [!question]- sd-experimentation-zero-units | What goes wrong if you inner-join exposures to metric events?
> Exposed units with no events drop out, so averages are computed only over active units.
> If the treatment changes how many units are active, the bias looks like a real effect.
> Left-join from first exposures and count missing activity as zero.

> [!question]- sd-experimentation-pre-exposure | Why must metrics count only events after first exposure?
> Events before exposure cannot be caused by the treatment and add noise or bias.
> In the example counting a 50.0 purchase before exposure would have raised control revenue from 20.0 to 70.0, 3.5 times the true value.
> First exposure per unit per experiment is the cut-off for every metric.

> [!question]- sd-experimentation-scaling | How do you compute 40 metrics for 1,000 experiments every day?
> Scan raw events once into unit-day metric facts, join them incrementally to first exposures, and reduce to sufficient statistics.
> Per-pair rescans would read about 420,000 TB per refresh in the example.
> The final reduction turns 120 billion unit-level rows into 80,000 result rows.

> [!question]- sd-experimentation-srm | What does a sample ratio mismatch tell you and what do you do?
> The observed split differs from the configured allocation by more than chance, almost always because of a data or logging bug.
> At 2 million units a 50.2 to 49.8 split gives a chi-square of 33.6, far beyond the 10.83 threshold.
> Block the results and find the cause before anyone reads the metrics.

> [!question]- sd-experimentation-ratio-metrics | How should a platform compute variance for a ratio metric such as revenue per session?
> Store numerator and denominator sums per randomization unit and use the delta method.
> Sessions within a user are correlated, so treating sessions as independent understates variance.
> The sufficient statistics need sums of squares and the cross term.

> [!question]- sd-experimentation-cuped-data | What does CUPED need from the data platform?
> A pre-period covariate per unit, usually the same metric before first exposure, attached once at first exposure.
> The stats engine then needs the covariate's sums, squares and cross terms with the metric per variant.
> It must be computed from data before exposure or it absorbs the treatment effect.

## Further reading

- Ron Kohavi, Diane Tang and Ya Xu, *Trustworthy Online Controlled Experiments*, Cambridge University Press, 2020 - ch. 4 on platform architecture and ch. 21 on SRM and trust guardrails.
- Diane Tang et al., "Overlapping Experiment Infrastructure: More, Better, Faster Experimentation", KDD 2010 - layers and domains.
- Alex Deng et al., "Improving the Sensitivity of Online Controlled Experiments by Utilizing Pre-Experiment Data", WSDM 2013 - CUPED.
- Aleksander Fabijan et al., "Diagnosing Sample Ratio Mismatch in Online Controlled Experiments", KDD 2019 - causes and diagnosis of SRM.
- [Metrics and Experimentation Data](../11-Analytics-Engineering/09-Metrics-and-Experimentation-Data.md) - modeling exposures and metrics in the warehouse.

## Related in the library

- [The-Quant-Prep: Hypothesis Testing and Multiple Comparisons](https://github.com/shreejitverma/The-Quant-Prep/blob/main/02-Statistics-and-Econometrics/03-Hypothesis-Testing-and-Multiple-Comparisons.md) - test statistics, multiple testing and false discoveries, applied in finance.
- [The-Data-Scientist: Experimentation and Causal Inference](https://github.com/shreejitverma/The-Data-Scientist/blob/main/07-Experimentation-and-Causal-Inference/README.md) - experiment design and analysis (power, guardrails, CUPED, SRM, sequential testing); this case study covers only the platform that feeds it.
- [The-Data-Scientist: A/B Testing Fundamentals and Design](https://github.com/shreejitverma/The-Data-Scientist/blob/main/07-Experimentation-and-Causal-Inference/01-AB-Testing-Fundamentals-and-Design.md) - experiment design and analysis.
- [The-Data-Scientist: Experiment Pitfalls: SRM, Peeking, Novelty and Interference](https://github.com/shreejitverma/The-Data-Scientist/blob/main/07-Experimentation-and-Causal-Inference/05-Experiment-Pitfalls-SRM-Peeking-Novelty-and-Interference.md) - the analysis failures the platform's checks must catch.
