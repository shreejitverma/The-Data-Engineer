---
type: concept
track: [analytics, pipelines]
tier: advanced
status: solid
prereqs: [semantic-layer-and-metrics]
est_hours: 2
aliases: [A/B test data, Experimentation data, SRM, Sample ratio mismatch, KPI tree, CUPED]
sources: [Kohavi Tang and Xu - Trustworthy Online Controlled Experiments (Cambridge 2020) ch. 3 and ch. 21, Deng Xu Kohavi and Walker - Improving the Sensitivity of Online Controlled Experiments by Utilizing Pre-Experiment Data (WSDM 2013), Fabijan et al. - Diagnosing Sample Ratio Mismatch in Online Controlled Experiments (KDD 2019), SciPy documentation - scipy.stats.chisquare https://docs.scipy.org/doc/scipy/reference/generated/scipy.stats.chisquare.html, Examples executed on DuckDB v2.0.1 and with SciPy 1.18.1 and NumPy via uv]
---

# Metrics and Experimentation Data

## TL;DR

- A KPI tree decomposes a north-star metric into drivers and inputs that teams can move, and every node needs a written definition: owner, grain, numerator, denominator, filters and time semantics.
- Experiment analysis rests on three datasets: assignments (who was put in which arm), exposures (who actually experienced the change, and when) and outcomes (events attributed after first exposure); most wrong results come from the joins between them, not the statistics.
- Analyze at the randomization unit: aggregate outcomes per user first when users were randomized, and treat page- or order-level ratios as ratio metrics that need special variance treatment.
- Sample ratio mismatch (SRM), a split that differs from the design beyond chance, is the most important data-quality check; test it overall and per segment, because a bug confined to one platform can hide in the total.
- Count outcomes only after first exposure and within a fixed window, exclude users seen in more than one arm, and deduplicate exposure events.
- CUPED reduces variance with a pre-experiment covariate per unit, which is a data requirement: the covariate must be computed from data strictly before exposure, at the same unit.

## Learning objectives

- Build KPI trees and precise metric definitions.
- Design pipelines for assignment and exposure data, with the data contracts they need.
- Compute experiment metrics at the correct unit of analysis and attribution window.
- Detect sample ratio mismatch and other data-quality failures in experiments.

## Core concepts

### Where the statistics live

The statistics of a test (power, p-values, confidence intervals, multiple comparisons, bootstrap) are covered in The-Quant-Prep's hypothesis testing and bootstrap notes, linked at the end.
In one line: a two-arm test compares a metric between randomized groups, and its validity depends on the groups being comparable and the metric being computed identically for both.
This note is about the second half of that sentence, which is a data engineering problem.
The platform design (assignment service, metric engine at scale, results serving) is [Case Study: Experimentation Platform](../17-System-Design/09-Case-Study-Experimentation-Platform.md).

### KPI trees

A KPI tree breaks an outcome the business cares about into components that multiply or add up to it, down to inputs a team can change.

```mermaid
flowchart TD
    R[Weekly revenue] --> B[Weekly buyers]
    R --> AOV[Average order value]
    R --> OPB[Orders per buyer]
    B --> V[Weekly visitors]
    B --> CR[Visit to purchase conversion]
    CR --> CC[Checkout completion rate]
    CR --> PDP[Product page to cart rate]
    AOV --> IPO[Items per order]
    AOV --> PPI[Price per item]
```

Revenue = buyers x orders per buyer x average order value is an identity, so a change in revenue can be attributed to its branches.
Why it matters for data work:

- Each node is a metric with its own definition; the tree is only useful if the definitions compose (the buyers in "weekly buyers" are the same users the conversion rate counts).
- Experiments target leaves (checkout completion), and the tree says which higher-level metric should move and by roughly how much.
- Guardrail metrics (latency, error rate, refunds, unsubscribes) sit beside the tree and must not degrade.

### A metric definition spec

Write every metric down in a form that can be reviewed and implemented once, ideally in the semantic layer ([Semantic Layer and Metrics](06-Semantic-Layer-and-Metrics.md)):

| Field | Example for checkout conversion |
| :--- | :--- |
| Name and owner | `checkout_conversion`, Payments analytics |
| Unit and grain | User; computed per user, then averaged |
| Numerator | Users with at least one completed order in the window |
| Denominator | Users who reached checkout (exposed) in the window |
| Filters | Exclude internal and test accounts, exclude fraud-cancelled orders |
| Time semantics | Window starts at first checkout view, lasts 14 days, UTC |
| Type | Proportion; direction "higher is better" |
| Source models | `fct_checkout_views`, `fct_orders` |
| Known caveats | Orders placed on a second device attributed only if logged in |

Two metrics with the same name and different windows or filters are the most common source of "the experiment platform disagrees with the dashboard".

### The three datasets

```mermaid
flowchart LR
    A[Assignment service: hash of unit id and experiment salt] -->|assignment log| AS[(assignments)]
    C[Client or server renders variant] -->|exposure event| EX[(exposures)]
    P[Product events and orders] --> OU[(outcomes)]
    AS --> Q[Quality checks: mixed assignment, SRM, duplicates]
    EX --> Q
    Q --> FE[First exposure per unit]
    FE --> J[Join outcomes after first exposure within window]
    OU --> J
    J --> PU[Per-unit metric table]
    PU --> S[Statistics: effect, interval, guardrails]
```

| Dataset | Grain | Must contain | Typical failure |
| :--- | :--- | :--- | :--- |
| Assignments | One row per unit per experiment (per assignment event) | Unit id, experiment id, variant, assignment time, assignment version | Units reassigned to the other arm by cache or config bugs |
| Exposures | One row per exposure event | Unit id, experiment id, variant, timestamp, platform, app version, event id | Lost or duplicated events, often unequal between arms |
| Outcomes | Business events | Unit id (joinable to the randomization unit), timestamp, values | Missing identity on logged-out events; late events |

Assignment is usually deterministic: `variant = hash(experiment_salt || unit_id) mod buckets`, so any service can recompute it without a lookup and the same unit always lands in the same arm.
Exposure is what makes analysis sensitive: users assigned but never shown the change only add noise, so the analysis population is "assigned and exposed", and exposure logging must behave identically in both arms.
Event collection and identity stitching are covered in [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md); exposure events deserve a data contract of their own ([Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md)).

### Unit of analysis

The unit you randomize decides the unit you analyze.
If users are randomized, observations are users; a user with 30 sessions is one observation, not 30, because their sessions are correlated.

- **Per-unit aggregation.**
  Build a per-user table first (converted yes or no, revenue, sessions), then compare means of per-user values between arms.
- **Ratio metrics.**
  "Revenue per session" or "click-through per page view" has a denominator that is itself random per user.
  Treating sessions as independent understates the variance and produces false positives; such metrics need the delta method or a bootstrap over users (statistics in the linked The-Quant-Prep notes).
- **Cluster randomization.**
  When the unit is a store, city or time slot, the analysis unit is that cluster, and the effective sample size is the number of clusters.

### Attribution windows and first exposure

- Outcomes before first exposure cannot be caused by the treatment; including them dilutes the effect equally in both arms and adds noise.
- A fixed window from first exposure (for example 14 days) makes users who entered early and late comparable; "all outcomes until the analysis date" gives early entrants more time to convert.
- Exposure events must be deduplicated to the first per unit; client retries and multiple renders are common.

### Sample ratio mismatch

SRM is a difference between the observed split and the designed split that chance cannot explain.
It means the arms are no longer comparable, so effect estimates are untrustworthy whatever their p-value.
Typical causes: exposure logging that fails more in one arm (a crash, a slower page that users leave before the event fires), redirects that lose users, bot filtering that hits one arm, or assignment bugs.

Test it with a chi-square goodness-of-fit test of observed counts against expected counts:

$$\chi^2 = \sum_{i} \frac{(O_i - E_i)^2}{E_i}, \quad E_i = N \cdot p_i$$

with one degree of freedom for two arms.
Run it daily during the experiment, overall and per segment (platform, app version, country, browser), and stop analysis when it fires until the cause is found.
Segment checks are multiple tests, so correct the threshold for the number of segments; many teams also use a strict per-test threshold because a false alarm only costs an investigation.

### Other data-quality checks

- **Mixed assignment.**
  Units with more than one variant in the assignment log; exclude them and alert if the rate is above a small tolerance.
- **Exposure without assignment** and assignment without plausible exposure rates per arm.
- **Duplicate exposure events** per unit, compared between arms.
- **Pre-period balance (A/A checks).**
  Pre-experiment metrics should not differ between arms; a difference suggests assignment is correlated with something.
- **Outcome logging parity.**
  The treatment must not change how outcomes are logged (a new checkout page emitting a differently named event).
- **Bot and internal traffic** filtered identically in both arms.

### CUPED from the data side

CUPED (Deng et al., 2013) adjusts each unit's outcome with a pre-experiment covariate: $Y^{cuped} = Y - \theta (X - \bar{X})$ with $\theta = \mathrm{cov}(Y, X) / \mathrm{var}(X)$.
Because $X$ is measured before the experiment, the adjustment cannot be affected by treatment, and the variance falls in proportion to how strongly $X$ predicts $Y$.
The data requirements are where pipelines go wrong:

- $X$ must be computed strictly from data before each unit's first exposure (or before the experiment start), never overlapping the outcome window.
- $X$ must be at the same unit and with the same definition as $Y$ (pre-period conversion for a conversion metric).
- New units have no pre-period; give them $X = 0$ plus an indicator, or a covariate that exists for everyone, and keep the rule identical across arms.

## Worked examples

A synthetic experiment generated in Python (NumPy, seeded) and loaded into DuckDB v2.0.1: 20,000 users assigned to `checkout_v2` by a SHA-256 hash of the experiment name and user id, about 70% exposed, a true conversion rate of 10% in control and 11% in treatment, and background purchases unrelated to the experiment, some before exposure.
Two bugs are planted: 61 users are re-assigned to the other arm by a "cache bug", and 12% of treatment exposure events from Android are dropped.
Client retries duplicate about a fifth of exposure events.

The generator, run with `uv run --with duckdb --with numpy python gen.py`:

```python
import hashlib
from datetime import datetime, timedelta

import duckdb
import numpy as np

rng = np.random.default_rng(7)
N_USERS = 20_000
START = datetime(2026, 4, 1)


def variant(user_id: str) -> str:
    h = int(hashlib.sha256(f"checkout_v2:{user_id}".encode()).hexdigest(), 16)
    return "treatment" if h % 2 else "control"


assign_rows, expo_rows, order_rows = [], [], []
for i in range(N_USERS):
    uid = f"u{i:05d}"
    v = variant(uid)
    platform = rng.choice(["ios", "android", "web"], p=[0.35, 0.35, 0.30])
    assigned_at = START + timedelta(minutes=int(rng.integers(0, 14 * 24 * 60)))
    assign_rows.append((uid, "checkout_v2", v, assigned_at))
    # Bug 1: 60 users get re-assigned to the other arm by a cache bug.
    if i % 333 == 0:
        other = "control" if v == "treatment" else "treatment"
        assign_rows.append((uid, "checkout_v2", other, assigned_at + timedelta(hours=1)))
    # 70% of assigned users reach checkout and are exposed.
    if rng.random() < 0.70:
        exposed_at = assigned_at + timedelta(minutes=int(rng.integers(1, 3 * 24 * 60)))
        # Bug 2: treatment exposure events from Android are dropped 12% of the time.
        if not (v == "treatment" and platform == "android" and rng.random() < 0.12):
            n_dupes = 1 + int(rng.random() < 0.2)  # client retries duplicate some events
            for _ in range(n_dupes):
                expo_rows.append((uid, "checkout_v2", v, platform, exposed_at))
        p_convert = 0.11 if v == "treatment" else 0.10
        if rng.random() < p_convert:
            order_rows.append((uid, exposed_at + timedelta(hours=float(rng.uniform(0.1, 200))), round(float(rng.gamma(2.0, 30.0)), 2)))
    # Background purchases unrelated to the experiment, some before exposure.
    if rng.random() < 0.05:
        order_rows.append((uid, assigned_at - timedelta(days=float(rng.uniform(1, 20))), round(float(rng.gamma(2.0, 30.0)), 2)))

con = duckdb.connect("exp.duckdb")
con.execute("CREATE OR REPLACE TABLE assignments (user_id VARCHAR, experiment_id VARCHAR, variant VARCHAR, assigned_at TIMESTAMP)")
con.execute("CREATE OR REPLACE TABLE exposures (user_id VARCHAR, experiment_id VARCHAR, variant VARCHAR, platform VARCHAR, exposed_at TIMESTAMP)")
con.execute("CREATE OR REPLACE TABLE orders (user_id VARCHAR, ordered_at TIMESTAMP, amount DOUBLE)")
con.executemany("INSERT INTO assignments VALUES (?, ?, ?, ?)", assign_rows)
con.executemany("INSERT INTO exposures VALUES (?, ?, ?, ?, ?)", expo_rows)
con.executemany("INSERT INTO orders VALUES (?, ?, ?)", order_rows)
for t in ["assignments", "exposures", "orders"]:
    print(t, con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
```

```text
assignments 20061
exposures 16541
orders 2508
```

### Example 1: integrity checks before any metric

```sql
SELECT
  (SELECT COUNT(DISTINCT user_id) FROM assignments) AS assigned_users,
  (SELECT COUNT(*) FROM (SELECT user_id FROM assignments GROUP BY user_id HAVING COUNT(DISTINCT variant) > 1)) AS users_in_both_arms,
  (SELECT COUNT(*) FROM exposures) AS exposure_events,
  (SELECT COUNT(DISTINCT user_id) FROM exposures) AS exposed_users;
```

| assigned_users | users_in_both_arms | exposure_events | exposed_users |
| ---: | ---: | ---: | ---: |
| 20000 | 61 | 16541 | 13802 |

The 61 mixed users must be excluded; they experienced both variants.
16,541 events for 13,802 users means counting events instead of users would overstate exposure by about 20%, and if retries differ by arm, it would bias the split.

### Example 2: SRM overall and by platform

First exposure per user, excluding mixed users:

```sql
WITH mixed AS (
  SELECT user_id FROM assignments GROUP BY user_id HAVING COUNT(DISTINCT variant) > 1
), first_exposure AS (
  SELECT user_id, ANY_VALUE(variant) AS variant, ANY_VALUE(platform) AS platform, MIN(exposed_at) AS first_exposed_at
  FROM exposures
  WHERE user_id NOT IN (SELECT user_id FROM mixed)
  GROUP BY user_id
)
SELECT variant, COUNT(*) AS users,
       ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct
FROM first_exposure GROUP BY variant ORDER BY variant;
```

| variant | users | pct |
| :--- | ---: | ---: |
| control | 6956 | 50.55 |
| treatment | 6804 | 49.45 |

The same counts split by platform:

| platform | control | treatment | pct_treatment |
| :--- | ---: | ---: | ---: |
| android | 2504 | 2170 | 46.43 |
| ios | 2434 | 2468 | 50.35 |
| web | 2018 | 2166 | 51.77 |

`ANY_VALUE` is safe here because variant and platform are constant per user after excluding mixed users.
The chi-square tests, with SciPy 1.18.1:

```python
from scipy import stats

def srm(control: int, treatment: int, expected_share: float = 0.5) -> tuple[float, float]:
    total = control + treatment
    expected = [total * (1 - expected_share), total * expected_share]
    chi2, p = stats.chisquare([control, treatment], f_exp=expected)
    return chi2, p
```

```text
overall  control=6956 treatment=6804 chi2=1.679 p=1.95e-01
android  control=2504 treatment=2170 chi2=23.867 p=1.03e-06
ios      control=2434 treatment=2468 chi2=0.236 p=6.27e-01
web      control=2018 treatment=2166 chi2=5.235 p=2.21e-02
```

The overall test does not fire (p = 0.195): the Android bug removes about 300 users out of 13,760, which the total absorbs.
The Android segment fires decisively (p = 1.0e-6).
Web's p = 0.022 is below 0.05 but there was no bug on web; with three segment tests, a Bonferroni threshold of 0.05 / 3 = 0.0167 correctly ignores it while Android still fails by four orders of magnitude.
The lesson for the pipeline: compute SRM per segment as a standard output of every experiment, with a corrected threshold.

### Example 3: the attribution window changes the answer

```sql
WITH mixed AS (
  SELECT user_id FROM assignments GROUP BY user_id HAVING COUNT(DISTINCT variant) > 1
), first_exposure AS (
  SELECT user_id, ANY_VALUE(variant) AS variant, ANY_VALUE(platform) AS platform, MIN(exposed_at) AS first_exposed_at
  FROM exposures WHERE user_id NOT IN (SELECT user_id FROM mixed) GROUP BY user_id
), per_user AS (
  SELECT f.user_id, f.variant, f.platform,
         COUNT(o.user_id) > 0 AS converted_any,
         COUNT(o.user_id) FILTER (WHERE o.ordered_at >= f.first_exposed_at
                                   AND o.ordered_at < f.first_exposed_at + INTERVAL 14 DAY) > 0 AS converted_14d
  FROM first_exposure f LEFT JOIN orders o USING (user_id)
  GROUP BY f.user_id, f.variant, f.platform
)
SELECT variant, COUNT(*) AS users,
       ROUND(AVG(converted_any::INT) * 100, 2) AS conv_any_pct,
       ROUND(AVG(converted_14d::INT) * 100, 2) AS conv_14d_pct
FROM per_user GROUP BY variant ORDER BY variant;
```

| variant | users | conv_any_pct | conv_14d_pct |
| :--- | ---: | ---: | ---: |
| control | 6956 | 14.61 | 9.86 |
| treatment | 6804 | 16.03 | 11.54 |

Counting any order by an exposed user inflates both arms with purchases made before exposure and shrinks the measured lift from 1.68 to 1.42 percentage points.
The windowed metric is close to the simulated truth (10% versus 11%), and its remaining distance is sampling noise.
The planted Android loss was random, so it did not bias conversion here; real exposure loss is rarely random (crashes and slow pages lose disengaged users first), which is why the SRM finding must be resolved before anyone reads this table.
The query computes one row per user before averaging, which is the unit-of-analysis rule applied in SQL.

### Example 4: the per-unit table as a model

The `per_user` CTE above is the table an experimentation pipeline should publish for each experiment and metric: one row per randomization unit with arm, segment attributes, pre-period covariates and windowed outcomes.
As a dbt model it is incremental by experiment and analysis date, tested for uniqueness on `(experiment_id, user_id)`, and accompanied by SRM and mixed-assignment checks as data tests whose failures block the results page (see [dbt Testing and Documentation](04-dbt-Testing-and-Documentation.md)).
Statistics then run on a small table, and every number on the results page can be traced back to per-unit rows.

## Pitfalls

- Analyzing events, sessions or page views as independent observations when users were randomized.
- Counting outcomes from before first exposure, or with open-ended windows that favor early entrants.
- Testing SRM only on the total, where a segment-specific bug can hide.
- Ignoring SRM because the effect looks good; with SRM the arms are not comparable.
- Leaving mixed-assignment units in the analysis.
- Counting exposure events instead of exposed units.
- Computing CUPED covariates with data that overlaps the experiment period, which leaks the treatment into the adjustment.
- Defining the experiment metric separately from the dashboard metric, so launches are justified with one number and tracked with another.
- Changing how outcomes are logged in the treatment arm, which makes the comparison measure logging, not behavior.

## Interview questions

> [!question]- ae-exp-three-datasets | What three datasets does experiment analysis need, and what joins them?
> Assignments, exposures and outcomes.
> Exposures are reduced to the first exposure per randomization unit, outcomes are joined to it within a fixed window after that time, and the result is one row per unit.

> [!question]- ae-exp-unit-of-analysis | Users are randomized but the metric is clicks per page view. What goes wrong if you treat page views as observations?
> Page views from the same user are correlated, so treating them as independent understates the variance and produces false positives.
> Aggregate per user, or treat the metric as a ratio metric with the delta method or a user-level bootstrap.

> [!question]- ae-exp-srm-meaning | What is sample ratio mismatch and why does it invalidate results?
> The observed split of units between arms differs from the designed split by more than chance allows.
> It means something removed or added units unequally, so the arms are no longer comparable and the effect estimate is biased in an unknown direction.

> [!question]- ae-exp-srm-segments | Why test SRM per segment and not only overall?
> A bug confined to one platform or version can be diluted below significance in the total.
> In the worked example the overall p-value was 0.195 while Android's was about 1e-6; correct the threshold for the number of segments tested.

> [!question]- ae-exp-first-exposure | Why compute outcomes from first exposure within a fixed window?
> Outcomes before exposure cannot be caused by the treatment and dilute the effect.
> A fixed window gives every unit the same time to convert, so early entrants do not dominate.

> [!question]- ae-exp-mixed-assignment | What do you do with users who appear in both arms?
> Exclude them from the analysis and alert if their share exceeds a small tolerance.
> They experienced both variants, and the cause (cache, identity merging, config change) is usually a bug that may affect other users too.

> [!question]- ae-exp-cuped-data | What data requirement makes CUPED valid?
> The covariate must be measured before each unit's exposure, at the same unit, and computed identically for both arms.
> A covariate that overlaps the experiment period can be affected by treatment and biases the estimate.

> [!question]- ae-exp-kpi-tree | Why build a KPI tree before running experiments?
> It decomposes the top-level metric into drivers teams can move, so each experiment has a target leaf and an expected effect on higher-level metrics.
> It also forces consistent definitions across nodes, which the experiment and the dashboards must share.

## Further reading

- Ron Kohavi, Diane Tang and Ya Xu, *Trustworthy Online Controlled Experiments*, Cambridge University Press, 2020 - ch. 3 (Twyman's law and experimentation trustworthiness) and ch. 21 (sample ratio mismatch and guardrails).
- Alex Deng, Ya Xu, Ron Kohavi and Toby Walker, "Improving the Sensitivity of Online Controlled Experiments by Utilizing Pre-Experiment Data", WSDM 2013 - CUPED.
- Aleksander Fabijan et al., "Diagnosing Sample Ratio Mismatch in Online Controlled Experiments", KDD 2019 - a taxonomy of SRM causes.
- SciPy documentation, [scipy.stats.chisquare](https://docs.scipy.org/doc/scipy/reference/generated/scipy.stats.chisquare.html).
- [Case Study: Experimentation Platform](../17-System-Design/09-Case-Study-Experimentation-Platform.md) - assignment service, metric engine and results serving at scale.
- [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md) - exposure and outcome event pipelines.

## Related in the library

- [The-Quant-Prep: Hypothesis Testing and Multiple Comparisons](https://github.com/shreejitverma/The-Quant-Prep/blob/main/02-Statistics-and-Econometrics/03-Hypothesis-Testing-and-Multiple-Comparisons.md) - power, p-values, FWER and FDR control, applied in finance.
- [The-Quant-Prep: Bootstrap and Resampling](https://github.com/shreejitverma/The-Quant-Prep/blob/main/02-Statistics-and-Econometrics/12-Bootstrap-and-Resampling.md) - bootstrap confidence intervals and permutation tests, applied in finance.
- [The-Data-Scientist: Experimentation and Causal Inference](https://github.com/shreejitverma/The-Data-Scientist/blob/main/07-Experimentation-and-Causal-Inference/README.md) - experiment statistics: power, guardrails and OEC, CUPED, SRM and sequential testing.
- [The-Data-Scientist: Metrics for Experiments, Guardrails and OEC](https://github.com/shreejitverma/The-Data-Scientist/blob/main/07-Experimentation-and-Causal-Inference/03-Metrics-for-Experiments-Guardrails-and-OEC.md) and [Metrics Design, North Star and Metric Trees](https://github.com/shreejitverma/The-Data-Scientist/blob/main/16-Product-Analytics/01-Metrics-Design-North-Star-and-Metric-Trees.md) - choosing metrics; this note covers the data that computes them.
