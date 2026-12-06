---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-quality-dimensions]
est_hours: 2
aliases: [Data tests, Data assertions, Blocking and warning checks, Quarantine]
sources: [dbt documentation - severity error_if and warn_if https://docs.getdbt.com/reference/resource-configs/severity, dbt documentation - Unit tests (dbt v1.8+) https://docs.getdbt.com/docs/build/unit-tests, Reis and Housley - Fundamentals of Data Engineering ch. 2 and ch. 8, Google SRE Book ch. 6 Monitoring Distributed Systems https://sre.google/sre-book/monitoring-distributed-systems/, Examples executed on DuckDB v2.0.1 and Python duckdb 2.0.1]
---

# Data Testing Strategies

## TL;DR

- Pipelines need two different kinds of test: code tests prove the transformation logic on fixed fixtures before deploy, and data tests assert properties of the real data on every run.
- Place checks at three boundaries: at ingestion (is the input what we were promised), after transformation (did our logic produce sane output), and before serving (is this safe to publish).
- Every data test has a severity: blocking checks stop the publish, warning checks alert or quarantine offending rows and let the rest through.
- A blocking check is only safe if publication is atomic, so the bad batch is never visible; combine blocking checks with write-audit-publish.
- Alert fatigue is arithmetic: 200 checks with a 1 percent daily false-positive rate fire at least one false alarm on about 87 percent of days, so fewer, owned, well-tuned checks beat many generic ones.

## Learning objectives

- Place checks at ingestion, transformation and serving, and say what each layer can and cannot catch.
- Distinguish blocking and warning checks and choose between them for a given rule.
- Test transformations with fixtures and expected outputs, independent of production data.
- Avoid alert fatigue from noisy tests through thresholds, ownership, deduplication and routing.

## Core concepts

### Code tests versus data tests

Application code is tested once, at build time, because its inputs are controlled.
A data pipeline's code is also deterministic, but its input changes every run and is produced by someone else.
So a pipeline needs both:

| | Code tests (unit, integration) | Data tests (assertions, checks) |
| :--- | :--- | :--- |
| Question | Is my transformation logic correct? | Is this batch of data acceptable? |
| Input | Small hand-written fixtures | The real batch, every run |
| When | Development and CI, before deploy | In production, on every run |
| Failure means | A bug in our code | A problem in the data or upstream |
| Example | Refunds net to zero on the fixture | `order_id` is unique in today's partition |

dbt draws the same line: its data tests (`unique`, `not_null`, singular SQL tests) run against built models, while unit tests (available since dbt v1.8) feed static `given` rows to one model and compare with `expect` rows, and dbt Labs recommends running unit tests only in development and CI.
The mechanics of pytest-level code testing, containers and golden files live in [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md); dbt's test syntax lives in [dbt Testing and Documentation](../11-Analytics-Engineering/04-dbt-Testing-and-Documentation.md).
This note is about the strategy that ties them together.

### Where checks go

```mermaid
flowchart LR
    S[Source system] --> I{Ingestion checks}
    I -- pass --> R[Raw and staging]
    I -- reject --> Q1[Dead letter or quarantine]
    R --> T[Transformations]
    T --> O{Output checks}
    O -- pass --> A{Pre-publish audit}
    O -- warn --> Q2[Quarantine rows and alert]
    A -- pass --> P[Published tables]
    A -- block --> H[Hold publish, page owner]
```

- **Ingestion (contract boundary).**
  Check what the producer promised: schema, types, required fields, key uniqueness within the batch, arrival on time, plausible row count.
  Failures here are the producer's to fix, so these checks double as enforcement of [Data Contracts](04-Data-Contracts.md).
  Catching a problem here is cheapest, because nothing downstream has consumed it yet.
- **Transformation (logic boundary).**
  Check invariants your code should preserve: joins did not fan out (row count after a many-to-one join equals the count before), filters did not drop more than expected, aggregates reconcile to their inputs.
  Failures here usually mean either a code bug or an input that violates an assumption the code made.
- **Serving (publish boundary).**
  Check what consumers rely on: the business-key grain, totals against a system of record, freshness, and the metrics executives look at.
  These are the checks that justify blocking, because a failure that reaches a dashboard or a reverse-ETL sync is visible and expensive.

A rule of thumb: test each property once, at the earliest layer where it can be tested, and test end-to-end invariants (reconciliation) at the end.
Duplicating the same `not_null` test at every layer multiplies alerts without catching anything new.

### Blocking, warning and quarantine

Severity is a decision about which failure is worse: publishing bad data or publishing nothing.

- **Blocking (error).**
  The batch must not be published; consumers keep seeing the previous good version.
  Use it when wrong data is worse than stale data: duplicate billing keys, money that does not reconcile, a schema change that would break every downstream query.
- **Warning.**
  Publish, but alert the owner.
  Use it when the defect is tolerable for a while, or when the check is new and its threshold not yet trusted.
- **Quarantine (row-level).**
  Move the failing rows to a side table and publish the rest.
  Use it when defects are row-local and the remaining rows are still correct; never use it when dropping rows would make totals wrong without anyone noticing, unless the quarantine count is itself monitored.

Thresholds turn a binary rule into a tolerance: dbt's `error_if` and `warn_if` compare the failure count with expressions such as `">10"`, and with the default `severity: error` a test errors when `error_if` is met, otherwise warns when `warn_if` is met.
A blocking check only protects consumers if the bad batch is never visible, which requires an atomic publish step such as a staging table swap or a table-format branch; that pattern is [Reconciliation and Write-Audit-Publish](09-Reconciliation-and-Write-Audit-Publish.md).

### Testing transformations with fixtures

A fixture test runs the transformation on a tiny, hand-written input and compares the full output to a hand-written expected table.
Three design rules make fixtures valuable rather than ceremonial:

- One fixture row per edge case: a day boundary, a refund, a cancelled order, a `NULL`, a late-arriving row, a duplicate.
- Compare the full output with a symmetric difference (`EXCEPT ALL` both ways), not just row counts, so a wrong value fails the test.
- Keep fixtures next to the transformation and in version control, and run them in CI on every change.

The hardest part is not the harness but choosing edge cases, which is where domain knowledge from the data's owner pays off.

### Alert fatigue

Every check has a false-positive rate: legitimate data that trips the rule, such as a holiday with low volume.
If a suite has $n$ independent checks, each with daily false-positive probability $p$, the probability of at least one false alarm on a given day is:

$$P(\text{false alarm}) = 1 - (1 - p)^n$$

| Checks $n$ | $p = 1\%$ | $p = 0.1\%$ | Expected false alarms per day at $p = 1\%$ |
| ---: | ---: | ---: | ---: |
| 50 | 0.395 | 0.049 | 0.5 |
| 200 | 0.866 | 0.181 | 2.0 |
| 1000 | 1.000 | 0.632 | 10.0 |

At 200 checks and 1 percent, the on-call engineer sees a false alarm on most days, learns to ignore the channel, and misses the real incident.
The remedies are the same ones SRE applies to paging (the Google SRE book's monitoring chapter argues every page should be actionable):

- Delete checks no one would act on, and demote informational ones to dashboards.
- Tune thresholds from history, or use seasonal baselines from [Anomaly Detection for Data](07-Anomaly-Detection-for-Data.md) for volume and distribution checks.
- Give every check an owner and route the alert to that owner, not to a shared channel.
- Group correlated failures from one upstream cause into one incident; lineage from [Data Lineage and OpenLineage](06-Data-Lineage-and-OpenLineage.md) makes this automatic.
- Track each check's precision: of the times it fired, how often was it a real problem.

### A test portfolio

A healthy portfolio for one critical table looks like this:

| Layer | Tests | Severity |
| :--- | :--- | :--- |
| CI | fixture tests for every non-trivial transformation; schema compile checks | fail the build |
| Ingestion | schema, required fields, key uniqueness, row count within a band | block or quarantine |
| Transformation | join fan-out guard, filter drop-rate guard | block |
| Serving | grain uniqueness, reconciliation to source totals, freshness | block |
| Monitoring | distribution and volume anomalies, null-rate drift | warn |

## Worked examples

### Example 1: a fixture test for a transformation

The transformation computes daily net revenue per customer, treating refunds as negative and excluding cancelled orders.
It is written as a DuckDB table macro so the test can feed it a fixture (DuckDB v2.0.1):

```sql
CREATE MACRO daily_revenue(src) AS TABLE
  SELECT customer_id, CAST(order_ts AS DATE) AS day,
         SUM(CASE WHEN status = 'refunded' THEN -amount ELSE amount END) AS net_revenue
  FROM query_table(src)
  WHERE status <> 'cancelled'
  GROUP BY ALL;

CREATE TABLE fixture_orders AS SELECT * FROM (VALUES
  (1, 'c1', TIMESTAMP '2026-03-01 23:59:59', 10.00, 'paid'),
  (2, 'c1', TIMESTAMP '2026-03-02 00:00:00', 5.00,  'paid'),      -- day boundary
  (3, 'c1', TIMESTAMP '2026-03-02 08:00:00', 5.00,  'refunded'),  -- refund nets to zero
  (4, 'c2', TIMESTAMP '2026-03-01 12:00:00', 7.00,  'cancelled'), -- excluded
  (5, 'c2', TIMESTAMP '2026-03-01 13:00:00', NULL,  'paid')       -- null amount
) t(order_id, customer_id, order_ts, amount, status);

CREATE TABLE expected AS SELECT * FROM (VALUES
  ('c1', DATE '2026-03-01', 10.00),
  ('c1', DATE '2026-03-02', 0.00),
  ('c2', DATE '2026-03-01', NULL)
) t(customer_id, day, net_revenue);

CREATE TABLE actual AS SELECT * FROM daily_revenue('fixture_orders');

SELECT 'missing_from_actual' AS side, * FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
UNION ALL
SELECT 'unexpected_in_actual', * FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)
ORDER BY side, customer_id, day;
```

The correct implementation returns an empty result, which is a pass:

| side | customer_id | day | net_revenue |
| :--- | :--- | :--- | ---: |

Now introduce the most common bug, forgetting the refund sign, by replacing the `CASE` with `SUM(amount)`:

| side | customer_id | day | net_revenue |
| :--- | :--- | :--- | ---: |
| missing_from_actual | c1 | 2026-03-02 | 0.00 |
| unexpected_in_actual | c1 | 2026-03-02 | 10.00 |

The symmetric difference names the exact row and both values, which is far more useful than "row count matches" (it does, 3 rows either way).
Set operations compare `NULL`s as equal, so the `c2` row with a `NULL` total matches its expectation; with a join-based comparison you would need `IS NOT DISTINCT FROM`.
The expected `NULL` itself documents a decision: a paid order with a missing amount produces an unknown total rather than zero, and a data test at ingestion should stop such rows from arriving at all.

### Example 2: a runner with blocking, warning and quarantine

This Python script (run with `uv run --with duckdb python runner.py`, duckdb 2.0.1) shows the control flow most orchestrated check suites implement.
Each check is a query returning violating rows, a severity and a tolerance:

```python
from dataclasses import dataclass
import duckdb


@dataclass(frozen=True)
class Check:
    name: str
    severity: str          # "block" or "warn"
    failing_rows_sql: str  # returns the rows that violate the rule
    max_failures: int = 0  # tolerated failures before the check fires


con = duckdb.connect()
con.execute("""
CREATE TABLE staging_orders AS SELECT * FROM (VALUES
  (101, 'c1', 25.00, 'USD'), (102, 'c2', 40.00, 'GBP'), (103, 'c9', 15.00, 'USD'),
  (104, 'c3', 12.00, 'EUR'), (105, 'c1', 30.00, 'usd'), (106, 'c2', 55.00, 'USD')
) t(order_id, customer_id, amount, currency);
CREATE TABLE customers AS SELECT * FROM (VALUES ('c1'), ('c2'), ('c3')) t(customer_id);
""")

checks = [
    Check("order_id_unique", "block",
          "SELECT order_id FROM staging_orders GROUP BY order_id HAVING COUNT(*) > 1"),
    Check("amount_not_null", "block",
          "SELECT * FROM staging_orders WHERE amount IS NULL"),
    Check("currency_in_domain", "warn",
          "SELECT * FROM staging_orders WHERE currency NOT IN ('USD','GBP','EUR')", max_failures=0),
    Check("customer_exists", "warn",
          "SELECT * FROM staging_orders WHERE customer_id NOT IN (SELECT customer_id FROM customers)",
          max_failures=2),
]

blocked = False
quarantine_preds = []
for c in checks:
    n = con.execute(f"SELECT COUNT(*) FROM ({c.failing_rows_sql})").fetchone()[0]
    fired = n > c.max_failures
    action = "ok"
    if fired and c.severity == "block":
        action, blocked = "BLOCK", True
    elif n > 0 and c.severity == "warn":
        action = "WARN" if fired else "within tolerance"
        quarantine_preds.append(c.failing_rows_sql)
    print(f"{c.name:20s} severity={c.severity:5s} failures={n} -> {action}")

if blocked:
    raise SystemExit("publish aborted: a blocking check failed")

bad = " UNION ".join(f"SELECT order_id FROM ({q})" for q in quarantine_preds)
con.execute(f"CREATE TABLE quarantine AS SELECT * FROM staging_orders WHERE order_id IN ({bad})")
con.execute(f"CREATE TABLE orders AS SELECT * FROM staging_orders WHERE order_id NOT IN ({bad})")
print("published:", con.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
      "quarantined:", con.execute("SELECT list(order_id ORDER BY order_id) FROM quarantine").fetchone()[0])
```

Output, exit code 0:

```text
order_id_unique      severity=block failures=0 -> ok
amount_not_null      severity=block failures=0 -> ok
currency_in_domain   severity=warn  failures=1 -> WARN
customer_exists      severity=warn  failures=1 -> within tolerance
published: 4 quarantined: [103, 105]
```

Appending a duplicate `(101, 'c1', 25.00, 'USD')` to the staging data changes the outcome, exit code 1:

```text
order_id_unique      severity=block failures=1 -> BLOCK
amount_not_null      severity=block failures=0 -> ok
currency_in_domain   severity=warn  failures=1 -> WARN
customer_exists      severity=warn  failures=1 -> within tolerance
publish aborted: a blocking check failed
```

Three design points are worth defending in an interview.
The tolerance controls alerting, not quarantine: the orphan row 103 is still isolated even though one orphan does not page anyone.
All checks run before the decision, so the owner sees every failure in one report instead of fixing them one rerun at a time.
The script never writes `orders` when blocked, so consumers keep the previous version; in a real warehouse the `CREATE TABLE orders` would be an atomic swap or branch merge.

### Example 3: choosing severities for one pipeline

A clickstream pipeline lands events hourly into a sessions table used by a growth dashboard and an ML feature store.
Reasoned choices:

- Event schema mismatch at ingestion: **block** the hour, because a renamed field would silently null a feature for every user.
- `event_id` duplicates under 0.1 percent: **warn** and deduplicate downstream, because at-least-once delivery makes a few duplicates normal (see [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md)).
- Events with a `user_id` not yet in the users dimension: **quarantine** for late-arriving dimension handling, then re-process (see [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md)).
- Hourly volume 60 percent below the seasonal baseline: **warn**, because a real outage upstream and a holiday look the same to the check, and blocking would not help either case.
- Sessions table grain (`session_id` unique): **block**, because a fan-out here double-counts every downstream metric.

## Pitfalls

- Writing only production data tests and no fixture tests, so logic bugs are discovered by consumers.
- Writing only fixture tests and no data tests, so correct code silently processes wrong input.
- Making checks blocking without an atomic publish, so the "blocked" bad data is already visible.
- Quarantining rows from a table whose totals matter, without monitoring how many rows were quarantined.
- Repeating the same generic checks at every layer, multiplying alerts and runtime.
- Stopping at the first failing check, so each rerun reveals one more problem.
- Comparing fixture outputs by row count or by a join that drops `NULL` matches instead of a full symmetric difference.
- Adding checks without owners, then muting the shared alert channel.
- Never retiring checks; a suite that only grows becomes the noise the next incident hides in.

## Interview questions

> [!question]- dq-testing-code-vs-data | What is the difference between a unit test and a data test for a pipeline?
> A unit test runs the transformation on fixed fixtures in CI and proves the code is correct.
> A data test runs on every production batch and proves the incoming or produced data is acceptable.
> You need both, because correct code can process wrong data and correct data can meet buggy code.

> [!question]- dq-testing-placement | Where in a pipeline should checks run, and why there?
> At ingestion for what the producer promised, after transformation for invariants your code should preserve, and before publish for what consumers rely on.
> Each property should be tested at the earliest layer that can see it, because that is the cheapest place to stop it.
> End-to-end reconciliation runs last, because only the end sees the whole flow.

> [!question]- dq-testing-block-vs-warn | How do you decide whether a check should block or warn?
> Block when publishing wrong data is worse than serving stale data, for example duplicate billing keys or money that does not reconcile.
> Warn when the defect is tolerable short term, or when the check's threshold is not yet trusted.
> The decision belongs to the data's consumer and owner, not to the engineer who wrote the check.

> [!question]- dq-testing-block-needs-atomic | Why is a blocking check useless without an atomic publish?
> If the batch is written to the consumer-facing table before the check runs, consumers can read it while the check fails.
> Blocking only protects them when the new data stays invisible until it passes.
> Write-audit-publish with a staging swap or a branch merge provides that.

> [!question]- dq-testing-quarantine-risk | What is the risk of quarantining failing rows?
> The published table silently loses rows, so totals are understated without anyone noticing.
> Quarantine is safe only when defects are row-local and the quarantine volume is itself monitored and alerted.
> For money tables prefer blocking.

> [!question]- dq-testing-fixture-compare | How should a fixture test compare actual and expected output?
> Use a full symmetric difference, `EXCEPT ALL` in both directions, and expect it to be empty.
> Row counts match for many bugs, such as a wrong sign.
> Set operations also treat NULLs as equal, which a naive join does not.

> [!question]- dq-testing-fatigue-math | You have 200 independent checks, each with a 1 percent daily false-positive rate. How often does on-call see a false alarm?
> On about 87 percent of days, since $1 - 0.99^{200} \approx 0.866$, with about two false alarms per day on average.
> That trains people to ignore alerts.
> Cut checks without an action, tune thresholds from history, and route each check to an owner.

> [!question]- dq-testing-join-fanout | What cheap check catches a many-to-one join that accidentally fans out?
> Compare the row count, or the count of distinct grain keys, before and after the join.
> A many-to-one join must preserve the left side's count exactly.
> Any increase means the "one" side has duplicate keys.

> [!question]- dq-testing-dbt-unit | Where should dbt unit tests run, and why?
> In development and CI only, as dbt Labs recommends.
> Their inputs are static fixtures, so rerunning them in production spends compute without new information.
> Production runs use data tests instead.

## Further reading

- dbt documentation, [severity, error_if and warn_if](https://docs.getdbt.com/reference/resource-configs/severity) and [unit tests](https://docs.getdbt.com/docs/build/unit-tests).
- Google, [Site Reliability Engineering, ch. 6: Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/) - why every alert must be actionable.
- Joe Reis and Matt Housley, Fundamentals of Data Engineering, ch. 2 (undercurrents: DataOps) and ch. 8.
- [Validation Frameworks](03-Validation-Frameworks.md) - Great Expectations, Soda and pandera, the tools that implement these strategies.
- [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md) - pytest, containers, property-based and golden-file tests.
- [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md) - running fixture tests and slim CI on every change.
