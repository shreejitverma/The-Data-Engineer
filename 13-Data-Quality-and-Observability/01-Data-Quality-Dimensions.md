---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 1.5
aliases: [DQ dimensions, Six dimensions of data quality, Fitness for use]
sources: [DAMA UK Working Group - The Six Primary Dimensions for Data Quality Assessment (2013), ISO/IEC 25012:2008 Data quality model https://iso25000.com/en/iso-25000-standards/iso-25012, Wang and Strong - Beyond Accuracy - What Data Quality Means to Data Consumers - Journal of Management Information Systems 12(4) 1996, DAMA International - DAMA-DMBOK 2nd ed. ch. 13 Data Quality, Examples executed on DuckDB v2.0.1]
---

# Data Quality Dimensions

## TL;DR

- Data quality is fitness for a stated use, so the same table can be good enough for a weekly trend chart and unfit for an invoice.
- The working vocabulary is six dimensions: accuracy, completeness, consistency, timeliness, validity and uniqueness; each one becomes a measurable rule with a numerator, a denominator and a threshold.
- Validity, completeness and uniqueness can be checked from the data alone, consistency needs a second dataset, timeliness needs timestamps, and accuracy needs a trusted reference, which is why it is the most expensive to measure.
- Every score depends on its denominator: rows, distinct entities, or money; pick the one that matches the business question or the score lies.
- Bad data costs most when it is found late and far downstream, so prioritize checks by the decision they protect, not by how easy they are to write.

## Learning objectives

- Define accuracy, completeness, consistency, timeliness, validity and uniqueness, and say what each one needs as input.
- Turn each dimension into a measurable check with an explicit denominator and threshold.
- Explain the cost of bad data, where it lands, and who pays it.
- Prioritize checks by business impact instead of by ease of implementation.

## Core concepts

### Why dimensions exist

"The data is wrong" is not actionable.
An analyst who says it may mean that yesterday's rows are missing, that a currency code is malformed, that one order appears twice, or that a revenue number disagrees with finance.
Each of those has a different cause, a different owner and a different check.
Dimensions are a shared vocabulary that splits the vague complaint into categories, and each category maps to a family of tests.

The most widely used list comes from the DAMA UK working group (2013): completeness, uniqueness, timeliness, validity, accuracy and consistency.
ISO/IEC 25012 defines a larger model of 15 characteristics seen from two points of view: inherent (properties of the data itself) and system-dependent (properties of how a system stores and serves it).
Five are purely inherent (accuracy, completeness, consistency, credibility and currentness), three are purely system-dependent (availability, portability and recoverability), and seven belong to both (accessibility, compliance, confidentiality, efficiency, precision, traceability and understandability).
Wang and Strong (1996) surveyed data consumers and grouped their concerns into intrinsic, contextual, representational and accessibility categories; their main finding is in the paper's title: consumers care about far more than accuracy.
The six DAMA dimensions are what interviewers expect, and they cover the inherent properties that a pipeline can test.

### The six dimensions

| Dimension | Question it answers | Typical rule | Needs |
| :--- | :--- | :--- | :--- |
| Completeness | Are required values and records present? | `customer_id IS NOT NULL`; today's partition has rows | the data, plus an expectation of what should exist |
| Uniqueness | Is each real-world thing recorded once? | `order_id` unique; no duplicate events per idempotency key | the data and a key definition |
| Validity | Does each value conform to its type, format, range and domain? | `currency IN ('USD','GBP','EUR')`; email matches a pattern | the data and a domain definition |
| Consistency | Does the data agree with itself and with other data? | every `customer_id` exists in `customers`; `total = sum(lines)` | a second dataset or a second attribute |
| Timeliness | Is the data available and current enough for its use? | rows land within one hour of the event; table refreshed by 06:00 | event and load timestamps, and a deadline |
| Accuracy | Does the value match the real world? | warehouse amount equals the payment ledger amount | a trusted reference or a manual sample |

A few distinctions carry most interview questions.

- **Valid is not accurate.**
  `'USD'` is a valid currency, but if the customer paid in euros it is inaccurate.
  Validity is a property of the value; accuracy is a property of the value relative to reality.
- **Complete is not timely.**
  A partition that arrives at 11:00 may be complete but too late for the 09:00 report.
  Many teams split timeliness into freshness (how old is the newest data) and latency (how long from event to availability).
- **Consistency spans datasets.**
  Referential integrity, cross-field rules (`ship_date >= order_date`) and cross-system agreement (warehouse revenue equals billing revenue) are all consistency.
  The last one is reconciliation, covered in [Reconciliation and Write-Audit-Publish](09-Reconciliation-and-Write-Audit-Publish.md).
- **Uniqueness needs a definition of identity.**
  Two rows with the same `order_id` are a duplicate; two customer records for "Jon Smith" and "Jonathan Smith" at the same address may be the same person, which is an entity-resolution problem owned by [Master and Reference Data Management](../14-Governance-and-Security/07-Master-and-Reference-Data-Management.md).

### From dimension to measurable check

A dimension becomes useful when it is a number with a threshold.
Every check has four parts:

$$\text{score} = 1 - \frac{\text{failing units}}{\text{checked units}}, \qquad \text{pass} \iff \text{score} \ge \text{threshold}$$

- **Rule.**
  A predicate that classifies each unit as passing or failing.
- **Unit and denominator.**
  Rows, distinct business keys, or a weighting such as revenue.
  One duplicated order counted as two failing rows inflates every other failure count; a revenue-weighted score says a single wrong 1 million dollar order matters more than a thousand wrong 1 dollar orders.
- **Threshold.**
  100 percent for keys and money; something lower for optional attributes or third-party data that is known to be imperfect.
  The threshold is a business decision, recorded next to the rule.
- **Scope.**
  The batch or partition the check runs on; checking the whole history every run is slow and hides today's regression inside years of good data.

```mermaid
flowchart LR
    U[Use case and its decision] --> D[Dimension at risk]
    D --> R[Rule: predicate on a unit]
    R --> M[Metric: failing over checked]
    M --> T{Score at least threshold}
    T -- yes --> P[Publish]
    T -- no --> A[Block or warn, route to owner]
```

The diagram starts from the use case on purpose.
A rule with no consumer is noise, and noise is how teams end up ignoring every alert, a failure mode treated in [Data Testing Strategies](02-Data-Testing-Strategies.md).

### What each dimension costs to measure

The dimensions are not equally cheap.

- Validity, completeness and uniqueness are single-table scans and run in seconds on most partitions.
- Consistency needs a join or a second query against another system, so it costs more and couples the check to that system's availability.
- Timeliness needs reliable event and load timestamps; without a trustworthy `loaded_at` column you can only measure it from orchestration metadata.
- Accuracy needs ground truth.
  In practice that is a system of record (a payment ledger, a bank statement), a manual audit sample, or a physical check; none of them is free, so accuracy is usually measured on a sample or on aggregates rather than on every row.

This cost gradient explains a common anti-pattern: suites full of cheap `not_null` tests and no accuracy or consistency checks at all, which miss exactly the defects that reach the CFO.

### The cost of bad data and who pays

Bad data is cheap at the source and expensive downstream.
A malformed currency code caught by a validity check at ingestion costs one rejected row.
The same code silently cast to a default and summed into revenue costs a wrong board deck, an analyst week to trace, a restatement, and lost trust in every later number.
The person who pays is rarely the person who caused it: producers change an upstream system, and consumers (analysts, ML models, finance, customers receiving wrong invoices) absorb the damage.
That mismatch is the main argument for [Data Contracts](04-Data-Contracts.md), which move the cost back to the producer.

```mermaid
flowchart LR
    S[Source system change] --> I[Ingestion]
    I --> W[Warehouse model]
    W --> R[Report or model or reverse ETL]
    R --> B[Business decision or customer]
    I -.->|cheapest to catch| C1[Reject row]
    W -.->|moderate| C2[Rerun model]
    R -.->|expensive| C3[Restate and rebuild trust]
```

### Prioritizing checks by business impact

A useful prioritization is expected cost: likelihood of a defect times the cost of it reaching its consumer, discounted by how likely an existing control is to catch it.
In practice teams rank data assets by criticality tier (regulatory and financial first, executive dashboards next, exploratory data last) and then ask, for each critical asset, which dimension failure would hurt most.

- For a billing table, uniqueness and accuracy dominate: a duplicate charges a customer twice.
- For a fraud model's features, timeliness dominates: a correct feature that is six hours stale is useless.
- For a marketing audience export, validity and completeness of contact fields dominate, and consent flags (a governance concern) matter more than any of them.

The output of this exercise is a short list of high-value checks per critical asset, owned by a named person, rather than a long list of generic tests on every column.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1).
The setup creates an `orders` table with planted defects, a `customers` dimension and a `payments_ledger` that acts as the system of record.

```sql
CREATE TABLE customers AS SELECT * FROM (VALUES
  (1, 'US'), (2, 'GB'), (3, 'DE')) t(customer_id, country);
CREATE TABLE orders AS SELECT * FROM (VALUES
  (101, 1,    25.00, 'USD', 'paid',     TIMESTAMP '2026-03-01 09:00', TIMESTAMP '2026-03-01 09:20'),
  (102, 2,    40.00, 'GBP', 'paid',     TIMESTAMP '2026-03-01 10:00', TIMESTAMP '2026-03-01 10:15'),
  (103, NULL, 15.00, 'USD', 'paid',     TIMESTAMP '2026-03-01 11:00', TIMESTAMP '2026-03-01 11:10'),
  (104, 3,   -12.00, 'EUR', 'refunded', TIMESTAMP '2026-03-01 12:00', TIMESTAMP '2026-03-01 12:05'),
  (105, 9,    30.00, 'US',  'paid',     TIMESTAMP '2026-03-01 13:00', TIMESTAMP '2026-03-01 19:30'),
  (105, 9,    30.00, 'US',  'paid',     TIMESTAMP '2026-03-01 13:00', TIMESTAMP '2026-03-01 19:30'),
  (106, 1,    55.00, 'USD', 'shipped',  TIMESTAMP '2026-03-01 14:00', TIMESTAMP '2026-03-01 14:30'),
  (107, 2,    70.00, 'GBP', 'pending',  TIMESTAMP '2026-03-01 15:00', TIMESTAMP '2026-03-01 15:40')
) t(order_id, customer_id, amount, currency, status, order_ts, loaded_at);
CREATE TABLE payments_ledger AS SELECT * FROM (VALUES
  (101, 25.00), (102, 40.00), (103, 15.00), (104, -12.00), (105, 30.00), (106, 50.00), (107, 70.00)
) t(order_id, amount);
```

### Example 1: one scorecard for five dimensions

```sql
WITH m AS (
  SELECT
    COUNT(*)                                                          AS n_rows,
    COUNT(*) FILTER (WHERE customer_id IS NULL)                       AS null_customer,
    COUNT(*) - COUNT(DISTINCT order_id)                               AS duplicate_ids,
    COUNT(*) FILTER (WHERE currency NOT IN ('USD','GBP','EUR')
                        OR status NOT IN ('pending','paid','shipped','refunded')) AS invalid_domain,
    COUNT(*) FILTER (WHERE customer_id IS NOT NULL
                       AND customer_id NOT IN (SELECT customer_id FROM customers)) AS orphan_fk,
    COUNT(*) FILTER (WHERE loaded_at - order_ts > INTERVAL 1 HOUR)    AS late_rows
  FROM orders
)
SELECT 'completeness' AS dimension, 'customer_id not null' AS rule,
       null_customer AS failing, n_rows AS checked, ROUND(1 - null_customer / n_rows, 3) AS score FROM m
UNION ALL SELECT 'uniqueness', 'order_id unique', duplicate_ids, n_rows, ROUND(1 - duplicate_ids / n_rows, 3) FROM m
UNION ALL SELECT 'validity', 'currency and status in domain', invalid_domain, n_rows, ROUND(1 - invalid_domain / n_rows, 3) FROM m
UNION ALL SELECT 'consistency', 'customer_id exists in customers', orphan_fk, n_rows, ROUND(1 - orphan_fk / n_rows, 3) FROM m
UNION ALL SELECT 'timeliness', 'loaded within 1 hour of event', late_rows, n_rows, ROUND(1 - late_rows / n_rows, 3) FROM m
ORDER BY dimension;
```

| dimension | rule | failing | checked | score |
| :--- | :--- | ---: | ---: | ---: |
| completeness | customer_id not null | 1 | 8 | 0.875 |
| consistency | customer_id exists in customers | 2 | 8 | 0.75 |
| timeliness | loaded within 1 hour of event | 2 | 8 | 0.75 |
| uniqueness | order_id unique | 1 | 8 | 0.875 |
| validity | currency and status in domain | 2 | 8 | 0.75 |

Read the failures together, not one at a time.
Order 105 appears twice, so it fails uniqueness once and then fails consistency (customer 9 does not exist), validity (`'US'` is a country, not a currency) and timeliness (loaded six and a half hours late) twice each.
One upstream defect, a late duplicate replay from a misconfigured source, shows up as seven failing units across four dimensions.
Two lessons follow: deduplicate or count distinct keys before scoring the other dimensions, and expect correlated failures to point at one root cause.

Note what the scorecard does not flag.
Order 104 has a negative amount, which a naive `amount >= 0` validity rule would reject; it is a refund, and the correct rule is conditional (`amount < 0` only when `status = 'refunded'`).
Validity rules encode business semantics, so they belong to whoever owns those semantics.

### Example 2: accuracy needs a reference

None of the single-table rules can tell you that order 106 is wrong.
Accuracy needs the system of record:

```sql
SELECT o.order_id, o.amount AS warehouse_amount, p.amount AS ledger_amount,
       o.amount = p.amount AS accurate
FROM (SELECT DISTINCT order_id, amount FROM orders) o
JOIN payments_ledger p USING (order_id)
WHERE o.amount <> p.amount
ORDER BY o.order_id;
```

| order_id | warehouse_amount | ledger_amount | accurate |
| ---: | ---: | ---: | :--- |
| 106 | 55.00 | 50.00 | false |

```sql
SELECT COUNT(*) FILTER (WHERE o.amount = p.amount) AS matching,
       COUNT(*) AS compared,
       ROUND(COUNT(*) FILTER (WHERE o.amount = p.amount) / COUNT(*), 3) AS accuracy
FROM (SELECT DISTINCT order_id, amount FROM orders) o
JOIN payments_ledger p USING (order_id);
```

| matching | compared | accuracy |
| ---: | ---: | ---: |
| 6 | 7 | 0.857 |

The denominator is now 7 distinct orders, not 8 rows, because accuracy is a property of the business entity.
Order 106 is valid, complete, unique, consistent and timely, and still wrong by 5.00; perhaps a discount was applied after the order event.
This is why accuracy and reconciliation checks against a system of record catch defects that a suite of column tests never will.

### Example 3: prioritizing checks for one asset

Suppose the `orders` table feeds three consumers: customer invoicing, a daily revenue dashboard, and a churn model retrained weekly.
A reasoned prioritization, scoring cost of a missed defect from 1 (annoyance) to 5 (customer or regulatory harm):

| Candidate check | Dimension | Consumer hurt most | Cost if missed | Decision |
| :--- | :--- | :--- | ---: | :--- |
| `order_id` unique per batch | uniqueness | invoicing (double charge) | 5 | blocking |
| amount equals ledger, daily aggregate | accuracy | invoicing, finance | 5 | blocking |
| currency in ISO 4217 list | validity | revenue dashboard | 4 | blocking |
| `customer_id` exists in customers | consistency | churn model, dashboard | 3 | warning, quarantine rows |
| partition loaded by 06:00 | timeliness | revenue dashboard | 3 | page during business hours |
| `status` in known set | validity | dashboard | 2 | warning |

The two top checks differ sharply in cost to run: uniqueness is a cheap single-table scan, while the ledger reconciliation needs a second system, so priority follows the cost of a missed defect, not the cost of the check.
Cheap checks are worth having, but the budget goes first to the checks that protect money and customers.
Blocking versus warning is developed in [Data Testing Strategies](02-Data-Testing-Strategies.md).

## Pitfalls

- Measuring only what is easy (nulls, types) and calling the data "high quality" while accuracy and consistency are never checked.
- Scoring on rows when the business question is about entities or money, so duplicates and small-value errors distort the score.
- Writing validity rules without the domain owner, which encodes wrong semantics such as rejecting legitimate negative refunds.
- Treating every dimension failure as independent and opening five tickets for one upstream defect.
- Running checks over all history instead of the new partition, so a 100 percent failure today shows up as a 0.1 percent dip.
- Defining timeliness from processing time when the consumer cares about event time, or the reverse.
- Setting thresholds at 100 percent for third-party data that is known to be imperfect, which trains everyone to ignore the alert.
- Publishing a single blended "quality score" for a table, which hides which dimension failed and who should fix it.

## Interview questions

> [!question]- dq-dims-six | Name the six common data quality dimensions and give a one-line check for each.
> Completeness: required columns are not null and expected partitions exist.
> Uniqueness: the business key has no duplicates.
> Validity: values conform to type, format, range and domain.
> Consistency: values agree with other attributes and other datasets, for example foreign keys resolve.
> Timeliness: data lands within its freshness deadline.
> Accuracy: values match a trusted reference such as a system of record.

> [!question]- dq-dims-valid-vs-accurate | A column holds 'USD' for an order the customer paid in euros. Which dimension failed?
> Accuracy, not validity.
> 'USD' is a valid member of the currency domain, but it does not match reality.
> Validity checks the value against a rule; accuracy checks it against the world.

> [!question]- dq-dims-accuracy-cost | Why is accuracy the most expensive dimension to measure?
> It needs ground truth from outside the dataset: a system of record, a manual audit sample or a physical check.
> Single-table rules cannot detect a value that is well-formed but wrong.
> Teams therefore measure it on samples or on aggregates reconciled against the source.

> [!question]- dq-dims-denominator | Why does the denominator of a quality score matter?
> The same defects give different scores on rows, distinct entities or money.
> A duplicated row inflates row-level failure counts on every other dimension.
> Pick the unit that matches the consumer's question, for example revenue-weighted accuracy for finance.

> [!question]- dq-dims-correlated | One late replay duplicates a batch of orders from an unknown customer with a malformed currency. How should the failures be handled?
> Treat them as one incident with one root cause, not four separate tickets.
> Deduplicate or score on distinct keys first, then look at what remains.
> Correlated failures across dimensions usually point to one upstream event.

> [!question]- dq-dims-complete-vs-timely | Can data be complete but not timely?
> Yes.
> A partition that arrives fully at 11:00 is complete but useless for a 09:00 report.
> Timeliness is relative to the consumer's deadline, completeness to the expected population.

> [!question]- dq-dims-prioritize | You can only afford five checks on a billing table. How do you choose them?
> Rank candidate checks by the cost of a missed defect to the most harmed consumer, times its likelihood.
> For billing that puts key uniqueness and accuracy against the ledger first, because they cause double or wrong charges.
> Cheap generic column tests come last.

> [!question]- dq-dims-who-pays | Why does bad data persist even though it is cheap to fix at the source?
> The producer who causes the defect rarely bears its cost.
> Consumers downstream absorb wrong decisions and rework.
> Contracts, ownership and checks at the producer boundary move the cost back to where the fix is cheapest.

> [!question]- dq-dims-iso25012 | How does ISO/IEC 25012 differ from the six DAMA dimensions?
> ISO/IEC 25012 defines 15 characteristics across two points of view: 5 purely inherent, 3 purely system-dependent and 7 that are both.
> It adds inherent properties such as credibility, and system-dependent ones such as availability, portability and recoverability that depend on the serving system.
> The DAMA six are a subset focused on what a pipeline can test.

## Further reading

- DAMA UK Working Group, "The Six Primary Dimensions for Data Quality Assessment" (2013) - the source of the six-dimension vocabulary.
- [ISO/IEC 25012 overview](https://iso25000.com/en/iso-25000-standards/iso-25012) - the 15-characteristic data quality model.
- Richard Wang and Diane Strong, "Beyond Accuracy: What Data Quality Means to Data Consumers", Journal of Management Information Systems 12(4), 1996.
- DAMA International, DAMA-DMBOK, 2nd edition, chapter 13 (Data Quality).
- [Data Testing Strategies](02-Data-Testing-Strategies.md) - where these checks run and how they fail a pipeline.
- [Data Observability](05-Data-Observability.md) - monitoring the same dimensions continuously instead of with fixed rules.

## Related in the library

- [The-Quant-Prep: Market and Reference Data Platform](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/03-Market-and-Reference-Data-Platform.md) - applied in finance: market-data cleaning tiers, robust statistics and a worked quote-cleaning example.
- [The-Data-Scientist: Data Cleaning Workflow](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/04-Data-Cleaning-Workflow.md) - the analyst-side cleaning workflow in pandas; this note covers measuring quality in pipelines.
- [The-Data-Scientist: Data Types, Measurement and Data Quality](https://github.com/shreejitverma/The-Data-Scientist/blob/main/01-Foundations-and-Workflow/04-Data-Types-Measurement-and-Data-Quality.md) - levels of measurement and data quality from the analyst's side.
