---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [dimensional-modeling]
est_hours: 2.5
aliases: [Conformed dimension, Role-playing dimension, Junk dimension, Degenerate dimension, Mini-dimension, Bridge table, Inferred member]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 2 and case-study chapters, Kimball Group - Dimensional Modeling Techniques https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/, Kimball Group - Design Tip 142 Building Bridges https://www.kimballgroup.com/2012/02/design-tip-142-building-bridges/, Examples executed on DuckDB v2.0.1]
---

# Dimension Design Patterns

## TL;DR

- Conformed dimensions are identical (same keys, same attribute values) wherever they are used, which is what makes numbers from different fact tables comparable.
- Role-playing dimensions reuse one physical dimension under several meanings (order date, ship date) through views; junk dimensions collect low-cardinality flags; degenerate dimensions keep document numbers on the fact; mini-dimensions split fast-changing attributes off a large dimension.
- Bridge tables resolve many-to-many relationships between a fact and a dimension, and a weighting factor per group that sums to 1 prevents double counting when you need allocated totals.
- A date dimension is generated once, covers every date the facts will use, and holds calendar, fiscal and holiday logic so no report re-derives it; time of day is a separate small dimension.
- Every dimension needs an unknown member for missing keys, and late-arriving dimension members are inserted as inferred rows that the real record overwrites when it arrives.

## Learning objectives

- Use conformed, role-playing, junk, degenerate and mini dimensions, and say which problem each solves.
- Model many-to-many relationships with bridge tables and weighting factors.
- Build a date dimension and a time-of-day dimension.
- Handle late-arriving and unknown dimension members.

## Core concepts

### Conformed dimensions

A dimension is conformed when every fact table that uses it sees the same keys, attribute names and attribute values.
Without conformance, the sales team's `region` and the support team's `region` group stores differently, and "revenue per support ticket by region" is meaningless.
Conformance is what lets you drill across two fact tables: query each separately at the shared grain, then join the results on the conformed attributes.
A shrunken conformed dimension (a month dimension that is an exact rollup of the date dimension, or a brand dimension rolled up from product) is still conformed, because its attribute values are a subset of the base dimension's.
Conformance is a governance commitment more than a table, and planning it across the enterprise with a bus matrix is covered in [Enterprise Data Warehouse Design](07-Enterprise-Data-Warehouse-Design.md); entity resolution that produces one customer from many sources belongs to [Master and Reference Data Management](../14-Governance-and-Security/07-Master-and-Reference-Data-Management.md).

### Role-playing dimensions

One business process often references the same dimension several times: an order has an order date, a requested date and a ship date.
Building three date tables triples maintenance and invites drift, so the warehouse keeps one physical `dim_date` and exposes it through views with role-specific column names (`order_date`, `ship_date`).
The renamed columns matter: a BI tool that sees two columns called `full_date` cannot tell the roles apart.
Accumulating snapshots, with one date key per milestone, are the heaviest users of this pattern.

### Junk dimensions

Transactions carry several low-cardinality flags and codes: payment type, gift flag, channel, rush shipping.
Putting each on the fact as text widens every fact row; giving each its own dimension adds many tiny tables and foreign keys.
A junk dimension combines them into one table with a row per combination, so the fact carries one small key.
The table size is the product of the cardinalities, here $2 \times 3 \times 2 = 12$ rows, so it is usually pre-built as a full cross join when that product is small, or populated with combinations as they are first seen when it would be large.

### Degenerate dimensions

An invoice number, order number or POS transaction id identifies the parent document of a line-grain fact but has no attributes once the header facts have been distributed to the lines.
It stays on the fact table as a plain column, with no dimension table, and supports grouping lines back into documents, as shown in [Dimensional Modeling](03-Dimensional-Modeling.md).

### Mini-dimensions

Some customer attributes change often (age band, income band, credit score band, loyalty segment) while the customer dimension has tens of millions of rows.
Tracking those changes with Type 2 history on the main dimension would add a full customer row on every band change, so the dimension grows quickly.
A mini-dimension holds one row per combination of the banded attributes, and the fact carries both the customer key and the mini-dimension key current at the event.
History of the volatile attributes is then recorded on the fact itself, and the main dimension stays stable.
The price is banding: the mini-dimension needs discrete values, so a raw score becomes a band, and the "current band" for a customer needs either a foreign key to the mini-dimension on the customer row (Kimball's Type 5) or a lookup of the latest fact.
[Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md) places this as Type 4.

### Bridge tables for many-to-many

Some relationships between a fact and a dimension are many-to-many at the fact's grain: a joint bank account has several holders, a hospital visit has several diagnoses, a sale can be credited to several sales reps.
Putting a holder key on the account fact is impossible, and joining through a plain associative table repeats the fact once per holder.
A bridge table sits between the fact and the dimension with one row per (group, member), plus an optional weighting factor:

```mermaid
erDiagram
    FACT_ACCOUNT_MONTH }o--|| DIM_ACCOUNT : "account_key"
    DIM_ACCOUNT ||--|{ BRIDGE_ACCOUNT_CUSTOMER : "account_key"
    DIM_CUSTOMER ||--o{ BRIDGE_ACCOUNT_CUSTOMER : "customer_key"
    BRIDGE_ACCOUNT_CUSTOMER {
        int account_key
        int customer_key
        decimal weighting_factor
    }
```

Two kinds of answer come out of a bridge, and both are legitimate:

- **Impact reports** ignore the weight and ask "how much interest was paid on accounts that Pune customers hold"; the total over all cities exceeds the company total by design, because a joint account counts for each holder.
- **Allocated reports** multiply by the weight and divide the fact among members; the weights for each group sum to 1, so the grand total reconciles exactly.

Kimball Design Tip 142 discusses both, and the test that weights sum to 1 per group belongs in every load.
When the many-to-many is between dimension members rather than fact and dimension (a parent-child organisation hierarchy), the same idea becomes a hierarchy bridge with one row per ancestor-descendant pair; building it with a recursive CTE is shown in [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md).

### Date and time-of-day dimensions

Every fact has at least one date, and calendar logic is surprisingly rich: fiscal periods, holidays by country, week numbering, trading days, "same day last year".
A date dimension computes it once, as a generated table with one row per day over the whole range facts can use, typically a few decades, which is still only about 365 rows per year.
Integer keys in `YYYYMMDD` form are a common, readable convention that also prunes well when the fact is partitioned by the key.

Time of day is a separate dimension, not part of the date dimension, because combining them multiplies the row count: one row per minute of a day is 1,440 rows, while one row per minute for 30 years would be about 15.8 million.
The time-of-day dimension holds day parts, shifts and business-hour flags; the exact event timestamp stays on the fact for precise duration arithmetic.

### Unknown, not applicable and inferred members

Fact loads meet three kinds of missing dimension data, and each gets a reserved row rather than a NULL foreign key:

| Situation | Example | Handling |
| :--- | :--- | :--- |
| Key is missing or invalid in the source | Anonymous sale with no customer, NULL product code | Point to a fixed unknown member, conventionally key -1 or 0 |
| Dimension does not apply | Ship date on an unshipped order | A "not applicable" member, distinct from unknown when the business cares |
| Key is valid but the dimension has not seen it yet | Sale for a product created minutes ago, master data feed lags | Insert an inferred member with the natural key and placeholder attributes, flagged as inferred |

```mermaid
stateDiagram-v2
    [*] --> Inferred: fact arrives with unseen natural key
    Inferred --> Complete: dimension record arrives, overwrite attributes in place
    Complete --> Versioned: later changes follow the SCD policy
```

The inferred row gets a real surrogate key, so the fact keeps that key forever and needs no update when the dimension catches up.
When the real record arrives, the inferred row is overwritten in place, even for attributes that are otherwise tracked with Type 2 history, because the placeholder values were never true.
Pipeline mechanics for late data (detection, lookback windows) live in [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1).

### Example 1: generate a date dimension with a fiscal calendar

The fiscal year runs from 1 April and is named by the calendar year in which it ends.

```sql
CREATE TABLE dim_date AS
SELECT CAST(strftime(d, '%Y%m%d') AS INT)        AS date_key,
       d::DATE                                    AS full_date,
       year(d)                                    AS calendar_year,
       quarter(d)                                 AS calendar_quarter,
       strftime(d, '%B')                          AS month_name,
       dayname(d)                                 AS day_name,
       isodow(d) IN (6, 7)                        AS is_weekend,
       CASE WHEN month(d) >= 4 THEN year(d) + 1 ELSE year(d) END AS fiscal_year,
       ((month(d) + 8) % 12) // 3 + 1             AS fiscal_quarter,
       d::DATE IN (DATE '2026-01-26', DATE '2026-08-15', DATE '2026-10-02') AS is_holiday
FROM range(DATE '2025-01-01', DATE '2028-01-01', INTERVAL 1 DAY) r(d);
INSERT INTO dim_date VALUES (-1, NULL, NULL, NULL, 'Unknown', 'Unknown', NULL, NULL, NULL, NULL);

SELECT COUNT(*) AS rows, MIN(full_date) AS first_day, MAX(full_date) AS last_day
FROM dim_date WHERE date_key > 0;

SELECT date_key, full_date, month_name, day_name, is_weekend, fiscal_year, fiscal_quarter, is_holiday
FROM dim_date
WHERE full_date IN (DATE '2026-03-31', DATE '2026-04-01', DATE '2026-08-15') OR date_key = -1
ORDER BY date_key;
```

| rows | first_day | last_day |
| ---: | :--- | :--- |
| 1095 | 2025-01-01 | 2027-12-31 |

| date_key | full_date | month_name | day_name | is_weekend | fiscal_year | fiscal_quarter | is_holiday |
| ---: | :--- | :--- | :--- | :--- | ---: | ---: | :--- |
| -1 | NULL | Unknown | Unknown | NULL | NULL | NULL | NULL |
| 20260331 | 2026-03-31 | March | Tuesday | false | 2026 | 4 | false |
| 20260401 | 2026-04-01 | April | Wednesday | false | 2027 | 1 | false |
| 20260815 | 2026-08-15 | August | Saturday | true | 2027 | 2 | true |

The fiscal boundary between 31 March and 1 April is computed once, and every report that groups by `fiscal_quarter` agrees.
In production the holiday list comes from a maintained reference table per country rather than a literal list.

### Example 2: a time-of-day dimension

```sql
CREATE TABLE dim_time_of_day AS
SELECT m AS time_key, make_time(m // 60, m % 60, 0) AS time_of_day,
       m // 60 AS hour_of_day,
       CASE WHEN m // 60 BETWEEN 6 AND 11 THEN 'Morning'
            WHEN m // 60 BETWEEN 12 AND 17 THEN 'Afternoon'
            WHEN m // 60 BETWEEN 18 AND 22 THEN 'Evening'
            ELSE 'Night' END AS day_part
FROM range(1440) r(m);

SELECT day_part, COUNT(*) AS minutes, MIN(time_of_day) AS starts_at
FROM dim_time_of_day GROUP BY ALL ORDER BY starts_at;
```

| day_part | minutes | starts_at |
| :--- | ---: | :--- |
| Night | 420 | 00:00:00 |
| Morning | 360 | 06:00:00 |
| Afternoon | 360 | 12:00:00 |
| Evening | 300 | 18:00:00 |

The 1,440 rows cover every minute; night spans 23:00 to 05:59, so it has 420 minutes, which is why day parts belong in a table rather than in `CASE` expressions scattered across reports.

### Example 3: role-playing dates through views

```sql
CREATE VIEW dim_order_date AS
SELECT date_key AS order_date_key, full_date AS order_date, day_name AS order_day_name FROM dim_date;
CREATE VIEW dim_ship_date AS
SELECT date_key AS ship_date_key, full_date AS ship_date, day_name AS ship_day_name,
       is_holiday AS ship_is_holiday FROM dim_date;

CREATE TABLE fact_orders AS SELECT * FROM (VALUES
  ('O1', 20260813, 20260815, 3, 'N', 'card', 'web',   80.00),
  ('O2', 20260813, 20260814, 1, 'Y', 'card', 'store', 40.00),
  ('O3', 20260814, -1,       1, 'N', 'cash', 'store', 15.00)
) t(order_number, order_date_key, ship_date_key, units, is_gift, payment_type, channel, order_amount);

SELECT f.order_number, od.order_date, od.order_day_name, sd.ship_date, sd.ship_day_name, sd.ship_is_holiday
FROM fact_orders f
JOIN dim_order_date od ON f.order_date_key = od.order_date_key
JOIN dim_ship_date  sd ON f.ship_date_key  = sd.ship_date_key
ORDER BY f.order_number;
```

| order_number | order_date | order_day_name | ship_date | ship_day_name | ship_is_holiday |
| :--- | :--- | :--- | :--- | :--- | :--- |
| O1 | 2026-08-13 | Thursday | 2026-08-15 | Saturday | true |
| O2 | 2026-08-13 | Thursday | 2026-08-14 | Friday | false |
| O3 | 2026-08-14 | Friday | NULL | Unknown | NULL |

One physical table plays two roles, and the unshipped order O3 joins to the `-1` member instead of disappearing from an inner join.
`order_number` is a degenerate dimension on the same fact.

### Example 4: a junk dimension for flags

```sql
CREATE TABLE dim_order_profile AS
SELECT ROW_NUMBER() OVER (ORDER BY g.is_gift, p.payment_type, c.channel) AS order_profile_key,
       g.is_gift, p.payment_type, c.channel
FROM (VALUES ('N'), ('Y')) g(is_gift)
CROSS JOIN (VALUES ('card'), ('cash'), ('wallet')) p(payment_type)
CROSS JOIN (VALUES ('store'), ('web')) c(channel);

SELECT COUNT(*) AS junk_rows FROM dim_order_profile;

SELECT f.order_number, j.order_profile_key, j.is_gift, j.payment_type, j.channel
FROM fact_orders f JOIN dim_order_profile j USING (is_gift, payment_type, channel)
ORDER BY f.order_number;
```

| junk_rows |
| ---: |
| 12 |

| order_number | order_profile_key | is_gift | payment_type | channel |
| :--- | ---: | :--- | :--- | :--- |
| O1 | 2 | N | card | web |
| O2 | 7 | Y | card | store |
| O3 | 3 | N | cash | store |

The fact load replaces three text columns with `order_profile_key`, and analysts filter on readable attributes in one small table.

### Example 5: a mini-dimension for volatile customer bands

```sql
CREATE TABLE dim_customer_demographics AS
SELECT ROW_NUMBER() OVER (ORDER BY a.age_band, i.income_band) AS demographics_key, a.age_band, i.income_band
FROM (VALUES ('18-24'), ('25-34'), ('35-49'), ('50+')) a(age_band)
CROSS JOIN (VALUES ('<30k'), ('30-60k'), ('60k+')) i(income_band);

CREATE TABLE fact_sales AS SELECT * FROM (VALUES
  ('T1', DATE '2025-06-01', 1, 4, 30.00),
  ('T2', DATE '2026-02-01', 1, 5, 50.00),
  ('T3', DATE '2026-02-03', 2, 9, 70.00)
) t(transaction_id, sale_date, customer_key, demographics_key, amount);

SELECT f.transaction_id, f.sale_date, f.customer_key, m.age_band, m.income_band, f.amount
FROM fact_sales f JOIN dim_customer_demographics m USING (demographics_key)
ORDER BY f.transaction_id;
```

| transaction_id | sale_date | customer_key | age_band | income_band | amount |
| :--- | :--- | ---: | :--- | :--- | ---: |
| T1 | 2025-06-01 | 1 | 25-34 | 30-60k | 30.00 |
| T2 | 2026-02-01 | 1 | 25-34 | 60k+ | 50.00 |
| T3 | 2026-02-03 | 2 | 35-49 | <30k | 70.00 |

Customer 1 moved income band between T1 and T2, and the history is on the facts while `customer_key` stays 1.
The mini-dimension has 12 rows however many customers there are.

### Example 6: a bridge with a weighting factor

Account 1 is held jointly by Asha and Ravi in Pune; account 2 by Ben in Boston.

```sql
CREATE TABLE dim_customer AS SELECT * FROM (VALUES
  (1, 'Asha', 'Pune'), (2, 'Ravi', 'Pune'), (3, 'Ben', 'Boston')
) t(customer_key, customer_name, city);
CREATE TABLE bridge_account_customer AS SELECT * FROM (VALUES
  (1, 1, 0.5), (1, 2, 0.5),
  (2, 3, 1.0)
) t(account_key, customer_key, weighting_factor);
CREATE TABLE fact_account_month AS SELECT * FROM (VALUES
  (1, 202603, 1000.00), (2, 202603, 400.00)
) t(account_key, month_key, interest_paid);

SELECT c.city,
       SUM(f.interest_paid) AS unweighted_impact,
       SUM(f.interest_paid * b.weighting_factor) AS weighted_allocation
FROM fact_account_month f
JOIN bridge_account_customer b USING (account_key)
JOIN dim_customer c USING (customer_key)
GROUP BY ALL ORDER BY c.city;
```

| city | unweighted_impact | weighted_allocation |
| :--- | ---: | ---: |
| Boston | 400.00 | 400.000 |
| Pune | 2000.00 | 1000.000 |

The true total interest is 1400.00.
The unweighted column sums to 2400.00 because account 1 was counted once per holder, which is right for "interest on accounts that Pune customers hold" only if nobody adds the rows up.
The weighted column reconciles to 1400.00.
The integrity test `SELECT account_key FROM bridge_account_customer GROUP BY ALL HAVING ABS(SUM(weighting_factor) - 1) > 1e-9` returns no rows here and must return none after every load.

### Example 7: inferred and unknown members during a fact load

```sql
CREATE TABLE dim_product (product_key INT, product_id VARCHAR, product_name VARCHAR, category VARCHAR, is_inferred BOOLEAN);
INSERT INTO dim_product VALUES (-1, 'UNKNOWN', 'Unknown', 'Unknown', FALSE), (1, 'P1', 'Kettle', 'Kitchen', FALSE);
CREATE SEQUENCE product_key_seq START 2;
CREATE TABLE stg_sales AS SELECT * FROM (VALUES
  ('T1', 'P1', 30.00), ('T2', 'P9', 45.00), ('T3', NULL, 10.00)
) t(transaction_id, product_id, amount);

-- 1. insert inferred members for natural keys the dimension has not seen
INSERT INTO dim_product
SELECT nextval('product_key_seq'), s.product_id, 'Pending: ' || s.product_id, 'Pending', TRUE
FROM (SELECT DISTINCT product_id FROM stg_sales WHERE product_id IS NOT NULL) s
WHERE NOT EXISTS (SELECT 1 FROM dim_product d WHERE d.product_id = s.product_id);

-- 2. load facts; a missing natural key maps to the unknown member
CREATE TABLE fact_sales_load AS
SELECT s.transaction_id, COALESCE(d.product_key, -1) AS product_key, s.amount
FROM stg_sales s LEFT JOIN dim_product d ON d.product_id = s.product_id;

SELECT f.transaction_id, f.product_key, d.product_name, d.category, d.is_inferred
FROM fact_sales_load f JOIN dim_product d USING (product_key) ORDER BY f.transaction_id;
```

| transaction_id | product_key | product_name | category | is_inferred |
| :--- | ---: | :--- | :--- | :--- |
| T1 | 1 | Kettle | Kitchen | false |
| T2 | 2 | Pending: P9 | Pending | true |
| T3 | -1 | Unknown | Unknown | false |

When the product master record for P9 arrives, the inferred row is completed in place and the fact needs no change:

```sql
UPDATE dim_product SET product_name = 'Blender', category = 'Kitchen', is_inferred = FALSE
WHERE product_id = 'P9' AND is_inferred;

SELECT d.category, SUM(f.amount) AS revenue
FROM fact_sales_load f JOIN dim_product d USING (product_key) GROUP BY ALL ORDER BY d.category;
```

| category | revenue |
| :--- | ---: |
| Kitchen | 75.00 |
| Unknown | 10.00 |

All 85.00 of revenue is present at every step: no fact row was dropped while the dimension lagged, and only the genuinely unidentifiable T3 remains unknown.

## Pitfalls

- Building separate physical date tables per role, which drift apart; use one table and role views with renamed columns.
- Letting two teams build their own "customer" dimension with different keys or attribute values, which silently breaks drill-across.
- Joining facts through a many-to-many bridge and summing without weights in a report that is then totalled.
- Not testing that bridge weights sum to 1 per group after every load.
- Using NULL foreign keys for unknown values, so inner joins drop facts and outer joins scatter NULL groups across reports.
- Treating an inferred member's placeholder values as a Type 2 version, which leaves a "Pending" version in history forever.
- Storing timestamps only as date keys, losing the precision needed for durations, or combining date and time into one dimension with millions of rows.
- Making a junk dimension of unrelated high-cardinality attributes, which explodes the combination count.
- Hard-coding fiscal and holiday logic in report SQL instead of the date dimension.

## Interview questions

> [!question]- model-dimpat-conformed | What makes a dimension conformed and why does it matter?
> It has the same keys, attribute names and attribute values in every fact table that uses it, or is an exact rollup of one that does.
> Only then can results from different fact tables be compared or combined in a drill-across query.

> [!question]- model-dimpat-role-playing | How do you model order date and ship date on one fact?
> One physical date dimension exposed through two views with role-specific column names, and two date keys on the fact.
> Separate physical tables would drift, and identical column names would confuse BI tools.

> [!question]- model-dimpat-junk | When would you build a junk dimension?
> When a fact has several low-cardinality flags and codes with no natural home.
> Combining them into one table keyed by combination keeps the fact narrow and avoids many tiny dimensions.

> [!question]- model-dimpat-mini | Why split age band and income band into a mini-dimension?
> They change often, and Type 2 tracking on a huge customer dimension would add a full row per change.
> The mini-dimension holds one row per band combination and the fact records which combination was current at each event.

> [!question]- model-dimpat-bridge-weight | A joint account appears once per holder in a bridge. How do you get both impact and allocated totals?
> Sum without the weighting factor for impact ("interest on accounts these customers hold"), which double counts by design.
> Multiply by a per-member weight that sums to 1 per account for allocated totals that reconcile to the fact.

> [!question]- model-dimpat-date-dim | Why generate a date dimension instead of using date functions in queries?
> Fiscal periods, holidays and other calendar rules are computed once, consistently, and are filterable like any attribute.
> It is tiny, about 365 rows per year, so there is no cost to precomputing decades.

> [!question]- model-dimpat-time-separate | Why is time of day a separate dimension from date?
> Combining them at minute grain multiplies rows by 1,440 per day, while separately they are tiny.
> The exact timestamp stays on the fact for duration arithmetic.

> [!question]- model-dimpat-inferred | A fact arrives for a product the dimension has not seen. What do you do?
> Insert an inferred member with the natural key, a new surrogate key and placeholder attributes flagged as inferred, and load the fact against it.
> When the real record arrives, overwrite the inferred row in place, because the placeholders were never true history.

> [!question]- model-dimpat-unknown-vs-inferred | What is the difference between an unknown member and an inferred member?
> An unknown member is one fixed row for facts whose key is missing or invalid, so the true member can never be identified.
> An inferred member is a real, per-key row created early for a valid key that the dimension has not received yet.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 2 - the techniques overview defining every pattern here, each then applied in the industry case-study chapters.
- Kimball Group, [Dimensional Modeling Techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/) - one-paragraph definitions of every pattern here.
- Kimball Group, [Design Tip 142: Building Bridges](https://www.kimballgroup.com/2012/02/design-tip-142-building-bridges/) - weighting factors and impact versus allocated reporting.
- [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) - building hierarchy bridges.
