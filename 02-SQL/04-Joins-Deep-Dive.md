---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [relational-model-and-sql-basics, nulls-and-three-valued-logic]
est_hours: 3
aliases: [SQL joins, Semi join, Anti join, ASOF join, LATERAL join, Join fan-out]
sources: [DuckDB documentation - FROM and JOIN clauses https://duckdb.org/docs/stable/sql/query_syntax/from, PostgreSQL documentation - Table Expressions https://www.postgresql.org/docs/current/queries-table-expressions.html, Snowflake documentation - ASOF JOIN https://docs.snowflake.com/en/sql-reference/constructs/asof-join, MySQL 8.0 Reference Manual - Lateral Derived Tables https://dev.mysql.com/doc/refman/8.0/en/lateral-derived-tables.html, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 2, Examples executed on DuckDB v2.0.1]
---

# Joins Deep Dive

## TL;DR

- An inner equi-join returns $\sum_k n_L(k) \cdot n_R(k)$ rows, so the row count is predictable from key multiplicities before you run anything; outer joins add the unmatched rows on the preserved side.
- Fan-out is the most common silent bug in analytics SQL: joining one parent to two independent child tables multiplies rows, and every `SUM` and `COUNT` over the result is inflated.
- In an outer join, a filter on the optional side belongs in `ON`; putting it in `WHERE` discards the `NULL`-extended rows and turns the join back into an inner join.
- Semi joins (`EXISTS`) and anti joins (`NOT EXISTS`) answer "has a match" and "has no match" without duplicating the left side; `NOT IN` against a nullable column returns nothing.
- `NULL` keys never match under `=`; use `IS NOT DISTINCT FROM` when `NULL` should match `NULL`.
- Range, ASOF and `LATERAL` joins cover validity intervals, point-in-time lookups and "top N per row" without self-join gymnastics.

## Learning objectives

- Use inner, left, right, full, cross, semi and anti joins and predict their row counts.
- Explain join fan-out and how many-to-many joins inflate aggregates.
- Distinguish `ON`-clause from `WHERE`-clause filtering in outer joins.
- Use self-joins, non-equi joins, range joins, ASOF joins and `LATERAL` joins.

## Core concepts

### A join is a filtered cross product

Logically, `A JOIN B ON p` is the cross product $A \times B$ filtered by the predicate `p`.
No engine executes it that way, but the definition answers every row-count question: each pair of rows that satisfies `p` produces one output row.
Outer joins then add back rows from the preserved side that matched nothing, padding the other side with `NULL`.
The physical algorithms (nested loop, hash and sort-merge) live in [Query Plans and Optimization](12-Query-Plans-and-Optimization.md), and distributed broadcast and shuffle joins in [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md); this note is about semantics.
The basic join syntax is assumed; the TDE notes linked at the end introduce it.

| Join | Output |
| :--- | :--- |
| `INNER` | matching pairs |
| `LEFT` | matching pairs, plus each unmatched left row with `NULL`s on the right |
| `RIGHT` | matching pairs, plus each unmatched right row with `NULL`s on the left |
| `FULL` | matching pairs, plus unmatched rows from both sides |
| `CROSS` | every pair: $\lvert A \rvert \cdot \lvert B \rvert$ rows |
| Semi | each left row that has at least one match, once, left columns only |
| Anti | each left row that has no match, left columns only |

### Predicting row counts

For an equi-join on key $k$, let $n_L(k)$ and $n_R(k)$ be how many rows carry key $k$ on each side.

$$
\lvert L \bowtie R \rvert = \sum_k n_L(k) \cdot n_R(k)
$$

- If the right key is unique (a primary key, so $n_R(k) \le 1$), the inner join returns at most $\lvert L \rvert$ rows and a left join returns exactly $\lvert L \rvert$.
- If both sides repeat a key, that key contributes the product: 3 payments and 4 shipments for one order produce 12 rows.
- A left join returns the inner count plus the number of left rows with no match; a full join adds the unmatched right rows as well.

This is the reasoning interviewers want before any query runs, and it is also a cheap production check: assert that the row count after a lookup join equals the row count before it.
dbt's `relationships` and `unique` tests encode the same assumption; see [dbt Testing and Documentation](../11-Analytics-Engineering/04-dbt-Testing-and-Documentation.md).

### Fan-out and the chasm trap

```mermaid
flowchart LR
    O[orders: 1 row per order] --> J[JOIN payments and shipments on order_id]
    P[payments: N per order] --> J
    S[shipments: M per order] --> J
    J --> R[N x M rows per order]
    R --> A[SUM amount counts each order N x M times]
```

When one parent joins to two independent child tables, every child row of one table pairs with every child row of the other.
BI semantic layers call this the "chasm trap", and it inflates parent-level measures by $N \times M$.
`COUNT(DISTINCT order_id)` hides the symptom for counts but not for sums.
The fix is to aggregate each child to the parent's grain first, then join one-to-one (Example 2).
State the grain of every intermediate relation, and the bug becomes visible as a grain mismatch; [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md) builds on the same discipline.

### ON versus WHERE in outer joins

```mermaid
flowchart LR
    A[FROM: evaluate ON and pad unmatched rows with NULLs] --> B[WHERE: filter the padded result] --> C[GROUP BY and the rest]
```

For an inner join, a predicate in `ON` or in `WHERE` gives the same result.
For an outer join it does not, because `ON` runs while the join decides what matches and `WHERE` runs after the `NULL` padding:

- `LEFT JOIN o ON o.customer_id = c.customer_id AND o.amount >= 100` keeps every customer and attaches only large orders.
- `LEFT JOIN o ON o.customer_id = c.customer_id WHERE o.amount >= 100` attaches all orders, then the `WHERE` evaluates `NULL >= 100` as unknown for customers without orders and drops them.

The second form is an inner join in disguise, and optimizers rewrite it to one.
The rule: predicates on the optional side go in `ON`; predicates on the preserved side go in `WHERE`, unless you deliberately want to keep the row and just not match it.
`WHERE o.key IS NULL` after a left join is the one intended use of a `WHERE` on the optional side: it is the anti-join idiom.

### Semi and anti joins

"Customers who ordered" is a semi join: a filter on the left table by the existence of a match.
Writing it as an inner join plus `DISTINCT` duplicates and then de-duplicates the left side, and breaks if the left side legitimately has duplicate rows.
`WHERE EXISTS (...)` expresses it directly, and DuckDB also accepts `SEMI JOIN` and `ANTI JOIN`, as Spark SQL accepts `LEFT SEMI JOIN` and `LEFT ANTI JOIN`.
Engines plan `EXISTS` and `IN` subqueries as semi joins, so there is no performance reason to avoid them.

Anti joins have three spellings with different `NULL` behaviour:

| Spelling | Correct when the right column has `NULL`s |
| :--- | :--- |
| `WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k)` | yes |
| `LEFT JOIN r ON r.k = l.k WHERE r.k IS NULL` | yes, if the tested column is non-null for matched rows (use the key) |
| `WHERE l.k NOT IN (SELECT k FROM r)` | no: one `NULL` in `r.k` makes every comparison unknown, so it returns zero rows |

[NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md) derives the `NOT IN` result; [Subqueries and CTEs](05-Subqueries-and-CTEs.md) covers `EXISTS` versus `IN` in general.

### NULL keys

`NULL = NULL` is unknown, so rows with `NULL` join keys never match each other.
That is usually right (two unknown customers are not the same customer) but wrong for nullable composite keys such as `(country, region)` where `NULL` region means "national".
`a.k IS NOT DISTINCT FROM b.k` treats two `NULL`s as equal; MySQL spells it `<=>`.
A related production failure: a pipeline joining on a nullable natural key loses the `NULL`-key rows from an inner join and nobody notices, because the job succeeded.

### Self, non-equi and range joins

A self-join joins a table to itself under two aliases: pairs of customers in the same country, an employee and their manager, or each event and the next one.
For pairs, use `a.id < b.id` rather than `a.id <> b.id`, which would emit every pair twice (A, B and B, A).
Window functions such as `LAG` replace many "previous row" self-joins with a single sort; see [Window Functions](07-Window-Functions.md).

A non-equi join uses `<`, `BETWEEN` or other predicates instead of equality.
The classic data-engineering case is the range join against a validity interval: an order joined to the exchange rate, price, or slowly changing dimension row whose `[valid_from, valid_to)` contains the order date (Example 5).
Use half-open intervals, `>= valid_from AND < valid_to`, so a date on a boundary matches exactly one row; closed `BETWEEN` intervals double-count boundary days.
Range joins cannot use a plain hash join, so engines fall back to nested loops or specialised operators (DuckDB has an `IEJoin` operator for two inequality conditions); large ones are a common performance cliff.
Slowly changing dimensions and their validity intervals are covered in [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md).

### ASOF joins

An ASOF join matches each left row to the single right row with the nearest key at or before it, usually in time: each trade to the latest quote, each event to the feature value as of that moment.
It is the join behind point-in-time correct feature engineering, where using a later value would leak the future into training data.
With only equi and range joins, you would need a range join plus a window to keep the latest match, or a validity-interval table derived with `LEAD`.
DuckDB (`ASOF JOIN ... ON eq_keys AND left.ts >= right.ts`), Snowflake (`ASOF JOIN ... MATCH_CONDITION (...)`, generally available since 2024) and ClickHouse support it natively, and pandas offers `merge_asof`.
`ASOF LEFT JOIN` keeps left rows that have no earlier match.

### LATERAL joins

A normal subquery in `FROM` cannot reference columns of tables to its left.
`LATERAL` lifts that restriction: the subquery is evaluated per left row and can use its columns, which makes "top N orders per customer" or "call a table function per row" direct.
PostgreSQL, DuckDB, Snowflake and MySQL (8.0.14 and later) support `LATERAL`; SQL Server spells the same idea `CROSS APPLY` and `OUTER APPLY`.
`CROSS JOIN LATERAL` drops left rows whose subquery returns nothing; `LEFT JOIN LATERAL (...) ON true` keeps them.
Engines decorrelate simple lateral subqueries into joins, but a `LIMIT` inside often forces per-row execution, which is fine with an index on the inner key and slow without one; for large analytic tables a `ROW_NUMBER` window is usually cheaper.
Unnesting arrays with `UNNEST` is also a lateral join; [Strings, JSON and Semi-Structured Data](10-Strings-JSON-and-Semi-Structured-Data.md) covers it.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1) on these tables.
Customer 3 and 4 have no orders, order 104 references a customer that does not exist, and order 105 has a `NULL` customer:

```sql
CREATE TABLE customers AS
SELECT * FROM (VALUES
  (1, 'alice', 'UK'), (2, 'bob', 'US'), (3, 'carol', 'US'), (4, 'dave', NULL)
) AS t(customer_id, name, country);

CREATE TABLE orders AS
SELECT * FROM (VALUES
  (101, 1,    '2026-03-01'::DATE, 100),
  (102, 1,    '2026-03-05'::DATE,  50),
  (103, 2,    '2026-03-02'::DATE, 200),
  (104, 9,    '2026-03-03'::DATE,  70),
  (105, NULL, '2026-03-04'::DATE,  30)
) AS t(order_id, customer_id, order_date, amount);

CREATE TABLE payments  AS SELECT * FROM (VALUES (101, 60), (101, 40), (102, 50), (103, 200)) AS t(order_id, paid);
CREATE TABLE shipments AS SELECT * FROM (VALUES (101, 'box-a'), (101, 'box-b'), (101, 'box-c'), (103, 'box-d')) AS t(order_id, box);
```

### Example 1: row counts for every join type

```sql
SELECT 'inner' AS join_type, COUNT(*) AS row_count FROM customers c JOIN orders o ON o.customer_id = c.customer_id
UNION ALL SELECT 'left',  COUNT(*) FROM customers c LEFT  JOIN orders o ON o.customer_id = c.customer_id
UNION ALL SELECT 'right', COUNT(*) FROM customers c RIGHT JOIN orders o ON o.customer_id = c.customer_id
UNION ALL SELECT 'full',  COUNT(*) FROM customers c FULL  JOIN orders o ON o.customer_id = c.customer_id
UNION ALL SELECT 'cross', COUNT(*) FROM customers c CROSS JOIN orders o
UNION ALL SELECT 'semi',  COUNT(*) FROM customers c SEMI  JOIN orders o ON o.customer_id = c.customer_id
UNION ALL SELECT 'anti',  COUNT(*) FROM customers c ANTI  JOIN orders o ON o.customer_id = c.customer_id;
```

| join_type | row_count |
| :--- | ---: |
| inner | 3 |
| left | 5 |
| right | 5 |
| full | 7 |
| cross | 20 |
| semi | 2 |
| anti | 2 |

Predict before reading: keys 1 and 2 match (2 orders times 1 customer, plus 1 times 1) for 3 inner rows.
Left adds customers 3 and 4: 5.
Right adds orders 104 and 105: 5.
Full adds both: 7.
Cross is $4 \times 5 = 20$.
Semi returns alice and bob once each even though alice has two orders, and anti returns the other two customers.

The full join shows where each row came from:

```sql
SELECT c.customer_id, c.name, o.order_id, o.customer_id AS o_customer_id
FROM customers c FULL JOIN orders o ON o.customer_id = c.customer_id
ORDER BY c.customer_id NULLS LAST, o.order_id;
```

| customer_id | name | order_id | o_customer_id |
| ---: | :--- | ---: | ---: |
| 1 | alice | 101 | 1 |
| 1 | alice | 102 | 1 |
| 2 | bob | 103 | 2 |
| 3 | carol | NULL | NULL |
| 4 | dave | NULL | NULL |
| NULL | NULL | 104 | 9 |
| NULL | NULL | 105 | NULL |

Order 104 is an orphan (a referential-integrity failure) and order 105 has a `NULL` key; a full join with `WHERE c.customer_id IS NULL OR o.order_id IS NULL` is a quick reconciliation report of both kinds of mismatch.

### Example 2: fan-out inflates sums

Orders 101 to 103 total 350.
Joining orders to both child tables at once:

```sql
SELECT o.order_id, COUNT(*) AS rows_after_join,
       SUM(o.amount) AS summed_amount, SUM(p.paid) AS summed_paid
FROM orders o
JOIN payments  p ON p.order_id = o.order_id
JOIN shipments s ON s.order_id = o.order_id
GROUP BY o.order_id
ORDER BY o.order_id;
```

| order_id | rows_after_join | summed_amount | summed_paid |
| ---: | ---: | ---: | ---: |
| 101 | 6 | 600 | 300 |
| 103 | 1 | 200 | 200 |

Order 101 has 2 payments and 3 shipments, so it became $2 \times 3 = 6$ rows, its 100 amount summed to 600 and its 100 paid summed to 300.
Order 102 disappeared entirely because it has no shipment and both joins are inner.
Aggregating each child to the order grain first fixes both problems:

```sql
WITH pay AS (SELECT order_id, SUM(paid) AS paid  FROM payments  GROUP BY order_id),
     shp AS (SELECT order_id, COUNT(*)  AS boxes FROM shipments GROUP BY order_id)
SELECT o.order_id, o.amount, pay.paid, COALESCE(shp.boxes, 0) AS boxes
FROM orders o
LEFT JOIN pay ON pay.order_id = o.order_id
LEFT JOIN shp ON shp.order_id = o.order_id
WHERE o.order_id IN (101, 102, 103)
ORDER BY o.order_id;
```

| order_id | amount | paid | boxes |
| ---: | ---: | ---: | ---: |
| 101 | 100 | 100 | 3 |
| 102 | 50 | 50 | 0 |
| 103 | 200 | 200 | 1 |

Each CTE has one row per `order_id`, so both joins are at most one-to-one and the order grain is preserved.

### Example 3: ON versus WHERE

```sql
SELECT c.customer_id, c.name, o.order_id, o.amount
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id AND o.amount >= 100
ORDER BY c.customer_id, o.order_id;
```

| customer_id | name | order_id | amount |
| ---: | :--- | ---: | ---: |
| 1 | alice | 101 | 100 |
| 2 | bob | 103 | 200 |
| 3 | carol | NULL | NULL |
| 4 | dave | NULL | NULL |

Moving `o.amount >= 100` into `WHERE` returns only the alice and bob rows: carol and dave are padded with `NULL`, `NULL >= 100` is unknown, and `WHERE` keeps only true.
The left join silently became an inner join.

### Example 4: semi and anti joins, and the NOT IN trap

```sql
SELECT c.customer_id, c.name FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)
ORDER BY c.customer_id;
```

| customer_id | name |
| ---: | :--- |
| 3 | carol |
| 4 | dave |

The `LEFT JOIN ... WHERE o.order_id IS NULL` form returns the same two rows.
The `NOT IN` form does not:

```sql
SELECT COUNT(*) AS not_in_rows FROM customers c
WHERE c.customer_id NOT IN (SELECT customer_id FROM orders);
```

| not_in_rows |
| ---: |
| 0 |

Order 105's `NULL` customer makes `3 NOT IN (1, 1, 2, 9, NULL)` unknown rather than true, so no customer qualifies.
The query succeeds and returns nothing, which is the worst kind of failure in a pipeline.

The positive form, `WHERE EXISTS`, returns alice and bob once each, while `JOIN` returns 3 rows because alice has two orders.

### Example 5: NULL-safe join keys

```sql
CREATE TABLE a AS SELECT * FROM (VALUES ('x', 1), (NULL, 2)) t(k, va);
CREATE TABLE b AS SELECT * FROM (VALUES ('x', 10), (NULL, 20)) t(k, vb);
SELECT 'equals' AS predicate, COUNT(*) AS matches FROM a JOIN b ON a.k = b.k
UNION ALL
SELECT 'is not distinct from', COUNT(*) FROM a JOIN b ON a.k IS NOT DISTINCT FROM b.k;
```

| predicate | matches |
| :--- | ---: |
| equals | 1 |
| is not distinct from | 2 |

### Example 6: range join against a validity interval

```sql
CREATE TABLE fx_rates AS
SELECT * FROM (VALUES
  ('GBP', '2026-03-01'::DATE, '2026-03-03'::DATE, 1.25),
  ('GBP', '2026-03-03'::DATE, '2026-03-06'::DATE, 1.27),
  ('GBP', '2026-03-06'::DATE, '9999-12-31'::DATE, 1.26)
) AS t(currency, valid_from, valid_to, usd_per_unit);

SELECT o.order_id, o.order_date, o.amount, r.usd_per_unit,
       ROUND(o.amount * r.usd_per_unit, 2) AS amount_usd
FROM orders o
JOIN fx_rates r
  ON r.currency = 'GBP'
 AND o.order_date >= r.valid_from
 AND o.order_date <  r.valid_to
ORDER BY o.order_id;
```

| order_id | order_date | amount | usd_per_unit | amount_usd |
| ---: | :--- | ---: | ---: | ---: |
| 101 | 2026-03-01 | 100 | 1.25 | 125.00 |
| 102 | 2026-03-05 | 50 | 1.27 | 63.50 |
| 103 | 2026-03-02 | 200 | 1.25 | 250.00 |
| 104 | 2026-03-03 | 70 | 1.27 | 88.90 |
| 105 | 2026-03-04 | 30 | 1.27 | 38.10 |

Order 104 falls on the 2026-03-03 boundary and matches exactly one rate because the intervals are half-open; with `BETWEEN valid_from AND valid_to` it would match two rates and appear twice.

### Example 7: ASOF join, trades to the prevailing quote

```sql
CREATE TABLE trades AS
SELECT * FROM (VALUES
  ('ACME', TIMESTAMP '2026-03-02 09:30:00.500', 100),
  ('ACME', TIMESTAMP '2026-03-02 09:30:02.000', 200),
  ('ACME', TIMESTAMP '2026-03-02 09:29:59.000',  50),
  ('BETA', TIMESTAMP '2026-03-02 09:30:01.000', 300)
) AS t(symbol, ts, qty);
CREATE TABLE quotes AS
SELECT * FROM (VALUES
  ('ACME', TIMESTAMP '2026-03-02 09:30:00.000', 10.00),
  ('ACME', TIMESTAMP '2026-03-02 09:30:01.000', 10.05),
  ('ACME', TIMESTAMP '2026-03-02 09:30:02.000', 10.10),
  ('BETA', TIMESTAMP '2026-03-02 09:30:00.000', 55.00)
) AS t(symbol, ts, mid);

SELECT t.symbol, t.ts AS trade_ts, t.qty, q.ts AS quote_ts, q.mid
FROM trades t
ASOF LEFT JOIN quotes q
  ON t.symbol = q.symbol AND t.ts >= q.ts
ORDER BY t.symbol, t.ts;
```

| symbol | trade_ts | qty | quote_ts | mid |
| :--- | :--- | ---: | :--- | ---: |
| ACME | 2026-03-02 09:29:59 | 50 | NULL | NULL |
| ACME | 2026-03-02 09:30:00.5 | 100 | 2026-03-02 09:30:00 | 10.00 |
| ACME | 2026-03-02 09:30:02 | 200 | 2026-03-02 09:30:02 | 10.10 |
| BETA | 2026-03-02 09:30:01 | 300 | 2026-03-02 09:30:00 | 55.00 |

Each trade got the latest quote at or before it, within its own symbol.
The 09:29:59 trade predates every ACME quote, so `ASOF LEFT JOIN` keeps it with `NULL`s; a plain `ASOF JOIN` would drop it.
Whether a quote stamped at exactly the trade time counts (`>=` versus `>`) is a business decision about event ordering, not a syntax detail.

### Example 8: LATERAL for top-1 per row

```sql
SELECT c.customer_id, c.name, top.order_id, top.amount
FROM customers c
LEFT JOIN LATERAL (
  SELECT o.order_id, o.amount
  FROM orders o
  WHERE o.customer_id = c.customer_id
  ORDER BY o.amount DESC, o.order_id
  LIMIT 1
) AS top ON true
ORDER BY c.customer_id;
```

| customer_id | name | order_id | amount |
| ---: | :--- | ---: | ---: |
| 1 | alice | 101 | 100 |
| 2 | bob | 103 | 200 |
| 3 | carol | NULL | NULL |
| 4 | dave | NULL | NULL |

Writing it as `FROM customers c, LATERAL (...)` returns only alice and bob, because a comma (cross) lateral join drops rows whose subquery is empty.

### Example 9: self-join for unordered pairs

```sql
SELECT a.name AS customer_a, b.name AS customer_b, a.country
FROM customers a
JOIN customers b
  ON a.country = b.country
 AND a.customer_id < b.customer_id
ORDER BY a.customer_id, b.customer_id;
```

| customer_a | customer_b | country |
| :--- | :--- | :--- |
| bob | carol | US |

`<` emits each pair once and excludes self-pairs; dave's `NULL` country matches nobody, not even himself.

## Pitfalls

- Joining a parent to two child tables in one query and summing parent measures; aggregate each child to the parent grain first.
- Assuming a lookup table's key is unique without testing it; one duplicate dimension row silently duplicates every matching fact.
- Filtering the optional side of a left join in `WHERE`, which turns it into an inner join.
- Using `NOT IN (subquery)` where the subquery column can be `NULL`; use `NOT EXISTS`.
- Using `JOIN ... DISTINCT` for existence checks instead of `EXISTS`, which costs a sort or hash and hides real duplicates.
- Inner-joining on a nullable or dirty key (case, whitespace, type mismatch such as `'42'` against `42`) and losing rows without an error.
- Writing validity-interval joins with `BETWEEN`, which matches two rows on boundary dates.
- Joining event time to the current dimension row instead of the row valid at event time, which rewrites history.
- Large range or `LATERAL` joins without a selective equality key, which degrade to nested loops.
- Accidental cross joins from a missing or always-true `ON` condition; compare output row counts to the formula.

## Interview questions

> [!question]- sql-join-row-count | Table A has key k with values 1, 1, 2 and table B has 1, 1, 1, 3. How many rows do the inner, left and full joins on k return?
> Inner returns $2 \times 3 = 6$ rows for key 1 and none for 2 or 3.
> Left returns 7: the 6 matches plus the unmatched A row with key 2.
> Full returns 8: it also adds the unmatched B row with key 3.

> [!question]- sql-join-fan-out | Revenue doubled after you joined orders to payments and shipments in one query. What happened and how do you fix it?
> Orders with several payments and several shipments became payments times shipments rows, so each order amount was summed many times.
> Aggregate payments and shipments to one row per order first, then join one-to-one.

> [!question]- sql-join-on-vs-where | Why does LEFT JOIN o ON ... WHERE o.status = 'paid' lose customers without orders?
> The unmatched customers are padded with `NULL`, `NULL = 'paid'` is unknown, and `WHERE` keeps only true rows.
> Move the predicate into the `ON` clause to filter orders while keeping every customer.

> [!question]- sql-join-not-in-null | Why can WHERE id NOT IN (SELECT ref FROM t) return zero rows when there are clearly non-matching ids?
> If any `ref` is `NULL`, `id <> NULL` is unknown, so the conjunction behind `NOT IN` is never true.
> Use `NOT EXISTS`, which is a true anti join and ignores `NULL`s in the subquery.

> [!question]- sql-join-semi-vs-inner | Why prefer EXISTS over JOIN plus DISTINCT for "customers who placed an order"?
> `EXISTS` is a semi join that returns each customer once without producing duplicates first.
> `JOIN` plus `DISTINCT` builds every customer-order pair, then pays for a de-duplication that also collapses genuine duplicate rows.

> [!question]- sql-join-null-keys | Do two rows with NULL join keys match in an inner join, and how do you make them match?
> No, because `NULL = NULL` is unknown, not true.
> Use `IS NOT DISTINCT FROM` (or `<=>` in MySQL) when `NULL` should be treated as a matchable value.

> [!question]- sql-join-half-open | Why should validity-interval joins use valid_from <= t < valid_to rather than BETWEEN?
> Consecutive intervals share boundary dates, so a closed interval matches two rows on a boundary and duplicates the fact.
> A half-open interval assigns every instant to exactly one version.

> [!question]- sql-join-asof | What does an ASOF join do, and what problem does it solve?
> It matches each left row to the single right row with the latest key at or before it, usually within an equality key such as symbol.
> It gives point-in-time correct lookups, such as the prevailing quote for a trade or a feature value at label time, without a range join plus a ranking window.

> [!question]- sql-join-lateral | When do you need LATERAL, and what is the difference between CROSS JOIN LATERAL and LEFT JOIN LATERAL ... ON true?
> You need it when a subquery in `FROM` must reference columns of a table to its left, such as top N orders per customer.
> The cross form drops left rows whose subquery returns nothing, while the left form keeps them with `NULL`s.

> [!question]- sql-join-self-pairs | In a self-join that lists pairs of employees in the same team, why use a.id < b.id rather than a.id <> b.id?
> `<>` emits every pair twice, once in each order.
> `<` emits each unordered pair once and also excludes pairing a row with itself.

> [!question]- sql-join-integrity-check | How do you detect orphaned foreign keys and missing parents with one query?
> Full outer join child to parent on the key and keep rows where either side's key is `NULL`.
> Child rows with no parent are orphans, and parent rows with no child are the other direction of the mismatch.

## Further reading

- DuckDB documentation, [FROM and JOIN clauses](https://duckdb.org/docs/stable/sql/query_syntax/from) - semi, anti, ASOF, positional and lateral joins.
- PostgreSQL documentation, [Table Expressions](https://www.postgresql.org/docs/current/queries-table-expressions.html) - joined tables and `LATERAL` subqueries.
- Snowflake documentation, [ASOF JOIN](https://docs.snowflake.com/en/sql-reference/constructs/asof-join) - the `MATCH_CONDITION` syntax.
- Ralph Kimball and Margy Ross, The Data Warehouse Toolkit, 3rd edition, ch. 2 - grain declaration, which prevents fan-out by design.
- [Query Plans and Optimization](12-Query-Plans-and-Optimization.md) - how hash, merge and nested-loop joins execute these semantics.
- Practice drills: the archived [Joining Data in SQL](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL) course and [Introduction to SQL Server joining tables](../90-Archive/DataCamp-SQL/Introduction-to-SQL-Server/Joining-tables.sql).

## Related in the library

- [TDE: SQL joins and aggregation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/06-sql-joins-aggregation.md) - course-level inner, outer and cross joins with a worksheet.
- [TDE: SQL and SQLAlchemy interview prep](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/06-SQL-and-SQLAlchemy.md) - join questions from a backend-interview angle.
- [The-Data-Scientist: pandas Joins, Merges and Concatenation](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/06-pandas-Joins-Merges-and-Concatenation.md) - the same join semantics in pandas `merge`, including cardinality validation.
- [The-Data-Scientist archive: SQL for Interview Prep - Multiple tables](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/18-Career/Data-Scientist-Career-Path/14.%20SQL%20for%20Interview%20Prep/2.%20Multiple) - short join and union drills for extra practice.
