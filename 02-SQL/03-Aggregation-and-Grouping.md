---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [relational-model-and-sql-basics]
est_hours: 2
aliases: [GROUP BY, HAVING, ROLLUP, CUBE, GROUPING SETS, Conditional aggregation]
sources: [DuckDB documentation - GROUP BY and GROUPING SETS https://duckdb.org/docs/stable/sql/query_syntax/grouping_sets, DuckDB documentation - Aggregate Functions https://duckdb.org/docs/stable/sql/functions/aggregates, PostgreSQL documentation - SELECT GROUP BY clause https://www.postgresql.org/docs/current/sql-select.html, PostgreSQL documentation - Aggregate Expressions https://www.postgresql.org/docs/current/sql-expressions.html, Snowflake documentation - GROUP BY https://docs.snowflake.com/en/sql-reference/constructs/group-by, Gray et al. - Data Cube - A Relational Aggregation Operator Generalizing Group-By Cross-Tab and Sub-Totals (1997), PostgreSQL 18.7 functional-dependency behavior checked locally, Examples executed on DuckDB v2.0.1]
---

# Aggregation and Grouping

## TL;DR

- `GROUP BY` collapses rows into one row per distinct key, and every `SELECT` expression must then be a grouping key, an aggregate, or functionally dependent on the key.
- Aggregates skip `NULL` inputs: `COUNT(*)` counts rows, `COUNT(col)` counts non-null values, and `AVG` divides by the non-null count, not the row count.
- A global aggregate over zero rows returns one row (`COUNT` 0, `SUM` `NULL`), while `GROUP BY` over zero rows returns zero rows.
- `WHERE` filters rows before grouping, `HAVING` filters groups after it, and `FILTER (WHERE ...)` or `CASE` inside an aggregate filters per aggregate so one pass computes many conditional metrics.
- `GROUPING SETS`, `ROLLUP` and `CUBE` compute several groupings in one query; `GROUPING()` tells a subtotal row's `NULL` apart from a real `NULL` key.
- At scale, distributive aggregates (`SUM`, `COUNT`, `MIN`, `MAX`) pre-aggregate before the shuffle, while exact distinct counts and medians must see every value, which is why approximate versions exist.

## Learning objectives

- Use `GROUP BY`, `HAVING` and aggregate `FILTER` clauses, and explain where each runs in query evaluation.
- Use `GROUPING SETS`, `ROLLUP` and `CUBE` and identify subtotal rows with `GROUPING()`.
- Compute distinct counts, conditional aggregates and percentiles, exact and approximate.
- Explain why non-aggregated columns must be grouped and the functional-dependency exception.

## Core concepts

### What grouping does

Aggregation turns a bag of rows into one summary row per group: total revenue per region, orders per day, distinct users per campaign.
`GROUP BY k` partitions the input by equal values of `k`, evaluates each aggregate once per partition, and emits one row per partition.
Grouping treats `NULL` keys as equal to each other, so all rows with an unknown region form a single `NULL` group even though `NULL = NULL` is not true in a `WHERE` clause; [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md) covers this "distinct, not equal" rule.
The basic syntax is assumed here; the TDE DBMS notes linked at the end give a course-level introduction.

### Where aggregation sits in evaluation

```mermaid
flowchart LR
    A[FROM and JOIN] --> B[WHERE: filter rows] --> C[GROUP BY: form groups] --> D[Aggregates per group] --> E[HAVING: filter groups] --> F[Window functions] --> G[SELECT list] --> H[ORDER BY and LIMIT]
```

Three consequences follow.
`WHERE` cannot reference an aggregate, because groups do not exist yet; put that predicate in `HAVING`.
`HAVING` can reference aggregates that never appear in the `SELECT` list.
Window functions run after grouping, so they can wrap aggregates, as in `SUM(SUM(x)) OVER ()` from [Window Functions](07-Window-Functions.md).
A predicate on a grouping key belongs in `WHERE`, not `HAVING`: both return the same rows, but `WHERE` discards rows before the expensive aggregation.

### Why non-grouped columns are illegal

After grouping, each output row stands for many input rows.
A bare column that is neither a key nor aggregated has potentially many values per group, so the engine cannot pick one without inventing semantics.
The SQL standard, PostgreSQL and DuckDB reject it.
PostgreSQL relaxes the rule for functional dependencies: if the grouped columns include the table's primary key, other columns of that table are allowed because they have one value per group.
PostgreSQL 18.7 accepts `SELECT c.customer_id, c.name, SUM(o.amount) ... GROUP BY c.customer_id` when `customer_id` is the primary key of `customers`.
DuckDB v2.0.1 does not apply that relaxation and asks for `ANY_VALUE` or an extra grouping column instead (Example 5).
MySQL enforces the rule through the `ONLY_FULL_GROUP_BY` SQL mode; legacy schemas that disable it silently return an arbitrary row's value.

`GROUP BY ALL`, supported by DuckDB, Snowflake and Databricks, groups by every non-aggregate expression in the `SELECT` list, which removes the most common source of the error at the cost of making the grouping key implicit.

### NULLs and empty input

| Input | `COUNT(*)` | `COUNT(x)` | `SUM(x)` | `AVG(x)` | `MAX(x)` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Some `x` are `NULL` | all rows | non-null `x` | sum of non-null | sum / non-null count | max of non-null |
| All `x` are `NULL` | all rows | 0 | `NULL` | `NULL` | `NULL` |
| Zero rows, no `GROUP BY` | 0 (one output row) | 0 | `NULL` | `NULL` | `NULL` |
| Zero rows, with `GROUP BY` | no output row | no output row | no output row | no output row | no output row |

Two traps live in this table.
`AVG(x)` silently excludes `NULL`s from the denominator, which is right for "average order value among priced orders" and wrong for "average spend per customer, where `NULL` means zero"; write `AVG(COALESCE(x, 0))` for the second.
`SUM` over nothing is `NULL`, not 0, so downstream arithmetic and `>` comparisons on it become unknown; wrap it in `COALESCE(SUM(x), 0)` when zero is the business answer.

### Conditional aggregation: FILTER and CASE

Pivot-style metrics (web revenue, store revenue, refunded orders) can each be a separate query, or one scan with a filter per aggregate.
The standard form is the `FILTER` clause, supported by PostgreSQL (since 9.4), SQLite and DuckDB:

```sql
SUM(amount) FILTER (WHERE channel = 'web')
```

The portable form works everywhere, including SQL Server and MySQL, which lack `FILTER`:

```sql
SUM(CASE WHEN channel = 'web' THEN amount END)
```

Leave out the `ELSE` branch: `CASE` without `ELSE` yields `NULL` for non-matching rows, and aggregates skip `NULL`s.
For `COUNT`, `COUNT(CASE WHEN cond THEN 1 END)` is right, while `COUNT(CASE WHEN cond THEN 1 ELSE 0 END)` counts every row because 0 is not `NULL`.
BigQuery spells the common case `COUNTIF(cond)`.

### Multiple groupings: GROUPING SETS, ROLLUP and CUBE

Reports often need detail rows, subtotals and a grand total together.
Before SQL:1999 that meant a `UNION ALL` of several `GROUP BY` queries, each scanning the input again.
`GROUPING SETS` lists the groupings explicitly and lets the engine compute them in one pass:

- `GROUPING SETS ((region, channel), (region), ())` is detail, per-region subtotal and grand total.
- `ROLLUP (a, b, c)` is the hierarchy `(a, b, c), (a, b), (a), ()`: $n + 1$ grouping sets for $n$ columns.
- `CUBE (a, b, c)` is every subset: $2^n$ grouping sets, so it explodes quickly with many columns.

In a subtotal row, the rolled-up columns are `NULL`.
That collides with real `NULL` keys, so use `GROUPING(col)`, which returns 1 when `col` was aggregated away in that row and 0 when it is a real key.
`GROUPING(a, b)` returns a bitmask with `a` as the high bit, useful for sorting and labelling subtotal levels.

### Distinct counts, percentiles and what scales

Gray et al. classify aggregates by how they combine across partitions, and the classification predicts their cost in any parallel engine:

| Class | Examples | Partial state | Merge |
| :--- | :--- | :--- | :--- |
| Distributive | `SUM`, `COUNT`, `MIN`, `MAX` | one value | same function over partials |
| Algebraic | `AVG`, `STDDEV`, `VAR` | fixed-size tuple, such as (sum, count) | compute from merged tuple |
| Holistic | `COUNT(DISTINCT)`, `MEDIAN`, exact percentiles | all values (unbounded) | needs every value |

```mermaid
flowchart LR
    subgraph Task1[Task 1]
      A1[Rows] --> P1[Partial agg per key]
    end
    subgraph Task2[Task 2]
      A2[Rows] --> P2[Partial agg per key]
    end
    P1 -- shuffle by key --> F[Final merge per key]
    P2 -- shuffle by key --> F
    F --> O[One row per group]
```

Distributive and algebraic aggregates shrink each task's output to one small state per key before the shuffle, so network volume scales with the number of groups, not rows.
Holistic aggregates cannot shrink: an exact `COUNT(DISTINCT user_id)` per day must ship or sort every distinct `(day, user_id)` pair.
Approximate versions replace the unbounded state with a fixed-size sketch: `APPROX_COUNT_DISTINCT` uses HyperLogLog, and approximate quantiles use structures such as t-digest; [Algorithms and Data Structures for Data Engineering](../01-Foundations/07-Algorithms-and-Data-Structures-for-Data-Engineering.md) explains their error bounds.
Sketches also merge, so you can store daily sketches and combine them into weekly distinct counts without rescanning raw events, which exact daily distinct counts cannot do because distinct counts do not add up.

Percentiles come in two flavours.
`PERCENTILE_CONT` (DuckDB `QUANTILE_CONT`, and `MEDIAN`) interpolates between neighbouring values, so it can return a value that never occurred.
`PERCENTILE_DISC` (`QUANTILE_DISC`) returns an actual input value.
The standard spelling is the ordered-set form `PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY x)`, which PostgreSQL requires and DuckDB accepts.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1) on this table; order 3 has an unknown amount and order 8 an unknown region:

```sql
CREATE TABLE orders AS
SELECT * FROM (VALUES
  (1, 'north', 'web',    'alice', 120.0),
  (2, 'north', 'web',    'bob',    80.0),
  (3, 'north', 'store',  'alice',  NULL),
  (4, 'north', 'store',  'carol', 200.0),
  (5, 'south', 'web',    'dave',   60.0),
  (6, 'south', 'web',    'dave',   40.0),
  (7, 'south', 'store',  'erin',  100.0),
  (8, NULL,    'web',    'frank',  50.0)
) AS t(order_id, region, channel, customer, amount);
```

### Example 1: what each count and average counts

```sql
SELECT COUNT(*)                 AS all_rows,
       COUNT(amount)            AS non_null_amounts,
       COUNT(DISTINCT customer) AS customers,
       SUM(amount)              AS total,
       ROUND(AVG(amount), 2)    AS avg_amount,
       ROUND(SUM(amount) / COUNT(*), 2) AS avg_nulls_as_zero
FROM orders;
```

| all_rows | non_null_amounts | customers | total | avg_amount | avg_nulls_as_zero |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 7 | 6 | 650.0 | 92.86 | 81.25 |

`AVG` divided 650 by 7 non-null amounts, while dividing by all 8 rows gives 81.25.
Which one is correct depends on what `NULL` means in the source, so decide it explicitly rather than inheriting the default.

```sql
SELECT region, COUNT(*) AS n, SUM(amount) AS total
FROM orders
GROUP BY region
ORDER BY region NULLS LAST;
```

| region | n | total |
| :--- | ---: | ---: |
| north | 4 | 400.0 |
| south | 3 | 200.0 |
| NULL | 1 | 50.0 |

The `NULL` region is one group, not one group per row.

Empty input behaves differently with and without `GROUP BY`:

```sql
SELECT COUNT(*) AS n, SUM(amount) AS total FROM orders WHERE amount > 1000;
```

| n | total |
| ---: | ---: |
| 0 | NULL |

The same filter with `GROUP BY region` returns zero rows.
A monitoring query of the form `SELECT region, COUNT(*) ... GROUP BY region` therefore never reports a zero for a region that had no events; left-join the aggregate to a list of expected regions to see the zeros.

### Example 2: many conditional metrics in one scan

```sql
SELECT region,
       COUNT(*)                                   AS orders,
       COUNT(*) FILTER (WHERE channel = 'web')    AS web_orders,
       SUM(amount) FILTER (WHERE channel = 'web') AS web_revenue,
       SUM(CASE WHEN channel = 'store' THEN amount END) AS store_revenue,
       COUNT(DISTINCT customer)                   AS customers
FROM orders
WHERE region IS NOT NULL
GROUP BY region
HAVING COUNT(DISTINCT customer) >= 2
ORDER BY region;
```

| region | orders | web_orders | web_revenue | store_revenue | customers |
| :--- | ---: | ---: | ---: | ---: | ---: |
| north | 4 | 2 | 200.0 | 200.0 | 3 |
| south | 3 | 2 | 100.0 | 100.0 | 2 |

`WHERE region IS NOT NULL` removed a row before grouping, `HAVING` would remove whole groups with fewer than two customers, and each `FILTER` or `CASE` restricted only its own aggregate.
North store revenue is 200, not 200 plus something: order 3's `NULL` amount was skipped by `SUM`.

### Example 3: ROLLUP, CUBE and GROUPING()

```sql
SELECT region, channel,
       GROUPING(region)          AS g_region,
       GROUPING(region, channel) AS g_bits,
       SUM(amount)               AS revenue
FROM orders
WHERE region IS NOT NULL
GROUP BY ROLLUP (region, channel)
ORDER BY GROUPING(region), region, GROUPING(channel), channel;
```

| region | channel | g_region | g_bits | revenue |
| :--- | :--- | ---: | ---: | ---: |
| north | store | 0 | 0 | 200.0 |
| north | web | 0 | 0 | 200.0 |
| north | NULL | 0 | 1 | 400.0 |
| south | store | 0 | 0 | 100.0 |
| south | web | 0 | 0 | 100.0 |
| south | NULL | 0 | 1 | 200.0 |
| NULL | NULL | 1 | 3 | 600.0 |

`ROLLUP (region, channel)` produced 4 detail rows, 2 region subtotals and 1 grand total: 7 rows.
The same query with `CUBE` returns 9 rows, adding the two per-channel totals across regions.
`g_bits` is 0 for detail, 1 (binary 01) when only `channel` was rolled up, and 3 (binary 11) for the grand total.

When the key column itself can be `NULL`, `GROUPING()` is the only way to label rows correctly:

```sql
SELECT CASE WHEN GROUPING(region) = 1 THEN 'ALL' ELSE COALESCE(region, '(unknown)') END AS region_label,
       CASE WHEN GROUPING(channel) = 1 THEN 'ALL' ELSE channel END AS channel_label,
       SUM(amount) AS revenue
FROM orders
GROUP BY GROUPING SETS ((region), (channel), ())
ORDER BY GROUPING(region), region NULLS LAST, GROUPING(channel), channel;
```

| region_label | channel_label | revenue |
| :--- | :--- | ---: |
| north | ALL | 400.0 |
| south | ALL | 200.0 |
| (unknown) | ALL | 50.0 |
| ALL | store | 300.0 |
| ALL | web | 350.0 |
| ALL | ALL | 650.0 |

The real `NULL` region (order 8) is labelled `(unknown)` and the rolled-up region is labelled `ALL`; a plain `COALESCE(region, 'ALL')` would have merged the two meanings and shown two rows labelled `ALL` with different totals.

### Example 4: medians and percentiles

```sql
SELECT channel,
       COUNT(amount)                   AS n,
       MEDIAN(amount)                  AS median,
       QUANTILE_DISC(amount, 0.5)      AS p50_disc,
       PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY amount) AS p90_cont,
       APPROX_COUNT_DISTINCT(customer) AS approx_customers
FROM orders
GROUP BY channel
ORDER BY channel;
```

| channel | n | median | p50_disc | p90_cont | approx_customers |
| :--- | ---: | ---: | ---: | ---: | ---: |
| store | 2 | 150.0 | 100.0 | 190.0 | 3 |
| web | 5 | 60.0 | 60.0 | 104.0 | 4 |

Store has two non-null amounts, 100 and 200.
The continuous median interpolates to 150, a value no order had, while the discrete median returns the lower actual value, 100.
With an odd count (web) the two agree.
On data this small the HyperLogLog estimate is exact; on hundreds of millions of values it trades a small relative error for constant memory.

### Example 5: the non-grouped column error and its fixes

```sql
SELECT region, customer, SUM(amount) FROM orders GROUP BY region;
```

```text
Binder Error: column "customer" must appear in the GROUP BY clause or must be part of an aggregate function.
Either add it to the GROUP BY list, or use ANY_VALUE("customer") if the exact value of "customer" is not important.
```

Grouping a customers table by its primary key and selecting `name` fails the same way in DuckDB v2.0.1, although PostgreSQL accepts it through the functional-dependency rule.
`ANY_VALUE` is honest about returning an arbitrary value, but most of the time the question was really "which customer had the largest order", and that has a deterministic answer:

```sql
SELECT region,
       ARG_MAX(customer, amount) AS top_customer,
       MAX(amount)               AS top_amount
FROM orders
WHERE region IS NOT NULL
GROUP BY region
ORDER BY region;
```

| region | top_customer | top_amount |
| :--- | :--- | ---: |
| north | carol | 200.0 |
| south | erin | 100.0 |

`ARG_MAX(value, key)` (`MAX_BY` in Spark, Trino and Snowflake) returns the value from the row with the largest key in one pass; ties still need a rule, so use [Window Functions](07-Window-Functions.md) with a tiebreaker when they matter.

### Example 6: GROUP BY ALL

```sql
SELECT region, channel, SUM(amount) AS revenue
FROM orders
WHERE region IS NOT NULL
GROUP BY ALL
ORDER BY ALL;
```

| region | channel | revenue |
| :--- | :--- | ---: |
| north | store | 200.0 |
| north | web | 200.0 |
| south | store | 100.0 |
| south | web | 100.0 |

`GROUP BY ALL` inferred `(region, channel)` from the select list.
It is convenient for exploration; in a production model, adding a column to the `SELECT` list silently changes the grain, so explicit keys are safer for anything a test asserts uniqueness on.

## Pitfalls

- Treating `AVG` as "per row" when the column has `NULL`s; it is per non-null value.
- Expecting `GROUP BY` to report zero-count groups; groups with no rows do not exist, so join to a dimension or calendar to show zeros.
- Writing `COUNT(CASE WHEN cond THEN 1 ELSE 0 END)`, which counts every row; drop the `ELSE` or use `SUM(... ELSE 0 END)`.
- Labelling `ROLLUP` subtotals with `COALESCE(col, 'Total')` when `col` itself can be `NULL`; use `GROUPING(col)`.
- Using `CUBE` over many columns; $2^n$ grouping sets turns 10 columns into 1024 groupings.
- Summing daily distinct-user counts to get weekly distinct users; distinct counts are not additive, so recompute or merge sketches.
- Filtering on a grouping key in `HAVING` instead of `WHERE`, which aggregates rows that are then thrown away.
- Aggregating after a join that fanned rows out, which multiplies sums and counts; see [Joins Deep Dive](04-Joins-Deep-Dive.md) and aggregate before joining.
- Grouping on a floating-point or unnormalised string key (`'North'`, `'north '`), which splits one business group into several.

## Interview questions

> [!question]- sql-agg-count-variants | What is the difference between COUNT(*), COUNT(col) and COUNT(DISTINCT col)?
> `COUNT(*)` counts rows, `COUNT(col)` counts rows where `col` is not `NULL`, and `COUNT(DISTINCT col)` counts distinct non-null values.
> They diverge exactly when the column has `NULL`s or duplicates, which is why data-quality checks compare them.

> [!question]- sql-agg-avg-nulls | A column has values 10, 20 and NULL. What does AVG return, and when is that wrong?
> 15, because `AVG` divides the sum by the non-null count of 2.
> It is wrong when `NULL` means zero, in which case `AVG(COALESCE(x, 0))` returns 10.

> [!question]- sql-agg-empty-input | What do SELECT COUNT(*), SUM(x) FROM t WHERE false and the same query with GROUP BY k return?
> Without `GROUP BY` you get one row: 0 and `NULL`.
> With `GROUP BY` you get no rows at all, because there are no groups to emit.

> [!question]- sql-agg-where-vs-having | When must a predicate go in HAVING rather than WHERE, and when should it not?
> It must go in `HAVING` when it references an aggregate, because `WHERE` runs before groups exist.
> A predicate on a grouping key should go in `WHERE`, which filters rows before the costly aggregation and returns the same result.

> [!question]- sql-agg-nongrouped-column | Why is SELECT dept, name, MAX(salary) FROM emp GROUP BY dept rejected, and how do you get the top earner's name?
> `name` has many values per `dept` group, so the engine cannot choose one.
> Use `ARG_MAX(name, salary)` or `MAX_BY`, or rank with `ROW_NUMBER` in a window and keep rank 1 with a tiebreaker.

> [!question]- sql-agg-functional-dependency | Why does PostgreSQL accept SELECT c.id, c.name, SUM(o.amt) ... GROUP BY c.id?
> `c.id` is the primary key of `c`, so `c.name` is functionally dependent on it and has one value per group.
> PostgreSQL applies this rule, while stricter engines such as DuckDB still require grouping by `c.name` or wrapping it in `ANY_VALUE`.

> [!question]- sql-agg-grouping-function | In a ROLLUP result, how do you distinguish a subtotal row from a group whose key is genuinely NULL?
> Use `GROUPING(col)`, which is 1 when the column was rolled up in that row and 0 when the `NULL` is a real key value.
> `COALESCE` cannot tell them apart.

> [!question]- sql-agg-rollup-vs-cube | How many grouping sets do ROLLUP(a, b, c) and CUBE(a, b, c) produce?
> `ROLLUP` produces 4: `(a, b, c)`, `(a, b)`, `(a)` and `()`.
> `CUBE` produces $2^3 = 8$, every subset of the columns.

> [!question]- sql-agg-filter-clause | How do you compute web and store revenue in one scan, portably?
> `SUM(CASE WHEN channel = 'web' THEN amount END)` and the same for store, with no `ELSE`, because aggregates skip the `NULL`s.
> Engines with the standard `FILTER (WHERE ...)` clause, such as PostgreSQL and DuckDB, accept the clearer `SUM(amount) FILTER (WHERE channel = 'web')`.

> [!question]- sql-agg-distinct-not-additive | Daily active users are stored per day. Why can you not sum them to get weekly active users, and what do you store instead?
> A user active on several days is counted once per day, so the sum overcounts.
> Store mergeable HyperLogLog sketches per day and merge them for any range, or recompute the distinct count from raw events.

> [!question]- sql-agg-holistic-cost | Why does an exact COUNT(DISTINCT) or median scale worse than SUM in a distributed engine?
> `SUM` is distributive, so each task pre-aggregates to one value per key before the shuffle.
> Exact distinct counts and medians are holistic and must move every distinct value to the task that owns the group.

> [!question]- sql-agg-percentile-cont-disc | What is the difference between PERCENTILE_CONT and PERCENTILE_DISC?
> `PERCENTILE_CONT` interpolates between neighbouring values and may return a value that never occurred.
> `PERCENTILE_DISC` returns an actual input value, so the median of 100 and 200 is 150 under `CONT` and 100 under `DISC`.

## Further reading

- DuckDB documentation, [GROUPING SETS, ROLLUP and CUBE](https://duckdb.org/docs/stable/sql/query_syntax/grouping_sets) and [Aggregate Functions](https://duckdb.org/docs/stable/sql/functions/aggregates).
- PostgreSQL documentation, [SELECT](https://www.postgresql.org/docs/current/sql-select.html) - the `GROUP BY` and functional-dependency rules, and [Aggregate Expressions](https://www.postgresql.org/docs/current/sql-expressions.html) for `FILTER` and `WITHIN GROUP`.
- Jim Gray et al., "Data Cube: A Relational Aggregation Operator Generalizing Group-By, Cross-Tab, and Sub-Totals", Data Mining and Knowledge Discovery 1(1), 1997 - the origin of `CUBE` and the distributive, algebraic and holistic classification.
- [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md) - retention, funnels and running distinct counts built on these aggregates.
- Practice drills: the archived [Intermediate SQL Server summarizing data](../90-Archive/DataCamp-SQL/Intermediate-SQL-Server/Summarizing-Data.sql) exercises and the `ROLLUP` and `CUBE` chapter of [PostgreSQL Summary Stats and Window Functions](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions/4.Beyond%20Window%20Functions.sql).

## Related in the library

- [TDE: SQL joins and aggregation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/06-sql-joins-aggregation.md) - course-level introduction to aggregate functions and `GROUP BY`, with a worksheet.
- [TDE: GROUP BY and functions](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/07-groupby-functions.md) - more basic `GROUP BY` and `HAVING` practice.
- [The-Data-Scientist archive: SQL for Interview Prep - Aggregate](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/18-Career/Data-Scientist-Career-Path/14.%20SQL%20for%20Interview%20Prep/1.%20Aggregate) - short `COUNT`, `SUM`, `GROUP BY` and `HAVING` drills for extra practice.
