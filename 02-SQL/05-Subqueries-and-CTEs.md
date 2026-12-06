---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [joins-deep-dive]
est_hours: 2
aliases: [CTE, WITH clause, Correlated subquery, Scalar subquery]
sources: [DuckDB documentation - WITH clause https://duckdb.org/docs/stable/sql/query_syntax/with, DuckDB documentation - Subqueries https://duckdb.org/docs/stable/sql/expressions/subqueries, PostgreSQL documentation - SELECT WITH clause https://www.postgresql.org/docs/current/sql-select.html, PostgreSQL 12 release notes https://www.postgresql.org/docs/release/12.0/, BigQuery documentation - Optimize query computation https://cloud.google.com/bigquery/docs/best-practices-performance-input, Neumann and Kemper - Unnesting Arbitrary Queries (BTW 2015), DuckDB blog - Correlated Subqueries in SQL (2023) https://duckdb.org/2023/05/26/correlated-subqueries-in-sql.html, PostgreSQL 18.7 EXPLAIN output checked locally, Examples executed on DuckDB v2.0.1]
---

# Subqueries and CTEs

## TL;DR

- A subquery's shape decides where it may appear: a scalar subquery (one row, one column) is an expression, a row or table subquery feeds `IN`, `EXISTS` or `FROM`.
- A correlated subquery references the outer row; logically it runs once per outer row, and good optimizers decorrelate it into a join, but not every engine does for every form.
- `EXISTS` and `IN` are semi joins that never duplicate outer rows; `NOT EXISTS` is the safe anti join, while `NOT IN` returns nothing if the subquery yields a `NULL`.
- A CTE (`WITH`) names a subquery so a long query reads top to bottom; it is a readability tool first and a performance tool only when the engine materializes it.
- Whether a CTE is inlined or materialized differs by engine: PostgreSQL 12+ inlines single-use side-effect-free CTEs, DuckDB materializes by default and inlines by heuristic, and BigQuery may evaluate a CTE once per reference.
- `MATERIALIZED` and `NOT MATERIALIZED` change performance and, with volatile functions, results; use them only after reading the plan.

## Learning objectives

- Write scalar, row, table and correlated subqueries, and predict their behaviour on empty and multi-row results.
- Choose between `EXISTS`, `IN` and joins and explain their `NULL` behaviour.
- Structure complex queries with common table expressions.
- Explain CTE inlining versus materialization across engines and read it in a plan.

## Core concepts

### Kinds of subquery

A subquery is a `SELECT` nested inside another statement.
Its result shape determines where it is legal and what can go wrong:

| Kind | Returns | Typical use | What goes wrong |
| :--- | :--- | :--- | :--- |
| Scalar | one row, one column | `SELECT (SELECT MAX(x) FROM t)`, `WHERE x > (SELECT AVG(x) ...)` | more than one row is an error; zero rows is `NULL` |
| Row | one row, several columns | `WHERE (a, b) = (SELECT a, b ...)` | same as scalar |
| Table | any rows and columns | `FROM (SELECT ...) AS d`, `IN (SELECT ...)`, `EXISTS (...)` | `NULL`s inside `NOT IN` |
| Correlated | any of the above, referencing outer columns | "orders above their customer's average" | per-row execution if not decorrelated |

The zero-row case is a quiet trap: a scalar subquery that finds nothing yields `NULL`, and `x > NULL` filters out every row without an error.
The multi-row case is engine-specific in how loud it is: PostgreSQL and DuckDB v2.0.1 raise an error, and an engine or setting that returns an arbitrary row instead turns a data bug into a wrong answer.

The basic syntax and views are covered at course level in the TDE notes linked at the end; this note covers semantics, the choice between forms, and how engines execute them.

### Correlated subqueries and decorrelation

A correlated subquery references a column of the enclosing query, so its value depends on the current outer row.
The logical model is a nested loop: for each outer row, run the inner query.
On a million outer rows that is a million inner executions, which is why correlated subqueries have a reputation for being slow.

The reputation is out of date for good optimizers.
Neumann and Kemper's "Unnesting Arbitrary Queries" (2015) showed how to rewrite any correlated subquery into joins and aggregations, and DuckDB implements that approach and decorrelates every subquery before execution, so a correlated scalar subquery and the equivalent "aggregate in a CTE, then join" plan the same way.
PostgreSQL turns `EXISTS` and `IN` subqueries in `WHERE` into semi and anti joins but executes a correlated scalar subquery as a `SubPlan`, re-run for each outer row; there, rewriting it as a join to a pre-aggregated derived table or as a window function is a real optimization.
The PostgreSQL plan shapes in this note were checked with `EXPLAIN` on PostgreSQL 18.7.
Check the plan ([Query Plans and Optimization](12-Query-Plans-and-Optimization.md)) rather than assuming either way.

```mermaid
flowchart TD
    Q[Need a value or filter from another table] --> A{One value per outer row?}
    A -- yes, same for every row --> S[Uncorrelated scalar subquery: computed once]
    A -- yes, depends on the row --> W{Same table, aggregate over a group?}
    W -- yes --> WF[Window function: one sort, no join]
    W -- no --> J[Correlated subquery or pre-aggregate plus join]
    A -- no, just existence --> E{Want rows with a match or without?}
    E -- with --> EX[EXISTS or IN: semi join]
    E -- without --> NE[NOT EXISTS: anti join, NULL-safe]
```

### EXISTS, IN and JOIN

All three can answer "customers who ordered", with different semantics:

- `WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)` is a semi join: each customer at most once, the select list inside is ignored.
- `WHERE c.customer_id IN (SELECT customer_id FROM orders)` is the same semi join for non-null keys; duplicates in the subquery do not duplicate outer rows.
- `JOIN orders o ON ...` returns one row per matching pair, so customers with several orders repeat.

The negative forms differ in `NULL` handling, which is the part interviewers probe.
`x NOT IN (a, b, NULL)` expands to `x <> a AND x <> b AND x <> NULL`; the last term is unknown, so the whole predicate is never true.
`NOT EXISTS` asks whether a matching row exists, and a `NULL` in the subquery's column simply does not match, so it behaves as an anti join should.
PostgreSQL 18.7 plans `NOT EXISTS` as a hash anti join but `NOT IN` as a filter over a hashed `SubPlan`, so `NOT EXISTS` is also the more flexible form for the optimizer there.
[NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md) derives the truth tables, and [Joins Deep Dive](04-Joins-Deep-Dive.md) covers the join-side spellings.

Quantified comparisons have their own edge case: `x > ALL (empty set)` is true for every `x`, while `x > (SELECT MAX(...))` over an empty set compares with `NULL` and is never true (Example 3).

### Common table expressions

A CTE is a named subquery declared before the main query:

```sql
WITH paid_orders AS (...),
     customer_totals AS (SELECT ... FROM paid_orders GROUP BY ...)
SELECT ... FROM customer_totals JOIN ...;
```

The problem it solves is readability and reuse within one statement.
A query with three levels of nested derived tables is read inside-out; the same logic as CTEs reads top to bottom as a pipeline of named steps, each of which you can `SELECT` from on its own while debugging.
This is why dbt style guides structure every model as import CTEs, logical CTEs and a final `SELECT`; see [dbt Project Structure and Best Practices](../11-Analytics-Engineering/05-dbt-Project-Structure-and-Best-Practices.md).

A CTE is scoped to one statement.
For reuse across statements, use a view ([Views, Stored Procedures and Triggers](14-Views-Stored-Procedures-and-Triggers.md)) or a temporary table.
Recursive CTEs (`WITH RECURSIVE`) are a different mechanism, an iterative fixpoint, and have their own note: [Recursive CTEs and Hierarchical Data](08-Recursive-CTEs-and-Hierarchical-Data.md).

### Inlining versus materialization

An engine can treat a CTE in two ways:

- **Inline** it: substitute its definition at each reference, like a macro, so the optimizer sees one query and can push filters and projections into it.
  The cost is recomputation when the CTE is referenced more than once.
- **Materialize** it: compute it once into a temporary result and scan that at each reference.
  The cost is an optimization fence: a filter in the outer query cannot be pushed into the CTE, so the CTE may compute rows that are immediately discarded, and its result occupies memory or spills.

```mermaid
flowchart LR
    C[CTE referenced in the main query] --> R{Engine decision}
    R -- inline --> I[Definition copied into each reference]
    I --> I2[Filters pushed down, but work repeated per reference]
    R -- materialize --> M[Computed once into a buffer]
    M --> M2[Work shared, but outer filters cannot reach inside]
```

Engines differ, and the differences matter when porting SQL:

| Engine | Default | Override |
| :--- | :--- | :--- |
| PostgreSQL 11 and earlier | always materialized, a well-known optimization fence | none |
| PostgreSQL 12 and later | inlined if non-recursive, side-effect-free and referenced exactly once; otherwise computed once | `AS MATERIALIZED`, `AS NOT MATERIALIZED` |
| DuckDB (current docs, v2.0.1 here) | materialized by default; inlined when heuristics allow, such as a single reference, no volatile function and no grouped aggregation | `AS MATERIALIZED`, `AS NOT MATERIALIZED` |
| BigQuery | may evaluate a non-recursive CTE each time it is referenced, depending on optimizer decisions | persist into a temporary table or variable |

Two practical rules follow.
First, an expensive CTE referenced several times in BigQuery or a similar engine is paid several times; Google's own guidance is to persist it in a temporary table.
Second, materialization is semantic, not only physical, when the CTE contains a volatile function such as `random()` or `uuid()`: a materialized CTE gives every reference the same values, an inlined one draws new values per reference (Example 5).
DuckDB's documentation recommends leaving the decision to the optimizer and adding hints only for a measured problem.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1) on the `customers` and `orders` tables from [Joins Deep Dive](04-Joins-Deep-Dive.md):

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
```

### Example 1: scalar subqueries, correlated and not

```sql
SELECT o.order_id, o.customer_id, o.amount,
       (SELECT ROUND(AVG(o2.amount), 1)
        FROM orders o2
        WHERE o2.customer_id = o.customer_id) AS customer_avg,
       (SELECT MAX(amount) FROM orders) AS max_overall
FROM orders o
ORDER BY o.order_id;
```

| order_id | customer_id | amount | customer_avg | max_overall |
| ---: | ---: | ---: | ---: | ---: |
| 101 | 1 | 100 | 75.0 | 200 |
| 102 | 1 | 50 | 75.0 | 200 |
| 103 | 2 | 200 | 200.0 | 200 |
| 104 | 9 | 70 | 70.0 | 200 |
| 105 | NULL | 30 | NULL | 200 |

`max_overall` is uncorrelated, so it is computed once.
`customer_avg` is correlated on `customer_id`; order 105's `NULL` customer matches nothing, so its subquery is empty and returns `NULL`.

A scalar subquery that returns more than one row is an error, not a random pick:

```sql
SELECT c.name,
       (SELECT o.order_id FROM orders o WHERE o.customer_id = c.customer_id) AS the_order
FROM customers c;
```

```text
Invalid Input Error: More than one row returned by a subquery used as an expression - scalar subqueries can only return a single row.
```

Alice has two orders.
The error message also names a setting that restores DuckDB's older behaviour of returning an arbitrary row, which is exactly the silent nondeterminism you do not want in a pipeline.

### Example 2: three ways to say "above the customer's average"

```sql
-- correlated subquery
SELECT o.order_id, o.customer_id, o.amount
FROM orders o
WHERE o.amount > (SELECT AVG(o2.amount) FROM orders o2 WHERE o2.customer_id = o.customer_id)
ORDER BY o.order_id;

-- pre-aggregate in a CTE, then join
WITH customer_avg AS (
  SELECT customer_id, AVG(amount) AS avg_amount FROM orders GROUP BY customer_id
)
SELECT o.order_id, o.customer_id, o.amount
FROM orders o JOIN customer_avg a ON a.customer_id = o.customer_id
WHERE o.amount > a.avg_amount
ORDER BY o.order_id;

-- window function
SELECT order_id, customer_id, amount
FROM orders
QUALIFY amount > AVG(amount) OVER (PARTITION BY customer_id)
ORDER BY order_id;
```

Each returns the same single row:

| order_id | customer_id | amount |
| ---: | ---: | ---: |
| 101 | 1 | 100 |

The forms agree here, but they are not interchangeable in general.
The window version groups `NULL` customer ids together (order 105 is compared with itself and is not above its own average), while the correlated and join versions never match a `NULL` key; with a different predicate, such as `>=`, that difference would surface as an extra row.
On engines that do not decorrelate, the window version reads the table once and is the fastest; see [Window Functions](07-Window-Functions.md).

### Example 3: IN, ALL and empty sets

```sql
SELECT COUNT(*) AS in_rows   FROM customers c WHERE c.customer_id IN (SELECT customer_id FROM orders);
SELECT COUNT(*) AS join_rows FROM customers c JOIN orders o ON o.customer_id = c.customer_id;
```

| in_rows |
| ---: |
| 2 |

| join_rows |
| ---: |
| 3 |

`IN` is a semi join and returns alice once; the join returns her once per order.

`IN` and `NOT IN` with a `NULL` in the list:

```sql
SELECT 1 IN (1, NULL) AS in_hit, 3 IN (1, NULL) AS in_miss, 3 NOT IN (1, NULL) AS not_in_miss;
```

| in_hit | in_miss | not_in_miss |
| :--- | :--- | :--- |
| true | NULL | NULL |

A miss against a list containing `NULL` is unknown, not false, and its negation is still unknown; that is the whole `NOT IN` trap in one row.

Empty subqueries behave differently under `ALL` and under a scalar aggregate:

```sql
SELECT COUNT(*) AS gt_all_empty FROM orders
WHERE amount > ALL (SELECT amount FROM orders WHERE amount > 1000);

SELECT COUNT(*) AS gt_max_empty FROM orders
WHERE amount > (SELECT MAX(amount) FROM orders WHERE amount > 1000);
```

| gt_all_empty |
| ---: |
| 5 |

| gt_max_empty |
| ---: |
| 0 |

"Greater than all of nothing" is vacuously true, so every order qualifies; `MAX` of nothing is `NULL`, so no order qualifies.
Rewriting `> ALL` as `> (SELECT MAX ...)` is a common "optimization" that changes results when the subquery can be empty.

### Example 4: a row subquery

```sql
SELECT order_id
FROM orders
WHERE (customer_id, order_date) IN (
  SELECT customer_id, MAX(order_date) FROM orders GROUP BY customer_id
)
ORDER BY order_id;
```

| order_id |
| ---: |
| 102 |
| 103 |
| 104 |

This is "latest order per customer" with a row comparison.
Order 105 is missing because its `NULL` customer id cannot equal anything, even the `NULL` group the subquery produced; `QUALIFY ROW_NUMBER() ... = 1` would keep it as the latest order of the `NULL` group.

### Example 5: materialization changes results with volatile functions

```sql
SELECT setseed(0.42);

WITH draws AS MATERIALIZED (
  SELECT i, random() AS r FROM range(1000) t(i)
)
SELECT COUNT(*) FILTER (WHERE a.r = b.r) AS equal_draws
FROM draws a JOIN draws b USING (i);
```

| equal_draws |
| ---: |
| 1000 |

The same query with `AS NOT MATERIALIZED` returns 0, and with no hint it returns 1000.
Materialized, both references read the same buffered draws.
Inlined, each reference re-evaluates `random()`, so the self-join compares two independent samples.
DuckDB's default kept the CTE materialized here because its inlining heuristics exclude volatile functions.
The same issue appears with sampling (`TABLESAMPLE`), `uuid()` and non-deterministic `ROW_NUMBER` tiebreaks inside a CTE that is referenced twice.

### Example 6: seeing the decision in the plan

```sql
EXPLAIN
WITH t AS (SELECT customer_id, amount FROM orders)
SELECT * FROM t WHERE customer_id = 1;
```

```text
╭─ Seq Scan ────────────────╮
│ Table: memory.main.orders │
│ Type: Sequential Scan     │
│ Projections: customer_id, │
│              amount       │
│ Filters: customer_id = 1  │
│ ~2 rows                   │
╰───────────────────────────╯
```

The single-use CTE was inlined: no CTE operator remains, and the outer filter was pushed into the scan.
A grouped CTE joined to itself (`WITH agg AS (SELECT customer_id, SUM(amount) ... GROUP BY customer_id) SELECT ... FROM agg a JOIN agg b ...`) instead plans as one `CTE` operator that computes the aggregate once and two `CTE Scan` operators that read it.

## Pitfalls

- Using `NOT IN (subquery)` on a nullable column; one `NULL` empties the result.
- Assuming a scalar subquery returns one row because it did in development; add a uniqueness test or aggregate explicitly.
- Forgetting that an empty scalar subquery returns `NULL`, which then makes comparisons unknown and filters rows away.
- Rewriting `> ALL (subquery)` as `> (SELECT MAX(...))`, which differs on empty input.
- Expecting a CTE to be computed once in every engine; BigQuery and inlining engines may recompute it per reference.
- Expecting a CTE to be an optimization fence, as it was before PostgreSQL 12, and relying on that to force a plan.
- Putting `random()`, sampling or arbitrary tiebreaks in a CTE referenced twice, so results depend on the materialization decision.
- Writing a correlated scalar subquery per output column (five columns, five subqueries) on an engine that does not decorrelate; aggregate once and join.
- Using `IN` with a very long literal list generated by application code instead of joining to a table or `VALUES` list.

## Interview questions

> [!question]- sql-subq-scalar-empty | What does a scalar subquery return when it finds no rows, and when it finds two?
> No rows yields `NULL`.
> Two rows is a runtime error in PostgreSQL and DuckDB, because a scalar subquery must return at most one row.

> [!question]- sql-subq-not-in-vs-not-exists | Why is NOT EXISTS preferred over NOT IN for anti joins?
> `NOT IN` returns no rows if the subquery yields any `NULL`, because `x <> NULL` is unknown.
> `NOT EXISTS` only asks whether a matching row exists, so `NULL`s never match and the result is a correct anti join, which PostgreSQL plans as a hash anti join.

> [!question]- sql-subq-in-vs-join | Why can replacing WHERE id IN (SELECT ...) with a JOIN change the row count?
> `IN` is a semi join and returns each outer row at most once.
> A join returns one row per matching pair, so outer rows with several matches are duplicated.

> [!question]- sql-subq-correlated-cost | Are correlated subqueries always slow?
> No.
> Engines that fully decorrelate, such as DuckDB, plan them as joins and aggregations, while engines that execute them as per-row subplans, such as PostgreSQL for correlated scalar subqueries, can be slow; read the plan.

> [!question]- sql-subq-cte-purpose | What problem does a CTE solve, and what does it not guarantee?
> It names intermediate steps so a complex query reads top to bottom and each step can be inspected on its own.
> It does not guarantee the step is computed once or that it acts as an optimization fence; that is engine-specific.

> [!question]- sql-subq-pg12-inlining | How did PostgreSQL 12 change CTE behaviour?
> Before 12, every CTE was materialized and acted as an optimization fence.
> From 12, a non-recursive, side-effect-free CTE referenced once is inlined, and `MATERIALIZED` or `NOT MATERIALIZED` overrides the choice.

> [!question]- sql-subq-materialize-tradeoff | What do you gain and lose by materializing a CTE?
> You gain computing it once when it is referenced several times.
> You lose filter and projection pushdown from the outer query, and you pay memory or spill for the buffered result.

> [!question]- sql-subq-volatile-cte | A CTE with random() is joined to itself, and the result changes when you add NOT MATERIALIZED. Why?
> Materialized, both references read the same computed rows.
> Inlined, each reference re-evaluates `random()`, so the two sides hold different values.

> [!question]- sql-subq-all-empty | Why does x > ALL (empty subquery) return true while x > (SELECT MAX(...)) over an empty set does not?
> A universal condition over an empty set is vacuously true.
> `MAX` of no rows is `NULL`, and `x > NULL` is unknown, so the row is filtered out.

> [!question]- sql-subq-bigquery-cte | A BigQuery query references a heavy CTE three times and costs three times what you expected. Why, and what is the fix?
> BigQuery may evaluate a non-recursive CTE once per reference rather than materializing it.
> Persist the CTE result in a temporary table or script variable and reference that.

## Further reading

- PostgreSQL documentation, [SELECT](https://www.postgresql.org/docs/current/sql-select.html) - the `WITH` clause and `MATERIALIZED` semantics.
- DuckDB documentation, [WITH clause](https://duckdb.org/docs/stable/sql/query_syntax/with) and [Subqueries](https://duckdb.org/docs/stable/sql/expressions/subqueries).
- Google Cloud, [Optimize query computation](https://cloud.google.com/bigquery/docs/best-practices-performance-input) - repeated CTE evaluation and temporary tables.
- Thomas Neumann and Alfons Kemper, "Unnesting Arbitrary Queries", BTW 2015 - the decorrelation technique DuckDB implements.
- Practice drills: the archived [Short and Simple Subqueries](../90-Archive/DataCamp-SQL/Intermediate-SQL/2.%20Short%20and%20Simple%20Subqueries.sql), [Correlated Queries, Nested Queries and CTEs](../90-Archive/DataCamp-SQL/Intermediate-SQL/3.%20Correlated%20Queries%2C%20Nested%20Queries%2C%20and%20Common%20Table%20Expressions.sql), [Joining Data in SQL subqueries](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL/4%29%20Subqueries.sql) and [subqueries and presence or absence](../90-Archive/DataCamp-SQL/Improving-Query-Performance-in-SQL-Server/Sub_queries_and_presence_or_absence.sql).

## Related in the library

- [TDE: subqueries and views](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/09-subqueries-views.md) - course-level correlated subqueries and views, with a worksheet.
- [TDE: subqueries and functions](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/07-subqueries-functions.md) - introductory subqueries alongside MySQL built-in functions.
