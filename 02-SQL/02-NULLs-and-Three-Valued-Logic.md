---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [relational-model-and-sql-basics]
est_hours: 1.5
aliases: [NULL handling, 3VL, Three-valued logic, IS DISTINCT FROM]
sources: [ISO/IEC 9075-2 SQL standard (NULL and three-valued logic), PostgreSQL documentation - Constraints https://www.postgresql.org/docs/current/ddl-constraints.html, PostgreSQL 15 release notes https://www.postgresql.org/docs/release/15.0/, DuckDB documentation - ORDER BY clause https://duckdb.org/docs/stable/sql/query_syntax/orderby, Microsoft Learn - IS DISTINCT FROM (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/queries/is-distinct-from-transact-sql, Microsoft Learn - ORDER BY clause (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/queries/select-order-by-clause-transact-sql, Microsoft Learn - Unique constraints and check constraints https://learn.microsoft.com/en-us/sql/relational-databases/tables/unique-constraints-and-check-constraints, MySQL 8.4 Reference Manual - Comparison operators and Working with NULL values https://dev.mysql.com/doc/refman/8.4/en/working-with-null.html, Snowflake documentation - ORDER BY https://docs.snowflake.com/en/sql-reference/constructs/order-by, Spark SQL documentation - ORDER BY https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-orderby.html, Oracle Database 23 SQL Language Reference - Nulls https://docs.oracle.com/en/database/oracle/oracle-database/23/sqlrf/Nulls.html, Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# NULLs and Three-Valued Logic

## TL;DR

- `NULL` means "value unknown or absent", so any comparison with `NULL` is `UNKNOWN`, and `WHERE`, `ON`, `HAVING` and `CASE WHEN` keep a row only when the predicate is `TRUE`.
- `NOT UNKNOWN` is still `UNKNOWN`, so a filter and its negation together can miss rows: count both sides plus `IS NULL` when you reconcile.
- Value aggregates such as `SUM` and `COUNT(col)` skip `NULL`s, `COUNT(*)` and collecting aggregates such as `array_agg` do not, and `SUM` over zero non-null rows returns `NULL`, not 0.
- `GROUP BY`, `DISTINCT`, set operations and `IS NOT DISTINCT FROM` treat `NULL`s as equal, while `=` and joins do not.
- `x NOT IN (subquery)` returns no rows if the subquery yields a single `NULL`; use `NOT EXISTS` or an anti join.
- `NULL` sort position differs by engine and direction, so write `NULLS FIRST` or `NULLS LAST` whenever position matters.

## Learning objectives

- Evaluate predicates under three-valued logic.
- Explain how NULL behaves in comparisons, aggregates, joins, DISTINCT, GROUP BY and ORDER BY.
- Use COALESCE, NULLIF and IS DISTINCT FROM correctly.
- Avoid the NOT IN with NULL trap.

## Core concepts

### Why SQL has a third truth value

Real data has gaps: a customer without a phone number, a sensor that did not report, a dimension attribute not yet known.
SQL represents every such gap with one marker, `NULL`, instead of a sentinel such as `-1` or `'N/A'` that could be confused with a real value and that aggregates would happily include.
The price is that a comparison with an unknown value cannot be true or false, so SQL uses three truth values: `TRUE`, `FALSE` and `UNKNOWN`.
`NULL` is not a value and has no type of its own; it is a marker that stands in for a value of the column's type.

`NULL` conflates "not applicable", "not yet known" and "known to be empty".
When the difference matters downstream, model it explicitly with a status column or a separate flag rather than overloading `NULL`.

### The truth tables

`AND` is `FALSE` if either side is `FALSE`, `OR` is `TRUE` if either side is `TRUE`, and every other combination with `UNKNOWN` stays `UNKNOWN`.
Read `UNKNOWN` as "could be either"; if the answer is the same whichever value the unknown takes, SQL returns that answer.
Example 1 prints the full tables.

### Filters keep only TRUE

```mermaid
flowchart LR
    R[Row] --> P{Predicate}
    P -- TRUE --> K[Row kept]
    P -- FALSE --> D[Row dropped]
    P -- UNKNOWN --> D
```

`WHERE`, `HAVING`, `QUALIFY`, join `ON` conditions and `CASE WHEN` branches all treat `UNKNOWN` like `FALSE`.
`CHECK` constraints are the exception: a `CHECK` is satisfied when its expression is `TRUE` or `NULL`, so `CHECK (qty > 0)` accepts a `NULL` quantity and only `NOT NULL` rejects it.

The asymmetry has a consequence that breaks reconciliations.
`WHERE credit > 10` and `WHERE NOT (credit > 10)` together do not cover the table, because rows with a `NULL` credit are `UNKNOWN` under both.
Any partition of a table by a predicate needs a third bucket for `IS NULL`.

### Where NULL shows up and what each construct does

| Construct | Behavior with NULL |
| :--- | :--- |
| `=`, `<>`, `<`, `>`, `LIKE` | `UNKNOWN` if either side is `NULL`, including `NULL = NULL` |
| `IS NULL`, `IS NOT NULL` | Always `TRUE` or `FALSE` |
| `IS [NOT] DISTINCT FROM` | Null-safe comparison: two `NULL`s are not distinct, one `NULL` is distinct from any value |
| `x IN (a, b, NULL)` | `TRUE` if a match exists, otherwise `UNKNOWN`, never `FALSE` |
| `x NOT IN (a, b, NULL)` | `FALSE` or `UNKNOWN`, never `TRUE` |
| Arithmetic and `\|\|` concatenation | `NULL` in, `NULL` out |
| `SUM`, `AVG`, `MIN`, `MAX`, `COUNT(col)` | Ignore `NULL`s; return `NULL` (or 0 for `COUNT`) when no non-null input exists |
| `COUNT(*)` | Counts rows, including all-`NULL` rows |
| `array_agg`, DuckDB `list` | Keep `NULL`s as elements: DuckDB returns `[1, NULL, 2]` for the inputs 1, `NULL`, 2 |
| `GROUP BY`, `DISTINCT`, `UNION`, `INTERSECT`, `EXCEPT` | All `NULL`s form one group or one distinct value |
| Join `ON a.k = b.k` | `NULL` keys never match, including `NULL` to `NULL` |
| `UNIQUE` constraint | PostgreSQL and DuckDB allow many `NULL`s; SQL Server allows one |
| `CHECK` constraint | Passes when the expression is `NULL` |
| `ORDER BY` | Engine-specific default position; see below |

### Null-safe comparison

`a IS DISTINCT FROM b` is `<>` with `NULL` treated as an ordinary value, and `IS NOT DISTINCT FROM` is the null-safe `=`.
It is what change detection, slowly changing dimension comparisons and `MERGE` match conditions need, because a column that changed from `NULL` to a value is a change that `<>` cannot see.
Support varies: PostgreSQL, DuckDB and Snowflake accept the standard syntax, SQL Server added it in SQL Server 2022 (16.x), MySQL documents the `<=>` operator as equivalent to `IS NOT DISTINCT FROM`, and Spark SQL documents `<=>` as its null-safe equality operator.
On an engine without either, write `(a = b OR (a IS NULL AND b IS NULL))`.

### COALESCE and NULLIF

- `COALESCE(a, b, c)` returns the first non-`NULL` argument; it is the standard form of `IFNULL`, `NVL` and `ISNULL`.
- `NULLIF(a, b)` returns `NULL` when `a = b` and `a` otherwise; `x / NULLIF(y, 0)` is the portable guard against division by zero.

Use `COALESCE` deliberately.
`COALESCE(amount, 0)` inside an average changes the denominator and therefore the answer, as Example 3 shows.
`COALESCE` on a join key to make `NULL`s match (`ON COALESCE(a.k, -1) = COALESCE(b.k, -1)`) works but blocks index and partition pruning on most engines and collides with any real `-1`; prefer `IS NOT DISTINCT FROM` where the engine optimizes it, or fix the key upstream.

### NULL ordering differs by engine

| Engine | `ASC` default | `DESC` default | Source |
| :--- | :--- | :--- | :--- |
| PostgreSQL 18 | `NULLS LAST` | `NULLS FIRST` | Verified locally |
| Snowflake | `NULLS LAST` | `NULLS FIRST` | `DEFAULT_NULL_ORDERING = LAST` by default |
| DuckDB 2.0 | `NULLS LAST` | `NULLS LAST` | Verified locally; `default_null_order` setting |
| SQL Server | `NULL`s first | `NULL`s last | `NULL` sorts as the lowest value |
| MySQL 8.4 | `NULL`s first | `NULL`s last | Reference manual |
| Spark SQL | `NULLS FIRST` | `NULLS LAST` | Reference manual |

A "latest value" query written as `ORDER BY updated_at DESC LIMIT 1` returns a `NULL` timestamp on PostgreSQL and Snowflake and a real one on DuckDB.
Write `NULLS LAST` or filter `NULL`s explicitly in any query whose answer depends on position.
SQL Server does not accept the `NULLS FIRST` and `NULLS LAST` syntax, so sort on `CASE WHEN x IS NULL THEN 1 ELSE 0 END` first.

### Engine quirks worth knowing

- Oracle treats a zero-length string as `NULL` and documents that this may change, so `'' IS NULL` is true there and false elsewhere.
- SQL Server's `UNIQUE` constraint allows only one `NULL` per column; Microsoft's workaround is a filtered unique index with `WHERE col IS NOT NULL`.
- PostgreSQL 15 added `UNIQUE NULLS NOT DISTINCT` for the opposite need, one `NULL` at most.
- DuckDB evaluates `/` in floating point, so `1/0` returns `inf`, while PostgreSQL raises `division by zero`; `NULLIF` guards both.

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1).
Examples 3 to 6 use this table:

```sql
CREATE TABLE accounts AS SELECT * FROM (VALUES
  (1, 'gold',   100, 'PT'),
  (2, 'silver', NULL, 'SE'),
  (3, NULL,     50,  NULL),
  (4, 'gold',   NULL, NULL),
  (5, 'bronze', 0,   'PT')
) t(account_id, tier, credit, country);
```

### Example 1: the truth tables

```sql
SELECT p, q, p AND q AS p_and_q, p OR q AS p_or_q, NOT p AS not_p
FROM (VALUES (true),(false),(NULL)) a(p), (VALUES (true),(false),(NULL)) b(q)
ORDER BY p DESC NULLS LAST, q DESC NULLS LAST;
```

| p | q | p_and_q | p_or_q | not_p |
| :--- | :--- | :--- | :--- | :--- |
| true | true | true | true | false |
| true | false | false | true | false |
| true | NULL | NULL | true | false |
| false | true | false | true | true |
| false | false | false | false | true |
| false | NULL | false | NULL | true |
| NULL | true | NULL | true | NULL |
| NULL | false | false | NULL | NULL |
| NULL | NULL | NULL | NULL | NULL |

`false AND NULL` is `false` and `true OR NULL` is `true` because the unknown side cannot change the answer; DuckDB prints `UNKNOWN` as `NULL`.

### Example 2: comparisons and IN lists

```sql
SELECT NULL = NULL AS eq, NULL <> 1 AS ne, NULL IS NULL AS is_null,
       NULL IS DISTINCT FROM NULL AS idf_nn, 1 IS DISTINCT FROM NULL AS idf_1n,
       NULL IN (1, 2) AS in_list, 1 IN (1, NULL) AS in_hit, 3 IN (1, NULL) AS in_miss, 3 NOT IN (1, NULL) AS not_in_miss;
```

| eq | ne | is_null | idf_nn | idf_1n | in_list | in_hit | in_miss | not_in_miss |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| NULL | NULL | true | false | true | NULL | true | NULL | NULL |

`3 IN (1, NULL)` expands to `3 = 1 OR 3 = NULL`, which is `FALSE OR UNKNOWN`, so `UNKNOWN`.
Its negation is also `UNKNOWN`, which is the whole `NOT IN` trap in one cell.

### Example 3: filters and aggregates skip NULLs

```sql
SELECT
  (SELECT COUNT(*) FROM accounts WHERE credit > 10)        AS gt_10,
  (SELECT COUNT(*) FROM accounts WHERE NOT (credit > 10))  AS not_gt_10,
  (SELECT COUNT(*) FROM accounts WHERE credit IS NULL)     AS is_null,
  (SELECT COUNT(*) FROM accounts)                          AS total;
```

| gt_10 | not_gt_10 | is_null | total |
| ---: | ---: | ---: | ---: |
| 2 | 1 | 2 | 5 |

The predicate and its negation cover three of five rows; the two `NULL` credits fall through both.

```sql
SELECT COUNT(*) AS count_star, COUNT(credit) AS count_credit,
       SUM(credit) AS sum_credit, AVG(credit) AS avg_credit,
       SUM(COALESCE(credit, 0)) / COUNT(*) AS avg_null_as_zero,
       SUM(credit) FILTER (WHERE tier = 'platinum') AS sum_no_rows,
       COALESCE(SUM(credit) FILTER (WHERE tier = 'platinum'), 0) AS sum_no_rows_fixed
FROM accounts;
```

| count_star | count_credit | sum_credit | avg_credit | avg_null_as_zero | sum_no_rows | sum_no_rows_fixed |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | 3 | 150 | 50.0 | 30.0 | NULL | 0 |

`AVG(credit)` is 150 / 3, the average of known values; treating unknown as zero gives 150 / 5.
Neither is wrong, but they answer different questions, and the choice belongs in the metric definition.
`SUM` over no qualifying rows is `NULL`, which turns `revenue - refunds` into `NULL` for a day without refunds unless you wrap it in `COALESCE`.

### Example 4: GROUP BY and DISTINCT treat NULLs as one value

```sql
SELECT tier, COUNT(*) AS n
FROM accounts GROUP BY tier ORDER BY tier NULLS LAST;

SELECT COUNT(DISTINCT country) AS count_distinct,
       (SELECT COUNT(*) FROM (SELECT DISTINCT country FROM accounts)) AS distinct_rows
FROM accounts;
```

| tier | n |
| :--- | ---: |
| bronze | 1 |
| gold | 2 |
| silver | 1 |
| NULL | 1 |

| count_distinct | distinct_rows |
| ---: | ---: |
| 2 | 3 |

`GROUP BY` puts the `NULL` tier in its own group, and `SELECT DISTINCT` returns `NULL` as one of three values.
`COUNT(DISTINCT country)` returns 2 because, like `COUNT(col)`, `SUM` and the other value aggregates, it ignores `NULL`.
That mismatch is a frequent cause of "the distinct count does not match the row count of the distinct query" tickets.

### Example 5: CASE, COALESCE, NULLIF and concatenation

```sql
SELECT account_id,
       CASE credit WHEN NULL THEN 'no credit' ELSE 'has credit' END AS simple_case,
       CASE WHEN credit IS NULL THEN 'no credit' ELSE 'has credit' END AS searched_case
FROM accounts ORDER BY account_id;
```

| account_id | simple_case | searched_case |
| ---: | :--- | :--- |
| 1 | has credit | has credit |
| 2 | has credit | no credit |
| 3 | has credit | has credit |
| 4 | has credit | no credit |
| 5 | has credit | has credit |

The simple `CASE credit WHEN NULL` compares `credit = NULL`, which is never true, so every row takes the `ELSE` branch.

```sql
SELECT account_id, credit,
       100 / NULLIF(credit, 0) AS safe_ratio,
       COALESCE(country, 'unknown') AS country_filled,
       'tier=' || tier AS pipe_concat,
       concat('tier=', tier) AS concat_fn
FROM accounts ORDER BY account_id;
```

| account_id | credit | safe_ratio | country_filled | pipe_concat | concat_fn |
| ---: | ---: | ---: | :--- | :--- | :--- |
| 1 | 100 | 1.0 | PT | tier=gold | tier=gold |
| 2 | NULL | NULL | SE | tier=silver | tier=silver |
| 3 | 50 | 2.0 | unknown | NULL | tier= |
| 4 | NULL | NULL | unknown | tier=gold | tier=gold |
| 5 | 0 | NULL | PT | tier=bronze | tier=bronze |

`NULLIF(0, 0)` is `NULL`, so account 5 gets `NULL` instead of an error or `inf`.
`||` propagates `NULL` while `concat` skips it; PostgreSQL 18.7 behaves the same, so building a surrogate key with `||` silently produces `NULL` keys.

### Example 6: the NOT IN trap and null-safe joins

```sql
CREATE TABLE customers AS SELECT * FROM (VALUES (1,'ana'),(2,'bo'),(3,'cy'),(4,'di')) t(customer_id, name);
CREATE TABLE blocked AS SELECT * FROM (VALUES (2),(NULL)) t(customer_id);

SELECT 'NOT IN' AS method, COUNT(*) AS allowed FROM customers WHERE customer_id NOT IN (SELECT customer_id FROM blocked)
UNION ALL
SELECT 'NOT IN, NULLs filtered', COUNT(*) FROM customers WHERE customer_id NOT IN (SELECT customer_id FROM blocked WHERE customer_id IS NOT NULL)
UNION ALL
SELECT 'NOT EXISTS', COUNT(*) FROM customers c WHERE NOT EXISTS (SELECT 1 FROM blocked b WHERE b.customer_id = c.customer_id)
UNION ALL
SELECT 'ANTI JOIN', COUNT(*) FROM customers c ANTI JOIN blocked b ON b.customer_id = c.customer_id
ORDER BY method;
```

| method | allowed |
| :--- | ---: |
| ANTI JOIN | 3 |
| NOT EXISTS | 3 |
| NOT IN | 0 |
| NOT IN, NULLs filtered | 3 |

One `NULL` in `blocked` makes `NOT IN` return zero customers, and PostgreSQL 18.7 returns the same 0.
`NOT EXISTS` asks "is there a matching row", which is `TRUE` or `FALSE` for every customer, so it is immune; [Subqueries and CTEs](05-Subqueries-and-CTEs.md) compares the forms in depth.

```sql
CREATE TABLE l AS SELECT * FROM (VALUES ('PT', 1), (NULL, 2)) t(country, v);
CREATE TABLE r AS SELECT * FROM (VALUES ('PT', 10), (NULL, 20)) t(country, w);
SELECT 'equals' AS join_predicate, COUNT(*) AS matched_rows FROM l JOIN r ON l.country = r.country
UNION ALL
SELECT 'IS NOT DISTINCT FROM', COUNT(*) FROM l JOIN r ON l.country IS NOT DISTINCT FROM r.country
ORDER BY join_predicate;
```

| join_predicate | matched_rows |
| :--- | ---: |
| IS NOT DISTINCT FROM | 2 |
| equals | 1 |

An equi-join drops `NULL`-keyed rows from both sides, which is why an inner join can silently shrink a fact table whose foreign key is sometimes unknown; the dimensional fix is an "unknown" member, covered in [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md).

### Example 7: ordering and constraints

```sql
SELECT x AS asc_default FROM (VALUES (2),(NULL),(1)) t(x) ORDER BY x;
SELECT x AS desc_default FROM (VALUES (2),(NULL),(1)) t(x) ORDER BY x DESC;
```

| asc_default |
| ---: |
| 1 |
| 2 |
| NULL |

| desc_default |
| ---: |
| 2 |
| 1 |
| NULL |

DuckDB keeps `NULL`s last in both directions; the same `DESC` query on PostgreSQL 18.7 returns `NULL` first.

```sql
CREATE TABLE c (id INTEGER, email VARCHAR UNIQUE, qty INTEGER CHECK (qty > 0));
INSERT INTO c VALUES (1, NULL, NULL), (2, NULL, NULL);
SELECT COUNT(*) AS rows_accepted FROM c;
```

| rows_accepted |
| ---: |
| 2 |

Both rows pass: two `NULL` emails do not violate `UNIQUE`, and `NULL > 0` is `UNKNOWN`, which satisfies `CHECK`.
Add `NOT NULL` wherever absence is not a legal state.

## Pitfalls

- Writing `WHERE col = NULL` or `CASE col WHEN NULL`, which never match; use `IS NULL`.
- Using `NOT IN` with a subquery over a nullable column, which returns nothing once a single `NULL` appears.
- Assuming a predicate and its negation partition the table during reconciliation.
- Comparing old and new rows with `<>` in change detection or SCD logic, which misses changes to and from `NULL`.
- Building concatenated keys or hashes with `||` over nullable columns, which turns the whole key into `NULL`.
- Reporting `SUM` results without `COALESCE`, so days with no rows show `NULL` and break downstream arithmetic.
- Replacing `NULL` with 0 inside `AVG` without deciding that unknown means zero.
- Relying on default `NULL` sort position when porting queries between PostgreSQL, Snowflake, DuckDB, SQL Server and Spark.
- Inner-joining facts to dimensions on a nullable key and losing the unmatched facts.
- Counting distinct values with `COUNT(DISTINCT x)` and comparing it to `SELECT DISTINCT x`, which counts `NULL` as a value.

## Interview questions

> [!question]- sql-null-equals-null | What does NULL = NULL return, and how do you compare two nullable columns for equality?
> `UNKNOWN` (shown as `NULL`), because an unknown value cannot be known to equal another unknown value.
> Use `a IS NOT DISTINCT FROM b`, or `<=>` in MySQL.

> [!question]- sql-null-not-in | Why does WHERE id NOT IN (SELECT id FROM blocked) return no rows when blocked contains a NULL?
> `x NOT IN (..., NULL)` expands to `x <> ... AND x <> NULL`, and `x <> NULL` is `UNKNOWN`, so no row can be `TRUE`.
> Use `NOT EXISTS` or an anti join, which test for a matching row and never yield `UNKNOWN`.

> [!question]- sql-null-where-unknown | WHERE credit > 10 returns 2 rows and WHERE NOT (credit > 10) returns 1 row in a 5-row table. Where are the other 2?
> They have a `NULL` credit, so both predicates are `UNKNOWN` and `WHERE` drops them.
> Add an `IS NULL` bucket whenever you partition rows by a predicate.

> [!question]- sql-null-count | Why can SELECT DISTINCT col return one more row than COUNT(DISTINCT col)?
> `DISTINCT` treats all `NULL`s as one group and returns it as a row, while `COUNT(DISTINCT col)` skips `NULL`s like `COUNT(col)`, `SUM` and the other value aggregates.
> Only `COUNT(*)` and collecting aggregates such as `array_agg` keep `NULL`s.
> The two differ by exactly one when the column contains at least one `NULL`.

> [!question]- sql-null-sum-empty | What does SUM return when no rows qualify, and why does it matter?
> `NULL`, not 0.
> Arithmetic such as `revenue - refunds` then becomes `NULL`, so wrap optional sums in `COALESCE(SUM(x), 0)`.

> [!question]- sql-null-avg-coalesce | How do AVG(x) and AVG(COALESCE(x, 0)) differ?
> `AVG(x)` divides by the count of non-null values; the `COALESCE` version divides by all rows.
> Pick based on whether unknown means "exclude" or "zero" in the metric definition.

> [!question]- sql-null-group-by | How do GROUP BY and joins treat NULL keys differently?
> `GROUP BY` puts all `NULL` keys into one group.
> An equi-join never matches `NULL` keys, not even to each other, so `NULL`-keyed rows drop out of inner joins.

> [!question]- sql-null-check-constraint | Does CHECK (qty > 0) reject a NULL qty?
> No.
> A `CHECK` passes when its expression is `TRUE` or `NULL`, so you also need `NOT NULL`.

> [!question]- sql-null-change-detection | An SCD job compares new and old rows with old.email <> new.email and misses some changes. Which ones and how do you fix it?
> Changes from `NULL` to a value or from a value to `NULL`, because `<>` with a `NULL` side is `UNKNOWN`.
> Compare with `IS DISTINCT FROM`, or compare hashes built from null-safe representations of each column.

> [!question]- sql-null-ordering | Does ORDER BY ts DESC LIMIT 1 return the same row on PostgreSQL and DuckDB if ts has NULLs?
> No.
> PostgreSQL sorts `NULL`s first for `DESC` and returns a `NULL` timestamp, while DuckDB keeps `NULL`s last; write `NULLS LAST` explicitly.

> [!question]- sql-null-nullif | How do you write a division that returns NULL instead of failing when the divisor is zero?
> `x / NULLIF(y, 0)`.
> `NULLIF` turns a zero divisor into `NULL`, and arithmetic with `NULL` returns `NULL` on every engine.

## Further reading

- C. J. Date, *SQL and Relational Theory*, 3rd edition, chapter 4 - the case against `NULL` in the relational model.
- PostgreSQL documentation, [Constraints](https://www.postgresql.org/docs/current/ddl-constraints.html) - `CHECK` and `UNIQUE` behavior with `NULL`, including `NULLS NOT DISTINCT`.
- Microsoft Learn, [IS [NOT] DISTINCT FROM](https://learn.microsoft.com/en-us/sql/t-sql/queries/is-distinct-from-transact-sql) - the null-safe comparison table and its rewrite for older servers.
- DuckDB documentation, [ORDER BY](https://duckdb.org/docs/stable/sql/query_syntax/orderby) - `NULL` ordering defaults and the `default_null_order` setting.
- [Joins Deep Dive](04-Joins-Deep-Dive.md) - anti joins and outer-join `NULL`s in depth.
- [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) - null-safe change detection in practice.
- Practice drills: the archived [Introduction to SQL Server](../90-Archive/DataCamp-SQL/Introduction-to-SQL-Server/SELECTion-Box.sql) `IS NULL` exercises and [Intermediate SQL Server summarizing data](../90-Archive/DataCamp-SQL/Intermediate-SQL-Server/Summarizing-Data.sql).
