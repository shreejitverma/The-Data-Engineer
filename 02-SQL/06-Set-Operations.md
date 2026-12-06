---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [relational-model-and-sql-basics]
est_hours: 1
aliases: [UNION ALL, EXCEPT, MINUS, INTERSECT, Table diff]
sources: [DuckDB documentation - Set Operations https://duckdb.org/docs/stable/sql/query_syntax/setops, MySQL 8.4 Reference Manual - Set Operations https://dev.mysql.com/doc/refman/8.4/en/set-operations.html, MySQL 8.0.31 release notes https://dev.mysql.com/doc/relnotes/mysql/8.0/en/news-8-0-31.html, Microsoft Learn - EXCEPT and INTERSECT (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/language-elements/set-operators-except-and-intersect-transact-sql, Snowflake documentation - Set operators https://docs.snowflake.com/en/sql-reference/operators-query, BigQuery documentation - Query syntax set operators https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax, Spark SQL documentation - Set Operators https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-setops.html, Oracle Database 21c SQL Language Reference - The Set Operators https://docs.oracle.com/en/database/oracle/oracle-database/21/sqlrf/The-UNION-ALL-INTERSECT-MINUS-Operators.html, Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# Set Operations

## TL;DR

- `UNION`, `INTERSECT` and `EXCEPT` combine whole rows by column position; the plain forms remove duplicates and the `ALL` forms keep bag multiplicities.
- `UNION` costs a hash or sort over the full combined input, while `UNION ALL` is a streaming append; default to `UNION ALL` and add `DISTINCT` only when duplicates are a real possibility you want removed.
- Set operations compare `NULL`s as equal, unlike `=` in joins, which makes `EXCEPT` the simplest correct row-level diff for reconciliation.
- A full diff needs both directions, `A EXCEPT ALL B` and `B EXCEPT ALL A`; `EXCEPT` without `ALL` hides duplicated rows.
- Columns are matched by position and named after the first query, so a reordered column list silently corrupts data; use `UNION BY NAME` where the dialect has it.
- `INTERSECT` binds tighter than `UNION` and `EXCEPT` in the standard, PostgreSQL, SQL Server, MySQL and Snowflake, but Oracle documents equal precedence, so parenthesize.

## Learning objectives

- Use UNION, UNION ALL, INTERSECT and EXCEPT including the ALL variants.
- Explain the cost difference between UNION and UNION ALL.
- Use EXCEPT to diff two tables in both directions for reconciliation.
- Explain column alignment and type coercion rules.

## Core concepts

### What problem set operations solve

Joins combine relations side by side on a key; set operations stack or compare relations with the same heading.
They answer questions that are awkward as joins: "all events from both sources", "customers present in both systems", "rows the target is missing".
Because they compare entire rows rather than a key, they need no join condition and catch differences in any column, which is exactly what reconciliation and regression testing of pipelines want.

### The operators and their multiplicities

For a row that occurs $m$ times in the left input and $n$ times in the right input:

| Operator | Occurrences in the result | Semantics |
| :--- | :--- | :--- |
| `UNION ALL` | $m + n$ | Bag append |
| `UNION` | 1 if $m + n > 0$ | Set union |
| `INTERSECT ALL` | $\min(m, n)$ | Bag intersection |
| `INTERSECT` | 1 if $m > 0$ and $n > 0$ | Set intersection |
| `EXCEPT ALL` | $\max(m - n, 0)$ | Bag difference |
| `EXCEPT` | 1 if $m > 0$ and $n = 0$ | Set difference |

`MINUS` is a synonym for `EXCEPT` in Oracle, Snowflake and Spark SQL.
`UNION` and `INTERSECT` are commutative; `EXCEPT` is not, which is why reconciliation runs it twice.

### Dialect support

| Engine | `INTERSECT ALL` and `EXCEPT ALL` | Name-based union | Notes |
| :--- | :--- | :--- | :--- |
| PostgreSQL | Yes | No | Verified on 18.7 |
| DuckDB | Yes | `UNION [ALL] BY NAME` | Verified on 2.0.1 |
| MySQL 8.0.31 and later | Yes | No | `INTERSECT` and `EXCEPT` first appeared in 8.0.31 |
| SQL Server | No | No | Only distinct `INTERSECT` and `EXCEPT` |
| Snowflake | Not documented | `UNION [ALL] BY NAME` | `MINUS` and `EXCEPT` are synonyms |
| BigQuery | No | `BY NAME` and `CORRESPONDING` | `UNION` must say `ALL` or `DISTINCT`; `INTERSECT DISTINCT` and `EXCEPT DISTINCT` only |
| Spark SQL | Yes | Not in the set-operator reference | `MINUS` alias for `EXCEPT` |
| Oracle 21c and later | Yes | No | 21c added `EXCEPT` and the `ALL` forms of `MINUS` and `INTERSECT` |

Where `EXCEPT ALL` is missing, emulate it by numbering duplicates: add `ROW_NUMBER() OVER (PARTITION BY <all columns>)` to both sides and run distinct `EXCEPT` on the numbered rows.

### Why UNION costs more than UNION ALL

`UNION ALL` concatenates two streams, so it needs no memory beyond a buffer and can start returning rows immediately.
`UNION` must remove duplicates across the combined input, which the engine implements as a hash aggregate (or a sort) over every column of every row.
That adds CPU for hashing, memory proportional to the number of distinct rows, a possible spill to disk, and in a distributed engine a full shuffle so that equal rows land on the same worker.

```mermaid
flowchart LR
    subgraph UA[UNION ALL]
        A1[Scan A] --> U1[Append]
        B1[Scan B] --> U1
        U1 --> O1[Output]
    end
    subgraph UD[UNION]
        A2[Scan A] --> U2[Append]
        B2[Scan B] --> U2
        U2 --> H[Hash aggregate on all columns]
        H --> O2[Output]
    end
```

Use `UNION` only when duplicates can occur and are unwanted; if the inputs are disjoint by construction (different partitions, different source systems with a source column), `UNION` pays the cost and removes nothing.
Example 3 measures the difference.

### NULLs in set operations

Set operations decide whether two rows are "the same" with distinctness, not equality: two `NULL`s in the same position count as equal.
SQL Server documents it directly ("two NULL values are considered equal"), and Spark SQL's null-semantics page says set operations compare `NULL`s in a null-safe manner.
This is the opposite of a join on `=` and of `NOT IN`, so the same question asked three ways gives three answers when keys are nullable, as Example 2 shows.
The behavior is what you want for diffs: a row whose `amount` is `NULL` on both sides is unchanged, and a row that went from `NULL` to 30.00 is changed.

### Column alignment and types

- Every branch must return the same number of columns.
- Columns are paired by position, never by name, and the result takes its column names from the first branch.
- Each output column's type is the common supertype of the branch types; if none exists, the query fails.
- `ORDER BY` and `LIMIT` after the last branch apply to the whole result; to limit one branch, wrap it in parentheses or a subquery.

Coercion rules differ by engine.
PostgreSQL 18.7 rejects `SELECT 1 UNION ALL SELECT 'abc'::text` with `UNION types integer and text cannot be matched`, while DuckDB 2.0.1 returns a `VARCHAR` column holding `1` and `abc`.
A pipeline that unions a numeric and a string column therefore fails loudly on one engine and silently changes the column type on another; cast explicitly in every branch.

### Set operations in pipelines

- Appending sources with a lineage column: `SELECT 'crm' AS source, ... UNION ALL SELECT 'shop', ...` keeps rows distinguishable and makes `UNION ALL` safe.
- Reconciliation: `EXCEPT ALL` in both directions between source extract and loaded table, the core of [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md).
- Regression testing a refactored model: the old and new versions of a query must have an empty symmetric difference.
- Incremental change detection: `new_snapshot EXCEPT old_snapshot` returns inserted and updated rows without a column-by-column `IS DISTINCT FROM` chain; [Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md) covers where this fits.
- For very large tables, compare aggregates first (row counts and an order-independent sum of row hashes per partition) and run `EXCEPT` only on partitions whose fingerprints differ.

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1).

### Example 1: multiplicities of every operator

```sql
CREATE TABLE a AS SELECT * FROM (VALUES (1),(1),(1),(2),(3),(NULL)) t(x);
CREATE TABLE b AS SELECT * FROM (VALUES (1),(2),(2),(4),(NULL)) t(x);
```

Counting each value's occurrences in the inputs and in each `ALL` result:

```sql
WITH ca AS (SELECT x, COUNT(*) AS n FROM a GROUP BY x),
     cb AS (SELECT x, COUNT(*) AS n FROM b GROUP BY x),
     ua AS (SELECT x, COUNT(*) AS n FROM (SELECT x FROM a UNION ALL SELECT x FROM b) GROUP BY x),
     ia AS (SELECT x, COUNT(*) AS n FROM (SELECT x FROM a INTERSECT ALL SELECT x FROM b) GROUP BY x),
     ea AS (SELECT x, COUNT(*) AS n FROM (SELECT x FROM a EXCEPT ALL SELECT x FROM b) GROUP BY x),
     v AS (SELECT x FROM a UNION SELECT x FROM b)
SELECT v.x,
       COALESCE(ca.n,0) AS in_a, COALESCE(cb.n,0) AS in_b,
       COALESCE(ua.n,0) AS union_all, COALESCE(ia.n,0) AS intersect_all, COALESCE(ea.n,0) AS except_all
FROM v
LEFT JOIN ca ON ca.x IS NOT DISTINCT FROM v.x
LEFT JOIN cb ON cb.x IS NOT DISTINCT FROM v.x
LEFT JOIN ua ON ua.x IS NOT DISTINCT FROM v.x
LEFT JOIN ia ON ia.x IS NOT DISTINCT FROM v.x
LEFT JOIN ea ON ea.x IS NOT DISTINCT FROM v.x
ORDER BY v.x NULLS LAST;
```

| x | in_a | in_b | union_all | intersect_all | except_all |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 1 | 4 | 1 | 2 |
| 2 | 1 | 2 | 3 | 1 | 0 |
| 3 | 1 | 0 | 1 | 0 | 1 |
| 4 | 0 | 1 | 1 | 0 | 0 |
| NULL | 1 | 1 | 2 | 1 | 0 |

The joins use `IS NOT DISTINCT FROM` so the `NULL` value finds its own counts; every row matches $m + n$, $\min(m, n)$ and $\max(m - n, 0)$ for every row.
The `NULL` row intersects with itself and is removed by `EXCEPT ALL`, which a join on `=` would never do.

The row counts of all six operators:

```sql
SELECT 'UNION' AS op, COUNT(*) AS rows_ FROM (SELECT x FROM a UNION SELECT x FROM b)
UNION ALL SELECT 'UNION ALL', COUNT(*) FROM (SELECT x FROM a UNION ALL SELECT x FROM b)
UNION ALL SELECT 'INTERSECT', COUNT(*) FROM (SELECT x FROM a INTERSECT SELECT x FROM b)
UNION ALL SELECT 'INTERSECT ALL', COUNT(*) FROM (SELECT x FROM a INTERSECT ALL SELECT x FROM b)
UNION ALL SELECT 'EXCEPT', COUNT(*) FROM (SELECT x FROM a EXCEPT SELECT x FROM b)
UNION ALL SELECT 'EXCEPT ALL', COUNT(*) FROM (SELECT x FROM a EXCEPT ALL SELECT x FROM b)
ORDER BY op;
```

| op | rows_ |
| :--- | ---: |
| EXCEPT | 1 |
| EXCEPT ALL | 3 |
| INTERSECT | 3 |
| INTERSECT ALL | 3 |
| UNION | 5 |
| UNION ALL | 11 |

`EXCEPT` returns only `3`, but `EXCEPT ALL` also returns two of the three `1`s, because `a` has two more copies of `1` than `b`.

### Example 2: one question, three NULL semantics

"Which values of `a` are absent from `b`?" asked four ways:

```sql
SELECT 'EXCEPT' AS method, COUNT(*) AS rows_in_a_not_b FROM (SELECT x FROM a EXCEPT SELECT x FROM b)
UNION ALL
SELECT 'NOT IN', COUNT(*) FROM (SELECT DISTINCT x FROM a WHERE x NOT IN (SELECT x FROM b))
UNION ALL
SELECT 'LEFT JOIN IS NULL', COUNT(*) FROM (SELECT DISTINCT a.x FROM a LEFT JOIN b ON a.x = b.x WHERE b.x IS NULL)
UNION ALL
SELECT 'NOT EXISTS', COUNT(*) FROM (SELECT DISTINCT x FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.x = a.x))
ORDER BY method;
```

| method | rows_in_a_not_b |
| :--- | ---: |
| EXCEPT | 1 |
| LEFT JOIN IS NULL | 2 |
| NOT EXISTS | 2 |
| NOT IN | 0 |

`EXCEPT` treats the two `NULL`s as the same row and returns only `3`.
The join and `NOT EXISTS` use `=`, so `NULL` never matches and is reported as missing alongside `3`.
`NOT IN` returns nothing because `b` contains a `NULL`, the trap explained in [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md).
None is wrong in general; pick the one whose `NULL` semantics match the question.

### Example 3: the cost of UNION

```sql
CREATE TABLE s1 AS SELECT range AS id, range % 1000 AS k FROM range(5000000);
CREATE TABLE s2 AS SELECT range + 2500000 AS id, range % 1000 AS k FROM range(5000000);
SELECT COUNT(*) AS union_all_rows, SUM(id + k) AS chk FROM (SELECT id, k FROM s1 UNION ALL SELECT id, k FROM s2);
SELECT COUNT(*) AS union_rows, SUM(id + k) AS chk FROM (SELECT id, k FROM s1 UNION SELECT id, k FROM s2);
```

`UNION ALL` returns 10,000,000 rows and `UNION` returns 7,500,000, because the 2,500,000 overlapping ids are identical rows.
`EXPLAIN` shows the difference: the `UNION ALL` plan is two sequential scans feeding a `Union` operator, and the `UNION` plan adds a `Hash Group By` on both columns above it.
Over six runs on an Apple M3 Pro laptop with DuckDB 2.0.1, `UNION ALL` took 0.01 to 0.11 s and `UNION` took 0.79 to 1.24 s of wall time.
The absolute numbers are specific to that machine; the shape (an extra full hash aggregate over every row) holds on every engine.

### Example 4: two-way reconciliation with EXCEPT ALL

```sql
CREATE TABLE src AS SELECT * FROM (VALUES
  (1, 'shipped', 120.00),
  (2, 'shipped',  80.00),
  (3, 'pending',  NULL),
  (4, 'shipped', 200.00),
  (5, 'pending',  45.50),
  (6, 'pending',  NULL)
) t(order_id, status, amount);
CREATE TABLE tgt AS SELECT * FROM (VALUES
  (1, 'shipped', 120.00),
  (2, 'returned', 80.00),
  (3, 'pending',  NULL),
  (5, 'pending',  45.50),
  (5, 'pending',  45.50),
  (6, 'pending',  30.00),
  (9, 'shipped',  10.00)
) t(order_id, status, amount);

(SELECT 'missing_in_tgt' AS side, * FROM (SELECT * FROM src EXCEPT ALL SELECT * FROM tgt))
UNION ALL
(SELECT 'extra_in_tgt' AS side, * FROM (SELECT * FROM tgt EXCEPT ALL SELECT * FROM src))
ORDER BY order_id, side;
```

| side | order_id | status | amount |
| :--- | ---: | :--- | ---: |
| extra_in_tgt | 2 | returned | 80.00 |
| missing_in_tgt | 2 | shipped | 80.00 |
| missing_in_tgt | 4 | shipped | 200.00 |
| extra_in_tgt | 5 | pending | 45.50 |
| extra_in_tgt | 6 | pending | 30.00 |
| missing_in_tgt | 6 | pending | NULL |
| extra_in_tgt | 9 | shipped | 10.00 |

Every defect class appears: a changed row (2, 6) shows up once on each side, a lost row (4) only as missing, a duplicate load (5) and a stray row (9) only as extra.
Order 3 has `NULL` amounts on both sides and is correctly treated as matching.
Replacing `EXCEPT ALL` with `EXCEPT` on the target side reduces the extra rows from 4 to 3 and hides the duplicated order 5.

A key-based join comparison with `<>` misses one of the changes:

```sql
SELECT s.order_id
FROM src s JOIN tgt t USING (order_id)
WHERE s.status <> t.status OR s.amount <> t.amount
ORDER BY s.order_id;
```

| order_id |
| ---: |
| 2 |

Order 6 went from `NULL` to 30.00, and `NULL <> 30.00` is `UNKNOWN`; rewriting both comparisons with `IS DISTINCT FROM` returns 2 and 6.
The join form also cannot see the lost, duplicated or stray rows at all, which is why the set-based diff is the default reconciliation query.

For large tables, compare cheap fingerprints before running the row-level diff:

```sql
SELECT 'src' AS tbl, COUNT(*) AS rows_, SUM(hash(order_id, status, amount)) AS fingerprint FROM src
UNION ALL
SELECT 'tgt', COUNT(*), SUM(hash(order_id, status, amount)) FROM tgt
ORDER BY tbl;
```

| tbl | rows_ | fingerprint |
| :--- | ---: | ---: |
| src | 6 | 62138217349937560788 |
| tgt | 7 | 77608742566266040861 |

A sum of row hashes is independent of row order and sensitive to duplicates, unlike `XOR`, where two identical rows cancel out.
Run it per partition and diff only partitions whose fingerprints differ; hash functions differ between engines, so compute both sides on the same engine.

### Example 5: positional alignment and precedence

```sql
CREATE TABLE crm  (first_name VARCHAR, last_name VARCHAR);
CREATE TABLE shop (last_name VARCHAR, first_name VARCHAR);
INSERT INTO crm VALUES ('Ada', 'Lovelace');
INSERT INTO shop VALUES ('Hopper', 'Grace');
SELECT * FROM crm UNION ALL SELECT * FROM shop ORDER BY first_name;
SELECT * FROM crm UNION ALL BY NAME SELECT * FROM shop ORDER BY first_name;
```

| first_name | last_name |
| :--- | :--- |
| Ada | Lovelace |
| Hopper | Grace |

| first_name | last_name |
| :--- | :--- |
| Ada | Lovelace |
| Grace | Hopper |

Both columns are `VARCHAR`, so the positional union succeeds and puts Grace Hopper's surname in `first_name` without any error.
`UNION ALL BY NAME` matches columns by name and fills columns missing from one side with `NULL`; in dialects without it, list columns explicitly in every branch instead of `SELECT *`.

```sql
SELECT 'default' AS q, list(x ORDER BY x) AS rows_ FROM (SELECT 1 AS x UNION SELECT 2 INTERSECT SELECT 2)
UNION ALL
SELECT 'parenthesised', list(x ORDER BY x) FROM ((SELECT 1 AS x UNION SELECT 2) INTERSECT SELECT 2)
ORDER BY q;
```

| q | rows_ |
| :--- | :--- |
| default | [1, 2] |
| parenthesised | [2] |

`INTERSECT` binds first, so the default reads as `1 UNION (2 INTERSECT 2)`; PostgreSQL 18.7 returns the same `1, 2`.
Oracle documents equal precedence for all set operators, so the same text evaluates left to right there and returns only `2`.

### Example 6: limiting one branch

```sql
(SELECT x FROM a WHERE x IS NOT NULL ORDER BY x DESC LIMIT 1)
UNION ALL
(SELECT x FROM b WHERE x IS NOT NULL ORDER BY x DESC LIMIT 1)
ORDER BY x;
```

| x |
| ---: |
| 3 |
| 4 |

The parentheses are required: without them DuckDB rejects the query with `Parser Error: syntax error at or near "UNION"`, because `ORDER BY` and `LIMIT` may only follow the last branch, where they apply to the whole union.

## Pitfalls

- Writing `UNION` out of habit where the inputs are disjoint, paying for a full hash aggregate and shuffle that removes nothing.
- Writing `UNION ALL` where overlapping sources really do produce duplicates, then deduplicating later with `DISTINCT` on a wider query.
- Diffing tables with `EXCEPT` in one direction only, which misses rows that exist only in the target.
- Using `EXCEPT` instead of `EXCEPT ALL` in reconciliation, which hides duplicated loads.
- Using `SELECT *` in union branches, so a column reorder or addition upstream silently misaligns data.
- Relying on implicit type coercion between branches, which errors on PostgreSQL and silently produces strings on DuckDB.
- Expecting `EXCEPT` and `NOT IN` or a `LEFT JOIN` anti pattern to agree when keys are nullable.
- Mixing `UNION`, `EXCEPT` and `INTERSECT` without parentheses in code that must run on Oracle as well as other engines.
- Placing `ORDER BY` or `LIMIT` on an inner branch without parentheses, which either fails or applies to the whole result.

## Interview questions

> [!question]- sql-setop-union-vs-all | What is the difference between UNION and UNION ALL, and which should be the default?
> `UNION` removes duplicate rows across the combined result; `UNION ALL` keeps every row.
> Default to `UNION ALL`, because `UNION` adds a hash aggregate or sort over all rows and columns that is wasted when inputs cannot overlap.

> [!question]- sql-setop-except-all | A row appears 3 times in A and once in B. How many times does it appear in A EXCEPT B and in A EXCEPT ALL B?
> Zero times in `A EXCEPT B`, because the row exists in B.
> Twice in `A EXCEPT ALL B`, because bag difference subtracts multiplicities: $\max(3 - 1, 0) = 2$.

> [!question]- sql-setop-intersect-all | What multiplicity does INTERSECT ALL give a row that occurs m times on the left and n times on the right?
> $\min(m, n)$.
> `UNION ALL` gives $m + n$ and `EXCEPT ALL` gives $\max(m - n, 0)$.

> [!question]- sql-setop-null-semantics | Do set operations treat two NULLs as equal?
> Yes, rows are compared with distinctness, so `NULL` matches `NULL`.
> A join on `=` and `NOT IN` do not, so the same anti-join question can give different answers.

> [!question]- sql-setop-reconciliation | How do you prove a loaded table matches its source extract row for row?
> Run `source EXCEPT ALL target` and `target EXCEPT ALL source`; both must be empty.
> Two directions catch missing and extra rows, and `ALL` catches duplicates that set `EXCEPT` would hide.

> [!question]- sql-setop-join-diff | Why is a key-based join with <> comparisons a weaker table diff than EXCEPT?
> It cannot see rows missing from either side or duplicated rows, and `<>` misses changes to or from `NULL`.
> `EXCEPT ALL` in both directions compares whole rows null-safely and counts duplicates.

> [!question]- sql-setop-positional | Two tables have the same columns in different orders, and SELECT * FROM a UNION ALL SELECT * FROM b succeeds. What can go wrong?
> Columns are paired by position, so values land in the wrong columns whenever the types are compatible, with no error.
> List columns explicitly or use `UNION ALL BY NAME` where supported.

> [!question]- sql-setop-precedence | What does SELECT 1 UNION SELECT 2 INTERSECT SELECT 2 return?
> `1` and `2` in the standard and in PostgreSQL, DuckDB, SQL Server, MySQL and Snowflake, because `INTERSECT` binds tighter.
> Oracle documents equal precedence, so it evaluates left to right and returns `2`; parenthesize portable code.

> [!question]- sql-setop-large-diff | How do you reconcile two billion-row tables without diffing every row?
> Compare per-partition row counts and an order-independent fingerprint such as the sum of row hashes.
> Run the `EXCEPT ALL` diff only on partitions whose fingerprints differ.

> [!question]- sql-setop-no-except-all | How do you emulate EXCEPT ALL on SQL Server, which has only distinct EXCEPT?
> Number duplicates on both sides with `ROW_NUMBER() OVER (PARTITION BY <all columns> ORDER BY (SELECT NULL))`, then run `EXCEPT` on the numbered rows.
> The occurrence number makes each copy distinct, so distinct `EXCEPT` then subtracts multiplicities.

## Further reading

- DuckDB documentation, [Set Operations](https://duckdb.org/docs/stable/sql/query_syntax/setops) - bag and set variants and `UNION BY NAME`.
- MySQL Reference Manual, [Set Operations with UNION, INTERSECT, and EXCEPT](https://dev.mysql.com/doc/refman/8.4/en/set-operations.html) - precedence and result types.
- Microsoft Learn, [EXCEPT and INTERSECT](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/set-operators-except-and-intersect-transact-sql) - `NULL` handling and the anti semi join plan shape.
- Snowflake documentation, [Set operators](https://docs.snowflake.com/en/sql-reference/operators-query) - precedence and `BY NAME`.
- [Joins Deep Dive](04-Joins-Deep-Dive.md) - semi and anti joins, the key-based alternatives.
- [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) - where the two-way diff runs in a pipeline.
- Practice drills: the archived [Joining Data in SQL set theory clauses](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL/3%29%20Set%20theory%20clauses.sql).

## Related in the library

- [The-Data-Scientist archive: SQL for Interview Prep - Multiple](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/18-Career/Data-Scientist-Career-Path/14.%20SQL%20for%20Interview%20Prep/2.%20Multiple) - short drills including `UNION`, for extra practice.
