---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [sql-patterns-for-analytics]
est_hours: 0.5
aliases: [SQL quick reference, DuckDB cheat sheet]
sources: [DuckDB documentation https://duckdb.org/docs/stable/sql/introduction, DuckDB documentation - Window Functions https://duckdb.org/docs/stable/sql/functions/window_functions, DuckDB documentation - MERGE INTO https://duckdb.org/docs/stable/sql/statements/merge_into, PostgreSQL documentation - SELECT https://www.postgresql.org/docs/current/sql-select.html, Every snippet executed on DuckDB v2.0.1]
---

# SQL Cheat Sheet

## TL;DR

- Every snippet on this page ran on DuckDB v2.0.1; syntax that is DuckDB-specific is marked, and portable alternatives are given where they exist.
- Logical order of evaluation: `FROM` and joins, `WHERE`, `GROUP BY`, `HAVING`, window functions, `QUALIFY`, `SELECT`, `DISTINCT`, `ORDER BY`, `LIMIT`.
- `NULL` is unknown, not a value: use `IS NULL`, `IS DISTINCT FROM` and `COALESCE`, and prefer `NOT EXISTS` to `NOT IN`.
- Make every `ROW_NUMBER` and every final `ORDER BY` deterministic with a unique tiebreaker.
- For other engines' syntax, see [SQL Dialects Compared](../02-SQL/16-SQL-Dialects-Compared.md); for practice, [SQL Interview Problems](../18-Interview-Prep/02-SQL-Interview-Problems.md).

## Query skeleton and evaluation order

```sql
WITH cte AS (SELECT ...)                    -- named subquery
SELECT DISTINCT t.k, SUM(x) AS s            -- 7, 8
FROM t JOIN u ON u.k = t.k                  -- 1
WHERE d >= DATE '2026-01-01'                -- 2
GROUP BY t.k                                -- 3
HAVING COUNT(*) > 1                         -- 4
QUALIFY ROW_NUMBER() OVER (ORDER BY s DESC) <= 10   -- 5 windows, 6 QUALIFY
ORDER BY s DESC, t.k                        -- 9
LIMIT 10 OFFSET 0;                          -- 10
```

```mermaid
flowchart LR
    A[FROM and JOIN] --> B[WHERE] --> C[GROUP BY] --> D[HAVING] --> E[Windows] --> F[QUALIFY] --> G[SELECT] --> H[DISTINCT] --> I[ORDER BY] --> J[LIMIT]
```

A column alias defined in `SELECT` cannot be used in `WHERE` in standard SQL, because `WHERE` runs first; filter on a window with `QUALIFY` or an outer query, as [Window Functions](../02-SQL/07-Window-Functions.md) explains.

## Filtering and expressions

| Task | Syntax |
| :--- | :--- |
| Set membership and ranges | `k IN ('a', 'b')`, `x BETWEEN 5 AND 50` (inclusive) |
| Pattern match | `k LIKE 'a%'`, `k ILIKE 'B'` (case-insensitive; DuckDB and PostgreSQL) |
| Null tests | `x IS NULL`, `x IS DISTINCT FROM 10` (true when one side is `NULL`) |
| Defaults | `COALESCE(x, 0)`, `NULLIF(x, 10)` (returns `NULL` when equal; guards division) |
| Conditionals | `CASE WHEN x IS NULL THEN 'missing' WHEN x > 20 THEN 'big' ELSE 'small' END` |
| Casts | `CAST('42' AS INTEGER)`, `'42'::INTEGER`, `TRY_CAST('abc' AS INTEGER)` returns `NULL` |
| Sort with nulls | `ORDER BY k NULLS LAST` |

[NULLs and Three-Valued Logic](../02-SQL/02-NULLs-and-Three-Valued-Logic.md) explains why `x = NULL` is never true.

## Aggregation

| Task | Syntax |
| :--- | :--- |
| Basic | `COUNT(*)`, `COUNT(x)` (non-null only), `COUNT(DISTINCT x)`, `SUM`, `AVG`, `MIN`, `MAX` |
| Conditional | `SUM(x) FILTER (WHERE d = DATE '2026-01-01')`, portable: `SUM(CASE WHEN ... THEN x END)` |
| Subtotals | `GROUP BY GROUPING SETS ((k, d), (k), ())`, `GROUP BY ROLLUP (k)`, `GROUP BY CUBE (k, d)` |
| Strings and lists | `string_agg(k, ',' ORDER BY id)`, `array_agg(id ORDER BY id)` |
| Order statistics | `median(x)`, `percentile_cont(0.9) WITHIN GROUP (ORDER BY x)`, `percentile_disc(...)` |
| Approximate | `approx_count_distinct(k)` (HyperLogLog sketch) |
| Value at max or min | `arg_max(id, d)`, `max_by(id, d)`, `arg_min(id, d)` (DuckDB) |
| Booleans | `bool_or(x > 20)`, `bool_and(x > 0)` |
| Group by all non-aggregates | `GROUP BY ALL` (DuckDB, Snowflake, Databricks) |

On the sample table `(1,'a',10), (2,'a',NULL), (3,'b',30)`, `COUNT(*)` for group `a` is 2 while `COUNT(x)` is 1, and `AVG(x)` is 10.0 because `NULL` is skipped, not counted as zero; [Aggregation and Grouping](../02-SQL/03-Aggregation-and-Grouping.md) covers the rules.

## Joins

| Join | Returns | Syntax |
| :--- | :--- | :--- |
| Inner | Matching pairs | `t JOIN u ON u.k = t.k` |
| Left outer | All left rows, `NULL` right columns when unmatched | `t LEFT JOIN u ON ...` |
| Full outer | All rows from both sides | `t FULL OUTER JOIN u ON ...` with `COALESCE(t.k, u.k)` |
| Semi | Left rows with a match, never duplicated | `WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)`; DuckDB also `t SEMI JOIN u ON ...` |
| Anti | Left rows without a match | `WHERE NOT EXISTS (...)`; DuckDB also `t ANTI JOIN u ON ...` |
| Self, non-equi | Pairs within a table | `t a JOIN t b ON a.k = b.k AND a.id < b.id` |
| Lateral | Per-row subquery that can see the left row | `FROM t, LATERAL (SELECT x * 2 AS x2) l` |
| As-of | Latest right row at or before the left row's time | `ASOF JOIN r ON r.k = t.k AND r.ts <= t.ts` (DuckDB) |

A predicate on the right table placed in `WHERE` after a `LEFT JOIN` silently turns it into an inner join; put it in `ON`.
Fan-out and join row counts are covered in [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md).

## Set operations

| Operation | Meaning |
| :--- | :--- |
| `UNION` | Rows from both, duplicates removed (costs a sort or hash). |
| `UNION ALL` | Rows from both, duplicates kept; use it unless you need deduplication. |
| `INTERSECT` | Rows in both. |
| `EXCEPT` | Rows in the first and not the second; DuckDB and PostgreSQL also accept `EXCEPT ALL`. |

See [Set Operations](../02-SQL/06-Set-Operations.md).

## CTEs and recursion

```sql
WITH RECURSIVE n(i) AS (
  SELECT 1
  UNION ALL
  SELECT i + 1 FROM n WHERE i < 3     -- termination condition
)
SELECT * FROM n;                       -- 1, 2, 3
```

Hierarchies, cycle guards and closure tables are in [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md).

## Window functions

```sql
SELECT id, k, x,
       ROW_NUMBER() OVER w, RANK() OVER w, DENSE_RANK() OVER w,
       LAG(x) OVER w, LEAD(x, 1, 0) OVER w,                        -- offset and default
       SUM(x) OVER (PARTITION BY k ORDER BY id
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),  -- running total
       AVG(x) OVER (PARTITION BY k ORDER BY d
                    RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW),  -- 7-day window
       FIRST_VALUE(x IGNORE NULLS) OVER w, NTILE(2) OVER w,
       SUM(x) OVER (PARTITION BY k) AS k_total                      -- whole partition
FROM t
WINDOW w AS (PARTITION BY k ORDER BY id)
ORDER BY id;

SELECT * FROM t
QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, id DESC) = 1;   -- latest row per key
```

| Remember | Why |
| :--- | :--- |
| `ORDER BY` without a frame means `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` | Peers share one running value. |
| No `ORDER BY` means the whole partition | `SUM(x) OVER (PARTITION BY k)` is the group total. |
| `LAST_VALUE` needs `... AND UNBOUNDED FOLLOWING` | The default frame ends at the current row. |
| `QUALIFY` exists in DuckDB, Snowflake, BigQuery and Databricks | Elsewhere filter in an outer query. |

## Dates and times

| Task | DuckDB syntax | Result on the sample |
| :--- | :--- | :--- |
| Truncate | `date_trunc('month', DATE '2026-03-15')` | `2026-03-01 00:00:00` (a timestamp) |
| Add an interval | `DATE '2026-03-15' + INTERVAL 1 MONTH` | `2026-04-15 00:00:00` |
| Difference | `date_diff('day', DATE '2026-01-01', DATE '2026-03-01')` | 59 |
| Part | `extract(dow FROM DATE '2026-03-15')` | 0 (Sunday) |
| Format and parse | `strftime(d, '%Y-%m')`, `strptime('2026-03-15 10:00', '%Y-%m-%d %H:%M')` | `2026-03`, a timestamp |
| Month end | `last_day(DATE '2026-02-10')` | `2026-02-28` |
| Convert zone | `TIMESTAMPTZ '2026-03-15 10:00:00+00' AT TIME ZONE 'America/New_York'` | `2026-03-15 06:00:00` |
| Calendar | `SELECT CAST(g AS DATE) FROM generate_series(DATE '2026-01-01', DATE '2026-01-03', INTERVAL 1 DAY) s(g)` | three rows |

Date functions differ most across engines; see [Dates, Times and Time Zones in SQL](../02-SQL/09-Dates-Times-and-Time-Zones-in-SQL.md).

## Strings and semi-structured data

| Task | Syntax |
| :--- | :--- |
| Case and whitespace | `lower`, `upper`, `trim` |
| Pieces | `substr('abcdef', 2, 3)` gives `bcd`, `split_part('a,b,c', ',', 2)` gives `b` |
| Replace | `replace('a-b', '-', '_')`, `regexp_replace('a1b2', '\d', '', 'g')` gives `ab` |
| Extract | `regexp_extract('order-123', '(\d+)', 1)` gives `123` |
| Concatenate | `'a' \|\| 'b'`, `concat_ws('\|', 'a', 'b')` |
| Hash | `md5('a')` |
| JSON path | `'{"a": {"b": [1, 2]}}'::JSON ->> '$.a.b[1]'` gives `2`, `json_extract_string(j, '$.a')` |
| Explode a list | `unnest([1, 2, 3])` |

JSON handling across engines is in [Strings, JSON and Semi-Structured Data](../02-SQL/10-Strings-JSON-and-Semi-Structured-Data.md).

## Writing data

```sql
INSERT INTO tgt VALUES (1, 'new') ON CONFLICT (id) DO UPDATE SET v = excluded.v;   -- upsert (DuckDB, PostgreSQL)

MERGE INTO tgt USING src ON tgt.id = src.id
WHEN MATCHED THEN UPDATE SET v = src.v
WHEN NOT MATCHED THEN INSERT VALUES (src.id, src.v);

UPDATE tgt SET v = 'x' WHERE id = 3;
DELETE FROM tgt WHERE id = 3;
CREATE OR REPLACE TABLE t2 AS SELECT * FROM t;
CREATE VIEW v1 AS SELECT k, SUM(x) AS s FROM t GROUP BY k;
ALTER TABLE t2 ADD COLUMN y INTEGER;
ALTER TABLE t2 RENAME COLUMN y TO z;
ALTER TABLE t2 DROP COLUMN z;
DESCRIBE t2;
```

The SQL standard treats a target row matched by several source rows as a cardinality violation, so deduplicate the source first; see [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md).

## Pivot and unpivot

```sql
SELECT d, SUM(x) FILTER (WHERE k = 'a') AS a, SUM(x) FILTER (WHERE k = 'b') AS b
FROM t GROUP BY d;                                         -- portable pivot

PIVOT t ON k USING SUM(x) GROUP BY d;                      -- DuckDB
UNPIVOT (SELECT 1 AS id, 10 AS q1, 20 AS q2) ON q1, q2 INTO NAME quarter VALUE amount;  -- DuckDB
```

## Plans

| Task | Syntax |
| :--- | :--- |
| Estimated plan | `EXPLAIN SELECT ...` |
| Executed plan with timings | `EXPLAIN ANALYZE SELECT ...` |

Reading plans is covered in [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md).
