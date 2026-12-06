---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [aggregation-and-grouping]
est_hours: 4
aliases: [Analytic functions, OVER clause, Window frame]
sources: [DuckDB documentation - Window Functions https://duckdb.org/docs/stable/sql/functions/window_functions, PostgreSQL documentation - Window Function Calls https://www.postgresql.org/docs/current/sql-expressions.html, ISO/IEC 9075-2 SQL:2003 and SQL:2011 (window functions and GROUPS frames), Examples executed on DuckDB v2.0.1]
---

# Window Functions

## TL;DR

- A window function computes a value for every row from a set of related rows (its window) without collapsing those rows the way `GROUP BY` does.
- `PARTITION BY` chooses which rows are related, `ORDER BY` orders them, and the frame clause picks the slice of the ordered partition that feeds an aggregate.
- With `ORDER BY` and no frame, the default frame is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, so tied rows (peers) share one running value; write `ROWS` when you mean physical rows.
- `ROW_NUMBER` breaks ties arbitrarily, `RANK` leaves gaps after ties and `DENSE_RANK` does not; make `ROW_NUMBER` deterministic with a unique tiebreaker.
- Window functions run after `WHERE`, `GROUP BY` and `HAVING`, so you filter on them with `QUALIFY` or an outer query, never in `WHERE`.
- In distributed engines a window shuffles and sorts by its partition key, so a missing or skewed `PARTITION BY` funnels the data through one task.

## Learning objectives

- Explain `PARTITION BY`, `ORDER BY` and frame clauses and the default frame.
- Use `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `LAG`, `LEAD`, `FIRST_VALUE` and `LAST_VALUE`.
- Compute running totals, moving averages and percent-of-total with `ROWS`, `RANGE` and `GROUPS` frames.
- Use `QUALIFY` and explain where window functions are evaluated in the query.

## Core concepts

### What problem windows solve

Before window functions, "each order with its customer's total" needed a self-join or a correlated subquery against an aggregated copy of the table.
Both read the data twice and are easy to get wrong.
A window function attaches the aggregate to each row in a single pass over sorted data: every input row comes out, with extra columns computed from its neighbours.
Window functions entered the standard in SQL:2003, and SQL:2011 added `GROUPS` frames; every mainstream engine supports the core syntax, including PostgreSQL, SQL Server, MySQL 8, Oracle, Snowflake, BigQuery, Spark SQL and DuckDB.

### Anatomy of the OVER clause

```sql
function(args) OVER (
    PARTITION BY region           -- which rows belong together
    ORDER BY day                  -- order inside each partition
    ROWS BETWEEN 2 PRECEDING      -- frame: which ordered rows feed the function
         AND CURRENT ROW
)
```

```mermaid
flowchart LR
    T[Input rows] --> P[Partition by key]
    P --> S[Sort each partition by ORDER BY]
    S --> F[For each row, slide the frame]
    F --> O[Emit the row plus the computed value]
```

- **Partition.**
  Rows with equal `PARTITION BY` values form a partition; the function never sees rows from another partition.
  No `PARTITION BY` means one partition holding the whole result.
- **Order.**
  Ranking and offset functions (`ROW_NUMBER`, `LAG`) need it; aggregates use it to define running frames.
- **Frame.**
  Only aggregates and `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` use a frame; ranking and `LAG` and `LEAD` ignore it.

A `WINDOW w AS (...)` clause names a window once so several functions can share it, which also lets the engine compute them from one sort.

### Function families

| Family | Functions | Needs ORDER BY | Uses frame |
| :--- | :--- | :--- | :--- |
| Ranking | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `PERCENT_RANK`, `CUME_DIST` | yes | no |
| Offset | `LAG`, `LEAD` | yes | no |
| Value | `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` | usually | yes |
| Aggregate | `SUM`, `AVG`, `COUNT`, `MIN`, `MAX` and most other aggregates | for running frames | yes |

### Frames: ROWS, RANGE and GROUPS

The frame unit decides what "1 PRECEDING" means:

- `ROWS` counts physical rows, so the result depends on the exact row order.
- `RANGE` measures distance in the `ORDER BY` value, so `RANGE BETWEEN 7 PRECEDING AND CURRENT ROW` over a date is "the last seven days" even when days are missing; it requires exactly one numeric or temporal order key for offsets.
- `GROUPS` counts groups of peers, where peers are rows with equal `ORDER BY` values.

The default frame is the source of most window bugs.
With `ORDER BY` and no frame clause, the frame is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, which includes every peer of the current row.
Without `ORDER BY`, the frame is the entire partition.

### Where windows sit in query evaluation

```mermaid
flowchart LR
    A[FROM and JOIN] --> B[WHERE] --> C[GROUP BY] --> D[HAVING] --> E[Window functions] --> F[QUALIFY] --> G[SELECT list] --> H[DISTINCT] --> I[ORDER BY and LIMIT]
```

Because windows are evaluated after grouping, they can wrap aggregates: `SUM(SUM(amount)) OVER ()` is the grand total of the grouped sums.
Because they are evaluated after `WHERE`, a filter there cannot reference them.
`QUALIFY` filters on window results the way `HAVING` filters on aggregates; DuckDB, Snowflake, BigQuery, Databricks, Teradata and open-source Spark SQL (verified on 4.3.0) support it, while PostgreSQL and SQL Server need the window in a subquery or CTE with the filter outside.

### How engines execute them

A single-node engine hash-partitions or sorts the input by the partition and order keys, then streams each partition once.
Running aggregates over `UNBOUNDED PRECEDING` frames are incremental, and engines such as DuckDB use segment trees so arbitrary sliding frames stay close to $O(n \log n)$ overall.
A distributed engine first shuffles rows so each partition lands on one task, then sorts within it.
That makes the partition key a scaling decision: Spark logs `No Partition Defined for Window operation! Moving all data to a single partition` when a window has no `PARTITION BY`, and a partition key with one dominant value produces one straggler task.
See [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) for the skew remedies, which apply to windows as well.

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1) on this table:

```sql
CREATE TABLE sales AS
SELECT * FROM (VALUES
  ('2026-01-01'::DATE, 'north', 100),
  ('2026-01-02'::DATE, 'north', 150),
  ('2026-01-02'::DATE, 'north',  50),
  ('2026-01-03'::DATE, 'north', 150),
  ('2026-01-01'::DATE, 'south',  80),
  ('2026-01-02'::DATE, 'south', 120),
  ('2026-01-03'::DATE, 'south', 120)
) AS t(day, region, amount);
```

### Example 1: three ways to rank ties

```sql
SELECT region, day, amount,
       ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC, day) AS row_number,
       RANK()       OVER (PARTITION BY region ORDER BY amount DESC)      AS rank,
       DENSE_RANK() OVER (PARTITION BY region ORDER BY amount DESC)      AS dense_rank
FROM sales
ORDER BY region, amount DESC, day;
```

| region | day | amount | row_number | rank | dense_rank |
| :--- | :--- | ---: | ---: | ---: | ---: |
| north | 2026-01-02 | 150 | 1 | 1 | 1 |
| north | 2026-01-03 | 150 | 2 | 1 | 1 |
| north | 2026-01-01 | 100 | 3 | 3 | 2 |
| north | 2026-01-02 | 50 | 4 | 4 | 3 |
| south | 2026-01-02 | 120 | 1 | 1 | 1 |
| south | 2026-01-03 | 120 | 2 | 1 | 1 |
| south | 2026-01-01 | 80 | 3 | 3 | 2 |

The two 150s tie, so `RANK` gives both 1 and skips to 3, while `DENSE_RANK` continues at 2.
`ROW_NUMBER` must still number them 1 and 2; the `day` tiebreaker makes that choice deterministic.
Without it the engine may number the ties differently from run to run, which silently changes "pick the first row" deduplication results.

### Example 2: the default frame includes peers

```sql
SELECT day, amount,
       SUM(amount) OVER (ORDER BY day) AS default_frame,
       SUM(amount) OVER (ORDER BY day, amount
                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rows_frame
FROM sales
WHERE region = 'north'
ORDER BY day, amount;
```

| day | amount | default_frame | rows_frame |
| :--- | ---: | ---: | ---: |
| 2026-01-01 | 100 | 100 | 100 |
| 2026-01-02 | 50 | 300 | 150 |
| 2026-01-02 | 150 | 300 | 300 |
| 2026-01-03 | 150 | 450 | 450 |

Both 2026-01-02 rows are peers under `ORDER BY day`, so the default `RANGE` frame gives each the total through the end of that day: 300.
The `ROWS` frame accumulates one physical row at a time, which is what most people expect from a "running total".
Neither is wrong; they answer different questions, and the default answers "total through this date".

### Example 3: running total, moving average, change and share

```sql
WITH daily AS (
  SELECT region, day, SUM(amount) AS revenue
  FROM sales
  GROUP BY region, day
)
SELECT region, day, revenue,
       SUM(revenue) OVER (PARTITION BY region ORDER BY day) AS running_total,
       ROUND(AVG(revenue) OVER (PARTITION BY region ORDER BY day
                                ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 1) AS avg_2day,
       revenue - LAG(revenue) OVER (PARTITION BY region ORDER BY day) AS change,
       ROUND(100.0 * revenue / SUM(revenue) OVER (PARTITION BY region), 1) AS pct_of_region
FROM daily
ORDER BY region, day;
```

| region | day | revenue | running_total | avg_2day | change | pct_of_region |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| north | 2026-01-01 | 100 | 100 | 100.0 | NULL | 22.2 |
| north | 2026-01-02 | 200 | 300 | 150.0 | 100 | 44.4 |
| north | 2026-01-03 | 150 | 450 | 175.0 | -50 | 33.3 |
| south | 2026-01-01 | 80 | 80 | 80.0 | NULL | 25.0 |
| south | 2026-01-02 | 120 | 200 | 100.0 | 40 | 37.5 |
| south | 2026-01-03 | 120 | 320 | 120.0 | 0 | 37.5 |

Aggregating to one row per day first removes the peer problem from Example 2, so the default frame is now a true running total.
`LAG` returns `NULL` on each partition's first row; pass a default as the third argument (`LAG(revenue, 1, 0)`) when zero is the right answer.
`SUM(revenue) OVER (PARTITION BY region)` has no `ORDER BY`, so its frame is the whole partition and every row sees the region total.

### Example 4: top row per group with QUALIFY

```sql
SELECT region, day, amount
FROM sales
QUALIFY ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC, day) = 1
ORDER BY region;
```

| region | day | amount |
| :--- | :--- | ---: |
| north | 2026-01-02 | 150 |
| south | 2026-01-02 | 120 |

Putting the same predicate in `WHERE` fails with `Binder Error: WHERE clause cannot contain window functions!`.
In PostgreSQL or SQL Server, compute the row number in a CTE and filter in the outer query.
Use `RANK() ... = 1` instead when every tied winner should be returned.

### Example 5: the LAST_VALUE trap

```sql
SELECT region, day, amount,
       LAST_VALUE(amount) OVER (PARTITION BY region ORDER BY day, amount) AS last_default,
       LAST_VALUE(amount) OVER (PARTITION BY region ORDER BY day, amount
                                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_full
FROM sales
ORDER BY region, day, amount;
```

| region | day | amount | last_default | last_full |
| :--- | :--- | ---: | ---: | ---: |
| north | 2026-01-01 | 100 | 100 | 150 |
| north | 2026-01-02 | 50 | 50 | 150 |
| north | 2026-01-02 | 150 | 150 | 150 |
| north | 2026-01-03 | 150 | 150 | 150 |
| south | 2026-01-01 | 80 | 80 | 120 |
| south | 2026-01-02 | 120 | 120 | 120 |
| south | 2026-01-03 | 120 | 120 | 120 |

The default frame ends at the current row, so `LAST_VALUE` returns the current row's own value.
Extending the frame to `UNBOUNDED FOLLOWING` gives the partition's true last value; `FIRST_VALUE` with a descending order is an equivalent fix.

### Example 6: ROWS, RANGE and GROUPS side by side

```sql
SELECT day, amount,
  COUNT(*) OVER (ORDER BY amount ROWS   BETWEEN 1 PRECEDING AND CURRENT ROW) AS rows_1,
  COUNT(*) OVER (ORDER BY amount RANGE  BETWEEN 1 PRECEDING AND CURRENT ROW) AS range_1,
  COUNT(*) OVER (ORDER BY amount GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS groups_1
FROM sales
WHERE region = 'north'
ORDER BY amount, day;
```

| day | amount | rows_1 | range_1 | groups_1 |
| :--- | :--- | ---: | ---: | ---: |
| 2026-01-02 | 50 | 1 | 1 | 1 |
| 2026-01-01 | 100 | 2 | 1 | 2 |
| 2026-01-02 | 150 | 2 | 2 | 3 |
| 2026-01-03 | 150 | 2 | 2 | 3 |

For the 150 rows, `ROWS` sees the current row and one physical row before it, `RANGE` sees amounts from 149 to 150 (the two 150s), and `GROUPS` sees the 150 group plus the previous peer group (100).
`GROUPS` is supported by PostgreSQL 11 and later, SQLite and DuckDB, but not by every warehouse, so check the dialect before relying on it.

### Example 7: windows over aggregates

```sql
SELECT region,
       SUM(amount) AS revenue,
       ROUND(100.0 * SUM(amount) / SUM(SUM(amount)) OVER (), 1) AS pct_total
FROM sales
GROUP BY region
ORDER BY region;
```

| region | revenue | pct_total |
| :--- | ---: | ---: |
| north | 450 | 58.4 |
| south | 320 | 41.6 |

The inner `SUM` is the group aggregate; the outer `SUM(...) OVER ()` runs afterwards over the grouped rows, so no second query or join is needed.

## Pitfalls

- Relying on the default frame for running totals when the order key has duplicates; peers share one value, as Example 2 shows.
- Using `LAST_VALUE` or `NTH_VALUE` without widening the frame to `UNBOUNDED FOLLOWING`.
- Deduplicating with `ROW_NUMBER() = 1` on a non-unique order key, which picks an arbitrary row and makes reruns non-reproducible.
- Filtering a window result in `WHERE` instead of `QUALIFY` or an outer query.
- Filtering rows in `WHERE` before a window that was meant to see them, for example computing "rank among all products" after removing some products.
- Omitting `PARTITION BY` in Spark or another distributed engine, which moves the whole dataset onto one task.
- Using `RANGE` with a numeric offset on a timestamp in an engine that expects an interval, or on more than one order key.
- Computing `LAG`-based differences on data with missing dates and calling them day-over-day changes; join to a calendar first, as in [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md).

## Interview questions

> [!question]- sql-window-vs-group-by | How does a window function differ from GROUP BY?
> `GROUP BY` collapses each group into one output row.
> A window function keeps every input row and adds a value computed from that row's window.

> [!question]- sql-window-default-frame | What frame does a window with ORDER BY but no frame clause use?
> `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
> Rows that tie on the ORDER BY key are peers, so they all get the value through the last peer.

> [!question]- sql-window-no-order-frame | What frame does a window without ORDER BY use?
> The whole partition.
> That is why `SUM(x) OVER (PARTITION BY k)` returns the group total on every row.

> [!question]- sql-window-rank-functions | Given amounts 150, 150, 100, what do ROW_NUMBER, RANK and DENSE_RANK return in descending order?
> `ROW_NUMBER` returns 1, 2, 3 with the tie broken arbitrarily.
> `RANK` returns 1, 1, 3.
> `DENSE_RANK` returns 1, 1, 2.

> [!question]- sql-window-qualify | Why can you not filter on ROW_NUMBER() in WHERE, and what do you use instead?
> `WHERE` is evaluated before window functions, so their values do not exist yet.
> Use `QUALIFY` where the dialect supports it, otherwise compute the window in a subquery or CTE and filter outside.

> [!question]- sql-window-last-value | Why does LAST_VALUE(x) OVER (ORDER BY t) usually return the current row's x?
> The default frame ends at the current row (and its peers), so the last row of the frame is the current row.
> Widen the frame to `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.

> [!question]- sql-window-rows-range-groups | What is the difference between ROWS, RANGE and GROUPS frames?
> `ROWS` counts physical rows.
> `RANGE` measures distance in the ORDER BY value.
> `GROUPS` counts groups of peer rows with equal ORDER BY values.

> [!question]- sql-window-dedup-determinism | A dedup job keeps ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1 and gives different results on reruns. Why?
> Some ids have several rows with the same `updated_at`, and `ROW_NUMBER` breaks ties arbitrarily.
> Add a unique tiebreaker, such as an ingestion sequence number, to the ORDER BY.

> [!question]- sql-window-spark-no-partition | What happens when a Spark window function has no PARTITION BY?
> Spark moves every row into a single partition to sort it, so one task does all the work and may run out of memory.
> Partition by a key with enough distinct values, or compute the global part separately.

> [!question]- sql-window-percent-of-total | How do you compute each group's share of the grand total in one grouped query?
> `SUM(x) / SUM(SUM(x)) OVER ()`.
> The window runs after `GROUP BY`, so the outer `SUM` adds up the grouped sums.

## Further reading

- DuckDB documentation, [Window Functions](https://duckdb.org/docs/stable/sql/functions/window_functions) - syntax, frames and `QUALIFY`.
- PostgreSQL documentation, [Window Functions tutorial](https://www.postgresql.org/docs/current/tutorial-window.html) - a gentle first read.
- Viktor Leis et al., "Efficient Processing of Window Functions in Analytical SQL Queries", PVLDB 8(10), 2015 - the segment-tree approach engines use for sliding frames.
- [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md) - gaps and islands, sessionization and retention, all built on windows.
- Practice drills: the archived [PostgreSQL Summary Stats and Window Functions](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions) course and [Intermediate SQL window functions](../90-Archive/DataCamp-SQL/Intermediate-SQL/4.%20Window%20Functions.sql).

## Related in the library

- [The-Data-Scientist archive: SQL for Interview Prep - Window](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/18-Career/Data-Scientist-Career-Path/14.%20SQL%20for%20Interview%20Prep/3.%20Window) - short window-function drills for extra practice.
