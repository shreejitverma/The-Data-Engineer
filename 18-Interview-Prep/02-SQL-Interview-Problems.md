---
type: problem-set
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [sql-patterns-for-analytics]
est_hours: 6
aliases: [SQL interview questions, SQL coding round]
sources: [DuckDB documentation - Window Functions https://duckdb.org/docs/stable/sql/functions/window_functions, DuckDB documentation - QUALIFY clause https://duckdb.org/docs/stable/sql/query_syntax/qualify, DuckDB documentation - PIVOT statement https://duckdb.org/docs/stable/sql/statements/pivot, DuckDB documentation - Aggregate functions https://duckdb.org/docs/stable/sql/functions/aggregates, PostgreSQL documentation - Subquery Expressions (NOT IN with NULL) https://www.postgresql.org/docs/current/functions-subquery.html, Examples executed on DuckDB v2.0.1]
---

# SQL Interview Problems

## TL;DR

- Almost every data-engineering SQL round is one of about a dozen patterns: top-N per group, latest record per key, anti-join, gaps and islands, sessionization, running and rolling aggregates, period-over-period growth, funnels, cohorts, medians, point-in-time joins, interval overlap, hierarchies and pivots.
- Name the pattern aloud before writing code; interviewers score the recognition as much as the syntax.
- State the grain of every intermediate result, because most wrong answers come from a join or window that silently changes it.
- Make ties, `NULL`s, missing dates and duplicate events explicit: ask how they should behave, then prove your query handles them.
- Deterministic ordering (a unique tiebreaker in every `ROW_NUMBER` and every final `ORDER BY`) is the difference between a correct answer and a flaky one.

## Learning objectives

- Solve graded SQL interview problems, from easy to hard, under time pressure.
- Explain the reasoning, the grain and the edge cases aloud while writing the query.
- Verify every answer on small sample data designed to break naive solutions.
- Recognize the underlying pattern of each problem and link it to the note that teaches it.

## Core concepts

### How a SQL round is scored

A typical data-engineering SQL round is 30 to 60 minutes with two to four problems of rising difficulty, usually in a shared editor and sometimes against a live database.
Interviewers grade four things, roughly in this order:

1. **Correctness on edge cases.**
   Ties, `NULL`s, duplicates, empty groups and gaps in time are where candidates lose points, so the problems below seed each one on purpose.
2. **Pattern recognition.**
   Saying "this is gaps and islands" in the first minute signals that you have solved it before and lets you skip false starts.
3. **Communication.**
   Clarify the grain of the output, the tie rule and the treatment of `NULL`s before typing, then narrate each CTE as a step with a known grain.
4. **Efficiency awareness.**
   You are rarely asked to tune, but you should know which version avoids a second scan, why `NOT EXISTS` beats `NOT IN`, and what a window costs in a distributed engine (see [Query Plans and Optimization](../02-SQL/12-Query-Plans-and-Optimization.md)).

### A repeatable method

```mermaid
flowchart LR
    A[Restate the output grain] --> B[Ask about ties, NULLs, gaps, duplicates]
    B --> C[Name the pattern]
    C --> D[Build CTEs, one grain per step]
    D --> E[Run or trace on a tiny example]
    E --> F[State complexity and edge cases]
```

Write each step as a CTE whose name says what one row is (`daily`, `firsts`, `islands`).
This keeps the grain visible and lets you test each step in isolation, which is also how you debug when the interviewer reports a wrong number.

### Pattern catalog

| Pattern | Signal in the prompt | Core technique | Home note |
| :--- | :--- | :--- | :--- |
| Top-N per group | "top 3 per category", "second highest" | `ROW_NUMBER`, `RANK` or `DENSE_RANK` with `QUALIFY` | [Window Functions](../02-SQL/07-Window-Functions.md) |
| Latest record per key | "current state", "dedupe CDC" | `ROW_NUMBER() ... ORDER BY ts DESC, seq DESC = 1` | [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) |
| Anti-join | "customers with no orders" | `NOT EXISTS` or `LEFT JOIN ... IS NULL` | [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) |
| Gaps and islands | "consecutive days", "streaks" | date minus `ROW_NUMBER` is constant within an island | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| Sessionization | "sessions with a 30-minute timeout" | `LAG` gap flag, then running `SUM` of flags | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| Running and rolling | "running total", "7-day average" | window frames over a calendar-filled series | [Window Functions](../02-SQL/07-Window-Functions.md) |
| Period over period | "month-over-month", "year-over-year" | self-join on shifted date, `NULLIF` on the divisor | [Dates, Times and Time Zones in SQL](../02-SQL/09-Dates-Times-and-Time-Zones-in-SQL.md) |
| Funnel | "conversion from view to purchase" | first timestamp per step, ordered comparison | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| Cohort retention | "retention by signup month" | cohort key, month offset, distinct users over cohort size | [Metrics and Experimentation Data](../11-Analytics-Engineering/09-Metrics-and-Experimentation-Data.md) |
| Median and percentiles | "median latency per service" | `percentile_cont`, or row numbers around the middle | [Aggregation and Grouping](../02-SQL/03-Aggregation-and-Grouping.md) |
| Point-in-time join | "tier at the time of the order" | range join on `valid_from <= t < valid_to` | [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) |
| Interval overlap | "merge bookings", "peak concurrency" | running max of end, or a +1/-1 event sweep | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |
| Hierarchy | "all reports under a manager" | recursive CTE with a depth guard | [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) |
| Pivot | "one column per month" | conditional aggregation or `PIVOT` | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |

### Dialect notes that come up in interviews

- `QUALIFY` exists in DuckDB, Snowflake, BigQuery and Databricks; in PostgreSQL and SQL Server, compute the window in a CTE and filter outside, as [Window Functions](../02-SQL/07-Window-Functions.md) explains.
- `FILTER (WHERE ...)` on aggregates is standard SQL and works in PostgreSQL and DuckDB; elsewhere write `SUM(CASE WHEN ... THEN x END)`.
- Date arithmetic differs most across engines (`date_diff`, `DATEDIFF`, `AGE`, interval literals); say which dialect you are writing and see [SQL Dialects Compared](../02-SQL/16-SQL-Dialects-Compared.md).

## Worked examples

Every problem below was run on DuckDB v2.0.1 with `duckdb -no-agent -markdown < file.sql`, and every output table is the real output.
Each problem builds its own tiny table so it can be pasted on its own.
Difficulty follows common interview calibration: easy problems need one technique, medium problems combine two, hard problems need a design decision.

### Problem 1 (easy): second-highest salary per department

Return each department's second-highest distinct salary, and `NULL` for departments that have none.

```sql
CREATE TABLE employees AS SELECT * FROM (VALUES
 (1,'Ana','eng',180),(2,'Bo','eng',200),(3,'Cy','eng',200),(4,'Di','eng',150),
 (5,'Ed','ops',90),(6,'Fay','ops',120),(7,'Gus','data',160)
) t(emp_id,name,dept,salary);

SELECT d.dept, MAX(r.salary) AS second_highest
FROM (SELECT DISTINCT dept FROM employees) d
LEFT JOIN (
  SELECT dept, salary FROM employees
  QUALIFY DENSE_RANK() OVER (PARTITION BY dept ORDER BY salary DESC) = 2
) r USING (dept)
GROUP BY d.dept
ORDER BY d.dept;
```

| dept | second_highest |
| :--- | ---: |
| data | NULL |
| eng | 180 |
| ops | 90 |

**Pattern:** top-N per group with `DENSE_RANK`.
Two engineers earn 200, so `ROW_NUMBER` would return 200 as "second highest" and `RANK` would skip straight to 3; only `DENSE_RANK` treats "second-highest salary" as the second distinct value.
The outer `LEFT JOIN` from the list of departments keeps `data`, which has one employee; filtering the ranked rows alone would silently drop it.
Ask whether the interviewer wants the salary or the employees who earn it; for the employees, drop the `MAX` and return names.

### Problem 2 (easy): customers with no orders, and the NOT IN trap

```sql
CREATE TABLE customers AS SELECT * FROM (VALUES (1,'acme'),(2,'globex'),(3,'initech'),(4,'umbrella')) t(customer_id,name);
CREATE TABLE orders AS SELECT * FROM (VALUES (10,1),(11,1),(12,3),(13,NULL)) t(order_id,customer_id);

SELECT 'not_in' AS method, COUNT(*) AS customers_without_orders
FROM customers WHERE customer_id NOT IN (SELECT customer_id FROM orders)
UNION ALL
SELECT 'not_exists', COUNT(*)
FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)
UNION ALL
SELECT 'left_join_is_null', COUNT(*)
FROM customers c LEFT JOIN orders o ON o.customer_id = c.customer_id WHERE o.order_id IS NULL;
```

| method | customers_without_orders |
| :--- | ---: |
| not_in | 0 |
| not_exists | 2 |
| left_join_is_null | 2 |

**Pattern:** anti-join.
One order has a `NULL` customer, so `customer_id NOT IN (1, 1, 3, NULL)` evaluates to `UNKNOWN` for every customer and the query returns nothing; [NULLs and Three-Valued Logic](../02-SQL/02-NULLs-and-Three-Valued-Logic.md) explains why.
`NOT EXISTS` is `NULL`-safe and most optimizers plan it as a hash anti-join; the `NOT EXISTS` version returns customers 2 (globex) and 4 (umbrella).
The `LEFT JOIN ... IS NULL` form is also correct, provided the `IS NULL` test is on a column that is never `NULL` in a matched row, such as the right side's primary key.

### Problem 3 (easy): find and remove duplicate users

Emails are duplicates when they match after trimming and lower-casing; keep the lowest `user_id`.

```sql
CREATE TABLE users AS SELECT * FROM (VALUES
 (1,'a@x.com'),(2,'B@x.com'),(3,'b@x.com '),(4,'c@x.com'),(5,'a@x.com')
) t(user_id,email);

SELECT lower(trim(email)) AS email_norm, COUNT(*) AS n, list(user_id ORDER BY user_id) AS user_ids
FROM users GROUP BY ALL HAVING COUNT(*) > 1 ORDER BY email_norm;
```

| email_norm | n | user_ids |
| :--- | ---: | :--- |
| a@x.com | 2 | [1, 5] |
| b@x.com | 2 | [2, 3] |

```sql
DELETE FROM users
WHERE user_id IN (
  SELECT user_id FROM users
  QUALIFY ROW_NUMBER() OVER (PARTITION BY lower(trim(email)) ORDER BY user_id) > 1
);
SELECT * FROM users ORDER BY user_id;
```

| user_id | email |
| :--- | :--- |
| 1 | a@x.com |
| 2 | B@x.com |
| 4 | c@x.com |

**Pattern:** duplicate detection, then keep-one deletion.
The normalization rule is the real question: without `lower(trim(...))` the query finds one duplicate pair instead of two.
In a pipeline you would rarely delete in place; you would build the deduplicated table with the same `QUALIFY` and swap it in, which is idempotent and reviewable.

### Problem 4 (medium): current state from a CDC change log

Each change row carries the new tier, an update timestamp, the log sequence number (`lsn`) and an operation (`u` for upsert, `d` for delete).
Return the current row for each customer, excluding deleted customers.

```sql
CREATE TABLE customer_changes AS SELECT * FROM (VALUES
 (1,'gold',  TIMESTAMP '2026-03-01 10:00', 101, 'u'),
 (1,'silver',TIMESTAMP '2026-03-02 09:00', 102, 'u'),
 (1,'bronze',TIMESTAMP '2026-03-02 09:00', 103, 'u'),
 (2,'gold',  TIMESTAMP '2026-03-01 08:00', 104, 'u'),
 (2,'gold',  TIMESTAMP '2026-03-03 08:00', 105, 'd'),
 (3,'silver',TIMESTAMP '2026-03-02 12:00', 106, 'u')
) t(customer_id,tier,updated_at,lsn,op);

SELECT customer_id, tier, updated_at, lsn
FROM customer_changes
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, lsn DESC) = 1
   AND op <> 'd'
ORDER BY customer_id;
```

| customer_id | tier | updated_at | lsn |
| ---: | :--- | :--- | ---: |
| 1 | bronze | 2026-03-02 09:00:00 | 103 |
| 3 | silver | 2026-03-02 12:00:00 | 106 |

**Pattern:** latest record per key.
Customer 1 has two changes at the same second; without `lsn` as a tiebreaker, `ROW_NUMBER` could return silver on one run and bronze on the next.
The delete filter must run after ranking: filtering `op <> 'd'` in `WHERE` would make customer 2's older `gold` row the "latest" and resurrect a deleted customer.
This is the batch form of what [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) pipelines apply with `MERGE`.

### Problem 5 (medium): top two products per category with ties

```sql
CREATE TABLE sales AS SELECT * FROM (VALUES
 ('toys','yo-yo',50),('toys','kite',80),('toys','ball',80),('toys','puzzle',30),
 ('books','novel',120),('books','atlas',40),('books','comic',40),('books','poems',40)
) t(category,product,revenue);

SELECT category, product, revenue, rnk
FROM (SELECT *, RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS rnk FROM sales)
WHERE rnk <= 2
ORDER BY category, rnk, product;
```

| category | product | revenue | rnk |
| :--- | :--- | ---: | ---: |
| books | novel | 120 | 1 |
| books | atlas | 40 | 2 |
| books | comic | 40 | 2 |
| books | poems | 40 | 2 |
| toys | ball | 80 | 1 |
| toys | kite | 80 | 1 |

**Pattern:** top-N per group, with the tie policy as the design decision.
`RANK` returns every product tied at the cut-off, so "top two" in books returns four rows and toys returns two tied winners and no rank 2.
`ROW_NUMBER` returns exactly two rows per category but must pick among ties with an explicit tiebreaker; `DENSE_RANK <= 2` returns the top two revenue levels.
Ask which one the business wants; each is right for a different question.

### Problem 6 (medium): running total and 3-day average with missing days

```sql
CREATE TABLE daily_revenue AS SELECT * FROM (VALUES
 (DATE '2026-01-01',100),(DATE '2026-01-02',200),(DATE '2026-01-04',50),(DATE '2026-01-05',150)
) t(day,revenue);

WITH calendar AS (
  SELECT CAST(d AS DATE) AS day
  FROM generate_series(DATE '2026-01-01', DATE '2026-01-05', INTERVAL 1 DAY) g(d)
), filled AS (
  SELECT c.day, COALESCE(r.revenue, 0) AS revenue
  FROM calendar c LEFT JOIN daily_revenue r USING (day)
)
SELECT day, revenue,
       SUM(revenue) OVER (ORDER BY day) AS running_total,
       ROUND(AVG(revenue) OVER (ORDER BY day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS avg_3day
FROM filled
ORDER BY day;
```

| day | revenue | running_total | avg_3day |
| :--- | ---: | ---: | ---: |
| 2026-01-01 | 100 | 100 | 100.0 |
| 2026-01-02 | 200 | 300 | 150.0 |
| 2026-01-03 | 0 | 300 | 100.0 |
| 2026-01-04 | 50 | 350 | 83.3 |
| 2026-01-05 | 150 | 500 | 66.7 |

Without the calendar, the two frame types disagree with each other and with the filled answer:

```sql
SELECT day, revenue,
       ROUND(AVG(revenue) OVER (ORDER BY day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS avg_3rows,
       ROUND(AVG(revenue) OVER (ORDER BY day RANGE BETWEEN INTERVAL 2 DAY PRECEDING AND CURRENT ROW), 1) AS avg_3days
FROM daily_revenue ORDER BY day;
```

| day | revenue | avg_3rows | avg_3days |
| :--- | ---: | ---: | ---: |
| 2026-01-01 | 100 | 100.0 | 100.0 |
| 2026-01-02 | 200 | 150.0 | 150.0 |
| 2026-01-04 | 50 | 116.7 | 125.0 |
| 2026-01-05 | 150 | 133.3 | 100.0 |

**Pattern:** rolling aggregate over a dense calendar.
`ROWS` on sparse data reaches back across the gap to January 1, so its "3-day" average on January 4 actually covers four calendar days.
`RANGE` with an interval keeps the calendar window but averages only the days present, so a missing day counts as absent rather than as zero (125.0 versus 83.3).
Which is right depends on whether a missing day means "no sales" or "no data"; ask, and if it means no sales, fill the calendar as shown.

### Problem 7 (medium): month-over-month and year-over-year growth

```sql
CREATE TABLE monthly AS SELECT * FROM (VALUES
 (DATE '2025-01-01',0),(DATE '2025-02-01',120),(DATE '2025-03-01',150),
 (DATE '2026-01-01',90),(DATE '2026-02-01',150),(DATE '2026-03-01',120)
) t(month,revenue);

SELECT m.month, m.revenue,
       ROUND(100.0 * (m.revenue - LAG(m.revenue) OVER w) / NULLIF(LAG(m.revenue) OVER w, 0), 1) AS lag_pct,
       ROUND(100.0 * (m.revenue - p.revenue) / NULLIF(p.revenue, 0), 1) AS mom_pct,
       ROUND(100.0 * (m.revenue - y.revenue) / NULLIF(y.revenue, 0), 1) AS yoy_pct
FROM monthly m
LEFT JOIN monthly p ON p.month = m.month - INTERVAL 1 MONTH
LEFT JOIN monthly y ON y.month = m.month - INTERVAL 1 YEAR
WINDOW w AS (ORDER BY m.month)
ORDER BY m.month;
```

| month | revenue | lag_pct | mom_pct | yoy_pct |
| :--- | ---: | ---: | ---: | ---: |
| 2025-01-01 | 0 | NULL | NULL | NULL |
| 2025-02-01 | 120 | NULL | NULL | NULL |
| 2025-03-01 | 150 | 25.0 | 25.0 | NULL |
| 2026-01-01 | 90 | -40.0 | NULL | NULL |
| 2026-02-01 | 150 | 66.7 | 66.7 | 25.0 |
| 2026-03-01 | 120 | -20.0 | -20.0 | -20.0 |

**Pattern:** period-over-period comparison.
`LAG` compares with the previous row, not the previous month, so it reports January 2026 as -40% against March 2025; the self-join on `month - INTERVAL 1 MONTH` correctly returns `NULL` because December 2025 is missing.
`NULLIF(prev, 0)` turns growth from zero into `NULL` instead of a division error (February 2025).
In a real model, join to a month calendar first, then `LAG` is safe again.

### Problem 8 (medium): users with a streak of at least three consecutive login days

```sql
CREATE TABLE logins AS SELECT * FROM (VALUES
 (1,DATE '2026-02-01'),(1,DATE '2026-02-02'),(1,DATE '2026-02-02'),(1,DATE '2026-02-03'),
 (1,DATE '2026-02-05'),(2,DATE '2026-02-01'),(2,DATE '2026-02-03'),(2,DATE '2026-02-04'),
 (3,DATE '2026-02-10'),(3,DATE '2026-02-11'),(3,DATE '2026-02-12'),(3,DATE '2026-02-13')
) t(user_id,login_date);

WITH days AS (SELECT DISTINCT user_id, login_date FROM logins),
islands AS (
  SELECT user_id, login_date,
         login_date - CAST(ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY login_date) AS INTEGER) AS island
  FROM days
)
SELECT user_id, MIN(login_date) AS streak_start, MAX(login_date) AS streak_end, COUNT(*) AS days
FROM islands
GROUP BY user_id, island
HAVING COUNT(*) >= 3
ORDER BY user_id, streak_start;
```

| user_id | streak_start | streak_end | days |
| ---: | :--- | :--- | ---: |
| 1 | 2026-02-01 | 2026-02-03 | 3 |
| 3 | 2026-02-10 | 2026-02-13 | 4 |

**Pattern:** gaps and islands.
Within a run of consecutive dates, the date and the row number both increase by one per row, so their difference is constant and identifies the island.
The `DISTINCT` step is essential: user 1 logged in twice on February 2, and without it the second row would advance the row number without advancing the date and split the streak.

### Problem 9 (medium): sessionize clicks with a 30-minute inactivity timeout

```sql
CREATE TABLE events AS SELECT * FROM (VALUES
 (1,TIMESTAMP '2026-04-01 09:00'),(1,TIMESTAMP '2026-04-01 09:10'),(1,TIMESTAMP '2026-04-01 09:45'),
 (1,TIMESTAMP '2026-04-01 09:50'),(1,TIMESTAMP '2026-04-01 11:00'),
 (2,TIMESTAMP '2026-04-01 09:00'),(2,TIMESTAMP '2026-04-01 09:29')
) t(user_id,ts);

WITH flagged AS (
  SELECT user_id, ts,
         CASE WHEN ts - LAG(ts) OVER (PARTITION BY user_id ORDER BY ts) <= INTERVAL 30 MINUTE
              THEN 0 ELSE 1 END AS is_new_session
  FROM events
), numbered AS (
  SELECT *, SUM(is_new_session) OVER (PARTITION BY user_id ORDER BY ts
                                      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_no
  FROM flagged
)
SELECT user_id, session_no, MIN(ts) AS session_start, MAX(ts) AS session_end,
       COUNT(*) AS events, date_diff('minute', MIN(ts), MAX(ts)) AS minutes
FROM numbered
GROUP BY user_id, session_no
ORDER BY user_id, session_no;
```

| user_id | session_no | session_start | session_end | events | minutes |
| ---: | ---: | :--- | :--- | ---: | ---: |
| 1 | 1 | 2026-04-01 09:00:00 | 2026-04-01 09:10:00 | 2 | 10 |
| 1 | 2 | 2026-04-01 09:45:00 | 2026-04-01 09:50:00 | 2 | 5 |
| 1 | 3 | 2026-04-01 11:00:00 | 2026-04-01 11:00:00 | 1 | 0 |
| 2 | 1 | 2026-04-01 09:00:00 | 2026-04-01 09:29:00 | 2 | 29 |

**Pattern:** sessionization, a gaps-and-islands variant on timestamps.
The first event of each user has `LAG = NULL`, the comparison is `UNKNOWN`, and the `ELSE 1` branch correctly starts a session.
Keep the `RANGE` frame (the default) for the running sum: two events with the same timestamp are peers, so both get the same session number whatever order `LAG` saw them in.
A `ROWS` frame over `ORDER BY ts` can split them, because the tie order in the running sum need not match the tie order in `LAG`, and the event flagged 0 can land in the previous session; with `ROWS`, add a unique event id to both `ORDER BY` clauses.
The follow-up is usually "do this in streaming", where the answer is a session window with a gap of 30 minutes; see [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).

### Problem 10 (medium): ordered funnel conversion

A user converts at a step only if the step happens after the previous step.

```sql
CREATE TABLE funnel_events AS SELECT * FROM (VALUES
 (1,'view',TIMESTAMP '2026-05-01 10:00'),(1,'cart',TIMESTAMP '2026-05-01 10:05'),(1,'purchase',TIMESTAMP '2026-05-01 10:09'),
 (2,'view',TIMESTAMP '2026-05-01 11:00'),(2,'cart',TIMESTAMP '2026-05-01 11:02'),
 (3,'cart',TIMESTAMP '2026-05-01 09:00'),(3,'view',TIMESTAMP '2026-05-01 09:30'),(3,'purchase',TIMESTAMP '2026-05-01 09:40'),
 (4,'view',TIMESTAMP '2026-05-01 12:00'),(4,'view',TIMESTAMP '2026-05-01 12:01'),
 (5,'view',TIMESTAMP '2026-05-01 13:00'),(5,'purchase',TIMESTAMP '2026-05-01 13:05')
) t(user_id,event,ts);

WITH firsts AS (
  SELECT user_id,
         MIN(ts) FILTER (WHERE event = 'view') AS t_view,
         MIN(ts) FILTER (WHERE event = 'cart') AS t_cart,
         MIN(ts) FILTER (WHERE event = 'purchase') AS t_purchase
  FROM funnel_events GROUP BY user_id
), steps AS (
  SELECT user_id,
         t_view IS NOT NULL AS s1,
         t_view IS NOT NULL AND t_cart > t_view AS s2,
         t_view IS NOT NULL AND t_cart > t_view AND t_purchase > t_cart AS s3
  FROM firsts
)
SELECT COUNT(*) FILTER (WHERE s1) AS viewed,
       COUNT(*) FILTER (WHERE s2) AS carted_after_view,
       COUNT(*) FILTER (WHERE s3) AS purchased_after_cart,
       ROUND(100.0 * COUNT(*) FILTER (WHERE s2) / COUNT(*) FILTER (WHERE s1), 1) AS view_to_cart_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE s3) / COUNT(*) FILTER (WHERE s2), 1) AS cart_to_purchase_pct
FROM steps;
```

| viewed | carted_after_view | purchased_after_cart | view_to_cart_pct | cart_to_purchase_pct |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 2 | 1 | 40.0 | 50.0 |

**Pattern:** funnel with ordered steps.
User 3 carted before viewing and user 5 bought without carting, so neither counts past the view step; counting distinct users per event would report 3 carts and 3 purchases.
Collapsing to one row per user with `MIN(ts) FILTER` keeps the grain at the user, so duplicate events (user 4's two views) cannot inflate counts.
The usual follow-up adds a conversion window ("purchase within 24 hours of view"), which is one more predicate on the timestamps.

### Problem 11 (medium): monthly cohort retention

```sql
CREATE TABLE signups AS SELECT * FROM (VALUES
 (1,DATE '2026-01-05'),(2,DATE '2026-01-20'),(3,DATE '2026-01-31'),(4,DATE '2026-02-02'),(5,DATE '2026-02-14')
) t(user_id,signup_date);
CREATE TABLE activity AS SELECT * FROM (VALUES
 (1,DATE '2026-01-06'),(1,DATE '2026-02-10'),(1,DATE '2026-03-03'),(2,DATE '2026-02-01'),
 (2,DATE '2026-02-15'),(3,DATE '2026-03-01'),(4,DATE '2026-02-03'),(4,DATE '2026-03-09'),(5,DATE '2026-02-20')
) t(user_id,active_date);

WITH cohort AS (
  SELECT user_id, CAST(date_trunc('month', signup_date) AS DATE) AS cohort_month FROM signups
), acts AS (
  SELECT DISTINCT a.user_id, c.cohort_month,
         date_diff('month', c.cohort_month, date_trunc('month', a.active_date)) AS month_n
  FROM activity a JOIN cohort c USING (user_id)
), horizon AS (
  SELECT CAST(date_trunc('month', MAX(active_date)) AS DATE) AS last_month FROM activity
), sizes AS (
  SELECT cohort_month, COUNT(*) AS cohort_size FROM cohort GROUP BY cohort_month
)
SELECT s.cohort_month, s.cohort_size,
       ROUND(100.0 * COUNT(DISTINCT a.user_id) FILTER (WHERE a.month_n = 0) / s.cohort_size, 1) AS m0_pct,
       ROUND(100.0 * COUNT(DISTINCT a.user_id) FILTER (WHERE a.month_n = 1) / s.cohort_size, 1) AS m1_pct,
       CASE WHEN s.cohort_month + INTERVAL 2 MONTH <= h.last_month
            THEN ROUND(100.0 * COUNT(DISTINCT a.user_id) FILTER (WHERE a.month_n = 2) / s.cohort_size, 1)
       END AS m2_pct
FROM sizes s CROSS JOIN horizon h LEFT JOIN acts a USING (cohort_month)
GROUP BY s.cohort_month, s.cohort_size, h.last_month
ORDER BY s.cohort_month;
```

| cohort_month | cohort_size | m0_pct | m1_pct | m2_pct |
| :--- | ---: | ---: | ---: | ---: |
| 2026-01-01 | 3 | 33.3 | 66.7 | 66.7 |
| 2026-02-01 | 2 | 100.0 | 50.0 | NULL |

**Pattern:** cohort retention matrix.
The denominator is the cohort size from `signups`, not the number of active users, or a cohort where nobody returns would vanish instead of showing 0%.
The February cohort's month 2 is April, which the data has not reached, so it is `NULL` (unknown) rather than 0.0 (churned); reporting 0 there is the most common retention bug in dashboards.
User 3 signed up on January 31 and is "month 1" active on any February day, which is why some teams prefer 30-day offsets from the signup date; state the convention.

### Problem 12 (medium): median and p90 latency per service

```sql
CREATE TABLE latency AS SELECT * FROM (VALUES
 ('api',120),('api',80),('api',300),('api',100),('db',5),('db',9),('db',7)
) t(service,ms);

SELECT service,
       median(ms) AS median_builtin,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS p50_cont,
       percentile_disc(0.5) WITHIN GROUP (ORDER BY ms) AS p50_disc,
       ROUND(quantile_cont(ms, 0.9), 1) AS p90_cont
FROM latency GROUP BY service ORDER BY service;
```

| service | median_builtin | p50_cont | p50_disc | p90_cont |
| :--- | ---: | ---: | ---: | ---: |
| api | 110.0 | 110.0 | 100 | 246.0 |
| db | 7.0 | 7.0 | 7 | 8.6 |

When the interviewer forbids percentile functions:

```sql
WITH ranked AS (
  SELECT service, ms,
         ROW_NUMBER() OVER (PARTITION BY service ORDER BY ms) AS rn,
         COUNT(*) OVER (PARTITION BY service) AS n
  FROM latency
)
SELECT service, AVG(ms) AS median_manual
FROM ranked
WHERE rn IN ((n + 1) // 2, (n + 2) // 2)
GROUP BY service ORDER BY service;
```

| service | median_manual |
| :--- | ---: |
| api | 110.0 |
| db | 7.0 |

**Pattern:** order statistics per group.
`percentile_cont` interpolates (110 is halfway between 100 and 120), while `percentile_disc` returns an actual value from the data (100); latency SLOs usually want the discrete form so the number is a real observation.
The manual version picks the one middle row for odd `n` and averages the two middle rows for even `n`, because `(n + 1) // 2` and `(n + 2) // 2` coincide only when `n` is odd.
At warehouse scale, exact percentiles need a full sort per group; `approx_quantile` (DuckDB) and `APPROX_PERCENTILE` (Spark, Trino) use sketches instead.

### Problem 13 (hard): point-in-time join to an SCD Type 2 dimension

Attach to each order the customer tier that was valid on the order date, plus the current tier.

```sql
CREATE TABLE dim_customer AS SELECT * FROM (VALUES
 (1001,1,'bronze',DATE '2025-01-01',DATE '2026-02-15',false),
 (1002,1,'gold',  DATE '2026-02-15',DATE '9999-12-31',true),
 (1003,2,'silver',DATE '2025-06-01',DATE '9999-12-31',true)
) t(customer_sk,customer_id,tier,valid_from,valid_to,is_current);
CREATE TABLE fct_orders_raw AS SELECT * FROM (VALUES
 (1,1,DATE '2026-02-14',100),(2,1,DATE '2026-02-15',200),(3,2,DATE '2026-03-01',50),(4,3,DATE '2026-03-01',75)
) t(order_id,customer_id,order_date,amount);

SELECT o.order_id, o.customer_id, o.order_date, d.customer_sk,
       COALESCE(d.tier, 'unknown') AS tier_at_order, cur.tier AS tier_now
FROM fct_orders_raw o
LEFT JOIN dim_customer d
  ON d.customer_id = o.customer_id
 AND o.order_date >= d.valid_from AND o.order_date < d.valid_to
LEFT JOIN dim_customer cur
  ON cur.customer_id = o.customer_id AND cur.is_current
ORDER BY o.order_id;
```

| order_id | customer_id | order_date | customer_sk | tier_at_order | tier_now |
| ---: | ---: | :--- | ---: | :--- | :--- |
| 1 | 1 | 2026-02-14 | 1001 | bronze | gold |
| 2 | 1 | 2026-02-15 | 1002 | gold | gold |
| 3 | 2 | 2026-03-01 | 1003 | silver | silver |
| 4 | 3 | 2026-03-01 | NULL | unknown | NULL |

**Pattern:** range (as-of) join.
The half-open interval `valid_from <= t < valid_to` puts the order on February 15 in exactly one version; a closed `BETWEEN` would match both rows and double the order's revenue.
The `LEFT JOIN` keeps order 4, whose customer has not arrived in the dimension yet; a production model maps it to an "unknown member" surrogate key and repairs it later, as [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) describes.
Loading the surrogate key into the fact at write time avoids this range join on every read.

### Problem 14 (hard): merge overlapping bookings and find peak concurrency

```sql
CREATE TABLE bookings AS SELECT * FROM (VALUES
 ('r1',TIMESTAMP '2026-06-01 09:00',TIMESTAMP '2026-06-01 10:00'),
 ('r1',TIMESTAMP '2026-06-01 09:30',TIMESTAMP '2026-06-01 11:00'),
 ('r1',TIMESTAMP '2026-06-01 11:00',TIMESTAMP '2026-06-01 11:30'),
 ('r1',TIMESTAMP '2026-06-01 13:00',TIMESTAMP '2026-06-01 14:00'),
 ('r2',TIMESTAMP '2026-06-01 09:00',TIMESTAMP '2026-06-01 09:15')
) t(room,start_ts,end_ts);

WITH ordered AS (
  SELECT *, MAX(end_ts) OVER (PARTITION BY room ORDER BY start_ts, end_ts
                              ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_max_end
  FROM bookings
), grp AS (
  SELECT *, SUM(CASE WHEN prev_max_end >= start_ts THEN 0 ELSE 1 END)
              OVER (PARTITION BY room ORDER BY start_ts, end_ts ROWS UNBOUNDED PRECEDING) AS g
  FROM ordered
)
SELECT room, MIN(start_ts) AS merged_start, MAX(end_ts) AS merged_end, COUNT(*) AS bookings
FROM grp GROUP BY room, g ORDER BY room, merged_start;
```

| room | merged_start | merged_end | bookings |
| :--- | :--- | :--- | ---: |
| r1 | 2026-06-01 09:00:00 | 2026-06-01 11:30:00 | 3 |
| r1 | 2026-06-01 13:00:00 | 2026-06-01 14:00:00 | 1 |
| r2 | 2026-06-01 09:00:00 | 2026-06-01 09:15:00 | 1 |

```sql
WITH ev AS (
  SELECT room, start_ts AS ts, 1 AS delta FROM bookings
  UNION ALL
  SELECT room, end_ts, -1 FROM bookings
)
SELECT room, MAX(open) AS peak_concurrent
FROM (SELECT room, SUM(delta) OVER (PARTITION BY room ORDER BY ts, delta
                                    ROWS UNBOUNDED PRECEDING) AS open FROM ev)
GROUP BY room ORDER BY room;
```

| room | peak_concurrent |
| :--- | ---: |
| r1 | 2 |
| r2 | 1 |

**Pattern:** interval packing and an event sweep.
Comparing each start with the running maximum of all previous ends, not just the previous row's end, handles an interval swallowed by an earlier long one.
`>=` merges intervals that touch (09:30 to 11:00 and 11:00 to 11:30); use `>` if touching bookings should stay separate.
In the sweep, ordering by `delta` puts the `-1` before the `+1` at 11:00, so a booking that ends as another starts does not count as overlap; flip the order and the peak would still be 2 here but would be wrong for back-to-back bookings in general.

### Problem 15 (hard): everyone under a manager, with depth and path

```sql
CREATE TABLE staff AS SELECT * FROM (VALUES
 (1,'CEO',NULL),(2,'VP Data',1),(3,'VP Eng',1),(4,'DE Lead',2),(5,'DE',4),(6,'Analyst',2),(7,'SRE',3)
) t(emp_id,title,manager_id);

WITH RECURSIVE chain AS (
  SELECT emp_id, title, manager_id, 0 AS depth, title AS path
  FROM staff WHERE emp_id = 2
  UNION ALL
  SELECT s.emp_id, s.title, s.manager_id, c.depth + 1, c.path || ' > ' || s.title
  FROM staff s JOIN chain c ON s.manager_id = c.emp_id
  WHERE c.depth < 10
)
SELECT emp_id, title, depth, path FROM chain ORDER BY path;
```

| emp_id | title | depth | path |
| ---: | :--- | ---: | :--- |
| 2 | VP Data | 0 | VP Data |
| 6 | Analyst | 1 | VP Data > Analyst |
| 4 | DE Lead | 1 | VP Data > DE Lead |
| 5 | DE | 2 | VP Data > DE Lead > DE |

**Pattern:** recursive CTE over an adjacency list.
The anchor member selects the root; the recursive member joins children to the rows produced in the previous iteration until no new rows appear.
The `depth < 10` guard stops runaway recursion if bad data creates a cycle (an employee who manages their own manager); [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) shows explicit cycle detection with a visited-path array.
For a dimension that is queried often, materialize the closure (ancestor, descendant, depth) once instead of recursing on every read.

### Problem 16 (medium): pivot monthly revenue into columns

```sql
CREATE TABLE order_lines AS SELECT * FROM (VALUES
 (DATE '2026-01-03','toys',40),(DATE '2026-01-20','books',25),(DATE '2026-02-11','toys',10),
 (DATE '2026-02-12','toys',15),(DATE '2026-03-05','books',60),(DATE '2026-03-09','garden',30)
) t(order_date,category,amount);

SELECT category,
       SUM(amount) FILTER (WHERE month(order_date) = 1) AS jan,
       SUM(amount) FILTER (WHERE month(order_date) = 2) AS feb,
       SUM(amount) FILTER (WHERE month(order_date) = 3) AS mar,
       SUM(amount) AS total
FROM order_lines
GROUP BY category
ORDER BY category;
```

| category | jan | feb | mar | total |
| :--- | ---: | ---: | ---: | ---: |
| books | 25 | NULL | 60 | 85 |
| garden | NULL | NULL | 30 | 30 |
| toys | 40 | 25 | NULL | 65 |

DuckDB's `PIVOT` derives the columns from the data:

```sql
PIVOT (SELECT category, strftime(order_date, '%Y-%m') AS ym, amount FROM order_lines)
ON ym USING SUM(amount) GROUP BY category ORDER BY category;
```

| category | 2026-01 | 2026-02 | 2026-03 |
| :--- | ---: | ---: | ---: |
| books | 25 | NULL | 60 |
| garden | NULL | NULL | 30 |
| toys | 40 | 25 | NULL |

**Pattern:** pivot by conditional aggregation.
The conditional form is portable and makes the column list explicit, which a downstream schema contract needs.
A dynamic pivot changes the output schema whenever a new month appears, which breaks downstream consumers; keep data long in pipelines and pivot only at the presentation layer.
Missing combinations are `NULL`, not 0; wrap them in `COALESCE` only if absence really means zero.

### Problem 17 (hard): build an SCD Type 2 history from daily snapshots

Given a full daily snapshot of each customer's tier, produce one row per version with `valid_from`, `valid_to` and `is_current`.

```sql
CREATE TABLE snapshots AS SELECT * FROM (VALUES
 (DATE '2026-01-01',1,'bronze'),(DATE '2026-01-01',2,'silver'),
 (DATE '2026-01-02',1,'bronze'),(DATE '2026-01-02',2,'gold'),
 (DATE '2026-01-03',1,'gold'),  (DATE '2026-01-03',2,'gold'),
 (DATE '2026-01-04',1,'bronze'),(DATE '2026-01-04',2,'gold')
) t(snapshot_date,customer_id,tier);

WITH changes AS (
  SELECT *, LAG(tier) OVER (PARTITION BY customer_id ORDER BY snapshot_date) AS prev_tier
  FROM snapshots
), starts AS (
  SELECT customer_id, tier, snapshot_date AS valid_from
  FROM changes
  WHERE prev_tier IS DISTINCT FROM tier
)
SELECT customer_id, tier, valid_from,
       COALESCE(LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from), DATE '9999-12-31') AS valid_to,
       LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) IS NULL AS is_current
FROM starts
ORDER BY customer_id, valid_from;
```

| customer_id | tier | valid_from | valid_to | is_current |
| ---: | :--- | :--- | :--- | :--- |
| 1 | bronze | 2026-01-01 | 2026-01-03 | false |
| 1 | gold | 2026-01-03 | 2026-01-04 | false |
| 1 | bronze | 2026-01-04 | 9999-12-31 | true |
| 2 | silver | 2026-01-01 | 2026-01-02 | false |
| 2 | gold | 2026-01-02 | 9999-12-31 | true |

**Pattern:** change detection with `LAG`, then interval closing with `LEAD`.
Customer 1 returns to bronze, which is why grouping by `(customer_id, tier)` and taking `MIN` and `MAX` dates is wrong: it would merge the two bronze periods into one row spanning the gold period.
`IS DISTINCT FROM` treats the first snapshot (`prev_tier` is `NULL`) as a change and would also catch a tier that becomes `NULL`.
A deleted customer (absent from later snapshots) needs a separate rule to close its last version; ask how deletes are signalled.
Tools such as dbt snapshots implement the same logic incrementally, as [dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md) explains.

## Pitfalls

- Using `ROW_NUMBER` where the question means distinct values or every tied winner (Problems 1 and 5).
- Using `NOT IN` against a nullable column, which returns no rows as soon as the subquery contains one `NULL` (Problem 2).
- Ranking on a non-unique sort key, so deduplication picks a different row on each run (Problem 4).
- Filtering deletes or other states before ranking instead of after it (Problem 4).
- Running `ROWS` frames or `LAG` over sparse dates and calling the result "3-day" or "month-over-month" (Problems 6 and 7).
- Forgetting to deduplicate days before gaps and islands (Problem 8).
- Counting events instead of users in funnels and retention, or using active users as the denominator (Problems 10 and 11).
- Reporting immature cohorts as 0% retention instead of unknown (Problem 11).
- Using closed `BETWEEN` intervals for SCD joins, which double-counts boundary days (Problem 13).
- Grouping by an attribute value to build history, which merges non-contiguous periods (Problem 17).
- Writing a dynamic pivot into a pipeline table, which changes its schema every month (Problem 16).

## Interview questions

> [!question]- int-sqlp-dense-rank-second | Why is DENSE_RANK the right function for "second-highest salary" when salaries can tie?
> It assigns the same rank to equal salaries and does not skip the next rank.
> `ROW_NUMBER` would return a tied top salary as "second", and `RANK` would skip rank 2 entirely after a tie.

> [!question]- int-sqlp-not-in-null | Why can `x NOT IN (subquery)` return zero rows even when some x values are missing from the subquery?
> If the subquery returns any `NULL`, each comparison with it is `UNKNOWN`, so `NOT IN` is never `TRUE`.
> Use `NOT EXISTS`, which correlates on equality and ignores `NULL` rows.

> [!question]- int-sqlp-dedupe-tiebreaker | How do you make "latest record per key" deterministic?
> Order the `ROW_NUMBER` by the event timestamp and then by a unique, monotonic tiebreaker such as the log sequence number or ingestion offset.
> Without it, rows sharing a timestamp are numbered arbitrarily and reruns can pick different winners.

> [!question]- int-sqlp-delete-after-rank | In CDC deduplication, why must the delete filter run after ROW_NUMBER rather than in WHERE?
> Filtering deletes first removes the latest event for a deleted key, so an older upsert becomes "latest" and resurrects the row.
> Rank all events, keep rank 1, then drop it if it is a delete.

> [!question]- int-sqlp-rank-tie-policy | "Top 2 products per category": when do you use ROW_NUMBER, RANK or DENSE_RANK?
> `ROW_NUMBER` for exactly two rows with an explicit tiebreaker.
> `RANK` for every product tied at the cut-off.
> `DENSE_RANK` for the products in the top two revenue levels.

> [!question]- int-sqlp-sparse-rolling | Why does a 3-row rolling average over a sparse daily table not equal a 3-day average?
> `ROWS` counts physical rows, so across a missing day the frame reaches further back in time.
> Fill a calendar with a `LEFT JOIN` first, or use a `RANGE` frame with an interval if missing days should be excluded rather than counted as zero.

> [!question]- int-sqlp-lag-mom | When is LAG the wrong tool for month-over-month growth?
> When months can be missing, because `LAG` returns the previous row, not the previous month.
> Join on `month - INTERVAL 1 MONTH` or fill a month calendar before using `LAG`.

> [!question]- int-sqlp-gaps-islands | What is the core trick in gaps-and-islands for consecutive days?
> Within a run of consecutive dates, date minus `ROW_NUMBER` is constant, so it labels the island.
> Deduplicate to one row per user and day first, or repeated days split the islands.

> [!question]- int-sqlp-sessionize | How do you assign session ids with a 30-minute timeout in SQL?
> Flag a row as a new session when the gap from the previous event (`LAG`) exceeds 30 minutes or there is no previous event.
> A running `SUM` of the flags per user is the session number.

> [!question]- int-sqlp-funnel-grain | Why collapse a funnel to one row per user before counting?
> It fixes the grain at the user so repeated events cannot inflate counts.
> It also lets you enforce step order by comparing each step's first timestamp with the previous step's.

> [!question]- int-sqlp-cohort-denominator | What denominator does a cohort retention rate use, and why?
> The cohort size from the signup table.
> Using active users drops cohorts with zero retention and inflates the rate.

> [!question]- int-sqlp-immature-cohort | How should a retention matrix show months a cohort has not reached yet?
> As `NULL` or blank, not 0%.
> Zero claims every user churned, while the truth is that the period has not been observed.

> [!question]- int-sqlp-percentile-cont-disc | What is the difference between percentile_cont and percentile_disc?
> `percentile_cont` interpolates between neighbouring values, so it can return a value that never occurred.
> `percentile_disc` returns an actual value from the data at or above the requested fraction.

> [!question]- int-sqlp-half-open-scd | Why join SCD2 rows with `valid_from <= t AND t < valid_to` rather than BETWEEN?
> Adjacent versions share a boundary date, so a closed interval matches two versions on that day and duplicates the fact.
> Half-open intervals partition the timeline so each instant matches exactly one version.

> [!question]- int-sqlp-interval-merge | Why compare an interval's start with the running maximum of previous ends rather than the previous row's end?
> A long earlier interval can cover several later ones, so the previous row's end may be earlier than the true end of the current merged block.
> The running maximum is the end of the block so far.

> [!question]- int-sqlp-recursive-guard | What protects a recursive CTE over an org chart from infinite recursion?
> A depth limit or a visited-path check in the recursive member.
> Bad data can form a cycle, and without a guard the query never reaches a fixpoint.

> [!question]- int-sqlp-scd-from-snapshots | Why is GROUP BY customer, tier with MIN and MAX dates wrong for building SCD2 history?
> It merges non-contiguous periods with the same value, such as bronze, gold, bronze, into one row that overlaps the gold period.
> Detect changes with `LAG` and close each version with `LEAD` instead.

> [!question]- int-sqlp-dynamic-pivot | Why avoid dynamic pivots in pipeline tables?
> The output schema changes whenever a new pivot value appears, breaking downstream queries and contracts.
> Keep tables long and pivot in the BI or presentation layer.

## Further reading

- DuckDB documentation, [Window Functions](https://duckdb.org/docs/stable/sql/functions/window_functions), [QUALIFY](https://duckdb.org/docs/stable/sql/query_syntax/qualify) and [PIVOT](https://duckdb.org/docs/stable/sql/statements/pivot).
- PostgreSQL documentation, [Subquery Expressions](https://www.postgresql.org/docs/current/functions-subquery.html) - the exact `NOT IN` and `NULL` semantics.
- Anthony Molinaro and Robert de Graaf, *SQL Cookbook*, 2nd edition (O'Reilly, 2020) - recipes for most patterns above.
- [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) and [SQL Practice Workbook](../02-SQL/17-SQL-Practice-Workbook.md) - the concepts and more drills.
- [SQL Cheat Sheet](../19-Resources/04-SQL-Cheat-Sheet.md) - syntax recall before the round.

## Related in the library

- [The-Distinguished-Engineer: SQL and SQLAlchemy](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/06-SQL-and-SQLAlchemy.md) - backend-flavoured Nth salary, top-N, dedupe, recursive CTE and EXPLAIN questions plus the ORM side.
- [The-Data-Scientist: SQL for Data Scientists](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/03-SQL-for-Data-Scientists.md) - SQL from the analysis side; its archived [interview drills](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/18-Career/Data-Scientist-Career-Path/14.%20SQL%20for%20Interview%20Prep/4.%20Interview) add short extra practice.
- [The-Data-Scientist: SQL and Data Manipulation Interview Prep](https://github.com/shreejitverma/The-Data-Scientist/blob/main/18-Interview-Playbook/05-SQL-and-Data-Manipulation-Interview-Prep.md) - SQL and pandas questions as asked in data science loops.
