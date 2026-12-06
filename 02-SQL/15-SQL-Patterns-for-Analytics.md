---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [window-functions]
est_hours: 4
aliases: [Gaps and islands, Sessionization, Retention cohorts, Funnel analysis]
sources: [DuckDB documentation - Window Functions https://duckdb.org/docs/stable/sql/functions/window_functions, DuckDB documentation - UNPIVOT Statement https://duckdb.org/docs/stable/sql/statements/unpivot, DuckDB documentation - Aggregate Functions https://duckdb.org/docs/stable/sql/functions/aggregates, Itzik Ben-Gan - T-SQL Window Functions 2nd ed. ch. 6 (gaps and islands), Examples executed on DuckDB v2.0.1]
---

# SQL Patterns for Analytics

## TL;DR

- Most analytics SQL questions are a handful of patterns built from window functions: islands, sessions, funnels, cohorts, rolling windows, deduplication and period-over-period comparison.
- Gaps and islands: a value that advances by one per row minus `ROW_NUMBER()` is constant within a run, so it labels each island.
- Sessionization: flag a row as a new session when the gap to the previous event exceeds a timeout, then a running `SUM` of the flags numbers the sessions.
- Anything "per day" or "per month" needs a calendar or date spine first, because `LAG` and `ROWS` frames count rows, not periods, and missing periods silently shift results.
- Rolling distinct counts (7-day active users) are not additive: compute them by joining a calendar to activity, or with `COUNT(DISTINCT ...) OVER` where the engine supports it.
- State the grain and the definition (session timeout, retention window, funnel ordering) before writing SQL; most wrong answers are a wrong definition, not wrong syntax.

## Learning objectives

- Solve gaps-and-islands, sessionization and streak problems.
- Build ordered funnels, retention cohorts and rolling active-user metrics.
- Deduplicate rows, pick top-N per group and pivot and unpivot data.
- Compute medians, percentiles, year-over-year growth and running distinct counts.

## Core concepts

### Why patterns, not tricks

Analytics questions look endless but reduce to a few shapes, and each shape has a known plan: sort once, compare each row with a neighbour or a frame, and aggregate the result.
Window mechanics (partitions, frames, the default `RANGE` frame and `QUALIFY`) live in [Window Functions](07-Window-Functions.md); this note is about which window to reach for and how to define the metric so the answer survives review.
The definitions matter more than the syntax: "a session ends after 30 minutes of inactivity", "retained means active in the calendar week after the cohort week" and "a funnel step counts only after the previous step" are product decisions you must state aloud.

### The pattern catalogue

| Problem | Core move | Cost | Owning example |
| :--- | :--- | :--- | :--- |
| Consecutive-day streaks (gaps and islands) | `day - ROW_NUMBER()` as a group key | one sort per partition | Example 1 |
| Runs of equal values (win streaks) | difference of two `ROW_NUMBER`s | two sorts | [workbook problem 29](17-SQL-Practice-Workbook.md) |
| Sessions | `LAG` gap flag, running `SUM` of flags | one sort | Example 2 |
| Ordered funnel | first timestamp per step, compare in order | one aggregation | Example 3 |
| Retention cohort | first-activity period per user, join back to activity | aggregation plus join | Example 4 |
| Rolling distinct users | calendar join with a range predicate, or distinct window | range join | Example 5 |
| Running distinct count | count first-seen dates, then running `SUM` | aggregation plus window | Example 6 |
| Period-over-period growth | date spine, then `LAG(n)` or a self-join on the period | spine join | Example 7 |
| Pivot and unpivot | conditional aggregation, `PIVOT` and `UNPIVOT` | one aggregation | Example 8 |
| Median and percentiles | `PERCENTILE_CONT`, `PERCENTILE_DISC`, approximate quantiles | sort or sketch | Example 9 |
| Deduplicate, latest row per key | `ROW_NUMBER() ... = 1` with a unique tiebreaker | one sort | Example 10 |
| Top-N per group | `ROW_NUMBER`, `RANK` or `DENSE_RANK` in `QUALIFY` | one sort | [workbook problem 24](17-SQL-Practice-Workbook.md) |
| Peak concurrency | +1 and -1 events, running sum | one sort | [workbook problem 22](17-SQL-Practice-Workbook.md) |

### Gaps and islands

An island is a maximal run of consecutive values (days, ids, sequence numbers); a gap is what separates two islands.
If the value increases by exactly one step per row inside a run, then `value - ROW_NUMBER()` stays constant inside the run and jumps at each gap, so it is a group key for the island.
The precondition is that values are unique within the partition, which is why the examples take `DISTINCT` days first: a duplicate day advances the row number without advancing the date.
For runs of equal values rather than consecutive values, the same idea uses two row numbers: the overall position minus the position within the value, which stays constant while the value repeats.

### Sessionization

```mermaid
flowchart LR
    A[Events ordered by user and time] --> B[LAG gives the previous timestamp]
    B --> C{Gap above timeout or first event?}
    C -- yes --> D[new_session = 1]
    C -- no --> E[new_session = 0]
    D --> F[Running SUM of new_session = session number]
    E --> F
    F --> G[GROUP BY user and session number]
```

The timeout is a definition, not a fact; 30 minutes is the web-analytics convention, and the right value comes from the distribution of gaps (Example 9 computes it).
The same flag-then-cumulative-sum move solves any "start a new group when a condition holds" problem, such as splitting trips when a vehicle stops or batches when a sequence number resets.
In streaming systems the same definition becomes a session window with a gap timeout, covered in [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).

### Funnels and cohorts

A funnel counts users who reached each step, usually requiring the steps in order.
Reducing each user to the first timestamp of each step and comparing those timestamps is cheap and explicit; a stricter definition (cart after the view that started the same session) needs the session id from the previous pattern.
A retention cohort groups users by the period of their first activity and asks what share is active N periods later.
The cohort assignment must come from all of a user's history, not from the filtered reporting window, or users who started earlier are miscounted as new.

### Rolling and running distinct counts

Sums are additive across days, so a 7-day revenue window is a `ROWS` or `RANGE` frame over daily totals.
Distinct users are not additive: a user active on three of the seven days must count once, so you cannot add daily active users to get weekly active users.
Two exact options exist: join each calendar day to the activity rows in its trailing window and `COUNT(DISTINCT)`, which costs a range join of about days times window length; or use `COUNT(DISTINCT ...) OVER` with a `RANGE` frame where the engine supports it, which DuckDB v2.0.1 does but which is not available in every engine.
For a cumulative distinct count ("users seen so far"), count each user once on their first day and take a running sum, which is cheap and exact.
At large scale, approximate sketches such as HyperLogLog trade a small relative error for mergeable state; see [Algorithms and Data Structures for Data Engineering](../01-Foundations/07-Algorithms-and-Data-Structures-for-Data-Engineering.md) for how they work.

### Period-over-period comparison

`LAG(revenue, 12)` is "twelve rows ago", which equals "twelve months ago" only if every month is present exactly once.
Build a date spine (a calendar or month table) and left join the facts to it before applying `LAG`, or self-join on `month - INTERVAL 1 YEAR`, which is correct even without a spine.
Calendar construction and time-zone traps are covered in [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md).

### Choosing the right ranking function

| Need | Function | Ties |
| :--- | :--- | :--- |
| Exactly one row per key (dedup, latest record) | `ROW_NUMBER` with a unique tiebreaker | broken by the tiebreaker |
| Top N rows, ties may push past N | `RANK` | every tied row kept, gaps after ties |
| Top N distinct values | `DENSE_RANK` | every tied row kept, no gaps |

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1) on this setup:

```sql
CREATE TABLE events AS
SELECT user_id, CAST(ts AS TIMESTAMP) AS ts, event FROM (VALUES
  (1, '2026-03-02 09:00:00', 'view'),
  (1, '2026-03-02 09:05:00', 'cart'),
  (1, '2026-03-02 09:20:00', 'purchase'),
  (1, '2026-03-03 18:00:00', 'view'),
  (1, '2026-03-04 08:00:00', 'view'),
  (1, '2026-03-04 09:10:00', 'view'),
  (1, '2026-03-06 12:00:00', 'view'),
  (1, '2026-03-10 12:00:00', 'view'),
  (2, '2026-03-02 10:00:00', 'view'),
  (2, '2026-03-02 10:10:00', 'view'),
  (2, '2026-03-03 10:00:00', 'cart'),
  (2, '2026-03-11 10:00:00', 'view'),
  (3, '2026-03-04 20:00:00', 'view'),
  (3, '2026-03-04 20:01:00', 'purchase'),
  (3, '2026-03-04 20:02:00', 'cart'),
  (4, '2026-03-09 07:00:00', 'view'),
  (4, '2026-03-09 07:40:00', 'cart'),
  (4, '2026-03-10 07:00:00', 'view'),
  (4, '2026-03-16 07:00:00', 'purchase')
) AS t(user_id, ts, event);

CREATE TABLE monthly_revenue AS
SELECT CAST(month AS DATE) AS month, revenue FROM (VALUES
  ('2025-01-01', 100), ('2025-02-01', 120), ('2025-03-01', 90),
  ('2026-01-01', 130), ('2026-03-01', 117)
) AS t(month, revenue);
```

### Example 1: activity streaks with gaps and islands

```sql
WITH active_days AS (
  SELECT DISTINCT user_id, CAST(ts AS DATE) AS day
  FROM events
), islands AS (
  SELECT user_id, day,
         day - CAST(ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY day) AS INTEGER) AS island
  FROM active_days
)
SELECT user_id, MIN(day) AS streak_start, MAX(day) AS streak_end, COUNT(*) AS days
FROM islands
GROUP BY user_id, island
ORDER BY user_id, streak_start;
```

| user_id | streak_start | streak_end | days |
| ---: | :--- | :--- | ---: |
| 1 | 2026-03-02 | 2026-03-04 | 3 |
| 1 | 2026-03-06 | 2026-03-06 | 1 |
| 1 | 2026-03-10 | 2026-03-10 | 1 |
| 2 | 2026-03-02 | 2026-03-03 | 2 |
| 2 | 2026-03-11 | 2026-03-11 | 1 |
| 3 | 2026-03-04 | 2026-03-04 | 1 |
| 4 | 2026-03-09 | 2026-03-10 | 2 |
| 4 | 2026-03-16 | 2026-03-16 | 1 |

User 1 was active on 2, 3 and 4 March, then on 6 and 10 March, so the date minus row number takes three values and produces three islands.
Without `DISTINCT`, user 1's two events on 4 March would push the row number ahead of the date and split one streak into two.

### Example 2: sessionization with a 30-minute timeout

```sql
WITH flagged AS (
  SELECT user_id, ts, event,
         CASE WHEN ts - LAG(ts) OVER (PARTITION BY user_id ORDER BY ts) <= INTERVAL 30 MINUTE
              THEN 0 ELSE 1 END AS new_session
  FROM events
), sessions AS (
  SELECT user_id, ts, event,
         SUM(new_session) OVER (PARTITION BY user_id ORDER BY ts
                                ROWS UNBOUNDED PRECEDING) AS session_no
  FROM flagged
)
SELECT user_id, session_no,
       MIN(ts) AS session_start,
       COUNT(*) AS events,
       DATE_DIFF('minute', MIN(ts), MAX(ts)) AS minutes
FROM sessions
WHERE user_id IN (1, 4)
GROUP BY user_id, session_no
ORDER BY user_id, session_no;
```

| user_id | session_no | session_start | events | minutes |
| ---: | ---: | :--- | ---: | ---: |
| 1 | 1 | 2026-03-02 09:00:00 | 3 | 20 |
| 1 | 2 | 2026-03-03 18:00:00 | 1 | 0 |
| 1 | 3 | 2026-03-04 08:00:00 | 1 | 0 |
| 1 | 4 | 2026-03-04 09:10:00 | 1 | 0 |
| 1 | 5 | 2026-03-06 12:00:00 | 1 | 0 |
| 1 | 6 | 2026-03-10 12:00:00 | 1 | 0 |
| 4 | 1 | 2026-03-09 07:00:00 | 1 | 0 |
| 4 | 2 | 2026-03-09 07:40:00 | 1 | 0 |
| 4 | 3 | 2026-03-10 07:00:00 | 1 | 0 |
| 4 | 4 | 2026-03-16 07:00:00 | 1 | 0 |

User 1's first three events are 5 and 15 minutes apart, so they form one 20-minute session.
User 4's view and cart are 40 minutes apart, so the 30-minute rule splits them into two sessions; whether that is right is a product question, which is why the timeout must be stated.
The first event of each user has a `NULL` gap, and the `CASE` sends `NULL` to the `ELSE` branch, so it starts session 1.

### Example 3: an ordered funnel

```sql
WITH firsts AS (
  SELECT user_id,
         MIN(ts) FILTER (WHERE event = 'view')     AS t_view,
         MIN(ts) FILTER (WHERE event = 'cart')     AS t_cart,
         MIN(ts) FILTER (WHERE event = 'purchase') AS t_purchase
  FROM events
  GROUP BY user_id
)
SELECT COUNT(t_view) AS viewed,
       COUNT(*) FILTER (WHERE t_cart > t_view) AS carted_after_view,
       COUNT(*) FILTER (WHERE t_purchase > t_cart AND t_cart > t_view) AS purchased_after_cart,
       COUNT(t_purchase) AS purchased_any_order
FROM firsts;
```

| viewed | carted_after_view | purchased_after_cart | purchased_any_order |
| ---: | ---: | ---: | ---: |
| 4 | 4 | 2 | 3 |

Three users purchased, but only two did so after adding to the cart: user 3's purchase precedes their cart event, which usually signals a tracking bug or a different path such as "buy now".
Reporting `purchased_any_order` next to the ordered count makes that discrepancy visible instead of hiding it.

### Example 4: weekly retention cohorts

```sql
WITH activity AS (
  SELECT DISTINCT user_id, CAST(DATE_TRUNC('week', ts) AS DATE) AS week
  FROM events
), cohorts AS (
  SELECT user_id, MIN(week) AS cohort_week
  FROM activity
  GROUP BY user_id
)
SELECT c.cohort_week,
       COUNT(DISTINCT c.user_id) AS cohort_size,
       COUNT(DISTINCT a.user_id) FILTER (WHERE a.week = c.cohort_week + 7) AS active_week_1,
       ROUND(100.0 * COUNT(DISTINCT a.user_id) FILTER (WHERE a.week = c.cohort_week + 7)
             / COUNT(DISTINCT c.user_id), 1) AS week_1_retention_pct
FROM cohorts AS c
JOIN activity AS a ON a.user_id = c.user_id
GROUP BY c.cohort_week
ORDER BY c.cohort_week;
```

| cohort_week | cohort_size | active_week_1 | week_1_retention_pct |
| :--- | ---: | ---: | ---: |
| 2026-03-02 | 3 | 2 | 66.7 |
| 2026-03-09 | 1 | 1 | 100.0 |

`DATE_TRUNC('week', ...)` starts weeks on Monday in DuckDB, matching ISO weeks; other engines differ, as [SQL Dialects Compared](16-SQL-Dialects-Compared.md) shows.
Two of the three users first seen in the week of 2 March came back the following week, so week-1 retention is 66.7 percent.
The cohort week is computed over all activity in the `cohorts` CTE before any reporting filter, which is what keeps returning users out of later cohorts.

### Example 5: daily and rolling 7-day active users with a calendar

```sql
WITH calendar AS (
  SELECT CAST(d AS DATE) AS day
  FROM generate_series(DATE '2026-03-02', DATE '2026-03-11', INTERVAL 1 DAY) AS g(d)
), daily AS (
  SELECT DISTINCT user_id, CAST(ts AS DATE) AS day FROM events
)
SELECT c.day,
       COUNT(DISTINCT d.user_id) FILTER (WHERE d.day = c.day) AS dau,
       COUNT(DISTINCT d.user_id) AS rolling_7d_active
FROM calendar AS c
LEFT JOIN daily AS d
       ON d.day BETWEEN c.day - INTERVAL 6 DAY AND c.day
GROUP BY c.day
ORDER BY c.day;
```

| day | dau | rolling_7d_active |
| :--- | ---: | ---: |
| 2026-03-02 | 2 | 2 |
| 2026-03-03 | 2 | 2 |
| 2026-03-04 | 2 | 3 |
| 2026-03-05 | 0 | 3 |
| 2026-03-06 | 1 | 3 |
| 2026-03-07 | 0 | 3 |
| 2026-03-08 | 0 | 3 |
| 2026-03-09 | 1 | 4 |
| 2026-03-10 | 2 | 3 |
| 2026-03-11 | 1 | 3 |

The calendar provides a row for 5, 7 and 8 March even though nobody was active, and the range join gives each day its trailing seven days of activity.
On 9 March four distinct users were active in the window, although the daily counts from 3 to 9 March add up to 6: distinct counts are not additive.

The same metric with a distinct window aggregate, which DuckDB v2.0.1 supports:

```sql
SELECT DISTINCT CAST(ts AS DATE) AS day,
       COUNT(DISTINCT user_id) OVER (ORDER BY CAST(ts AS DATE)
                                     RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW) AS rolling_7d_active
FROM events
ORDER BY day;
```

| day | rolling_7d_active |
| :--- | ---: |
| 2026-03-02 | 2 |
| 2026-03-03 | 2 |
| 2026-03-04 | 3 |
| 2026-03-06 | 3 |
| 2026-03-09 | 4 |
| 2026-03-10 | 3 |
| 2026-03-11 | 3 |
| 2026-03-16 | 3 |

The numbers match Example 5 on every day that has events, but days with no events are missing, because a window only produces rows that exist in its input.

### Example 6: running distinct count of users

```sql
WITH first_seen AS (
  SELECT user_id, MIN(CAST(ts AS DATE)) AS first_day
  FROM events
  GROUP BY user_id
), new_per_day AS (
  SELECT first_day AS day, COUNT(*) AS new_users
  FROM first_seen
  GROUP BY first_day
)
SELECT day, new_users,
       SUM(new_users) OVER (ORDER BY day) AS cumulative_distinct_users
FROM new_per_day
ORDER BY day;
```

| day | new_users | cumulative_distinct_users |
| :--- | ---: | ---: |
| 2026-03-02 | 2 | 2 |
| 2026-03-04 | 1 | 3 |
| 2026-03-09 | 1 | 4 |

Each user contributes exactly once, on their first day, so a running `SUM` of new users is an exact cumulative distinct count without a `COUNT(DISTINCT)` over a growing window.

### Example 7: year-over-year growth on a month spine

```sql
WITH spine AS (
  SELECT CAST(m AS DATE) AS month
  FROM generate_series(DATE '2025-01-01', DATE '2026-03-01', INTERVAL 1 MONTH) AS g(m)
), filled AS (
  SELECT s.month, r.revenue,
         LAG(r.revenue, 12) OVER (ORDER BY s.month) AS revenue_last_year
  FROM spine AS s
  LEFT JOIN monthly_revenue AS r ON r.month = s.month
)
SELECT month, revenue, revenue_last_year,
       ROUND(100.0 * (revenue - revenue_last_year) / revenue_last_year, 1) AS yoy_pct
FROM filled
WHERE month >= DATE '2026-01-01'
ORDER BY month;
```

| month | revenue | revenue_last_year | yoy_pct |
| :--- | ---: | ---: | ---: |
| 2026-01-01 | 130 | 100 | 30.0 |
| 2026-02-01 | NULL | 120 | NULL |
| 2026-03-01 | 117 | 90 | 30.0 |

On the raw table, `LAG` counts rows, not months:

```sql
SELECT month, revenue,
       LAG(revenue, 12) OVER (ORDER BY month) AS lag_12_rows,
       LAG(revenue, 2)  OVER (ORDER BY month) AS lag_2_rows
FROM monthly_revenue
ORDER BY month;
```

| month | revenue | lag_12_rows | lag_2_rows |
| :--- | ---: | ---: | ---: |
| 2025-01-01 | 100 | NULL | NULL |
| 2025-02-01 | 120 | NULL | NULL |
| 2025-03-01 | 90 | NULL | 100 |
| 2026-01-01 | 130 | NULL | 120 |
| 2026-03-01 | 117 | NULL | 90 |

On the raw table there are only five rows, so `LAG(revenue, 12)` is always `NULL`, and `LAG(revenue, 2)` pairs January 2026 with February 2025 because the months between are missing.
The spine makes every month a row, so `LAG(..., 12)` is exactly one year back, and the missing February 2026 shows as an explicit `NULL` rather than shifting later rows.
Note that the `LAG` sits in the CTE before the `WHERE month >= 2026-01-01` filter; filtering first would remove the 2025 rows the window needs.

### Example 8: pivot with conditional aggregation, then unpivot

```sql
CREATE TABLE funnel_wide AS
SELECT user_id,
       COUNT(*) FILTER (WHERE event = 'view')     AS views,
       COUNT(*) FILTER (WHERE event = 'cart')     AS carts,
       COUNT(*) FILTER (WHERE event = 'purchase') AS purchases
FROM events
GROUP BY user_id;
SELECT * FROM funnel_wide ORDER BY user_id;
UNPIVOT funnel_wide ON views, carts, purchases INTO NAME metric VALUE n
ORDER BY user_id, metric;
```

| user_id | views | carts | purchases |
| ---: | ---: | ---: | ---: |
| 1 | 6 | 1 | 1 |
| 2 | 3 | 1 | 0 |
| 3 | 1 | 1 | 1 |
| 4 | 2 | 1 | 1 |

| user_id | metric | n |
| ---: | :--- | ---: |
| 1 | carts | 1 |
| 1 | purchases | 1 |
| 1 | views | 6 |
| 2 | carts | 1 |
| 2 | purchases | 0 |
| 2 | views | 3 |
| 3 | carts | 1 |
| 3 | purchases | 1 |
| 3 | views | 1 |
| 4 | carts | 1 |
| 4 | purchases | 1 |
| 4 | views | 2 |

Conditional aggregation is the portable pivot, and it fixes the output columns in the query text.
DuckDB's `UNPIVOT` turns columns back into rows; the portable equivalent is a `UNION ALL` of one `SELECT` per column, or a `CROSS JOIN LATERAL (VALUES ...)` in PostgreSQL.
Workbook problem 18 shows DuckDB's `PIVOT` statement for the opposite direction.

### Example 9: median and percentiles of the gap between events

```sql
WITH gaps AS (
  SELECT user_id,
         DATE_DIFF('minute', LAG(ts) OVER (PARTITION BY user_id ORDER BY ts), ts) AS gap_minutes
  FROM events
)
SELECT COUNT(gap_minutes) AS gaps,
       MEDIAN(gap_minutes) AS median_gap,
       ROUND(PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY gap_minutes), 1) AS p90_gap,
       PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY gap_minutes) AS p90_gap_disc,
       ROUND(AVG(gap_minutes), 1) AS mean_gap,
       APPROX_QUANTILE(gap_minutes, 0.5) AS approx_median
FROM gaps;
```

| gaps | median_gap | p90_gap | p90_gap_disc | mean_gap | approx_median |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 15 | 840.0 | 7488.0 | 8640 | 2316.1 | 840 |

The mean gap of 2316 minutes is pulled up by multi-day gaps, while the median of 840 minutes is the typical gap; skewed durations should be summarised with percentiles.
`PERCENTILE_CONT` interpolates (7488.0 is not an observed gap), `PERCENTILE_DISC` returns an observed value, and `APPROX_QUANTILE` trades exactness for bounded memory on large data.
This distribution is also how you choose a session timeout: look for the gap length that separates within-session gaps from between-session gaps.

### Example 10: keep the latest event per user

```sql
SELECT user_id, ts, event
FROM events
QUALIFY ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY ts DESC, event) = 1
ORDER BY user_id;
```

| user_id | ts | event |
| ---: | :--- | :--- |
| 1 | 2026-03-10 12:00:00 | view |
| 2 | 2026-03-11 10:00:00 | view |
| 3 | 2026-03-04 20:02:00 | cart |
| 4 | 2026-03-16 07:00:00 | purchase |

`ROW_NUMBER` with `ts DESC` keeps one row per user, and `event` breaks ties when two events share a timestamp, which makes reruns reproducible.
In a pipeline the tiebreaker should be an ingestion sequence number, as in [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).

## Pitfalls

- Running gaps and islands on non-unique values, which splits islands; take `DISTINCT` first.
- Using `LAG(x, 12)` or a `ROWS` frame as "12 months ago" or "last 7 days" on data with missing periods.
- Adding daily active users to get weekly or monthly active users; distinct counts are not additive.
- Assigning cohorts from a filtered window, so users who started before the window appear as new.
- Counting funnel steps without enforcing order, which hides tracking bugs such as purchases before carts.
- Choosing a session timeout without looking at the gap distribution, or changing it without versioning the metric.
- Deduplicating with `ROW_NUMBER` on a non-unique order key, which picks a different row on each run.
- Summarising skewed durations with the mean instead of the median and a high percentile.
- Filtering in `WHERE` before a window that needs the filtered-out rows, such as prior-year months.

## Interview questions

> [!question]- sql-pat-islands-key | Why does date minus ROW_NUMBER() group consecutive days into islands?
> Inside a run both increase by one per row, so the difference is constant.
> A gap advances the date more than the row number, changing the difference.

> [!question]- sql-pat-islands-distinct | What breaks gaps and islands if a user has two events on the same day, and how do you fix it?
> The duplicate day advances the row number but not the date, so one streak splits in two.
> Reduce to distinct days per user before numbering.

> [!question]- sql-pat-sessionize | How do you assign session numbers with a 30-minute inactivity timeout?
> Flag a row with 1 when the gap to the previous event is over 30 minutes or there is no previous event, else 0.
> A running `SUM` of the flags per user is the session number.

> [!question]- sql-pat-rolling-distinct | Why can you not sum daily active users to get weekly active users, and how do you compute it?
> A user active on several days would be counted several times; distinct counts are not additive.
> Join each calendar day to its trailing seven days of activity and `COUNT(DISTINCT user_id)`, or use a distinct window aggregate where supported.

> [!question]- sql-pat-running-distinct | How do you compute a cumulative count of distinct users cheaply?
> Find each user's first-seen date, count users per first-seen date, and take a running `SUM`.
> Each user contributes once, so the sum is exact.

> [!question]- sql-pat-lag-spine | Why is LAG(revenue, 12) over monthly rows not reliably year-over-year, and what fixes it?
> `LAG` counts rows, so a missing month shifts every later comparison.
> Left join the facts to a complete month spine first, or self-join on the month one year earlier.

> [!question]- sql-pat-cohort-assignment | A retention report filtered to the last 90 days shows unusually large new cohorts. What is the likely bug?
> Cohorts were assigned from the filtered data, so long-standing users look new on their first in-window activity.
> Compute each user's first activity over full history, then filter the report.

> [!question]- sql-pat-funnel-order | Your funnel shows more purchasers than users who reached checkout. What happened?
> Steps were counted independently rather than in order, or tracking misses some steps.
> Count a step only when its first timestamp follows the previous step's, and report the unordered count beside it.

> [!question]- sql-pat-dedup-tiebreak | Why must a dedup ROW_NUMBER have a unique ORDER BY, and what do you add?
> With ties, `ROW_NUMBER` picks an arbitrary row, so reruns keep different records.
> Add a unique tiebreaker such as an ingestion sequence number or the primary key.

> [!question]- sql-pat-topn-function | When do you use RANK rather than ROW_NUMBER for top-N per group?
> When every row tied at the cutoff must be returned.
> `ROW_NUMBER` returns exactly N rows and drops tied rows arbitrarily or by tiebreaker.

> [!question]- sql-pat-median-vs-mean | Why report the median and p90 of session length rather than the mean?
> Durations are right-skewed, so a few long sessions pull the mean far above the typical value.
> The median is robust to them and p90 describes the tail.

> [!question]- sql-pat-percentile-cont-disc | What is the difference between PERCENTILE_CONT and PERCENTILE_DISC?
> `PERCENTILE_CONT` interpolates and may return a value not in the data.
> `PERCENTILE_DISC` returns the first observed value whose cumulative share reaches the percentile.

## Further reading

- Itzik Ben-Gan, *T-SQL Window Functions*, 2nd ed., Microsoft Press, 2019 - the standard treatment of gaps and islands and related patterns.
- DuckDB documentation, [Window Functions](https://duckdb.org/docs/stable/sql/functions/window_functions), [UNPIVOT Statement](https://duckdb.org/docs/stable/sql/statements/unpivot) and [Aggregate Functions](https://duckdb.org/docs/stable/sql/functions/aggregates).
- [Metrics and Experimentation Data](../11-Analytics-Engineering/09-Metrics-and-Experimentation-Data.md) and [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md) - where these metric definitions should live once they are agreed.
- [SQL Practice Workbook](17-SQL-Practice-Workbook.md) - timed problems on streaks, overlap, top-N, dedup and growth.
- Practice drills: the archived [Time Series Analysis in SQL Server](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server) and [PostgreSQL Summary Stats and Window Functions](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions) courses.

## Related in the library

- [The-Data-Scientist: Funnels, Cohorts and Retention Analysis](https://github.com/shreejitverma/The-Data-Scientist/blob/main/16-Product-Analytics/02-Funnels-Cohorts-and-Retention-Analysis.md) - interpreting funnels and retention for product decisions; this note owns the SQL that computes them.
