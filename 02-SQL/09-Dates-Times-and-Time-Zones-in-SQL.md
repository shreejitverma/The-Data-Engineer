---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [relational-model-and-sql-basics]
est_hours: 2.5
aliases: [Time zones in SQL, TIMESTAMPTZ, Date dimension, Calendar table, DST]
sources: [PostgreSQL documentation - Date/Time Types https://www.postgresql.org/docs/current/datatype-datetime.html, DuckDB documentation - Timestamp Types https://duckdb.org/docs/stable/sql/data_types/timestamp, DuckDB documentation - Date Functions https://duckdb.org/docs/stable/sql/functions/date, Snowflake documentation - Date and Time Data Types https://docs.snowflake.com/en/sql-reference/data-types-datetime, Snowflake documentation - DATEDIFF https://docs.snowflake.com/en/sql-reference/functions/datediff, BigQuery documentation - Data types https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/data-types, Spark 4.3 documentation - Data Types https://spark.apache.org/docs/latest/sql-ref-datatypes.html, Microsoft Learn - AT TIME ZONE (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/queries/at-time-zone-transact-sql, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 3, Examples executed on DuckDB v2.0.1]
---

# Dates, Times and Time Zones in SQL

## TL;DR

- There are two kinds of timestamp: an instant (a point on the global timeline, `TIMESTAMPTZ`, BigQuery `TIMESTAMP`, Snowflake `TIMESTAMP_LTZ`) and a wall-clock reading with no zone (`TIMESTAMP`, BigQuery `DATETIME`, Snowflake `TIMESTAMP_NTZ`); mixing them silently shifts data by the UTC offset.
- Store event times as instants in UTC, and convert to a named zone (`America/New_York`, never a fixed offset) only when you derive a business date or display a value.
- A "day" in a zone with daylight saving time is 23, 24 or 25 hours long; `+ INTERVAL 1 DAY` and `+ INTERVAL 24 HOUR` differ across a transition.
- Filter time ranges half-open (`ts >= start AND ts < end`); `BETWEEN` on timestamps double-counts or drops boundary rows.
- `DATEDIFF`-style functions count boundaries crossed, not elapsed time, and month arithmetic clamps to month end, so `Jan 31 + 1 month + 1 month` is not `Jan 31 + 2 months`.
- A calendar (date dimension) table turns "days with no data" from missing rows into zero rows, which every rolling metric and gap check needs.

## Learning objectives

- Distinguish DATE, TIMESTAMP and TIMESTAMP WITH TIME ZONE semantics across PostgreSQL, DuckDB, Snowflake, BigQuery, Spark and SQL Server.
- Truncate, bucket, add intervals and compute differences correctly, including month ends and boundary-counting functions.
- Handle daylight saving transitions and convert between time zones without losing or duplicating rows.
- Build a date dimension or calendar table and use it to fill gaps before windowed metrics.

## Core concepts

### Why time is the most common silent bug

Timestamps look like strings of digits, so they flow through pipelines without type errors while being wrong by hours.
A source system writes local wall-clock times, a loader assumes UTC, and every daily metric is shifted for the five hours around midnight.
None of that raises an error: the data has the right type, the right row count and plausible values.
This note covers the SQL side: types, arithmetic, zone conversion and calendars.
Why clocks disagree in the first place (skew, event time versus processing time, ordering) is covered in [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md), and late-arriving events and watermarks in [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md).

### Instants versus wall-clock readings

An **instant** identifies one moment for everyone on Earth: "the order was placed at 2026-03-01 03:00 UTC".
A **wall-clock reading** (also called civil or local time) is what a clock on some wall showed, without saying which wall: "2026-02-28 22:00".
A wall-clock reading becomes an instant only when you attach a time zone, and the same instant shows different wall-clock readings in different zones.

The naming across engines is inconsistent, which is why this is an interview staple:

| Engine | Instant type | Wall-clock type | What plain `TIMESTAMP` means |
| :--- | :--- | :--- | :--- |
| PostgreSQL | `timestamp with time zone` (`timestamptz`) | `timestamp without time zone` | wall clock |
| DuckDB | `TIMESTAMPTZ` | `TIMESTAMP` | wall clock |
| Snowflake | `TIMESTAMP_LTZ` (UTC stored, shown in session zone); `TIMESTAMP_TZ` (UTC plus an offset) | `TIMESTAMP_NTZ` | alias set by `TIMESTAMP_TYPE_MAPPING`, default `TIMESTAMP_NTZ` |
| BigQuery | `TIMESTAMP` | `DATETIME` | instant |
| Spark SQL | `TIMESTAMP_LTZ` | `TIMESTAMP_NTZ` | alias set by `spark.sql.timestampType`, default `TIMESTAMP_LTZ` |
| SQL Server | `datetimeoffset` (local time plus offset) | `datetime2`, `datetime` | no `TIMESTAMP` date type (`timestamp` is a row-version synonym) |

Three facts in that table cause most migration bugs.
First, "with time zone" types in PostgreSQL and DuckDB do not store a zone: PostgreSQL converts the input to UTC, stores UTC, and documents that "the originally stated or assumed time zone is not retained"; output is converted to the session `TimeZone`.
Second, a plain `TIMESTAMP` column is a wall clock in PostgreSQL, DuckDB and Snowflake but an instant in BigQuery and Spark, so the same DDL means different things after a migration.
Third, Snowflake `TIMESTAMP_TZ` and SQL Server `datetimeoffset` store a fixed offset, not a named zone, so adding six months to a January Los Angeles value keeps the `-08:00` offset even though July is `-07:00`; the Snowflake documentation calls this out explicitly.

PostgreSQL also silently ignores a zone in a literal typed as `timestamp without time zone`: `TIMESTAMP '2004-10-19 10:23:54+02'` is 10:23:54 with the `+02` discarded.
That is the same failure as a loader that strips the `Z` from ISO strings.

### The storage rule

```mermaid
flowchart LR
    S[Source emits local time or offset string] --> P[Parse with the source's named zone]
    P --> U[Store as instant in UTC]
    U --> A[Aggregate on UTC instants]
    U --> L[Convert to business zone at the edge]
    L --> D[Derive business date, hour, weekday]
    D --> R[Reports and partitions by business date]
```

- **Parse at ingestion with the zone the source actually used.**
  A source that writes naive local times needs its zone as metadata in the pipeline contract; guessing UTC is the classic bug.
- **Store instants in UTC.**
  UTC has no daylight saving, so arithmetic and ordering on stored values are unambiguous.
- **Convert at the edge with a named IANA zone.**
  `America/New_York` knows when daylight saving starts; `-05:00` does not, and is wrong for half the year.
- **Keep the business date as its own column when it matters.**
  A retailer's "sales day" in New York is not the UTC date, and partitioning by UTC date splits one business day across two partitions.

Wall-clock types are still correct for values that are inherently local: a store's opening hours, a birth date, a scheduled local meeting time, or a date with no time at all.

### Daylight saving transitions

In zones with daylight saving, two transitions a year break the assumption that a day has 24 hours.
On the spring-forward day the local clock jumps from 02:00 to 03:00, so 02:30 never exists and the day has 23 hours.
On the fall-back day the local clock repeats 01:00 to 02:00, so 01:30 happens twice and the day has 25 hours.
In 2026 the United States transitions are on March 8 and November 1.

That has four consequences in SQL:

- **Interval arithmetic depends on the unit.**
  Adding `1 DAY` to a zoned timestamp keeps the wall-clock time; adding `24 HOUR` keeps the elapsed time; across a transition the results differ by an hour.
- **Nonexistent and ambiguous local times are resolved by engine policy.**
  SQL Server's `AT TIME ZONE` moves a gap time forward and gives an overlap time the offset before the change; DuckDB v2.0.1 also moves a gap time forward but, as Example 3 shows, resolves the overlap to the offset after the change.
  If the policy matters, store instants and never re-derive them from local times.
- **Hourly series in local time have a missing hour and a duplicated hour.**
  Dashboards that bucket by local hour show a gap in March and a double bar in November.
- **Daily totals over local days are not comparable on transition days.**
  A 25-hour day has roughly 4 percent more traffic for no business reason, which shows up in anomaly detection.

### Arithmetic: truncate, bucket, add and subtract

- **Truncation** (`date_trunc('month', ts)`) maps a timestamp to the start of its period and is the standard grouping key; week truncation is ISO (Monday start) in DuckDB and PostgreSQL, but other engines make the week start configurable, so check before comparing weekly numbers across systems.
- **Bucketing** (`time_bucket(INTERVAL 15 MINUTE, ts)` in DuckDB, `date_bin` in PostgreSQL 14 and later) generalizes truncation to arbitrary widths with an origin.
- **Adding months clamps to the month end:** January 31 plus one month is February 28, and that loss is not undone by adding another month.
  Compute "same day N months later" from the original anchor, not by chaining.
- **Differences come in two flavours.**
  `date_diff` (DuckDB), `DATEDIFF` (Snowflake, SQL Server) count unit boundaries crossed, so December 31 to January 1 is one year.
  DuckDB `date_sub` and PostgreSQL `age` measure complete units elapsed; choose deliberately when computing tenure, age or SLA breaches.
- **Half-open intervals** (`>= start AND < end`) partition time without overlap at any precision, while `BETWEEN` includes both ends and breaks as soon as values have sub-second precision.

ISO weeks deserve a warning: the ISO year of 2026-01-01 is 2026, but the ISO week containing it starts on 2025-12-29, and some years' first days belong to the previous ISO year.
Use the ISO-year format (`%G-W%V`) for week labels, never the calendar year with the ISO week number.

### Calendar tables

A calendar (date dimension) table has one row per date and precomputed attributes: keys, year, quarter, month, ISO week, weekday, weekend and holiday flags, fiscal periods, and business-day counters.
It solves three problems at once:

- **Missing days.**
  `GROUP BY day` on facts only returns days that had events, so a 7-day rolling window over those rows silently spans more than seven days.
  Left-joining facts to the calendar produces a zero row for every quiet day.
- **Business logic in one place.**
  Fiscal years, retail 4-5-4 calendars, holidays and trading days are data, not `CASE` expressions copied into every query.
- **Cheap filters and joins.**
  An integer `date_key` (`20260301`) is compact and readable, and filtering on calendar attributes (`is_weekend`, `fiscal_quarter`) is a join, not a function per row.

Generate it once with a series function for a generous range (for example 1990 to 2050, about 22,000 rows), and extend it by job, not on demand.
The dimensional-modeling view of the date dimension, including role-playing dates, is covered in [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md); generating series recursively in engines without a series function is in [Recursive CTEs and Hierarchical Data](08-Recursive-CTEs-and-Hierarchical-Data.md).

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1), whose ICU time-zone support is statically linked; `SET TimeZone` changes how instants are displayed and how zoned arithmetic is done.

```sql
SET TimeZone = 'UTC';
CREATE TABLE orders AS SELECT * FROM (VALUES
  (1, TIMESTAMPTZ '2026-02-28 15:00:00+00', 40),
  (2, TIMESTAMPTZ '2026-03-01 03:00:00+00', 25),
  (3, TIMESTAMPTZ '2026-03-01 04:30:00+00', 10),
  (4, TIMESTAMPTZ '2026-03-01 18:00:00+00', 30),
  (5, TIMESTAMPTZ '2026-03-04 12:00:00+00', 50)
) AS t(order_id, placed_at, amount);
```

### Example 1: the same value under three session time zones

```sql
CREATE TABLE moments AS
SELECT TIMESTAMP   '2026-07-01 12:00:00'    AS ts_naive,
       TIMESTAMPTZ '2026-07-01 12:00:00+00' AS ts_instant;

SET TimeZone = 'America/New_York';
SELECT ts_naive, ts_instant FROM moments;
-- repeated with 'UTC' and 'Asia/Kolkata'
```

| session_tz | ts_naive | ts_instant |
| :--- | :--- | :--- |
| UTC | 2026-07-01 12:00:00 | 2026-07-01 12:00:00+00 |
| America/New_York | 2026-07-01 12:00:00 | 2026-07-01 08:00:00-04 |
| Asia/Kolkata | 2026-07-01 12:00:00 | 2026-07-01 17:30:00+05:30 |

The wall-clock value never changes because it has no zone to convert from.
The instant is one moment rendered three ways; the stored value is identical in every row.
A BI tool that reads `ts_instant` through a session with a different default zone shows different hours from the same data, which is why pipelines pin the session zone explicitly.

### Example 2: UTC date versus business date

```sql
SET TimeZone = 'UTC';
SELECT order_id,
       placed_at,
       CAST(placed_at AT TIME ZONE 'UTC' AS DATE)              AS utc_day,
       CAST(placed_at AT TIME ZONE 'America/New_York' AS DATE) AS ny_day,
       amount
FROM orders
ORDER BY order_id;
```

| order_id | placed_at | utc_day | ny_day | amount |
| ---: | :--- | :--- | :--- | ---: |
| 1 | 2026-02-28 15:00:00+00 | 2026-02-28 | 2026-02-28 | 40 |
| 2 | 2026-03-01 03:00:00+00 | 2026-03-01 | 2026-02-28 | 25 |
| 3 | 2026-03-01 04:30:00+00 | 2026-03-01 | 2026-02-28 | 10 |
| 4 | 2026-03-01 18:00:00+00 | 2026-03-01 | 2026-03-01 | 30 |
| 5 | 2026-03-04 12:00:00+00 | 2026-03-04 | 2026-03-04 | 50 |

`instant AT TIME ZONE 'zone'` returns the wall-clock reading in that zone; casting it to `DATE` gives the local business date.
Orders 2 and 3 were placed on the evening of February 28 in New York but on March 1 in UTC, so a report grouped by UTC date moves 35 of revenue into the wrong day and, at month end, into the wrong month.

### Example 3: daylight saving arithmetic and edge cases

```sql
SET TimeZone = 'America/New_York';
SELECT TIMESTAMPTZ '2026-03-07 12:00:00'                      AS start_ts,
       TIMESTAMPTZ '2026-03-07 12:00:00' + INTERVAL 1 DAY     AS plus_1_day,
       TIMESTAMPTZ '2026-03-07 12:00:00' + INTERVAL 24 HOUR   AS plus_24_hours,
       TIMESTAMPTZ '2026-03-08 03:00:00'
         - TIMESTAMPTZ '2026-03-08 00:00:00'                  AS midnight_to_3am;
```

| start_ts | plus_1_day | plus_24_hours | midnight_to_3am |
| :--- | :--- | :--- | :--- |
| 2026-03-07 12:00:00-05 | 2026-03-08 12:00:00-04 | 2026-03-08 13:00:00-04 | 02:00:00 |

Adding a day keeps noon; adding 24 hours lands at 13:00 because the night was 23 hours long.
Three wall-clock hours between midnight and 03:00 contain only two elapsed hours.

```sql
SELECT TIMESTAMPTZ '2026-03-08 02:30:00' AS nonexistent_local,
       TIMESTAMPTZ '2026-11-01 01:30:00' AS ambiguous_local;
```

| nonexistent_local | ambiguous_local |
| :--- | :--- |
| 2026-03-08 03:30:00-04 | 2026-11-01 01:30:00-05 |

DuckDB accepts the nonexistent 02:30 and moves it an hour forward, and resolves the twice-occurring 01:30 to the second occurrence (standard time, `-05`).
SQL Server documents the opposite choice for the overlap (the offset before the change), so the same local string becomes different instants on different engines.

### Example 4: local days are not all 24 hours

```sql
SET TimeZone = 'UTC';
SELECT CAST(h AT TIME ZONE 'America/New_York' AS DATE) AS ny_day,
       COUNT(*) AS hours_in_local_day
FROM generate_series(TIMESTAMPTZ '2026-03-07 05:00:00+00',
                     TIMESTAMPTZ '2026-03-09 03:00:00+00',
                     INTERVAL 1 HOUR) AS g(h)
GROUP BY ALL
UNION ALL
SELECT CAST(h AT TIME ZONE 'America/New_York' AS DATE),
       COUNT(*)
FROM generate_series(TIMESTAMPTZ '2026-10-31 04:00:00+00',
                     TIMESTAMPTZ '2026-11-02 04:00:00+00',
                     INTERVAL 1 HOUR) AS g(h)
GROUP BY ALL
ORDER BY ny_day;
```

| ny_day | hours_in_local_day |
| :--- | ---: |
| 2026-03-07 | 24 |
| 2026-03-08 | 23 |
| 2026-10-31 | 24 |
| 2026-11-01 | 25 |

Each series covers whole local days in UTC hours, and grouping by the local date counts how many real hours each local day contains.
Any metric expressed "per day" in a zone with daylight saving inherits this 23 or 25 hour distortion; normalize by `hours_in_local_day` when comparing transition days.

### Example 5: month-end arithmetic and boundary counting

```sql
SELECT DATE '2026-01-31' + INTERVAL 1 MONTH                     AS jan31_plus_1m,
       DATE '2026-01-31' + INTERVAL 1 MONTH + INTERVAL 1 MONTH  AS plus_1m_twice,
       DATE '2026-01-31' + INTERVAL 2 MONTH                     AS plus_2m,
       last_day(DATE '2026-02-10')                              AS last_day_feb;
```

| jan31_plus_1m | plus_1m_twice | plus_2m | last_day_feb |
| :--- | :--- | :--- | :--- |
| 2026-02-28 00:00:00 | 2026-03-28 00:00:00 | 2026-03-31 00:00:00 | 2026-02-28 |

```sql
SELECT date_diff('month', DATE '2026-01-31', DATE '2026-02-01') AS diff_month,
       date_sub('month',  DATE '2026-01-31', DATE '2026-02-01') AS sub_month,
       date_diff('year',  DATE '2025-12-31', DATE '2026-01-01') AS diff_year,
       date_diff('day',   DATE '2026-01-31', DATE '2026-02-01') AS diff_day;
```

| diff_month | sub_month | diff_year | diff_day |
| ---: | ---: | ---: | ---: |
| 1 | 0 | 1 | 1 |

Chaining month additions loses the 31st permanently; compute billing dates as `anchor + INTERVAL n MONTH` from the original anchor.
`date_diff` counted one month and one year across a one-day span because it counts boundaries; `date_sub` counted zero complete months.
Note also that adding an interval to a `DATE` returns a `TIMESTAMP` in DuckDB; cast back to `DATE` when the column type matters.

### Example 6: truncation, buckets and ISO weeks

```sql
SELECT ts,
       date_trunc('hour', ts)                 AS hour_start,
       date_trunc('week', ts)                 AS week_start,
       time_bucket(INTERVAL 15 MINUTE, ts)    AS bucket_15m,
       strftime(ts, '%G-W%V')                 AS iso_week
FROM (VALUES (TIMESTAMP '2026-01-01 10:07:31'),
             (TIMESTAMP '2026-01-04 23:59:59')) AS v(ts)
ORDER BY ts;
```

| ts | hour_start | week_start | bucket_15m | iso_week |
| :--- | :--- | :--- | :--- | :--- |
| 2026-01-01 10:07:31 | 2026-01-01 10:00:00 | 2025-12-29 00:00:00 | 2026-01-01 10:00:00 | 2026-W01 |
| 2026-01-04 23:59:59 | 2026-01-04 23:00:00 | 2025-12-29 00:00:00 | 2026-01-04 23:45:00 | 2026-W01 |

Both timestamps fall in ISO week 2026-W01, which starts on Monday 2025-12-29.
Grouping weekly data by `year(ts)` and the week number would split that week across 2025 and 2026.

### Example 7: half-open ranges versus BETWEEN

```sql
CREATE TABLE ev AS SELECT * FROM (VALUES
  (1, TIMESTAMP '2026-01-31 00:00:00'),
  (2, TIMESTAMP '2026-01-31 23:59:59.5'),
  (3, TIMESTAMP '2026-02-01 00:00:00')
) AS t(id, ts);

SELECT
  (SELECT COUNT(*) FROM ev WHERE ts BETWEEN '2026-01-31' AND '2026-01-31 23:59:59') AS between_2359,
  (SELECT COUNT(*) FROM ev WHERE ts BETWEEN '2026-01-31' AND '2026-02-01')          AS between_midnight,
  (SELECT COUNT(*) FROM ev WHERE ts >= '2026-01-31' AND ts < '2026-02-01')          AS half_open;
```

| between_2359 | between_midnight | half_open |
| ---: | ---: | ---: |
| 1 | 3 | 2 |

The correct answer for January 31 is 2.
Ending at `23:59:59` drops the event half a second before midnight, and ending at the next midnight counts February's first event, which the next day's load counts again.
Half-open ranges are also what incremental loads should use for their high-water marks, so consecutive batches tile time exactly.

### Example 8: a date dimension

```sql
CREATE TABLE dim_date AS
SELECT CAST(d AS DATE)                              AS date_day,
       CAST(strftime(d, '%Y%m%d') AS INTEGER)       AS date_key,
       year(d)                                      AS year,
       month(d)                                     AS month,
       isodow(d)                                    AS iso_dow,
       dayname(d)                                   AS day_name,
       isodow(d) IN (6, 7)                          AS is_weekend,
       CAST(date_trunc('week', d) AS DATE)          AS week_start,
       last_day(CAST(d AS DATE))                    AS month_end
FROM generate_series(TIMESTAMP '2026-02-26', TIMESTAMP '2026-03-05', INTERVAL 1 DAY) AS g(d);

SELECT date_key, date_day, day_name, iso_dow, is_weekend, week_start, month_end
FROM dim_date
ORDER BY date_day;
```

| date_key | date_day | day_name | iso_dow | is_weekend | week_start | month_end |
| ---: | :--- | :--- | ---: | :--- | :--- | :--- |
| 20260226 | 2026-02-26 | Thursday | 4 | false | 2026-02-23 | 2026-02-28 |
| 20260227 | 2026-02-27 | Friday | 5 | false | 2026-02-23 | 2026-02-28 |
| 20260228 | 2026-02-28 | Saturday | 6 | true | 2026-02-23 | 2026-02-28 |
| 20260301 | 2026-03-01 | Sunday | 7 | true | 2026-02-23 | 2026-03-31 |
| 20260302 | 2026-03-02 | Monday | 1 | false | 2026-03-02 | 2026-03-31 |
| 20260303 | 2026-03-03 | Tuesday | 2 | false | 2026-03-02 | 2026-03-31 |
| 20260304 | 2026-03-04 | Wednesday | 3 | false | 2026-03-02 | 2026-03-31 |
| 20260305 | 2026-03-05 | Thursday | 4 | false | 2026-03-02 | 2026-03-31 |

A production date dimension adds quarter, ISO year and week, fiscal periods, holiday flags per market and a running business-day number, so "three business days later" becomes `business_day_num + 3`.

### Example 9: gap filling before a rolling window

Without a calendar, a "3-day" window over daily rows counts rows, not days:

```sql
WITH daily AS (
  SELECT CAST(placed_at AT TIME ZONE 'America/New_York' AS DATE) AS ny_day,
         SUM(amount) AS revenue
  FROM orders
  GROUP BY ALL
)
SELECT ny_day, revenue,
       SUM(revenue) OVER (ORDER BY ny_day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS rows_3,
       SUM(revenue) OVER (ORDER BY ny_day RANGE BETWEEN INTERVAL 2 DAY PRECEDING AND CURRENT ROW) AS range_3day
FROM daily
ORDER BY ny_day;
```

| ny_day | revenue | rows_3 | range_3day |
| :--- | ---: | ---: | ---: |
| 2026-02-28 | 75 | 75 | 75 |
| 2026-03-01 | 30 | 105 | 105 |
| 2026-03-04 | 50 | 155 | 50 |

On March 4 the `ROWS` frame reaches back to February 28, a five-day span, and reports 155.
`RANGE` with an interval offset measures distance in days and is correct, but the output still has no rows for the quiet days.
Joining to the calendar fixes both:

```sql
WITH daily AS (
  SELECT CAST(placed_at AT TIME ZONE 'America/New_York' AS DATE) AS ny_day,
         SUM(amount) AS revenue
  FROM orders
  GROUP BY ALL
)
SELECT c.date_day, c.day_name,
       COALESCE(d.revenue, 0) AS revenue,
       SUM(COALESCE(d.revenue, 0)) OVER (ORDER BY c.date_day
                                         ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS revenue_3day
FROM dim_date c
LEFT JOIN daily d ON d.ny_day = c.date_day
WHERE c.date_day BETWEEN DATE '2026-02-26' AND DATE '2026-03-04'
ORDER BY c.date_day;
```

| date_day | day_name | revenue | revenue_3day |
| :--- | :--- | ---: | ---: |
| 2026-02-26 | Thursday | 0 | 0 |
| 2026-02-27 | Friday | 0 | 0 |
| 2026-02-28 | Saturday | 75 | 75 |
| 2026-03-01 | Sunday | 30 | 105 |
| 2026-03-02 | Monday | 0 | 105 |
| 2026-03-03 | Tuesday | 0 | 30 |
| 2026-03-04 | Wednesday | 50 | 50 |

Every day now has a row, so `ROWS` and days coincide, and Monday and Tuesday show zero revenue instead of disappearing.
The `WHERE` on the calendar runs before the window, so start the calendar range at least two days before the first reported day if the first rows must have full windows.
Window frames themselves are covered in [Window Functions](07-Window-Functions.md).

## Pitfalls

- Loading naive local timestamps as if they were UTC, or stripping the `Z` or offset during parsing; the data stays valid-looking and is wrong by hours.
- Using a fixed offset (`-05:00`) instead of a named zone for conversion, which is wrong for every date on the other side of a daylight saving transition.
- Assuming a plain `TIMESTAMP` means the same thing after a migration; it is a wall clock in PostgreSQL, DuckDB and Snowflake by default and an instant in BigQuery and Spark.
- Assuming `TIMESTAMP WITH TIME ZONE` preserves the source zone; PostgreSQL and DuckDB store only the instant.
- Letting the session or cluster time zone decide business dates; pin it in the job, or convert explicitly with `AT TIME ZONE`.
- Partitioning by UTC date while reporting by local date, which makes every daily rerun touch two partitions.
- `BETWEEN` on timestamps, and `CAST(ts AS DATE) = d` filters that prevent partition pruning and index use on some engines.
- Chaining month additions or using boundary-counting `DATEDIFF` for tenure, age or SLA calculations.
- Using the calendar year with the ISO week number, producing week 1 of the wrong year.
- Computing rolling metrics or day-over-day changes on data with missing days instead of joining to a calendar.
- Re-deriving instants from stored local times around daylight saving transitions, where engines disagree on how to resolve the ambiguous hour.

## Interview questions

> [!question]- sql-date-instant-vs-wallclock | What is the difference between TIMESTAMP and TIMESTAMP WITH TIME ZONE in PostgreSQL or DuckDB?
> `TIMESTAMP` is a wall-clock reading with no zone, so it is never converted.
> `TIMESTAMPTZ` is an instant: input is converted to UTC, stored as UTC, and displayed in the session time zone.
> Neither stores the original zone name.

> [!question]- sql-date-bigquery-timestamp | You migrate a PostgreSQL `timestamp` column to BigQuery `TIMESTAMP`. What can go wrong?
> PostgreSQL `timestamp` is a zone-less wall clock, while BigQuery `TIMESTAMP` is an absolute instant interpreted as UTC when no zone is given.
> If the source values were local times, every value is now shifted by the source's UTC offset; the matching BigQuery type is `DATETIME`.

> [!question]- sql-date-storage-rule | How should a pipeline store event times, and when should it convert to local time?
> Store instants in UTC, parsed with the source's actual zone at ingestion.
> Convert to a named IANA zone only at the edge, to derive business dates or display values, and keep the business date as its own column if it drives partitions or reports.

> [!question]- sql-date-dst-interval | Across a spring-forward transition, what is the difference between adding INTERVAL 1 DAY and INTERVAL 24 HOUR to a zoned timestamp?
> `1 DAY` keeps the same wall-clock time on the next day.
> `24 HOUR` keeps the elapsed time, so it lands one hour later on the wall clock because that day has only 23 hours.

> [!question]- sql-date-fixed-offset | Why is converting with a fixed offset like -05:00 wrong for New York data?
> New York is `-05:00` only in winter and `-04:00` during daylight saving time.
> A named zone such as `America/New_York` carries the transition rules; a fixed offset is wrong for roughly half the year.

> [!question]- sql-date-half-open | Why filter one day of timestamps with `ts >= d AND ts < d + 1` instead of BETWEEN?
> Half-open ranges tile time with no overlap and no gap at any precision.
> `BETWEEN d AND d + 1` counts midnight of the next day twice across consecutive loads, and ending at `23:59:59` drops sub-second events.

> [!question]- sql-date-datediff | What does DATEDIFF('year', '2025-12-31', '2026-01-01') return in Snowflake or DuckDB, and why does it matter?
> It returns 1, because these functions count unit boundaries crossed, not elapsed time.
> Use an elapsed-time function (`age`, DuckDB `date_sub`) for tenure, ages or SLA breaches.

> [!question]- sql-date-month-end | Why is DATE '2026-01-31' + 1 month + 1 month not equal to + 2 months?
> Month addition clamps to the last valid day, so the first step gives February 28 and the 31st is lost.
> The second step gives March 28, while adding two months from the anchor gives March 31.

> [!question]- sql-date-calendar-table | Why join facts to a calendar table before computing a 7-day rolling metric?
> Days without events have no rows, so a `ROWS` frame of 7 rows can span more than 7 days.
> The calendar supplies a row for every day, so quiet days become zeros and frames match calendar time.

> [!question]- sql-date-dst-day-length | A dashboard shows a 4 percent traffic spike every early November in a US-zoned daily chart. What is a likely cause?
> The fall-back day has 25 hours in local time, so it collects about one extra hour of traffic.
> Normalize per hour or report the transition day with its true length.

> [!question]- sql-date-snowflake-tz | What is the trap with Snowflake TIMESTAMP_TZ or SQL Server datetimeoffset for future dates?
> They store a fixed UTC offset, not a named zone.
> Adding months across a daylight saving boundary keeps the old offset, so the wall-clock result is an hour off.

## Further reading

- PostgreSQL documentation, [Date/Time Types](https://www.postgresql.org/docs/current/datatype-datetime.html) - storage and input rules for `timestamptz`.
- DuckDB documentation, [Timestamp Types](https://duckdb.org/docs/stable/sql/data_types/timestamp) and [Date Functions](https://duckdb.org/docs/stable/sql/functions/date).
- Snowflake documentation, [Date and Time Data Types](https://docs.snowflake.com/en/sql-reference/data-types-datetime) - `NTZ`, `LTZ`, `TZ` and the offset caveat.
- Microsoft Learn, [AT TIME ZONE](https://learn.microsoft.com/en-us/sql/t-sql/queries/at-time-zone-transact-sql) - documented gap and overlap resolution.
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed., ch. 3 - the date dimension.
- [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md) for valid time and transaction time in tables.
- Practice drills: the archived [Time Series Analysis in SQL Server](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server) and [Functions for Manipulating Data in SQL Server](../90-Archive/DataCamp-SQL/Functions-for-Manipulating-Data-in-SQL-Server) courses (T-SQL syntax).

## Related in the library

- [The-Data-Scientist: Dates, Times and Time Zones](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/07-Dates-Times-and-Time-Zones.md) - the same problems in pandas and Python `datetime`, including DST.
- [The-Quant-Prep: Point-in-Time Data and Survivorship](https://github.com/shreejitverma/The-Quant-Prep/blob/main/09-Alpha-Research-and-Portfolio/02-Point-in-Time-Data-and-Survivorship.md) - applied in finance: as-of joins where time zones and calendars decide what was knowable.
- [The-Quant-Prep: Market and Reference Data Platform](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/03-Market-and-Reference-Data-Platform.md) - applied in finance: exchange calendars and snapshot alignment across zones.
