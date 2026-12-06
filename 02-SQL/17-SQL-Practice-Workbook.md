---
type: problem-set
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [sql-patterns-for-analytics]
est_hours: 6
aliases: [SQL workbook, SQL drills, DataCamp SQL drills]
sources: [DuckDB documentation - SQL Introduction https://duckdb.org/docs/stable/sql/introduction, DuckDB documentation - PIVOT Statement https://duckdb.org/docs/stable/sql/statements/pivot, DuckDB documentation - MERGE INTO Statement https://duckdb.org/docs/stable/sql/statements/merge_into, PostgreSQL documentation - MERGE https://www.postgresql.org/docs/current/sql-merge.html, DataCamp SQL course exercises archived in 90-Archive/DataCamp-SQL, Examples executed on DuckDB v2.0.1]
---

# SQL Practice Workbook

## TL;DR

- This workbook holds 29 graded problems, each solved and verified on DuckDB v2.0.1, built on small recreations of the datasets used by the archived DataCamp SQL courses.
- Problems run from Warm-up to Interview-hard and each names the archive exercise file it drills and the note in this section that owns the concept.
- Paste the setup block once into a `duckdb` session; every problem then runs as printed and must reproduce the printed output exactly.
- Solve each problem before reading the solution, then compare row counts and edge cases, not only the shape of the SQL.
- The recurring interview traps here are `NOT IN` with a `NULL`, fan-out from joins, the default window frame, non-deterministic `ROW_NUMBER` ties and an unduplicated `MERGE` source.

## Learning objectives

- Practice graded SQL problems from basic filtering to advanced analytics, under a time limit.
- Use the archived DataCamp course exercises in [90-Archive/DataCamp-SQL](../90-Archive/DataCamp-SQL) as a structured drill set, mapped to the notes they support.
- Verify every answer by running it on DuckDB and checking it against a known output.
- Build fluency for timed SQL interview rounds: restate, sketch the grain, write, then test edge cases out loud.

## Core concepts

### How to use this workbook

The archived DataCamp courses are good drills but awkward to practice from: most of them target SQL Server or PostgreSQL, ship no data, and give answers without the output they should produce.
This workbook fixes that by recreating each course's dataset in a few dozen rows of DuckDB, small enough to check by eye but shaped so that every trap the course teaches actually fires.
The rows are invented for practice; only the table shapes and column names follow the courses.

Each problem has the same layout:

- a grade and the archive file it drills, so you can go back to the original exercise set for repetition;
- the owning note in this section, which explains the concept the problem tests;
- the task, a verified solution and the exact output DuckDB v2.0.1 produced;
- a short explanation of why the solution is right and what the usual wrong answer returns.

### Grades

| Grade | Problems | Target time | What it tests |
| :--- | ---: | :--- | :--- |
| Warm-up | 1 to 6 | under 3 minutes | single-table filters, `CASE`, grouping, simple joins and string functions |
| Core | 7 to 20 | 3 to 6 minutes | semi and anti joins, set operations, subqueries, CTEs, ranking, frames, rollups, pivots and calendars |
| Advanced | 21 to 26 | 6 to 10 minutes | recursion, interval overlap, gaps and islands, top-N per group, deduplication and `MERGE` |
| Interview-hard | 27 to 29 | 10 to 15 minutes | percentiles, period-over-period growth with missing periods and streaks |

The target times are what a strong candidate needs in a live round; they are a pacing aim, not a measured benchmark.

### A timed-practice method

```mermaid
flowchart LR
    A[Read the task] --> B[State the output grain in one sentence]
    B --> C[Name the tables and the join keys]
    C --> D[Write the query in clause order]
    D --> E[Run it and check the row count]
    E --> F[Probe edge cases: NULLs, ties, empty groups]
    F --> G{Matches the printed output?}
    G -- no --> C
    G -- yes --> H[Log time and the mistake, if any]
```

- Say the grain first ("one row per league", "one row per team streak"), because most wrong answers have the wrong grain rather than wrong syntax.
- Check the row count before the values; a fan-out or a lost row shows up there first.
- Keep a mistake log, and redo any problem you missed after three days and again after a week, which is also how the cards below are scheduled.

### The dataset

Paste this block once into a `duckdb` session (or save it as `setup.sql` and run `.read setup.sql`).
It recreates seven small datasets: European soccer from Intermediate SQL, world countries from Joining Data in SQL, Olympic medals from PostgreSQL Summary Stats and Window Functions, incidents and spa visits from Time Series Analysis in SQL Server, an employee tree from Hierarchical and Recursive Queries in SQL Server, bike rides from Writing Functions and Stored Procedures in SQL Server, and bank accounts from Transactions and Error Handling in SQL Server.

```sql
-- Dataset 1: European soccer (Intermediate-SQL)
CREATE TABLE country (id INTEGER PRIMARY KEY, name VARCHAR);
INSERT INTO country VALUES (1, 'England'), (2, 'Spain'), (3, 'Germany');
CREATE TABLE league (id INTEGER PRIMARY KEY, country_id INTEGER, name VARCHAR);
INSERT INTO league VALUES (1, 1, 'Premier League'), (2, 2, 'LIGA BBVA'), (3, 3, 'Bundesliga');
CREATE TABLE team (team_api_id INTEGER PRIMARY KEY, team_long_name VARCHAR, country_id INTEGER);
INSERT INTO team VALUES
  (10, 'Arsenal', 1), (11, 'Chelsea', 1), (12, 'Everton', 1),
  (20, 'FC Barcelona', 2), (21, 'Real Madrid CF', 2), (22, 'Valencia CF', 2),
  (30, 'FC Bayern Munich', 3), (31, 'FC Schalke 04', 3), (32, 'Borussia Dortmund', 3);
CREATE TABLE match (id INTEGER PRIMARY KEY, country_id INTEGER, season VARCHAR, date DATE,
                    hometeam_id INTEGER, awayteam_id INTEGER, home_goal INTEGER, away_goal INTEGER);
INSERT INTO match VALUES
  (1, 1, '2011/2012', '2011-08-20', 10, 11, 2, 1),
  (2, 1, '2011/2012', '2011-09-10', 11, 12, 3, 3),
  (3, 1, '2011/2012', '2011-10-01', 12, 10, 0, 4),
  (4, 1, '2012/2013', '2012-08-18', 11, 10, 1, 0),
  (5, 1, '2012/2013', '2012-09-15', 10, 12, 1, 1),
  (6, 1, '2012/2013', '2012-10-06', 12, 11, 2, 0),
  (7, 2, '2011/2012', '2011-08-27', 20, 21, 5, 0),
  (8, 2, '2011/2012', '2011-09-17', 21, 22, 2, 2),
  (9, 2, '2011/2012', '2011-10-15', 22, 20, 1, 3),
  (10, 2, '2012/2013', '2012-08-25', 21, 20, 1, 2),
  (11, 2, '2012/2013', '2012-09-22', 20, 22, 4, 1),
  (12, 2, '2012/2013', '2012-10-20', 22, 21, 0, 1),
  (13, 3, '2011/2012', '2011-08-06', 30, 31, 2, 0),
  (14, 3, '2011/2012', '2011-09-03', 31, 32, 1, 1),
  (15, 3, '2011/2012', '2011-10-08', 32, 30, 1, 0),
  (16, 3, '2012/2013', '2012-08-11', 30, 32, 3, 3),
  (17, 3, '2012/2013', '2012-09-08', 32, 31, 2, 1),
  (18, 3, '2012/2013', '2012-10-13', 31, 30, 0, 2);

-- Dataset 2: world countries (Joining-Data-in-SQL)
CREATE TABLE countries (code VARCHAR PRIMARY KEY, name VARCHAR, continent VARCHAR, region VARCHAR, capital VARCHAR);
INSERT INTO countries VALUES
  ('BRA', 'Brazil', 'South America', 'South America', 'Brasilia'),
  ('DEU', 'Germany', 'Europe', 'Western Europe', 'Berlin'),
  ('EGY', 'Egypt', 'Africa', 'Northern Africa', 'Cairo'),
  ('IND', 'India', 'Asia', 'Southern and Central Asia', 'New Delhi'),
  ('JOR', 'Jordan', 'Asia', 'Middle East', 'Amman'),
  ('OMN', 'Oman', 'Asia', 'Middle East', 'Muscat'),
  ('USA', 'United States', 'North America', 'North America', 'Washington');
CREATE TABLE cities (name VARCHAR PRIMARY KEY, country_code VARCHAR, city_proper_pop INTEGER);
INSERT INTO cities VALUES
  ('Berlin', 'DEU', 3517424), ('Cairo', 'EGY', 9500000), ('Mumbai', 'IND', 12478447),
  ('New Delhi', 'IND', 249998), ('Sao Paulo', 'BRA', 12038175), ('Amman', 'JOR', 4007526),
  ('New York City', 'USA', 8550405), ('Hong Kong', NULL, 7298600);
CREATE TABLE languages (code VARCHAR, name VARCHAR, official BOOLEAN);
INSERT INTO languages VALUES
  ('BRA', 'Portuguese', true), ('DEU', 'German', true), ('EGY', 'Arabic', true),
  ('IND', 'Hindi', true), ('IND', 'English', true), ('JOR', 'Arabic', true),
  ('JOR', 'English', false), ('OMN', 'Arabic', true), ('OMN', 'Balochi', false),
  ('USA', 'English', false);
CREATE TABLE economies (code VARCHAR, year INTEGER, gdp_percapita DOUBLE, inflation_rate DOUBLE);
INSERT INTO economies VALUES
  ('BRA', 2010, 11286.2, 5.04), ('BRA', 2015, 8814.0, 9.03),
  ('DEU', 2010, 41723.4, 1.10), ('DEU', 2015, 41219.0, 0.51),
  ('EGY', 2010, 2803.5, 11.27), ('EGY', 2015, 3614.7, 10.36),
  ('IND', 2010, 1345.8, 11.99), ('IND', 2015, 1581.6, 5.87),
  ('USA', 2010, 48294.0, 1.64), ('USA', 2015, 55805.2, 0.12),
  ('OMN', 2015, 15671.6, 0.07);
CREATE TABLE populations (country_code VARCHAR, year INTEGER, size DOUBLE);
INSERT INTO populations VALUES
  ('BRA', 2010, 194890682), ('BRA', 2015, 205962108),
  ('DEU', 2010, 81776930), ('DEU', 2015, 81413145),
  ('EGY', 2010, 82465193), ('EGY', 2015, 91508084),
  ('IND', 2015, 1311050527), ('JOR', 2015, 7594547),
  ('USA', 2010, 309348193), ('USA', 2015, 321418820);

-- Dataset 3: Olympic medals (PostgreSQL-Summary-Stats-and-Window-Functions)
CREATE TABLE summer_medals (year INTEGER, city VARCHAR, sport VARCHAR, discipline VARCHAR,
                            athlete VARCHAR, country VARCHAR, gender VARCHAR, event VARCHAR, medal VARCHAR);
INSERT INTO summer_medals VALUES
  (2004, 'Athens', 'Athletics', 'Athletics', 'ISINBAEVA, Yelena', 'RUS', 'Women', 'Pole Vault', 'Gold'),
  (2004, 'Athens', 'Athletics', 'Athletics', 'MACK, Timothy', 'USA', 'Men', 'Pole Vault', 'Gold'),
  (2004, 'Athens', 'Swimming', 'Swimming', 'PHELPS, Michael', 'USA', 'Men', '200M Butterfly', 'Gold'),
  (2004, 'Athens', 'Swimming', 'Swimming', 'PHELPS, Michael', 'USA', 'Men', '100M Butterfly', 'Gold'),
  (2004, 'Athens', 'Tennis', 'Tennis', 'MASSU, Nicolas', 'CHI', 'Men', 'Singles', 'Gold'),
  (2004, 'Athens', 'Cycling', 'Cycling Track', 'WIGGINS, Bradley', 'GBR', 'Men', 'Individual Pursuit', 'Gold'),
  (2004, 'Athens', 'Judo', 'Judo', 'NOMURA, Tadahiro', 'JPN', 'Men', '- 60KG', 'Gold'),
  (2004, 'Athens', 'Athletics', 'Athletics', 'FEOFANOVA, Svetlana', 'RUS', 'Women', 'Pole Vault', 'Silver'),
  (2008, 'Beijing', 'Athletics', 'Athletics', 'ISINBAEVA, Yelena', 'RUS', 'Women', 'Pole Vault', 'Gold'),
  (2008, 'Beijing', 'Athletics', 'Athletics', 'HOOKER, Steven', 'AUS', 'Men', 'Pole Vault', 'Gold'),
  (2008, 'Beijing', 'Swimming', 'Swimming', 'PHELPS, Michael', 'USA', 'Men', '200M Butterfly', 'Gold'),
  (2008, 'Beijing', 'Swimming', 'Swimming', 'PHELPS, Michael', 'USA', 'Men', '100M Butterfly', 'Gold'),
  (2008, 'Beijing', 'Swimming', 'Swimming', 'PHELPS, Michael', 'USA', 'Men', '400M Individual Medley', 'Gold'),
  (2008, 'Beijing', 'Tennis', 'Tennis', 'NADAL, Rafael', 'ESP', 'Men', 'Singles', 'Gold'),
  (2008, 'Beijing', 'Cycling', 'Cycling Track', 'WIGGINS, Bradley', 'GBR', 'Men', 'Individual Pursuit', 'Gold'),
  (2008, 'Beijing', 'Cycling', 'Cycling Track', 'HOY, Chris', 'GBR', 'Men', 'Sprint', 'Gold'),
  (2008, 'Beijing', 'Judo', 'Judo', 'CHOI, Min-Ho', 'KOR', 'Men', '- 60KG', 'Gold'),
  (2012, 'London', 'Athletics', 'Athletics', 'SUHR, Jennifer', 'USA', 'Women', 'Pole Vault', 'Gold'),
  (2012, 'London', 'Athletics', 'Athletics', 'LAVILLENIE, Renaud', 'FRA', 'Men', 'Pole Vault', 'Gold'),
  (2012, 'London', 'Swimming', 'Swimming', 'PHELPS, Michael', 'USA', 'Men', '100M Butterfly', 'Gold'),
  (2012, 'London', 'Swimming', 'Swimming', 'LE CLOS, Chad', 'RSA', 'Men', '200M Butterfly', 'Gold'),
  (2012, 'London', 'Tennis', 'Tennis', 'MURRAY, Andy', 'GBR', 'Men', 'Singles', 'Gold'),
  (2012, 'London', 'Cycling', 'Cycling Track', 'HOY, Chris', 'GBR', 'Men', 'Sprint', 'Gold'),
  (2012, 'London', 'Cycling', 'Cycling Track', 'KENNY, Jason', 'GBR', 'Men', 'Individual Sprint', 'Gold'),
  (2012, 'London', 'Judo', 'Judo', 'GALSTYAN, Arsen', 'RUS', 'Men', '- 60KG', 'Gold'),
  (2012, 'London', 'Athletics', 'Athletics', 'ISINBAEVA, Yelena', 'RUS', 'Women', 'Pole Vault', 'Bronze');

-- Dataset 4: incidents and spa visits (Time-Series-Analysis-in-SQL-Server)
CREATE TABLE incident_rollup (incident_type_id INTEGER, incident_date DATE, number_of_incidents INTEGER);
INSERT INTO incident_rollup VALUES
  (1, '2019-07-01', 3), (1, '2019-07-02', 5), (1, '2019-07-04', 2), (1, '2019-07-05', 4),
  (1, '2019-07-06', 1), (1, '2019-07-09', 6), (2, '2019-07-01', 1), (2, '2019-07-03', 2),
  (2, '2019-07-04', 2), (2, '2019-07-08', 7);
CREATE TABLE day_spa_visit (visit_id INTEGER, customer_id INTEGER, check_in TIMESTAMP, check_out TIMESTAMP);
INSERT INTO day_spa_visit VALUES
  (1, 101, '2019-07-01 09:00', '2019-07-01 11:00'),
  (2, 102, '2019-07-01 09:30', '2019-07-01 10:15'),
  (3, 103, '2019-07-01 10:00', '2019-07-01 12:00'),
  (4, 104, '2019-07-01 11:00', '2019-07-01 11:30'),
  (5, 105, '2019-07-01 11:15', '2019-07-01 13:00'),
  (6, 106, '2019-07-01 14:00', '2019-07-01 15:00');

-- Dataset 5: employees (Hierarchical-and-Recursive-Queries-in-SQL-Server)
CREATE TABLE employee (id INTEGER PRIMARY KEY, name VARCHAR, job VARCHAR, supervisor INTEGER);
INSERT INTO employee VALUES
  (1, 'Heinz', 'CEO', NULL), (2, 'Andrea', 'CTO', 1), (3, 'Lena', 'CFO', 1),
  (4, 'Tom', 'Engineering Manager', 2), (5, 'Ines', 'Engineer', 4), (6, 'Marc', 'Engineer', 4),
  (7, 'Sara', 'Accountant', 3), (8, 'Paul', 'Intern', 5);

-- Dataset 6: bike rides (Writing-Functions-and-Stored-Procedures-in-SQL-Server)
CREATE TABLE capital_bikeshare (ride_id INTEGER, start_date TIMESTAMP, end_date TIMESTAMP,
                                start_station VARCHAR, member_type VARCHAR);
INSERT INTO capital_bikeshare VALUES
  (1, '2018-03-01 07:55:00', '2018-03-01 08:20:00', 'Union Station', 'Member'),
  (2, '2018-03-01 08:05:00', '2018-03-01 08:17:30', 'Union Station', 'Member'),
  (3, '2018-03-01 17:40:00', '2018-03-01 18:25:00', 'Dupont Circle', 'Casual'),
  (4, '2018-03-03 11:00:00', '2018-03-03 13:10:00', 'Lincoln Memorial', 'Casual'),
  (5, '2018-03-03 11:20:00', '2018-03-03 11:35:00', 'Dupont Circle', 'Member'),
  (6, '2018-03-04 09:00:00', '2018-03-04 09:00:40', 'Union Station', 'Member'),
  (7, '2018-03-05 08:10:00', '2018-03-05 08:40:00', 'Union Station', 'Member');

-- Dataset 7: accounts and a staged change batch (Transactions-and-Error-Handling-in-SQL-Server)
CREATE TABLE accounts (account_id INTEGER PRIMARY KEY, customer_name VARCHAR, current_balance DECIMAL(10,2));
INSERT INTO accounts VALUES (1, 'Ana', 100.00), (2, 'Ben', 250.00), (3, 'Cleo', 0.00);
CREATE TABLE account_updates (account_id INTEGER, customer_name VARCHAR, current_balance DECIMAL(10,2),
                              op VARCHAR, loaded_at TIMESTAMP, seq INTEGER);
INSERT INTO account_updates VALUES
  (2, 'Ben', 300.00, 'U', '2026-01-01 10:00', 1),
  (2, 'Ben', 275.00, 'U', '2026-01-01 10:05', 2),
  (3, 'Cleo', 0.00, 'D', '2026-01-01 10:01', 3),
  (4, 'Dev', 50.00, 'I', '2026-01-01 10:02', 4),
  (4, 'Dev', 50.00, 'I', '2026-01-01 10:02', 5);
```

Two rows are deliberate traps: Hong Kong has a `NULL` country code, and account 4 arrives twice in the change batch.

### Archive drill map

Every archived course, what it drills, and the note in this section that owns the concept.
Courses written for SQL Server use T-SQL (`TOP`, `DATEADD`, `GETDATE`, `OPTION (MAXRECURSION n)`); translate them with [SQL Dialects Compared](16-SQL-Dialects-Compared.md) when you rerun them on DuckDB.

| Archive folder | What it drills | Supports |
| :--- | :--- | :--- |
| [Introduction-to-Relational-Databases](../90-Archive/DataCamp-SQL/Introduction-to-Relational-Databases) | tables, keys, constraints and foreign keys | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md) |
| [Introduction-to-SQL-Server](../90-Archive/DataCamp-SQL/Introduction-to-SQL-Server) | `SELECT`, `WHERE`, grouping, string basics and joins | [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md), [Joins Deep Dive](04-Joins-Deep-Dive.md) |
| [Intermediate-SQL](../90-Archive/DataCamp-SQL/Intermediate-SQL) | `CASE`, simple and correlated subqueries, CTEs and window functions | [Subqueries and CTEs](05-Subqueries-and-CTEs.md), [Window Functions](07-Window-Functions.md) |
| [Intermediate-SQL-Server](../90-Archive/DataCamp-SQL/Intermediate-SQL-Server) | summarising, math functions, processing data and windows in T-SQL | [Aggregation and Grouping](03-Aggregation-and-Grouping.md), [Window Functions](07-Window-Functions.md) |
| [Joining-Data-in-SQL](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL) | inner, outer and cross joins, set operations, semi and anti joins and subqueries | [Joins Deep Dive](04-Joins-Deep-Dive.md), [Set Operations](06-Set-Operations.md) |
| [PostgreSQL-Summary-Stats-and-Window-Functions](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions) | ranking, paging, frames, `ROLLUP`, `CUBE` and pivoting | [Window Functions](07-Window-Functions.md), [Aggregation and Grouping](03-Aggregation-and-Grouping.md) |
| [Time-Series-Analysis-in-SQL-Server](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server) | date conversion, calendar tables, time aggregation, running totals and overlap | [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md), [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md) |
| [Functions-for-Manipulating-Data-in-SQL-Server](../90-Archive/DataCamp-SQL/Functions-for-Manipulating-Data-in-SQL-Server) | data types, date functions, string parsing and numeric functions | [Strings, JSON and Semi-Structured Data](10-Strings-JSON-and-Semi-Structured-Data.md), [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md) |
| [Hierarchical-and-Recursive-Queries-in-SQL-Server](../90-Archive/DataCamp-SQL/Hierarchical-and-Recursive-Queries-in-SQL-Server) | recursive CTEs, org charts, bills of materials and flight routes | [Recursive CTEs and Hierarchical Data](08-Recursive-CTEs-and-Hierarchical-Data.md) |
| [Improving-Query-Performance-in-SQL-Server](../90-Archive/DataCamp-SQL/Improving-Query-Performance-in-SQL-Server) | logical processing order, filtering, presence and absence tests and plans | [Query Plans and Optimization](12-Query-Plans-and-Optimization.md), [Indexing Strategies](13-Indexing-Strategies.md) |
| [Writing-Functions-and-Stored-Procedures-in-SQL-Server](../90-Archive/DataCamp-SQL/Writing-Functions-and-Stored-Procedures-in-SQL-Server) | date manipulation, user-defined functions, stored procedures and a taxi case study | [Views Stored Procedures and Triggers](14-Views-Stored-Procedures-and-Triggers.md) |
| [Building-and-Optimizing-Triggers-in-SQL-Server](../90-Archive/DataCamp-SQL/Building-and-Optimizing-Triggers-in-SQL-Server) | DML, DDL and logon triggers and their limits | [Views Stored Procedures and Triggers](14-Views-Stored-Procedures-and-Triggers.md) |
| [Transactions-and-Error-Handling-in-SQL-Server](../90-Archive/DataCamp-SQL/Transactions-and-Error-Handling-in-SQL-Server) | `TRY` and `CATCH`, raising errors, transactions and isolation levels | [Views Stored Procedures and Triggers](14-Views-Stored-Procedures-and-Triggers.md), [DML, MERGE and Upserts](11-DML-MERGE-and-Upserts.md) |
| [Database-Design](../90-Archive/DataCamp-SQL/Database-Design) | OLTP and OLAP, star and snowflake schemas, normalization, views and roles | [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md), [Views Stored Procedures and Triggers](14-Views-Stored-Procedures-and-Triggers.md) |

The trigger, stored-procedure and transaction courses need SQL Server to run as written, because DuckDB has no triggers or procedural language; drill them for reading fluency and use problem 26 for the set-based equivalent.

## Worked examples

Every query below ran on DuckDB v2.0.1 against the setup block, twice, with identical output.

### Problem 1 - Match outcomes per season (Warm-up)

Drills [`Intermediate-SQL/1. We'll Take The Case.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL/1.%20We%27ll%20Take%20The%20Case.sql); owning note [Aggregation and Grouping](03-Aggregation-and-Grouping.md).

Task: count home wins, away wins and draws in each season across all leagues.

```sql
SELECT season,
       CASE WHEN home_goal > away_goal THEN 'home win'
            WHEN home_goal < away_goal THEN 'away win'
            ELSE 'draw' END AS outcome,
       COUNT(*) AS matches
FROM match
GROUP BY ALL
ORDER BY season, outcome;
```

| season | outcome | matches |
| :--- | :--- | ---: |
| 2011/2012 | away win | 2 |
| 2011/2012 | draw | 3 |
| 2011/2012 | home win | 4 |
| 2012/2013 | away win | 3 |
| 2012/2013 | draw | 2 |
| 2012/2013 | home win | 4 |

The `CASE` expression creates the grouping key, and `GROUP BY ALL` groups by every non-aggregated select item, which is DuckDB shorthand for `GROUP BY season, outcome`.
The counts per season add up to 9, the number of matches per season, which is the sanity check to run on any bucketing query.

### Problem 2 - Richest countries in 2015 (Warm-up)

Drills [`Introduction-to-SQL-Server/SELECTion-Box.sql`](../90-Archive/DataCamp-SQL/Introduction-to-SQL-Server/SELECTion-Box.sql); owning note [Relational Model and SQL Basics](01-Relational-Model-and-SQL-Basics.md).

Task: return the three countries with the highest GDP per capita in 2015, highest first.

```sql
SELECT c.name AS country, e.gdp_percapita
FROM economies AS e
JOIN countries AS c ON c.code = e.code
WHERE e.year = 2015
ORDER BY e.gdp_percapita DESC, c.name
LIMIT 3;
```

| country | gdp_percapita |
| :--- | ---: |
| United States | 55805.2 |
| Germany | 41219.0 |
| Oman | 15671.6 |

`LIMIT` without `ORDER BY` returns an arbitrary three rows, and `ORDER BY` without a tiebreaker makes the third row arbitrary when two countries tie, so the name is added as a secondary key.
T-SQL writes the same thing as `SELECT TOP 3`.

### Problem 3 - High-scoring leagues (Warm-up)

Drills [`Intermediate-SQL-Server/Summarizing-Data.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL-Server/Summarizing-Data.sql); owning note [Aggregation and Grouping](03-Aggregation-and-Grouping.md).

Task: list leagues whose average goals per match exceed 3, with their match counts.

```sql
SELECT l.name AS league,
       COUNT(*) AS matches,
       ROUND(AVG(m.home_goal + m.away_goal), 2) AS avg_goals
FROM league AS l
JOIN match AS m ON m.country_id = l.country_id
GROUP BY l.name
HAVING AVG(m.home_goal + m.away_goal) > 3
ORDER BY avg_goals DESC, league;
```

| league | matches | avg_goals |
| :--- | ---: | ---: |
| LIGA BBVA | 6 | 3.67 |

The condition is on an aggregate, so it belongs in `HAVING`; `WHERE` runs before grouping and cannot see `AVG`.
The join is one league per country, so it does not fan out; with two leagues per country it would double every match and silently inflate `matches`.

### Problem 4 - Conditional counts per country (Warm-up)

Drills [`Intermediate-SQL/1. We'll Take The Case.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL/1.%20We%27ll%20Take%20The%20Case.sql); owning note [Aggregation and Grouping](03-Aggregation-and-Grouping.md).

Task: per country, count home wins in each season and draws over both seasons, in one pass over `match`.

```sql
SELECT c.name AS country,
       COUNT(*) FILTER (WHERE m.season = '2011/2012' AND m.home_goal > m.away_goal) AS home_wins_2011_12,
       COUNT(*) FILTER (WHERE m.season = '2012/2013' AND m.home_goal > m.away_goal) AS home_wins_2012_13,
       SUM(CASE WHEN m.home_goal = m.away_goal THEN 1 ELSE 0 END) AS draws_all
FROM country AS c
JOIN match AS m ON m.country_id = c.id
GROUP BY c.name
ORDER BY c.name;
```

| country | home_wins_2011_12 | home_wins_2012_13 | draws_all |
| :--- | ---: | ---: | ---: |
| England | 1 | 2 | 2 |
| Germany | 2 | 1 | 2 |
| Spain | 1 | 1 | 1 |

`COUNT(*) FILTER (WHERE ...)` and `SUM(CASE WHEN ... THEN 1 ELSE 0 END)` are equivalent; the `FILTER` form is shorter but missing from SQL Server and MySQL, among others, so the `CASE` form is the portable spelling.
Both turn one scan into several conditional metrics, which is the core of every pivot.

### Problem 5 - Clean athlete names (Warm-up)

Drills [`Functions-for-Manipulating-Data-in-SQL-Server/Working With Strings.sql`](../90-Archive/DataCamp-SQL/Functions-for-Manipulating-Data-in-SQL-Server/Working%20With%20Strings.sql); owning note [Strings, JSON and Semi-Structured Data](10-Strings-JSON-and-Semi-Structured-Data.md).

Task: turn `SURNAME, Given` into `Given Surname` for the distinct tennis gold medallists.

```sql
SELECT athlete,
       TRIM(SPLIT_PART(athlete, ',', 2)) || ' ' ||
       UPPER(LEFT(SPLIT_PART(athlete, ',', 1), 1)) ||
       LOWER(SUBSTRING(SPLIT_PART(athlete, ',', 1), 2)) AS display_name,
       LENGTH(athlete) AS len
FROM (SELECT DISTINCT athlete FROM summer_medals WHERE sport = 'Tennis')
ORDER BY athlete;
```

| athlete | display_name | len |
| :--- | :--- | ---: |
| MASSU, Nicolas | Nicolas Massu | 14 |
| MURRAY, Andy | Andy Murray | 12 |
| NADAL, Rafael | Rafael Nadal | 13 |

`SPLIT_PART` is 1-indexed, and `TRIM` removes the space after the comma.
In T-SQL the same job takes `CHARINDEX`, `SUBSTRING` and `LEN`, which is exactly what the archived exercise drills.

### Problem 6 - Countries and their listed cities (Warm-up)

Drills [`Introduction-to-SQL-Server/Joining-tables.sql`](../90-Archive/DataCamp-SQL/Introduction-to-SQL-Server/Joining-tables.sql); owning note [Joins Deep Dive](04-Joins-Deep-Dive.md).

Task: for every country, count its cities in `cities` and show its largest city population, with zero where it has none.

```sql
SELECT c.name AS country,
       COUNT(ci.name) AS cities_listed,
       COALESCE(MAX(ci.city_proper_pop), 0) AS largest_city_pop
FROM countries AS c
LEFT JOIN cities AS ci ON ci.country_code = c.code
GROUP BY c.name
ORDER BY cities_listed, c.name;
```

| country | cities_listed | largest_city_pop |
| :--- | ---: | ---: |
| Oman | 0 | 0 |
| Brazil | 1 | 12038175 |
| Egypt | 1 | 9500000 |
| Germany | 1 | 3517424 |
| Jordan | 1 | 4007526 |
| United States | 1 | 8550405 |
| India | 2 | 12478447 |

`COUNT(ci.name)` counts only matched rows, so Oman gets 0; `COUNT(*)` would return 1 because the left join keeps one all-`NULL` row for it.
`COALESCE` turns the `NULL` maximum into 0 only for display; keep the `NULL` in a table if "no city" and "a city of size zero" must stay different.

### Problem 7 - Languages of the Middle East (Core)

Drills [`Joining-Data-in-SQL/3) Set theory clauses.sql`](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL/3%29%20Set%20theory%20clauses.sql); owning note [Joins Deep Dive](04-Joins-Deep-Dive.md).

Task: list each language spoken in at least one Middle East country, once.

```sql
SELECT DISTINCT l.name AS language
FROM languages AS l
WHERE l.code IN (SELECT code FROM countries WHERE region = 'Middle East')
ORDER BY language;
```

| language |
| :--- |
| Arabic |
| Balochi |
| English |

`IN (subquery)` is a semi join: it keeps a language row if any matching country exists and never duplicates it.
An inner join to `countries` would also work here only because `code` is unique in `countries`; the semi join is correct regardless.

### Problem 8 - Countries with no listed city, and the NOT IN trap (Core)

Drills [`Improving-Query-Performance-in-SQL-Server/Sub_queries_and_presence_or_absence.sql`](../90-Archive/DataCamp-SQL/Improving-Query-Performance-in-SQL-Server/Sub_queries_and_presence_or_absence.sql); owning note [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md).

Task: count the countries that have no row in `cities`, first with `NOT IN`, then with `NOT EXISTS`.

```sql
SELECT 'NOT IN' AS method, COUNT(*) AS countries_without_city
FROM countries
WHERE code NOT IN (SELECT country_code FROM cities)
UNION ALL
SELECT 'NOT EXISTS', COUNT(*)
FROM countries AS c
WHERE NOT EXISTS (SELECT 1 FROM cities AS ci WHERE ci.country_code = c.code)
ORDER BY method;
```

| method | countries_without_city |
| :--- | ---: |
| NOT EXISTS | 1 |
| NOT IN | 0 |

Oman has no city, yet `NOT IN` finds nothing.
Hong Kong's `country_code` is `NULL`, so for Oman the predicate becomes `'OMN' <> 'DEU' AND ... AND 'OMN' <> NULL`, which is `UNKNOWN`, and `WHERE` drops unknown rows.
`NOT EXISTS` only asks whether a matching row exists, so it is immune; adding `WHERE country_code IS NOT NULL` inside the `NOT IN` subquery also returns `OMN`.

### Problem 9 - Capitals versus cities in both directions (Core)

Drills [`Joining-Data-in-SQL/3) Set theory clauses.sql`](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL/3%29%20Set%20theory%20clauses.sql); owning note [Set Operations](06-Set-Operations.md).

Task: list capitals missing from `cities`, and cities in `cities` that are not a capital, labelled by direction.

```sql
(SELECT 'capital not in cities' AS direction, capital AS name FROM countries
 EXCEPT
 SELECT 'capital not in cities', name FROM cities)
UNION ALL
(SELECT 'city that is not a capital', name FROM cities
 EXCEPT
 SELECT 'city that is not a capital', capital FROM countries)
ORDER BY direction, name;
```

| direction | name |
| :--- | :--- |
| capital not in cities | Brasilia |
| capital not in cities | Muscat |
| capital not in cities | Washington |
| city that is not a capital | Hong Kong |
| city that is not a capital | Mumbai |
| city that is not a capital | New York City |
| city that is not a capital | Sao Paulo |

`EXCEPT` is directional, so a reconciliation needs both `A EXCEPT B` and `B EXCEPT A`; the label column is a constant on both sides so it does not affect matching.
The parentheses matter, because without them `EXCEPT` and `UNION ALL` would combine left to right in a different grouping.

### Problem 10 - Country-years present in both fact tables (Core)

Drills [`Joining-Data-in-SQL/3) Set theory clauses.sql`](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL/3%29%20Set%20theory%20clauses.sql); owning note [Set Operations](06-Set-Operations.md).

Task: return every `(code, year)` pair that appears in both `economies` and `populations`.

```sql
SELECT code, year FROM economies
INTERSECT
SELECT country_code, year FROM populations
ORDER BY code, year;
```

| code | year |
| :--- | ---: |
| BRA | 2010 |
| BRA | 2015 |
| DEU | 2010 |
| DEU | 2015 |
| EGY | 2010 |
| EGY | 2015 |
| IND | 2015 |
| USA | 2010 |
| USA | 2015 |

`INTERSECT` compares whole rows positionally, so the differently named columns `code` and `country_code` line up by position, not by name.
OMN 2015 and IND 2010 are missing because `populations` has no rows for them, and JOR 2015 is missing because `economies` lacks it.

### Problem 11 - Unusually high-scoring matches (Core)

Drills [`Intermediate-SQL/2. Short and Simple Subqueries.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL/2.%20Short%20and%20Simple%20Subqueries.sql); owning note [Subqueries and CTEs](05-Subqueries-and-CTEs.md).

Task: list matches whose total goals exceed 1.5 times the overall average of about 3.11.

```sql
SELECT date, home_goal, away_goal, home_goal + away_goal AS total_goals
FROM match
WHERE home_goal + away_goal > 1.5 * (SELECT AVG(home_goal + away_goal) FROM match)
ORDER BY date;
```

| date | home_goal | away_goal | total_goals |
| :--- | ---: | ---: | ---: |
| 2011-08-27 | 5 | 0 | 5 |
| 2011-09-10 | 3 | 3 | 6 |
| 2012-08-11 | 3 | 3 | 6 |
| 2012-09-22 | 4 | 1 | 5 |

The scalar subquery is uncorrelated, so it is evaluated once and acts as a constant.
A scalar subquery must return at most one row; when one returns two, DuckDB v2.0.1 fails at run time with `More than one row returned by a subquery used as an expression`.

### Problem 12 - Matches far above their own country's average (Core)

Drills [`Intermediate-SQL/3. Correlated Queries, Nested Queries, and Common Table Expressions.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL/3.%20Correlated%20Queries%2C%20Nested%20Queries%2C%20and%20Common%20Table%20Expressions.sql); owning note [Subqueries and CTEs](05-Subqueries-and-CTEs.md).

Task: list matches whose total goals exceed 1.5 times the average for the same country.

```sql
SELECT main.country_id, main.date, main.home_goal, main.away_goal
FROM match AS main
WHERE main.home_goal + main.away_goal >
      (SELECT AVG(sub.home_goal + sub.away_goal) * 1.5
       FROM match AS sub
       WHERE sub.country_id = main.country_id)
ORDER BY main.country_id, main.date;
```

| country_id | date | home_goal | away_goal |
| ---: | :--- | ---: | ---: |
| 1 | 2011-09-10 | 3 | 3 |
| 3 | 2012-08-11 | 3 | 3 |

The subquery references `main.country_id`, so it is correlated: logically it runs once per outer row.
Optimizers, DuckDB's included, decorrelate it into a grouped aggregate joined back on `country_id`; writing `AVG(...) OVER (PARTITION BY country_id)` in a CTE expresses the same plan directly.
The two-row answer is a 3-3 draw in England, where the average is 3.0, and one in Germany, where it is 2.67.
DuckDB's `EXPLAIN` for this query shows a hash aggregate on `country_id` feeding a hash join, not a per-row subquery.

### Problem 13 - Name both teams with CTEs (Core)

Drills [`Intermediate-SQL/3. Correlated Queries, Nested Queries, and Common Table Expressions.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL/3.%20Correlated%20Queries%2C%20Nested%20Queries%2C%20and%20Common%20Table%20Expressions.sql); owning note [Subqueries and CTEs](05-Subqueries-and-CTEs.md).

Task: for Spanish matches in 2012/2013, show the date, both team names and the score.

```sql
WITH home AS (
  SELECT m.id, t.team_long_name AS hometeam, m.home_goal
  FROM match AS m JOIN team AS t ON m.hometeam_id = t.team_api_id
), away AS (
  SELECT m.id, t.team_long_name AS awayteam, m.away_goal
  FROM match AS m JOIN team AS t ON m.awayteam_id = t.team_api_id
)
SELECT m.date, home.hometeam, away.awayteam, home.home_goal, away.away_goal
FROM match AS m
JOIN home ON home.id = m.id
JOIN away ON away.id = m.id
WHERE m.country_id = 2 AND m.season = '2012/2013'
ORDER BY m.date;
```

| date | hometeam | awayteam | home_goal | away_goal |
| :--- | :--- | :--- | ---: | ---: |
| 2012-08-25 | Real Madrid CF | FC Barcelona | 1 | 2 |
| 2012-09-22 | FC Barcelona | Valencia CF | 4 | 1 |
| 2012-10-20 | Valencia CF | Real Madrid CF | 0 | 1 |

`match` references `team` twice, once per role, so the team table must be joined twice under different aliases; the CTEs make the two roles explicit.
A shorter equivalent joins `team AS h` and `team AS a` directly; both plans are the same, and the CTE form is only a readability choice.

### Problem 14 - Rank athletes by gold medals (Core)

Drills [`PostgreSQL-Summary-Stats-and-Window-Functions/2.Fetching, ranking, and paging.sql`](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions/2.Fetching%2C%20ranking%2C%20and%20paging.sql); owning note [Window Functions](07-Window-Functions.md).

Task: rank swimming, cycling and athletics gold medallists by gold count with `ROW_NUMBER`, `RANK` and `DENSE_RANK`.

```sql
SELECT athlete,
       COUNT(*) AS golds,
       ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC, athlete) AS row_num,
       RANK()       OVER (ORDER BY COUNT(*) DESC) AS rnk,
       DENSE_RANK() OVER (ORDER BY COUNT(*) DESC) AS dense_rnk
FROM summer_medals
WHERE medal = 'Gold' AND sport IN ('Swimming', 'Cycling', 'Athletics')
GROUP BY athlete
ORDER BY golds DESC, athlete;
```

| athlete | golds | row_num | rnk | dense_rnk |
| :--- | ---: | ---: | ---: | ---: |
| PHELPS, Michael | 6 | 1 | 1 | 1 |
| HOY, Chris | 2 | 2 | 2 | 2 |
| ISINBAEVA, Yelena | 2 | 3 | 2 | 2 |
| WIGGINS, Bradley | 2 | 4 | 2 | 2 |
| HOOKER, Steven | 1 | 5 | 5 | 3 |
| KENNY, Jason | 1 | 6 | 5 | 3 |
| LAVILLENIE, Renaud | 1 | 7 | 5 | 3 |
| LE CLOS, Chad | 1 | 8 | 5 | 3 |
| MACK, Timothy | 1 | 9 | 5 | 3 |
| SUHR, Jennifer | 1 | 10 | 5 | 3 |

Three athletes tie on 2, so `RANK` jumps from 2 to 5 while `DENSE_RANK` continues at 3.
The window runs after `GROUP BY`, so it can order by `COUNT(*)` directly; `ROW_NUMBER` needs `athlete` as a tiebreaker to be reproducible.

### Problem 15 - Did the champion retain the title? (Core)

Drills [`PostgreSQL-Summary-Stats-and-Window-Functions/1.Introduction To Window Functions.sql`](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions/1.Introduction%20To%20Window%20Functions.sql); owning note [Window Functions](07-Window-Functions.md).

Task: for the women's pole vault, show each Games' gold-medal country, the previous champion, and whether the title was retained.

```sql
WITH champions AS (
  SELECT year, country AS champion
  FROM summer_medals
  WHERE event = 'Pole Vault' AND gender = 'Women' AND medal = 'Gold'
)
SELECT year, champion,
       LAG(champion) OVER (ORDER BY year) AS last_champion,
       champion IS NOT DISTINCT FROM LAG(champion) OVER (ORDER BY year) AS retained
FROM champions
ORDER BY year;
```

| year | champion | last_champion | retained |
| ---: | :--- | :--- | :--- |
| 2004 | RUS | NULL | false |
| 2008 | RUS | RUS | true |
| 2012 | USA | RUS | false |

`LAG` returns `NULL` for the first Games, and `champion = NULL` would be `NULL` rather than `false`.
`IS NOT DISTINCT FROM` treats two `NULL`s as equal and a value versus `NULL` as different, so the flag is always `true` or `false`.

### Problem 16 - Running total and moving average of incidents (Core)

Drills [`Time-Series-Analysis-in-SQL-Server/Time Series Questions with Window Functions.sql`](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server/Time%20Series%20Questions%20with%20Window%20Functions.sql) and [`PostgreSQL-Summary-Stats-and-Window-Functions/3.Aggregate window functions and frames.sql`](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions/3.Aggregate%20window%20functions%20and%20frames.sql); owning note [Window Functions](07-Window-Functions.md).

Task: total incidents per day across types, with a running total and the average of the current and two previous rows.

```sql
WITH daily AS (
  SELECT incident_date, SUM(number_of_incidents) AS incidents
  FROM incident_rollup
  GROUP BY incident_date
)
SELECT incident_date, incidents,
       SUM(incidents) OVER (ORDER BY incident_date) AS running_total,
       ROUND(AVG(incidents) OVER (ORDER BY incident_date
                                  ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 2) AS avg_last_3_rows
FROM daily
ORDER BY incident_date;
```

| incident_date | incidents | running_total | avg_last_3_rows |
| :--- | ---: | ---: | ---: |
| 2019-07-01 | 4 | 4 | 4.0 |
| 2019-07-02 | 5 | 9 | 4.5 |
| 2019-07-03 | 2 | 11 | 3.67 |
| 2019-07-04 | 4 | 15 | 3.67 |
| 2019-07-05 | 4 | 19 | 3.33 |
| 2019-07-06 | 1 | 20 | 3.0 |
| 2019-07-08 | 7 | 27 | 4.0 |
| 2019-07-09 | 6 | 33 | 4.67 |

Aggregating to one row per day first makes the order key unique, so the default `RANGE` frame gives a true running total.
2019-07-07 has no row, so the "last 3 rows" average on 2019-07-08 covers 07-05, 07-06 and 07-08, not three calendar days; problem 19 fixes that with a calendar.

### Problem 17 - Medal subtotals with ROLLUP (Core)

Drills [`PostgreSQL-Summary-Stats-and-Window-Functions/4.Beyond Window Functions.sql`](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions/4.Beyond%20Window%20Functions.sql); owning note [Aggregation and Grouping](03-Aggregation-and-Grouping.md).

Task: for GBR and RUS at the 2012 Games, count awards per country and medal, with per-country subtotals and a grand total.

```sql
SELECT COALESCE(country, 'All countries') AS country,
       COALESCE(medal, 'All medals') AS medal,
       COUNT(*) AS awards,
       GROUPING(country, medal) AS grouping_id
FROM summer_medals
WHERE country IN ('GBR', 'RUS') AND year = 2012
GROUP BY ROLLUP (country, medal)
ORDER BY grouping_id, country, medal;
```

| country | medal | awards | grouping_id |
| :--- | :--- | ---: | ---: |
| GBR | Gold | 3 | 0 |
| RUS | Bronze | 1 | 0 |
| RUS | Gold | 1 | 0 |
| GBR | All medals | 3 | 1 |
| RUS | All medals | 2 | 1 |
| All countries | All medals | 5 | 3 |

`ROLLUP (country, medal)` produces the grouping sets `(country, medal)`, `(country)` and `()`.
`GROUPING(country, medal)` is a bitmask: 1 means `medal` was rolled up and 3 means both were, which identifies subtotal rows even when the data itself contains `NULL`s that `COALESCE` would mislabel.

### Problem 18 - Pivot gold medals by Games (Core)

Drills [`PostgreSQL-Summary-Stats-and-Window-Functions/4.Beyond Window Functions.sql`](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions/4.Beyond%20Window%20Functions.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: one row per country (GBR, RUS, USA) and one column per Games (2004, 2008, 2012) with the gold count.

```sql
PIVOT (
  SELECT country, year FROM summer_medals
  WHERE medal = 'Gold' AND country IN ('GBR', 'RUS', 'USA')
)
ON year IN (2004, 2008, 2012)
USING COUNT(*)
ORDER BY country;
```

| country | 2004 | 2008 | 2012 |
| :--- | ---: | ---: | ---: |
| GBR | 1 | 2 | 3 |
| RUS | 1 | 1 | 1 |
| USA | 3 | 3 | 2 |

DuckDB's `PIVOT` replaces PostgreSQL's `crosstab` from the `tablefunc` extension used in the archived exercise.
Listing the `IN (...)` values fixes the output columns, so a new Games year cannot silently add a column to a downstream table; the portable spelling is `COUNT(*) FILTER (WHERE year = 2004)` per column, as in problem 4.

### Problem 19 - Fill missing days from a calendar (Core)

Drills [`Time-Series-Analysis-in-SQL-Server/Working with Dates and Times.sql`](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server/Working%20with%20Dates%20and%20Times.sql); owning note [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md).

Task: daily incidents of type 1 for 1 to 9 July 2019, with an explicit 0 on days without incidents.

```sql
WITH calendar AS (
  SELECT CAST(d AS DATE) AS day
  FROM generate_series(DATE '2019-07-01', DATE '2019-07-09', INTERVAL 1 DAY) AS g(d)
)
SELECT cal.day,
       COALESCE(SUM(ir.number_of_incidents), 0) AS incidents
FROM calendar AS cal
LEFT JOIN incident_rollup AS ir
       ON ir.incident_date = cal.day AND ir.incident_type_id = 1
GROUP BY cal.day
ORDER BY cal.day;
```

| day | incidents |
| :--- | ---: |
| 2019-07-01 | 3 |
| 2019-07-02 | 5 |
| 2019-07-03 | 0 |
| 2019-07-04 | 2 |
| 2019-07-05 | 4 |
| 2019-07-06 | 1 |
| 2019-07-07 | 0 |
| 2019-07-08 | 0 |
| 2019-07-09 | 6 |

The calendar drives the query, and the type filter sits in the `ON` clause; moving it to `WHERE` would remove the three zero days.
2019-07-07 has no incident row at all, so its `incident_type_id` is `NULL`, and 07-03 and 07-08 join only type-2 rows, which a `WHERE incident_type_id = 1` discards.
In SQL Server the archive uses a persisted `dbo.Calendar` table, which is the right choice in a warehouse; `generate_series` is fine for ad hoc work.

### Problem 20 - Ride minutes by weekday and member type (Core)

Drills [`Writing-Functions-and-Stored-Procedures-in-SQL-Server/Temporal_EDA,_Date_Manipulation.sql`](../90-Archive/DataCamp-SQL/Writing-Functions-and-Stored-Procedures-in-SQL-Server/Temporal_EDA%2C_Date_Manipulation.sql); owning note [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md).

Task: rides and total ride minutes by weekday and member type, ignoring rides shorter than one minute, ordered Monday first.

```sql
SELECT DAYNAME(start_date) AS weekday,
       member_type,
       COUNT(*) AS rides,
       ROUND(SUM(DATE_DIFF('second', start_date, end_date)) / 60.0, 1) AS ride_minutes
FROM capital_bikeshare
WHERE DATE_DIFF('second', start_date, end_date) >= 60
GROUP BY ALL
ORDER BY MIN(ISODOW(start_date)), member_type;
```

| weekday | member_type | rides | ride_minutes |
| :--- | :--- | ---: | ---: |
| Monday | Member | 1 | 30.0 |
| Thursday | Casual | 1 | 45.0 |
| Thursday | Member | 2 | 37.5 |
| Saturday | Casual | 1 | 130.0 |
| Saturday | Member | 1 | 15.0 |

`DATE_DIFF('second', ...)` counts second boundaries crossed, so measuring in seconds and dividing gives 12.5 minutes for ride 2 where `DATE_DIFF('minute', ...)` would report 12.
Ride 6 lasted 40 seconds and is excluded as a probable false start, a data-quality rule worth stating aloud in an interview.
Ordering by `ISODOW` keeps weekday order instead of alphabetical order.

### Problem 21 - Chain of command (Advanced)

Drills [`Hierarchical-and-Recursive-Queries-in-SQL-Server/Hierarchical and Recursive Queries.sql`](../90-Archive/DataCamp-SQL/Hierarchical-and-Recursive-Queries-in-SQL-Server/Hierarchical%20and%20Recursive%20Queries.sql); owning note [Recursive CTEs and Hierarchical Data](08-Recursive-CTEs-and-Hierarchical-Data.md).

Task: list every employee with their depth below the CEO and the full path from the CEO.

```sql
WITH RECURSIVE chain AS (
  SELECT id, name, job, supervisor, 0 AS level, name AS path
  FROM employee
  WHERE supervisor IS NULL
  UNION ALL
  SELECT e.id, e.name, e.job, e.supervisor, c.level + 1, c.path || ' > ' || e.name
  FROM employee AS e
  JOIN chain AS c ON e.supervisor = c.id
)
SELECT id, name, job, level, path
FROM chain
ORDER BY path;
```

| id | name | job | level | path |
| ---: | :--- | :--- | ---: | :--- |
| 1 | Heinz | CEO | 0 | Heinz |
| 2 | Andrea | CTO | 1 | Heinz > Andrea |
| 4 | Tom | Engineering Manager | 2 | Heinz > Andrea > Tom |
| 5 | Ines | Engineer | 3 | Heinz > Andrea > Tom > Ines |
| 8 | Paul | Intern | 4 | Heinz > Andrea > Tom > Ines > Paul |
| 6 | Marc | Engineer | 3 | Heinz > Andrea > Tom > Marc |
| 3 | Lena | CFO | 1 | Heinz > Lena |
| 7 | Sara | Accountant | 2 | Heinz > Lena > Sara |

The anchor selects the root, and the recursive member joins children to rows found in the previous iteration until no new rows appear.
Ordering by the path string gives a depth-first listing; this works because names contain no `>` and sort consistently, otherwise order by an array of ids.
The tree has no cycles, so no cycle guard is needed here; on graph data, track visited ids as the owning note shows.

### Problem 22 - Peak concurrent spa visitors (Advanced)

Drills [`Time-Series-Analysis-in-SQL-Server/Time Series Questions with Window Functions.sql`](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server/Time%20Series%20Questions%20with%20Window%20Functions.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: find the maximum number of customers in the spa at the same time and the moments it was reached.

```sql
WITH events AS (
  SELECT check_in AS ts, 1 AS delta FROM day_spa_visit
  UNION ALL
  SELECT check_out, -1 FROM day_spa_visit
), running AS (
  SELECT ts, delta,
         SUM(delta) OVER (ORDER BY ts, delta ROWS UNBOUNDED PRECEDING) AS in_spa
  FROM events
)
SELECT ts, in_spa
FROM running
QUALIFY in_spa = MAX(in_spa) OVER ()
ORDER BY ts;
```

| ts | in_spa |
| :--- | ---: |
| 2019-07-01 10:00:00 | 3 |
| 2019-07-01 11:15:00 | 3 |

Each visit becomes a +1 event at check-in and a -1 event at check-out, and a running sum of the deltas is the occupancy after each event.
Ordering by `ts, delta` processes a check-out before a check-in at the same instant, which treats visits as half-open intervals: at 11:00 visit 1 leaves as visit 4 arrives, so they do not overlap.
The sweep is one sort, $O(n \log n)$, where the self-join alternative compares every pair of visits.

### Problem 23 - Streaks of consecutive incident days (Advanced)

Drills [`Time-Series-Analysis-in-SQL-Server/Time Series Questions with Window Functions.sql`](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server/Time%20Series%20Questions%20with%20Window%20Functions.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: for each incident type, list each run of consecutive days with incidents, its start, end and length.

```sql
WITH days AS (
  SELECT DISTINCT incident_type_id, incident_date
  FROM incident_rollup
), grouped AS (
  SELECT incident_type_id, incident_date,
         incident_date - CAST(ROW_NUMBER() OVER (PARTITION BY incident_type_id
                                                 ORDER BY incident_date) AS INTEGER) AS island
  FROM days
)
SELECT incident_type_id,
       MIN(incident_date) AS streak_start,
       MAX(incident_date) AS streak_end,
       COUNT(*) AS days
FROM grouped
GROUP BY incident_type_id, island
ORDER BY incident_type_id, streak_start;
```

| incident_type_id | streak_start | streak_end | days |
| ---: | :--- | :--- | ---: |
| 1 | 2019-07-01 | 2019-07-02 | 2 |
| 1 | 2019-07-04 | 2019-07-06 | 3 |
| 1 | 2019-07-09 | 2019-07-09 | 1 |
| 2 | 2019-07-01 | 2019-07-01 | 1 |
| 2 | 2019-07-03 | 2019-07-04 | 2 |
| 2 | 2019-07-08 | 2019-07-08 | 1 |

Subtracting a per-type row number from a date that advances by one day per row gives a constant within a run of consecutive days, so that constant identifies the island.
The `DISTINCT` matters: duplicate days would increase the row number without advancing the date and break the island.

### Problem 24 - Top two athletes per country (Advanced)

Drills [`PostgreSQL-Summary-Stats-and-Window-Functions/2.Fetching, ranking, and paging.sql`](../90-Archive/DataCamp-SQL/PostgreSQL-Summary-Stats-and-Window-Functions/2.Fetching%2C%20ranking%2C%20and%20paging.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: for each country, the two athletes with the most gold medals, breaking ties alphabetically.

```sql
SELECT country, athlete, COUNT(*) AS golds
FROM summer_medals
WHERE medal = 'Gold'
GROUP BY country, athlete
QUALIFY ROW_NUMBER() OVER (PARTITION BY country ORDER BY COUNT(*) DESC, athlete) <= 2
ORDER BY country, golds DESC, athlete;
```

| country | athlete | golds |
| :--- | :--- | ---: |
| AUS | HOOKER, Steven | 1 |
| CHI | MASSU, Nicolas | 1 |
| ESP | NADAL, Rafael | 1 |
| FRA | LAVILLENIE, Renaud | 1 |
| GBR | HOY, Chris | 2 |
| GBR | WIGGINS, Bradley | 2 |
| JPN | NOMURA, Tadahiro | 1 |
| KOR | CHOI, Min-Ho | 1 |
| RSA | LE CLOS, Chad | 1 |
| RUS | ISINBAEVA, Yelena | 2 |
| RUS | GALSTYAN, Arsen | 1 |
| USA | PHELPS, Michael | 6 |
| USA | MACK, Timothy | 1 |

`QUALIFY` filters on the window after grouping, so no wrapping subquery is needed in DuckDB, Snowflake, BigQuery or Databricks.
GBR has four gold medallists: Hoy and Wiggins tie on 2 golds and fill the top two, ordered by name, while Kenny and Murray with 1 gold each are excluded.
Use `RANK() <= 2` instead when every tied athlete should be returned.

### Problem 25 - Latest change per account (Advanced)

Drills [`Intermediate-SQL-Server/Window Functions.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL-Server/Window%20Functions.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: reduce the change batch to the latest row per account.

```sql
SELECT account_id, customer_name, current_balance, op, seq
FROM account_updates
QUALIFY ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY loaded_at DESC, seq DESC) = 1
ORDER BY account_id;
```

| account_id | customer_name | current_balance | op | seq |
| ---: | :--- | ---: | :--- | ---: |
| 2 | Ben | 275.00 | U | 2 |
| 3 | Cleo | 0.00 | D | 3 |
| 4 | Dev | 50.00 | I | 5 |

Account 4's two rows share the same `loaded_at`, so the order key alone would make `ROW_NUMBER` pick either; the ingestion sequence `seq` makes the choice deterministic.
This is the standard pre-step before any `MERGE`, as problem 26 shows.

### Problem 26 - Apply the change batch with MERGE (Advanced)

Drills [`Transactions-and-Error-Handling-in-SQL-Server/Transactions_in_SQL_Server.sql`](../90-Archive/DataCamp-SQL/Transactions-and-Error-Handling-in-SQL-Server/Transactions_in_SQL_Server.sql) and [`Writing-Functions-and-Stored-Procedures-in-SQL-Server/Stored_Procedures.sql`](../90-Archive/DataCamp-SQL/Writing-Functions-and-Stored-Procedures-in-SQL-Server/Stored_Procedures.sql); owning note [DML, MERGE and Upserts](11-DML-MERGE-and-Upserts.md).

Task: apply the deduplicated batch to `accounts`: delete on `D`, update on a match, insert new accounts.

```sql
MERGE INTO accounts AS t
USING (
  SELECT * FROM account_updates
  QUALIFY ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY loaded_at DESC, seq DESC) = 1
) AS s
ON t.account_id = s.account_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED THEN UPDATE SET customer_name = s.customer_name, current_balance = s.current_balance
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT VALUES (s.account_id, s.customer_name, s.current_balance);
SELECT * FROM accounts ORDER BY account_id;
```

| account_id | customer_name | current_balance |
| ---: | :--- | ---: |
| 1 | Ana | 100.00 |
| 2 | Ben | 275.00 |
| 4 | Dev | 50.00 |

`WHEN` clauses are tested in order, so the delete branch must come before the unconditional update.
Merging the raw, undeduplicated batch on this DuckDB version failed with `Constraint Error: PRIMARY KEY or UNIQUE constraint violation: duplicate key "4"`, because account 4 is inserted twice.
Worse, a raw merge with only the update branch succeeded and set Ben's balance to 300.00, the older of his two changes, with no error.
PostgreSQL and the SQL standard raise a cardinality violation when one target row is updated or deleted twice, but do not rely on the engine catching it: deduplicate the source first, as here.

### Problem 27 - Median and 90th percentile of goals per league (Interview-hard)

Drills [`Time-Series-Analysis-in-SQL-Server/Aggregating Time Series Data.sql`](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server/Aggregating%20Time%20Series%20Data.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: per league, the median total goals, the interpolated 90th percentile and the discrete median.

```sql
SELECT l.name AS league,
       COUNT(*) AS matches,
       MEDIAN(m.home_goal + m.away_goal) AS median_goals,
       PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY m.home_goal + m.away_goal) AS p90_goals,
       PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY m.home_goal + m.away_goal) AS p50_disc
FROM match AS m
JOIN league AS l ON l.country_id = m.country_id
GROUP BY l.name
ORDER BY l.name;
```

| league | matches | median_goals | p90_goals | p50_disc |
| :--- | ---: | ---: | ---: | ---: |
| Bundesliga | 6 | 2.0 | 4.5 | 2 |
| LIGA BBVA | 6 | 4.0 | 5.0 | 4 |
| Premier League | 6 | 2.5 | 5.0 | 2 |

`PERCENTILE_CONT` interpolates between neighbouring values, so the Premier League median of six values (1, 2, 2, 3, 4, 6) is 2.5, which no match actually had.
`PERCENTILE_DISC` returns an actual value from the set, the first whose cumulative share reaches 0.5, which is 2.
In SQL Server, `PERCENTILE_CONT` exists only as a window function with `OVER`, which is why the archived exercise needs `DISTINCT` around it.

### Problem 28 - GDP growth from 2010 to 2015 (Interview-hard)

Drills [`Joining-Data-in-SQL/4) Subqueries.sql`](../90-Archive/DataCamp-SQL/Joining-Data-in-SQL/4%29%20Subqueries.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: per country, 2015 GDP per capita, the previous observation and the growth in percent, highest growth first, with countries lacking a prior value last.

```sql
SELECT c.name AS country, e.year, e.gdp_percapita,
       LAG(e.gdp_percapita) OVER w AS prev_gdp,
       ROUND(100.0 * (e.gdp_percapita / LAG(e.gdp_percapita) OVER w - 1), 1) AS growth_pct
FROM economies AS e
JOIN countries AS c ON c.code = e.code
WINDOW w AS (PARTITION BY e.code ORDER BY e.year)
QUALIFY e.year = 2015
ORDER BY growth_pct DESC NULLS LAST, country;
```

| country | year | gdp_percapita | prev_gdp | growth_pct |
| :--- | ---: | ---: | ---: | ---: |
| Egypt | 2015 | 3614.7 | 2803.5 | 28.9 |
| India | 2015 | 1581.6 | 1345.8 | 17.5 |
| United States | 2015 | 55805.2 | 48294.0 | 15.6 |
| Germany | 2015 | 41219.0 | 41723.4 | -1.2 |
| Brazil | 2015 | 8814.0 | 11286.2 | -21.9 |
| Oman | 2015 | 15671.6 | NULL | NULL |

The window must see the 2010 row, so the year filter goes in `QUALIFY`, which runs after the window; filtering `year = 2015` in `WHERE` would make every `prev_gdp` `NULL`.
`LAG` returns the previous row, not the previous year, so with yearly data that has gaps, join to a year spine or check the year difference before calling the result year-over-year.
Oman has no 2010 row, and `NULLS LAST` keeps it out of the top of a "fastest growing" list.

### Problem 29 - Longest winning streak (Interview-hard)

Drills [`Intermediate-SQL/4. Window Functions.sql`](../90-Archive/DataCamp-SQL/Intermediate-SQL/4.%20Window%20Functions.sql); owning note [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md).

Task: find the team or teams with the longest run of consecutive wins in their own match sequence, with the streak's first and last win.

```sql
WITH team_results AS (
  SELECT hometeam_id AS team_id, date,
         CASE WHEN home_goal > away_goal THEN 'W' WHEN home_goal < away_goal THEN 'L' ELSE 'D' END AS result
  FROM match
  UNION ALL
  SELECT awayteam_id, date,
         CASE WHEN away_goal > home_goal THEN 'W' WHEN away_goal < home_goal THEN 'L' ELSE 'D' END
  FROM match
), flagged AS (
  SELECT team_id, date, result,
         ROW_NUMBER() OVER (PARTITION BY team_id ORDER BY date)
       - ROW_NUMBER() OVER (PARTITION BY team_id, result ORDER BY date) AS streak_key
  FROM team_results
), streaks AS (
  SELECT team_id, streak_key, COUNT(*) AS wins, MIN(date) AS first_win, MAX(date) AS last_win
  FROM flagged
  WHERE result = 'W'
  GROUP BY team_id, streak_key
)
SELECT t.team_long_name AS team, s.wins, s.first_win, s.last_win
FROM streaks AS s
JOIN team AS t ON t.team_api_id = s.team_id
QUALIFY RANK() OVER (ORDER BY s.wins DESC) = 1
ORDER BY team;
```

| team | wins | first_win | last_win |
| :--- | ---: | :--- | :--- |
| FC Barcelona | 4 | 2011-08-27 | 2012-09-22 |

`UNION ALL` turns each match into two team rows, one per side, which is the grain a streak needs.
The difference between the overall row number and the per-result row number is constant within a run of the same result, so grouping winning rows by it yields each winning streak.
`RANK() = 1` keeps every team tied on the longest streak; Barcelona won all four of its matches across the two seasons.

## Pitfalls

- Using `NOT IN` against a column that can hold `NULL`, which silently returns no rows, as problem 8 shows.
- Counting with `COUNT(*)` after a left join, which counts the all-`NULL` row and turns "no match" into 1.
- Filtering the right-hand table of a left join in `WHERE`, which turns it back into an inner join and drops the zero rows a calendar join exists to keep.
- Filtering rows in `WHERE` that a later window needs, such as the prior year in a growth calculation.
- Breaking `ROW_NUMBER` ties on a non-unique key, so deduplication and top-N results change between runs.
- Merging a change batch without deduplicating it first; depending on the engine you get an error, a constraint violation or a silent wrong update.
- Treating `LAG` as "previous period" when periods can be missing.
- Comparing a lagged value with `=`, which yields `NULL` on the first row instead of `false`.
- Checking only that the query runs; always check the row count and one hand-computed row against the expected output.

## Interview questions

> [!question]- sql-wb-not-in-null | Why does `WHERE code NOT IN (SELECT country_code FROM cities)` return no rows when one country_code is NULL?
> Every comparison against the `NULL` is `UNKNOWN`, so the whole `NOT IN` conjunction is never `TRUE`.
> `WHERE` keeps only `TRUE` rows.
> Use `NOT EXISTS`, or filter `NULL`s out of the subquery.

> [!question]- sql-wb-count-left-join | After a LEFT JOIN, why does COUNT(*) report 1 for a country with no cities while COUNT(ci.name) reports 0?
> The left join keeps one row for the unmatched country with `NULL`s on the right side.
> `COUNT(*)` counts rows, `COUNT(column)` counts non-`NULL` values.

> [!question]- sql-wb-calendar-on-vs-where | In a calendar LEFT JOIN, why must the filter on the fact table go in ON rather than WHERE?
> Days without facts have `NULL` in every fact column, so a `WHERE` filter on a fact column removes them.
> In `ON`, the filter only restricts which facts match, and every calendar day survives.

> [!question]- sql-wb-having-vs-where | Where does a filter on AVG(goals) go and why?
> In `HAVING`.
> `WHERE` runs before grouping, so aggregates do not exist yet; `HAVING` runs after.

> [!question]- sql-wb-filter-vs-case | What is the portable form of COUNT(*) FILTER (WHERE cond)?
> `SUM(CASE WHEN cond THEN 1 ELSE 0 END)`, or `COUNT(CASE WHEN cond THEN 1 END)`.
> `FILTER` is standard SQL but missing in SQL Server and MySQL, among others.

> [!question]- sql-wb-rank-gap | Three athletes tie for second place; what rank does the next athlete get from RANK and from DENSE_RANK?
> `RANK` gives 5 and `DENSE_RANK` gives 3.
> `RANK` counts the tied rows before it; `DENSE_RANK` counts distinct values.

> [!question]- sql-wb-grouping-vs-coalesce | Why use GROUPING() rather than COALESCE(col, 'All') to label ROLLUP subtotal rows?
> `COALESCE` cannot tell a rolled-up `NULL` from a `NULL` that was in the data.
> `GROUPING()` returns 1 only for columns aggregated away by the grouping set.

> [!question]- sql-wb-max-overlap | How do you find the peak number of overlapping intervals in one pass?
> Turn each interval into a +1 event at its start and a -1 at its end, then take a running sum ordered by time.
> Its maximum is the peak; order ends before starts at equal times for half-open intervals.

> [!question]- sql-wb-islands-date-minus-rownum | Why does date minus ROW_NUMBER() identify runs of consecutive days?
> Within a run both the date and the row number increase by one per row, so their difference is constant.
> A gap advances the date more than the row number, which changes the difference and starts a new island.

> [!question]- sql-wb-streak-two-rownums | How do you find runs of equal results (like a winning streak) in a sequence?
> Compute `ROW_NUMBER() OVER (ORDER BY t) - ROW_NUMBER() OVER (PARTITION BY result ORDER BY t)`.
> It is constant within a run of the same result, so group by result and that difference.

> [!question]- sql-wb-merge-dedupe | What goes wrong if a MERGE source holds two rows for the same key?
> The target row matches twice.
> The standard and PostgreSQL raise a cardinality violation for a second update or delete, a second insert hits a unique constraint, and DuckDB v2.0.1 silently applied one update in this workbook.
> Deduplicate the source to one row per key with a deterministic `ROW_NUMBER` first.

> [!question]- sql-wb-merge-clause-order | Why must WHEN MATCHED AND op = 'D' THEN DELETE come before an unconditional WHEN MATCHED THEN UPDATE?
> `MERGE` applies the first `WHEN` clause whose condition holds.
> An unconditional update listed first would capture the delete rows too.

> [!question]- sql-wb-percentile-cont-disc | What is the difference between PERCENTILE_CONT(0.5) and PERCENTILE_DISC(0.5)?
> `PERCENTILE_CONT` interpolates and can return a value not in the data, such as 2.5.
> `PERCENTILE_DISC` returns the first actual value whose cumulative share reaches 0.5.

> [!question]- sql-wb-lag-not-period | Why is LAG(gdp) OVER (PARTITION BY country ORDER BY year) not always the previous year's GDP?
> `LAG` returns the previous row, and a missing year makes that row older than one year.
> Join to a year spine or check the year difference.

> [!question]- sql-wb-qualify-after-window | A growth query filters WHERE year = 2015 and every prior value comes back NULL. Why, and what is the fix?
> `WHERE` runs before the window, so the earlier years never reach `LAG`.
> Filter in `QUALIFY` or in an outer query.

> [!question]- sql-wb-null-safe-compare | Why compare a value with its LAG using IS NOT DISTINCT FROM rather than =?
> On the first row `LAG` returns `NULL`, and `x = NULL` is `NULL`, not `false`.
> `IS NOT DISTINCT FROM` always returns `true` or `false`.

> [!question]- sql-wb-scalar-subquery-rows | What happens if a scalar subquery in WHERE returns two rows?
> The query fails at run time with an error, because a scalar subquery must return at most one row.
> It passes parsing, so the failure appears only when the data changes.

> [!question]- sql-wb-grain-first | What is the first thing to state when solving a timed SQL problem, and why?
> The output grain, such as one row per league.
> Most wrong answers have the wrong grain, from fan-out or lost rows, rather than wrong syntax.

## Further reading

- DuckDB documentation, [SQL Introduction](https://duckdb.org/docs/stable/sql/introduction) and [PIVOT Statement](https://duckdb.org/docs/stable/sql/statements/pivot) - the dialect every solution here runs on.
- PostgreSQL documentation, [MERGE](https://www.postgresql.org/docs/current/sql-merge.html) - the matching rules and cardinality errors behind problem 26.
- [SQL Interview Problems](../18-Interview-Prep/02-SQL-Interview-Problems.md) - the next step after this workbook, with interview-format problems.
- [SQL Patterns for Analytics](15-SQL-Patterns-for-Analytics.md) - the patterns behind problems 18 and 22 to 29.
- Practice drills: every folder in the [archive drill map](../90-Archive/DataCamp-SQL), reworked on DuckDB with the setup block above.

## Related in the library

- [The-Distinguished-Engineer: SQL primer worksheet](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/05-sql-primer-worksheet.md) - the first of the DBMS worksheets 05 to 09 with answer files, extra practice at course level.
- [The-Distinguished-Engineer: SQL and SQLAlchemy interview prep](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/06-SQL-and-SQLAlchemy.md) - SQL interview questions from the backend-engineering angle.
- [The-Data-Scientist archive: SQL for Interview Prep](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/18-Career/Data-Scientist-Career-Path/14.%20SQL%20for%20Interview%20Prep) - about 60 short exercises on aggregates, joins and windows for optional extra practice.
