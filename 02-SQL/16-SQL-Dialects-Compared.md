---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [sql-patterns-for-analytics]
est_hours: 1.5
aliases: [SQL dialects, SQL transpilation, SQLGlot]
sources: [SQLGlot 30.38.0 https://github.com/tobymao/sqlglot, PostgreSQL documentation - Lexical Structure https://www.postgresql.org/docs/current/sql-syntax-lexical.html, PostgreSQL documentation - MERGE https://www.postgresql.org/docs/current/sql-merge.html, Microsoft Learn - ORDER BY Clause (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/queries/select-order-by-clause-transact-sql, Microsoft Learn - Division (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/language-elements/divide-transact-sql, Microsoft Learn - CONCAT (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/functions/concat-transact-sql, Microsoft Learn - DATETRUNC (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/functions/datetrunc-transact-sql, MySQL 8.4 Reference Manual - String Functions https://dev.mysql.com/doc/refman/8.4/en/string-functions.html, MySQL 8.4 Reference Manual - Arithmetic Operators https://dev.mysql.com/doc/refman/8.4/en/arithmetic-functions.html, MySQL 8.4 Reference Manual - Working with NULL Values https://dev.mysql.com/doc/refman/8.4/en/working-with-null.html, Snowflake documentation - ORDER BY https://docs.snowflake.com/en/sql-reference/constructs/order-by, Snowflake documentation - CONCAT https://docs.snowflake.com/en/sql-reference/functions/concat, Snowflake documentation - Identifier requirements https://docs.snowflake.com/en/sql-reference/identifiers-syntax, Snowflake documentation - Arithmetic operators https://docs.snowflake.com/en/sql-reference/operators-arithmetic, Snowflake documentation - Date and time functions (WEEK_START) https://docs.snowflake.com/en/sql-reference/functions-date-time, BigQuery documentation - Query syntax (ORDER BY) https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax, BigQuery documentation - Operators https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/operators, BigQuery documentation - Date functions https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/date_functions, Spark SQL documentation - ORDER BY https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-orderby.html, Spark SQL documentation - ANSI compliance https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html, Spark SQL documentation - Math and Datetime functions https://spark.apache.org/docs/latest/api/sql/math-functions/, Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# SQL Dialects Compared

## TL;DR

- Every engine speaks a dialect of SQL: the core (`SELECT`, joins, `GROUP BY`, windows) is portable, while dates, strings, JSON, upserts, row limiting and error behavior are not.
- Syntax differences fail loudly at parse time; semantic differences run fine and return different numbers, so they are the ones that hurt in a migration.
- The classic silent differences are integer division, default `NULL` sort position, string concatenation with `NULL`, identifier case folding, string comparison collation, the first day of the week and division by zero.
- SQLGlot parses one dialect into an AST and generates another; it handles many semantic gaps (it adds `NULLS LAST`, casts before division, rewrites `QUALIFY`), but it can still emit queries that are invalid or mean something different, so it is a starting point, not a proof.
- The only proof that a translated query is equivalent is to run both versions on the same data and compare results, including the edge cases: `NULL`s, ties, empty groups and week boundaries.

## Learning objectives

- Compare PostgreSQL, T-SQL, MySQL, Snowflake, BigQuery, Spark SQL and DuckDB syntax for common tasks.
- Translate date, string, JSON and upsert operations between dialects.
- Identify semantic differences that silently change results.
- Use SQLGlot-style transpilation and explain its limits.

## Core concepts

### Why dialects drift

The SQL standard is large, optional in many places and arrived after the engines it describes: vendors shipped row limiting, upserts, JSON and date arithmetic first, each in their own syntax, and the standard later picked one spelling that few of them adopted.
Engines also make different choices where the standard leaves room, or deliberately depart from it; PostgreSQL's documentation, for example, notes that folding unquoted names to lower case is incompatible with the standard, which folds to upper case.
For a data engineer this matters at three moments: migrating a warehouse, running the same model on two engines (DuckDB locally, a warehouse in production), and reading a query someone wrote for another engine.

### Syntax versus semantics

```mermaid
flowchart LR
    S[Source query] --> P[Parse with the source dialect]
    P --> A[AST]
    A --> G[Generate target dialect]
    G --> C{Parses on the target?}
    C -- no --> F1[Syntax gap: loud, fix by hand]
    C -- yes --> R[Run both on the same fixture data]
    R --> D{Results identical?}
    D -- no --> F2[Semantic gap: silent, the dangerous kind]
    D -- yes --> OK[Ship with the fixture as a regression test]
```

A syntax gap (`TOP 5` versus `LIMIT 5`) stops the query; a semantic gap (`7 / 2` returning 3 instead of 3.5) produces a plausible wrong number.
Translation tools close most syntax gaps automatically, so the residual risk is concentrated in semantics, and the defence is a result comparison on data that exercises the edge cases.

### Syntax for common tasks

The table below is SQLGlot 30.38.0 output for the same DuckDB query written for each target, which shows the idiomatic spelling and the rewrites a translator has to make.
Cells marked "invalid" are SQLGlot output that the target engine does not accept; they are discussed under the transpiler's limits.

| Task (DuckDB source) | PostgreSQL | T-SQL | MySQL | Snowflake | BigQuery | Spark SQL |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| First 5 rows: `ORDER BY id LIMIT 5` | `LIMIT 5` | `SELECT TOP 5 ... ORDER BY CASE WHEN id IS NULL THEN 1 ELSE 0 END, id` | `ORDER BY CASE WHEN id IS NULL ...` then `LIMIT 5` | `LIMIT 5` | `ORDER BY id NULLS LAST LIMIT 5` | `ORDER BY id NULLS LAST LIMIT 5` |
| Days between: `DATE_DIFF('day', a, b)` | `CAST(b AS DATE) - CAST(a AS DATE)` | `DATEDIFF(DAY, a, b)` | `DATEDIFF(b, a)` | `DATEDIFF(DAY, a, b)` | `DATE_DIFF(b, a, DAY)` | `DATEDIFF(DAY, a, b)` |
| Month start: `DATE_TRUNC('month', ts)` | `DATE_TRUNC('MONTH', ts)` | `DATETRUNC(MONTH, ts)` | arithmetic from `'0000-01-01'` with `TIMESTAMPDIFF` | `DATE_TRUNC('MONTH', ts)` | `TIMESTAMP_TRUNC(ts, MONTH)` | `DATE_TRUNC('MONTH', ts)` |
| JSON field: `payload ->> '$.user_id'` | `JSON_EXTRACT_PATH_TEXT(payload, 'user_id')` | `ISNULL(JSON_QUERY(...), JSON_VALUE(...))` | `payload ->> '$.user_id'` | `JSON_EXTRACT_PATH_TEXT(payload, 'user_id')` | `JSON_EXTRACT_SCALAR(payload, '$.user_id')` | `GET_JSON_OBJECT(payload, '$.user_id')` |
| Cast that returns `NULL` on failure: `TRY_CAST(x AS INTEGER)` | `CAST(x AS INT)` with a warning | `TRY_CAST(x AS INTEGER)` | `CAST(x AS SIGNED)` | `CAST(x AS INT)` | `SAFE_CAST(x AS INT64)` | `TRY_CAST(x AS INT)` |
| Filter on a window: `QUALIFY ROW_NUMBER() ... = 1` | subquery with `WHERE _w = 1` | subquery | subquery | `QUALIFY` kept | `QUALIFY` kept | subquery |
| Upsert: `INSERT ... ON CONFLICT (id) DO UPDATE` | `ON CONFLICT` kept | invalid: `ON CONFLICT` emitted | invalid: `ON CONFLICT` emitted | invalid: `ON CONFLICT` emitted | invalid: `ON CONFLICT` emitted | invalid: `ON CONFLICT` emitted |

For upserts the native forms are `INSERT ... ON CONFLICT` or `MERGE` in PostgreSQL, `INSERT ... ON DUPLICATE KEY UPDATE` in MySQL, and `MERGE` in T-SQL, Snowflake and BigQuery; Spark SQL runs `MERGE INTO` against table formats such as Delta Lake and Iceberg.
Their matching rules differ in ways that matter for idempotent loads, covered in [DML, MERGE and Upserts](11-DML-MERGE-and-Upserts.md).
Date and time-zone semantics beyond truncation are covered in [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md), and JSON handling in [Strings, JSON and Semi-Structured Data](10-Strings-JSON-and-Semi-Structured-Data.md).

### Semantic differences that silently change results

Each row below is either run locally (DuckDB v2.0.1, PostgreSQL 18.7) or quoted from the engine's current official documentation; cells this note could not verify are left out rather than guessed.

**Integer division** (`7 / 2`):

| Engine | Result | Integer division operator |
| :--- | :--- | :--- |
| PostgreSQL | 3, truncated (run) | `/` on integers, or `div(a, b)` |
| T-SQL | integer with the fraction truncated (docs) | `/` on integers |
| MySQL | a decimal, scale of the first operand plus `div_precision_increment` (default 4) (docs) | `DIV` |
| Snowflake | a decimal with scale 6 for integer inputs, rounded (docs) | none; use `TRUNC` or `FLOOR` |
| BigQuery | `FLOAT64` for `INT64 / INT64` (docs) | `DIV(a, b)` |
| Spark SQL | always floating point, `3 / 2` is 1.5 (docs) | `div` |
| DuckDB | 3.5 (run) | `//` |

A ratio such as `clicks / impressions` on integer columns is 0 for every row in PostgreSQL and T-SQL and correct elsewhere; cast one operand to a decimal or multiply by `1.0` and the query means the same thing everywhere.

**Default position of `NULL` in `ORDER BY`**:

| Engine | `ASC` | `DESC` | Source |
| :--- | :--- | :--- | :--- |
| PostgreSQL | last | first | run |
| T-SQL | first | last | docs: `NULL` values are treated as the lowest possible values |
| MySQL | first | last | docs |
| Snowflake | last | first | docs: `DEFAULT_NULL_ORDERING` defaults to `LAST` |
| BigQuery | first | last | docs |
| Spark SQL | first | last | docs |
| DuckDB | last | last | run |

Top-N queries are where this bites: `ORDER BY score DESC LIMIT 10` returns the rows with a `NULL` score first in PostgreSQL and Snowflake.
Write `NULLS FIRST` or `NULLS LAST` explicitly whenever the order key is nullable; T-SQL has no such clause and needs a `CASE WHEN x IS NULL THEN 1 ELSE 0 END` sort key, which is exactly what SQLGlot generates in the table above.

**Concatenation with `NULL`**:

| Engine | Operator form | Function form |
| :--- | :--- | :--- |
| PostgreSQL | `'a' \|\| NULL` is `NULL` (run) | `concat` skips `NULL` (run) |
| T-SQL | not covered here | `CONCAT` converts `NULL` to an empty string (docs) |
| MySQL | `\|\|` is a deprecated logical OR unless the `PIPES_AS_CONCAT` SQL mode is set (docs) | `CONCAT` returns `NULL` if any argument is `NULL`; `CONCAT_WS` skips `NULL`s after the separator (docs) |
| Snowflake | `\|\|` returns `NULL` (docs) | `CONCAT` returns `NULL` if any input is `NULL` (docs) |
| BigQuery | `\|\|` returns `NULL`, like all operators unless stated (docs) | not covered here |
| Spark SQL | not stated in the docs | `concat_ws` skips `NULL`s (docs) |
| DuckDB | `'a' \|\| NULL` is `NULL` (run) | `concat` skips `NULL` (run) |

The same `CONCAT(first_name, ' ', middle_name, ' ', last_name)` returns a name with a double space in T-SQL and `NULL` in MySQL and Snowflake for anyone without a middle name.
Use `CONCAT_WS` or wrap each argument in `COALESCE` to make the intent explicit.

**Identifier case.**
PostgreSQL folds unquoted identifiers to lower case, Snowflake stores and resolves them in upper case, and the standard says upper case; quoted identifiers are case-sensitive in both.
DuckDB matches identifiers case-insensitively, even quoted ones, and preserves the case they were created with (Example 1).
A table created as `"MixedCase"` from a DataFrame library is therefore reachable as `mixedcase` in DuckDB, unreachable without quotes in PostgreSQL, and reachable only as `"MixedCase"` in Snowflake.

**String comparison.**
`'a' = 'A'` is false in PostgreSQL and DuckDB (run), while MySQL compares character columns case-insensitively under its default collations, and SQL Server follows the column's collation, which can be case-insensitive.
Joins on text keys therefore match more rows on some engines; normalize keys with `LOWER` or `UPPER` in the model rather than relying on collation.

**First day of the week in `DATE_TRUNC('week', ...)`**:

| Engine | Week starts on | Source |
| :--- | :--- | :--- |
| PostgreSQL | Monday | run |
| T-SQL `DATETRUNC(week, ...)` (SQL Server 2022 and later) | `@@DATEFIRST`, which defaults to 7 (Sunday) for U.S. English; `iso_week` is Monday | docs |
| MySQL | no `DATE_TRUNC` function | - |
| Snowflake | Monday while `WEEK_START` is 0, the default; 1 to 7 choose the day | docs |
| BigQuery `DATE_TRUNC(d, WEEK)` | Sunday; `WEEK(MONDAY)` or `ISOWEEK` for Monday | docs |
| Spark SQL | Monday | docs |
| DuckDB | Monday | run |

Weekly metrics moved from DuckDB or Snowflake to BigQuery or SQL Server shift every row by up to six days, and the totals still look plausible.

**Division by zero and failed casts.**
PostgreSQL raises `division by zero` (run); MySQL returns `NULL` (docs); Spark SQL 4 runs with ANSI mode on by default, so `/` by zero and invalid casts raise errors, while `try_divide` and `try_cast` return `NULL` (docs).
DuckDB v2.0.1 returns `inf` for `1 / 0`, because `/` is floating-point division, and raises an error for `1 // 0` (run).
A pipeline that silently produced `NULL` on one engine can fail on another, which is usually the better outcome.

**`MERGE` when one target row matches two source rows.**
PostgreSQL raises `MERGE command cannot affect row a second time`, as the standard requires for a repeated update (run, and documented); DuckDB v2.0.1 applied one of the two updates without an error (run).
Deduplicate the source before merging on every engine, as [DML, MERGE and Upserts](11-DML-MERGE-and-Upserts.md) explains.

### Transpiling with SQLGlot

SQLGlot is an open-source Python SQL parser and generator: it parses a query with the source dialect's grammar into an expression tree, optionally transforms the tree, and generates SQL in the target dialect.
Because it works on a tree rather than on text, it can make semantic rewrites, and the examples below show it doing so for `NULL` ordering, division and `QUALIFY`.
Its limits come from what the tree does not know:

- It has no schema, so it cannot tell whether a column is an integer, a string or nullable, and cannot pick the right translation where types decide the semantics.
- It does not model engine settings such as `@@DATEFIRST`, Snowflake's `WEEK_START` or a database collation.
- Some constructs have no equivalent in the target, and the generator either warns, raises (with `unsupported_level=ErrorLevel.RAISE`) or emits the source construct unchanged, which may not parse.

Use it to do the mechanical 90 percent of a migration, then verify every model by running the original and the translation on the same fixture data and diffing the results with a two-way `EXCEPT ALL`, as in [Set Operations](06-Set-Operations.md).

## Worked examples

### Example 1: the same script on DuckDB and PostgreSQL

```sql
SELECT 7 / 2 AS slash, 7 // 2 AS int_div;                    -- the PostgreSQL script uses div(7, 2)
CREATE TABLE scores AS SELECT * FROM (VALUES ('ann', 10), ('bob', NULL), ('cid', 30)) AS t(name, score);
SELECT name, score FROM scores ORDER BY score DESC;
SELECT 'a' || NULL AS pipe_concat, concat('a', NULL, 'b') AS concat_fn, concat_ws('-', 'a', NULL, 'b') AS concat_ws_fn;
SELECT 'a' = 'A' AS equal_case, 'a' ILIKE 'A' AS ilike_case;
SELECT DATE_TRUNC('week', DATE '2026-03-05') AS wk;          -- a Thursday
```

DuckDB v2.0.1:

| slash | int_div |
| ---: | ---: |
| 3.5 | 3 |

| name | score |
| :--- | ---: |
| cid | 30 |
| ann | 10 |
| bob | NULL |

| pipe_concat | concat_fn | concat_ws_fn |
| :--- | :--- | :--- |
| NULL | ab | a-b |

| equal_case | ilike_case |
| :--- | :--- |
| false | true |

| wk |
| :--- |
| 2026-03-02 00:00:00 |

PostgreSQL 18.7, with `div(7, 2)` in place of `7 // 2`:

| slash | int_div |
| ---: | ---: |
| 3 | 3 |

| name | score |
| :--- | ---: |
| bob | NULL |
| cid | 30 |
| ann | 10 |

| pipe_concat | concat_fn | concat_ws_fn |
| :--- | :--- | :--- |
| NULL | ab | a-b |

| equal_case | ilike_case |
| :--- | :--- |
| f | t |

| wk |
| :--- |
| 2026-03-02 00:00:00+00 |

Two of five results differ: the division and the position of Bob's `NULL` score in a descending sort, which on PostgreSQL makes Bob the "top scorer" of a `LIMIT 1` query.
`DATE_TRUNC` on a `DATE` returns a timestamp in DuckDB and a `timestamp with time zone` in PostgreSQL (shown here in UTC), a type difference that matters when the result is joined to a date column.

Identifier folding, from the same DuckDB session:

```sql
CREATE TABLE "MixedCase" ("UserId" INTEGER);
INSERT INTO mixedcase VALUES (1);
SELECT userid, USERID, "UserId" FROM MIXEDCASE;
SELECT "userid" FROM "mixedcase";
```

DuckDB accepts every spelling, including the quoted lower-case ones, and labels the column `UserId`, the case it was created with.
On PostgreSQL 18.7, `INSERT INTO mixedcase VALUES (1)` and `SELECT userid, USERID, "UserId" FROM "MixedCase"` fail:

```text
ERROR:  relation "mixedcase" does not exist
ERROR:  column "userid" does not exist
HINT:  Perhaps you meant to reference the column "MixedCase.UserId".
```

### Example 2: MERGE with a duplicated source key

```sql
CREATE TABLE target (id INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO target VALUES (1, 0);
CREATE TABLE source (id INTEGER, v INTEGER);
INSERT INTO source VALUES (1, 10), (1, 20);
MERGE INTO target AS t USING source AS s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET v = s.v;
SELECT id, v FROM target;
```

DuckDB v2.0.1, identical on two runs:

| id | v |
| ---: | ---: |
| 1 | 10 |

PostgreSQL 18.7 rejects the statement and leaves the target unchanged at `v = 0`:

```text
ERROR:  MERGE command cannot affect row a second time
HINT:  Ensure that not more than one source row matches any one target row.
```

The same load silently keeps one of the duplicate rows on one engine (here the first, `v = 10`, not the last) and fails the job on the other; neither is safe until the source is deduplicated with a deterministic `ROW_NUMBER`.

### Example 3: what SQLGlot gets right

Run with `uv run --with sqlglot==30.38.0 python script.py`:

```python
import sqlglot

for sql in [
    "SELECT 7 / 2 AS q",
    "SELECT id FROM users ORDER BY score DESC",
    "SELECT id, ts FROM events QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) = 1",
]:
    for d in ["postgres", "tsql", "bigquery"]:
        print(d, sqlglot.transpile(sql, read="duckdb", write=d)[0])
```

```text
postgres SELECT CAST(7 AS DOUBLE PRECISION) / 2 AS q
tsql SELECT CAST(7 AS FLOAT) / 2 AS q
bigquery SELECT 7 / 2 AS q
postgres SELECT id FROM users ORDER BY score DESC NULLS LAST
tsql SELECT id FROM users ORDER BY score DESC
bigquery SELECT id FROM users ORDER BY score DESC
postgres SELECT id, ts FROM (SELECT id, ts, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC NULLS LAST) AS _w FROM events) AS _t WHERE _w = 1
tsql SELECT id, ts FROM (SELECT id AS id, ts AS ts, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS _w FROM events) AS _t WHERE _w = 1
bigquery SELECT id, ts FROM events QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) = 1
```

SQLGlot knows DuckDB's `/` is floating-point and casts for the two targets where integer division would truncate, adds `NULLS LAST` only where the target's default null order differs from DuckDB's (PostgreSQL for this descending sort; BigQuery and Spark SQL for the ascending sort in the syntax table, with a `CASE` emulation for T-SQL and MySQL), and rewrites `QUALIFY` into a subquery for engines without it.
These are exactly the semantic gaps from the tables above, which is why a transpiler beats find-and-replace.

### Example 4: where SQLGlot is lossy

```python
import sqlglot
from sqlglot.errors import ErrorLevel, UnsupportedError

week = "SELECT DATE_TRUNC('week', created_at) AS wk FROM users"
for d in ["bigquery", "tsql"]:
    print(d, sqlglot.transpile(week, read="duckdb", write=d, unsupported_level=ErrorLevel.RAISE)[0])

print(sqlglot.transpile("SELECT id FROM users WHERE email ILIKE '%@x.com'",
                        read="duckdb", write="tsql", unsupported_level=ErrorLevel.RAISE)[0])
try:
    sqlglot.transpile("SELECT TRY_CAST(amount AS INTEGER) AS amount_int FROM payments",
                      read="duckdb", write="postgres", unsupported_level=ErrorLevel.RAISE)
except UnsupportedError as e:
    print("UnsupportedError:", e)
```

```text
bigquery SELECT TIMESTAMP_TRUNC(created_at, WEEK) AS wk FROM users
tsql SELECT DATETRUNC(WEEK, created_at) AS wk FROM users
SELECT id FROM users WHERE email ILIKE '%@x.com'
UnsupportedError: TRY_CAST is unsupported. CAST may not return NULL on conversion failure.
```

Even in strict mode, three of the four translations are wrong without any warning:

- The week truncations are valid SQL, but BigQuery's `WEEK` starts on Sunday and T-SQL's follows `@@DATEFIRST` (Sunday by default for U.S. English), while DuckDB's week starts on Monday; the correct targets are `ISOWEEK` and `iso_week`.
- T-SQL has no `ILIKE`, so the generated query does not parse; case-insensitive matching there comes from the column collation or `LOWER`.
- Only the `TRY_CAST` case raised, because PostgreSQL has no cast that returns `NULL` on failure and SQLGlot knows it.

The upsert row of the syntax table is a fourth case: SQLGlot emitted `ON CONFLICT` for T-SQL, MySQL, Snowflake, BigQuery and Spark, none of which accept it, and for T-SQL and MySQL it even rewrote the conflict target into a `CASE WHEN id IS NULL` sort expression.
It also emitted `created_at + INTERVAL '7' DAY` for T-SQL, which has no interval literal and needs `DATEADD(DAY, 7, created_at)`.

### Example 5: writing SQL that means the same thing everywhere

```sql
SELECT customer_id,
       CAST(SUM(clicks) AS DECIMAL(18, 4)) / NULLIF(SUM(impressions), 0) AS ctr,   -- explicit decimal division, no divide-by-zero
       CONCAT_WS(' ', first_name, middle_name, last_name)               AS full_name,  -- explicit NULL skipping
       LOWER(email)                                                     AS email_key   -- explicit case normalization
FROM ad_stats
GROUP BY customer_id, first_name, middle_name, last_name, email
ORDER BY ctr DESC NULLS LAST, customer_id;                                         -- explicit NULL position and tiebreaker
```

On a four-row `ad_stats` fixture in DuckDB v2.0.1, where customer 1 has no middle name and an upper-case email, and customer 3 has zero impressions:

| customer_id | ctr | full_name | email_key |
| ---: | ---: | :--- | :--- |
| 2 | 0.1 | Bo J Lee | bo@x.com |
| 1 | 0.04 | Ana Ruiz | ana@x.com |
| 3 | NULL | Cy Ng | cy@x.com |

Each line removes one of the silent differences above by stating the intent instead of inheriting a default: no truncating division, no divide-by-zero error, no `NULL` or double space in names, no case-dependent keys, and a fixed `NULL` position.
`NULLS LAST` is the one piece that T-SQL does not accept, and the place a transpiler or a `CASE` sort key has to step in.

## Pitfalls

- Porting a ratio of integer columns to PostgreSQL or SQL Server and getting 0 for every row.
- Relying on the default `NULL` sort position in top-N queries, so `NULL`s win on PostgreSQL and Snowflake and lose elsewhere.
- Concatenating nullable columns with `CONCAT` and getting `NULL` on MySQL and Snowflake but an empty string on SQL Server.
- Creating mixed-case table or column names from a DataFrame tool, then failing to reference them unquoted in PostgreSQL or Snowflake.
- Joining on text keys that match case-insensitively in MySQL or SQL Server and case-sensitively in PostgreSQL, DuckDB and Snowflake.
- Moving weekly metrics to BigQuery or SQL Server and silently switching weeks from Monday to Sunday.
- Trusting transpiler output because it parses; parse success says nothing about equal results.
- Testing a migration only on clean data, where `NULL` ordering, ties, division by zero and duplicate merge keys never occur.

## Interview questions

> [!question]- sql-dialect-syntax-vs-semantic | Why are semantic dialect differences more dangerous than syntax differences in a migration?
> Syntax differences fail at parse time and are fixed immediately.
> Semantic differences run successfully and return plausible wrong numbers, so they surface only when someone checks the results.

> [!question]- sql-dialect-integer-division | What does SELECT 7 / 2 return on PostgreSQL, SQL Server, BigQuery and DuckDB?
> 3 on PostgreSQL and SQL Server, which truncate integer division.
> A float 3.5 on BigQuery and DuckDB.
> Cast an operand to decimal to make the intent portable.

> [!question]- sql-dialect-null-ordering | Which engines put NULLs first in ORDER BY score DESC by default, and how do you make it portable?
> PostgreSQL and Snowflake, which treat `NULL` as the largest value; SQL Server, MySQL, BigQuery and Spark put them last, and DuckDB puts them last in both directions.
> Write `NULLS LAST` explicitly, or a `CASE` sort key in T-SQL.

> [!question]- sql-dialect-concat-null | CONCAT('a', NULL, 'b') returns what on SQL Server, MySQL and Snowflake?
> `ab` on SQL Server, which treats `NULL` as an empty string.
> `NULL` on MySQL and Snowflake.
> Use `CONCAT_WS` or `COALESCE` to make the behavior explicit.

> [!question]- sql-dialect-identifier-case | A table created as "Orders" cannot be found with SELECT * FROM orders in PostgreSQL. Why?
> PostgreSQL folds unquoted identifiers to lower case, so `orders` looks for `orders`, while the quoted name is case-sensitive `Orders`.
> Snowflake folds unquoted names to upper case instead, so the same mixed-case name breaks there too.

> [!question]- sql-dialect-week-start | Weekly active users drop on Mondays after moving a model from DuckDB to BigQuery. What is the likely cause?
> BigQuery's `DATE_TRUNC(d, WEEK)` starts weeks on Sunday, while DuckDB's starts on Monday, so every week boundary moved.
> Use `ISOWEEK` or `WEEK(MONDAY)` in BigQuery.

> [!question]- sql-dialect-merge-duplicates | A MERGE source has two rows for one key. How do PostgreSQL and DuckDB v2.0.1 differ?
> PostgreSQL raises a cardinality error and changes nothing.
> DuckDB v2.0.1 applied one of the two updates without an error.
> Deduplicate the source deterministically before merging on any engine.

> [!question]- sql-dialect-sqlglot-how | How does SQLGlot translate between dialects, and what can it not know?
> It parses the source dialect into an expression tree and generates the target dialect from the tree, applying semantic rewrites such as `NULLS LAST` and casts.
> It has no schema and no knowledge of session settings or collations, so type-dependent and setting-dependent semantics can be wrong.

> [!question]- sql-dialect-verify-translation | How do you prove a transpiled model is equivalent to the original?
> Run both on the same fixture data that includes `NULL`s, ties, empty groups and week boundaries.
> Diff the results in both directions with `EXCEPT ALL`; parse success proves nothing.

> [!question]- sql-dialect-spark-ansi | What changed for division by zero and bad casts in Spark SQL 4?
> ANSI mode is on by default, so both raise errors instead of returning `NULL`.
> Use `try_divide` and `try_cast` where `NULL` is the intended result.

## Further reading

- SQLGlot, [repository and documentation](https://github.com/tobymao/sqlglot) - the parser and transpiler used in Examples 3 and 4.
- Official references for each engine's semantics: [PostgreSQL lexical structure](https://www.postgresql.org/docs/current/sql-syntax-lexical.html), [T-SQL ORDER BY](https://learn.microsoft.com/en-us/sql/t-sql/queries/select-order-by-clause-transact-sql), [MySQL string functions](https://dev.mysql.com/doc/refman/8.4/en/string-functions.html), [Snowflake ORDER BY](https://docs.snowflake.com/en/sql-reference/constructs/order-by), [BigQuery date functions](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/date_functions) and [Spark ANSI compliance](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html).
- [Case Study: Warehouse Migration to the Cloud](../17-System-Design/10-Case-Study-Warehouse-Migration-to-the-Cloud.md) - where dialect translation and result reconciliation fit in a real migration.
- [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md) and [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md) - the engine-specific notes.
- Practice drills: rewrite the T-SQL exercises in the archived [Intermediate SQL Server](../90-Archive/DataCamp-SQL/Intermediate-SQL-Server) and [Time Series Analysis in SQL Server](../90-Archive/DataCamp-SQL/Time-Series-Analysis-in-SQL-Server) courses for DuckDB, then transpile them back with SQLGlot and compare.
