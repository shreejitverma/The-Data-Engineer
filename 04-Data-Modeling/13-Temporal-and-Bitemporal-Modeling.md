---
type: concept
track: [analytics, pipelines, ml]
tier: senior
status: solid
prereqs: [slowly-changing-dimensions]
est_hours: 2.5
aliases: [Bitemporal, Valid time, Transaction time, System-versioned table, SQL 2011 temporal]
sources: [ISO/IEC 9075-2 SQL:2011 (system-versioned and application-time period tables), Snodgrass - Developing Time-Oriented Database Applications in SQL (Morgan Kaufmann 1999), Johnston and Weis - Managing Time in Relational Databases (Morgan Kaufmann 2010), Microsoft Learn - Temporal tables (SQL Server 2016 and later) https://learn.microsoft.com/en-us/sql/relational-databases/tables/temporal-tables, MariaDB documentation - Bitemporal tables https://mariadb.com/kb/en/bitemporal-tables/, IBM Db2 documentation - Temporal tables and data versioning https://www.ibm.com/docs/en/SSEPEK_12.0.0/admin/src/tpc/db2z_temporaltables.html, PostgreSQL 18 release announcement (temporal constraints) https://www.postgresql.org/about/news/postgresql-18-released-3142/, Examples executed on DuckDB v2.0.1]
---

# Temporal and Bitemporal Modeling

## TL;DR

- Valid time (business or application time) is when a fact was true in the world; transaction time (system time) is when the database recorded it.
  They differ whenever information arrives late or is corrected.
- A bitemporal row carries both intervals, `[valid_from, valid_to)` and `[tx_from, tx_to)`, and is never updated except to close its transaction interval, so the table can answer "what did we believe at time T about time V" for any pair.
- The four query quadrants are: current state, valid-time history as known now, what we knew at a past time, and the full bitemporal question; most audit and restatement bugs come from answering one quadrant when the business asked another.
- SQL:2011 standardised system-versioned tables (`FOR SYSTEM_TIME AS OF`) and application-time periods (`FOR PORTION OF`); SQL Server, MariaDB and Db2 implement them, while PostgreSQL 18 added `WITHOUT OVERLAPS` temporal constraints but not system versioning, and most cloud warehouses rely on modeled columns or time travel.
- In warehouses, an SCD2 dimension is a one-time-axis model (usually load time); add the second axis when back-dated changes, corrections or regulatory reproducibility matter.

## Learning objectives

- Distinguish valid time from transaction time and say which one each existing table actually records.
- Model bitemporal tables and query them as of both dimensions of time.
- Use SQL:2011 system-versioned and application-time tables where the engine supports them.
- Apply bitemporal modeling to corrections, back-dated changes and restatements.

## Core concepts

### Two clocks

Every fact about a changing entity has two times attached, and a single timestamp column conflates them.

| Axis | Also called | Meaning | Set by | Can be in the past or future |
| :--- | :--- | :--- | :--- | :--- |
| Valid time | Business time, application time, effective time | When the fact is true in the modelled world | The business or source application | Yes: back-dated raises, future-dated price changes |
| Transaction time | System time, knowledge time, recorded time | When the database knew the fact | The database or pipeline, monotonically | No: only "now" |

A salary raise agreed on 10 March and effective from 1 March has valid time from 1 March and transaction time from 10 March.
A payroll run on 5 March used the old rate, correctly given what was known then.
Answering "what was the rate on 5 March" therefore needs one more word: as known when?

Pipelines add more clocks (event time, ingestion time, processing time); [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md) covers those.
For modeling, the two axes above are the ones a table must store.

### What existing patterns record

| Pattern | Valid time | Transaction time |
| :--- | :--- | :--- |
| Current-state table (Type 1) | No | No |
| SCD2 dimension opened at load time | Approximated by load time | Implicitly, as the version interval |
| SCD2 opened at source `effective_date` | Yes | No: a correction rewrites history |
| Data Vault satellite | No | Yes, `load_dts` |
| Table-format or warehouse time travel | No | Yes, bounded by retention |
| Bitemporal table | Yes | Yes |

The second and third rows are why SCD2 tables surprise people.
If versions open at load time, a back-dated change is recorded on the wrong date; if versions open at the business effective date, a later correction overwrites what the warehouse previously reported and nobody can reproduce last month's numbers.
Only a model that keeps both axes satisfies "show the correct history" and "show what we reported" at once.

### The bitemporal row and its update rule

A bitemporal table stores, per row, a valid interval and a transaction interval, both half-open.
Rows are never updated in place except to close `tx_to`; a change in the world or a correction of the record is always:

1. Close the transaction interval of every currently-believed row whose valid interval overlaps the change.
2. Insert currently-believed rows that restate the affected valid-time range, including any untouched leading or trailing slice of the old rows.

```mermaid
flowchart TD
    C[Change arrives: value X valid from V, recorded at T] --> F[Find rows with tx_to = infinity and valid interval overlapping V onwards]
    F --> X[Set their tx_to = T: they stop being believed]
    X --> R[Insert slices of the old value outside the change range with tx_from = T]
    R --> N[Insert the new value for the change range with tx_from = T]
```

The rule makes the table append-only in effect: anything believed at any time is still there, with the transaction interval saying when it was believed.
Corrections and genuine changes use the same mechanics; they differ only in whether the new valid-time slice replaces an earlier belief about the same period.

### The four query quadrants

For a valid instant $v$ and a transaction instant $t$, the rows that answer "what did we believe at $t$ about $v$" satisfy:

$$\text{valid\_from} \le v < \text{valid\_to} \quad\text{and}\quad \text{tx\_from} \le t < \text{tx\_to}$$

| Question | $v$ | $t$ | Typical user |
| :--- | :--- | :--- | :--- |
| Current state | now | now | Operational reporting |
| History as currently known | past | now | Analytics and corrected trend lines |
| What we believed then about then | past | same past | Reproducing a previously published report |
| What we believed then about another time | any | past | Audit, restatement deltas, model backtests |

Point-in-time correctness for ML features and backtests is the third and fourth quadrants: a feature computed for a decision at time $t$ must use only facts with `tx_from <= t`, or the model trains on information it would not have had.
[The-Quant-Prep](https://github.com/shreejitverma/The-Quant-Prep/blob/main/09-Alpha-Research-and-Portfolio/02-Point-in-Time-Data-and-Survivorship.md) applies exactly this to financial data.

### Integrity: the bitemporal key

For one entity, no two rows may overlap in both valid time and transaction time; otherwise the quadrant query returns two answers.
In SQL:2011 terms this is a primary key `(entity_id, valid_period WITHOUT OVERLAPS)` among currently-believed rows, and the system manages transaction time.
Without engine support, enforce it with a self-join test after every load, as Example 4 does.

### SQL:2011 and engine support

SQL:2011 added two kinds of period:

- **System-versioned tables** (`PERIOD FOR SYSTEM_TIME`, `WITH SYSTEM VERSIONING`): the engine maintains transaction time, moving old row versions to history on every update and delete, and queries use `FOR SYSTEM_TIME AS OF`, `FROM ... TO`, `BETWEEN ... AND` and similar clauses.
- **Application-time period tables** (`PERIOD FOR business_time (start, end)`): the application owns valid time, `UPDATE ... FOR PORTION OF` and `DELETE ... FOR PORTION OF` split rows automatically, and `WITHOUT OVERLAPS` constrains keys.

A table with both is bitemporal.

| Engine | System versioning | Application-time periods | Notes |
| :--- | :--- | :--- | :--- |
| SQL Server and Azure SQL | Yes, since SQL Server 2016 | No | Period columns are `datetime2` in UTC; supports `AS OF`, `FROM TO`, `BETWEEN AND`, `CONTAINED IN` and `ALL` |
| MariaDB | Yes | Yes, including `FOR PORTION OF` and `WITHOUT OVERLAPS` | Documents bitemporal tables combining both |
| IBM Db2 | Yes, `SYSTEM_TIME` with a history table | Yes, `BUSINESS_TIME` | Bitemporal tables and `FOR PORTION OF BUSINESS_TIME` |
| PostgreSQL 18 | No | Partly: `WITHOUT OVERLAPS` primary and unique keys and `PERIOD` foreign keys on range columns | Released September 2025; system time needs triggers or extensions |
| Cloud warehouses and lakehouse formats | Time travel on snapshots, bounded by retention | No | Model both axes as ordinary columns |

SQL Server syntax, shown for illustration (not run here):

```sql
CREATE TABLE dbo.EmployeeRate (
  EmployeeId INT NOT NULL PRIMARY KEY CLUSTERED,
  DayRate    DECIMAL(10,2) NOT NULL,
  ValidFrom  DATETIME2 GENERATED ALWAYS AS ROW START,
  ValidTo    DATETIME2 GENERATED ALWAYS AS ROW END,
  PERIOD FOR SYSTEM_TIME (ValidFrom, ValidTo)
) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.EmployeeRateHistory));

SELECT * FROM dbo.EmployeeRate FOR SYSTEM_TIME AS OF '2026-03-20T00:00:00';
```

MariaDB bitemporal DDL, also illustrative:

```sql
CREATE TABLE employee_rate (
  employee_id INT,
  day_rate    DECIMAL(10,2),
  valid_from  DATE,
  valid_to    DATE,
  row_start   TIMESTAMP(6) AS ROW START INVISIBLE,
  row_end     TIMESTAMP(6) AS ROW END INVISIBLE,
  PERIOD FOR application_time(valid_from, valid_to),
  PERIOD FOR system_time(row_start, row_end)
) WITH SYSTEM VERSIONING;
```

Note the naming collision: SQL Server calls its system-time columns `ValidFrom` and `ValidTo` in its documentation examples, although they record transaction time, not valid time.

### Warehouse time travel is not transaction time modeling

Snowflake Time Travel, Delta Lake and Iceberg snapshots let you query a table as of an earlier version, which looks like system time for free.
It is a recovery feature, not a model: history disappears when retention or snapshot expiry removes it, compaction and vacuum are tuned for cost rather than audit, and the timestamp is the commit time of the pipeline, not of the source.
Use it to recover from bad loads; use modeled `tx_from` and `tx_to` columns when the business must reproduce past reports indefinitely.
[Modeling in the Lakehouse](10-Modeling-in-the-Lakehouse.md) covers append-only change history on table formats.

## Worked examples

All examples run in one `duckdb` CLI (v2.0.1) session, in order.
DuckDB has no SQL:2011 periods, so both axes are ordinary columns maintained by the load, which is also how cloud warehouses implement bitemporal tables.

### Example 1: a hire, a back-dated raise and a correction

Employee E1 is hired on 1 January at a day rate of 100.
On 10 March, HR records a raise to 120 effective from 1 March.
On 5 April, HR corrects the raise: it was 125, still effective 1 March.

```sql
CREATE TABLE rate_bt (
  employee_id VARCHAR, day_rate DECIMAL(10,2),
  valid_from DATE, valid_to DATE,          -- valid time, half-open
  tx_from TIMESTAMP, tx_to TIMESTAMP        -- transaction time, half-open
);
INSERT INTO rate_bt VALUES
  ('E1', 100, DATE '2026-01-01', DATE '9999-12-31', TIMESTAMP '2026-01-01 09:00', TIMESTAMP '9999-12-31');

CREATE MACRO now_tx() AS getvariable('tx');

-- 10 Mar: raise to 120 effective 1 Mar
SET VARIABLE tx = TIMESTAMP '2026-03-10 09:00';
UPDATE rate_bt SET tx_to = now_tx()
WHERE employee_id = 'E1' AND tx_to = TIMESTAMP '9999-12-31'
  AND valid_from < DATE '9999-12-31' AND valid_to > DATE '2026-03-01';
INSERT INTO rate_bt VALUES
  ('E1', 100, DATE '2026-01-01', DATE '2026-03-01', now_tx(), TIMESTAMP '9999-12-31'),
  ('E1', 120, DATE '2026-03-01', DATE '9999-12-31', now_tx(), TIMESTAMP '9999-12-31');

-- 5 Apr: correction, the raise was 125, still effective 1 Mar
SET VARIABLE tx = TIMESTAMP '2026-04-05 09:00';
UPDATE rate_bt SET tx_to = now_tx()
WHERE employee_id = 'E1' AND tx_to = TIMESTAMP '9999-12-31'
  AND valid_from < DATE '9999-12-31' AND valid_to > DATE '2026-03-01';
INSERT INTO rate_bt VALUES
  ('E1', 125, DATE '2026-03-01', DATE '9999-12-31', now_tx(), TIMESTAMP '9999-12-31');

SELECT day_rate, valid_from, valid_to, tx_from, tx_to FROM rate_bt ORDER BY tx_from, valid_from;
```

| day_rate | valid_from | valid_to | tx_from | tx_to |
| ---: | :--- | :--- | :--- | :--- |
| 100.00 | 2026-01-01 | 9999-12-31 | 2026-01-01 09:00:00 | 2026-03-10 09:00:00 |
| 100.00 | 2026-01-01 | 2026-03-01 | 2026-03-10 09:00:00 | 9999-12-31 00:00:00 |
| 120.00 | 2026-03-01 | 9999-12-31 | 2026-03-10 09:00:00 | 2026-04-05 09:00:00 |
| 125.00 | 2026-03-01 | 9999-12-31 | 2026-04-05 09:00:00 | 9999-12-31 00:00:00 |

Each change closed the believed rows overlapping 1 March onwards and inserted restated rows.
On 10 March the untouched January-February slice of the old belief was re-inserted with the new `tx_from`; on 5 April only the March-onwards row was affected, so the January-February row was left alone.
Nothing was deleted: the 120 that was believed for 26 days is still there with its transaction interval.

### Example 2: the four quadrants

```sql
CREATE MACRO rate_as_of(v, t) AS TABLE
SELECT employee_id, day_rate FROM rate_bt
WHERE v >= valid_from AND v < valid_to AND t >= tx_from AND t < tx_to;

SELECT 'current: valid today, known today' AS question,
       (SELECT day_rate FROM rate_as_of(DATE '2026-06-01', TIMESTAMP '2026-06-01 00:00')) AS day_rate
UNION ALL SELECT 'valid 15 Mar, as known today',
       (SELECT day_rate FROM rate_as_of(DATE '2026-03-15', TIMESTAMP '2026-06-01 00:00'))
UNION ALL SELECT 'valid 15 Mar, as known 20 Mar',
       (SELECT day_rate FROM rate_as_of(DATE '2026-03-15', TIMESTAMP '2026-03-20 00:00'))
UNION ALL SELECT 'valid 15 Mar, as known 5 Mar',
       (SELECT day_rate FROM rate_as_of(DATE '2026-03-15', TIMESTAMP '2026-03-05 00:00'));
```

| question | day_rate |
| :--- | ---: |
| current: valid today, known today | 125.00 |
| valid 15 Mar, as known today | 125.00 |
| valid 15 Mar, as known 20 Mar | 120.00 |
| valid 15 Mar, as known 5 Mar | 100.00 |

The same valid date has three different answers, all correct for their question.
An SCD2 table opened at the effective date could only give the first two rows, because the correction overwrote the 120.
One opened at load date would answer 100 for 5 March although the raise applied from 1 March, and 120 for 15 March although it was later corrected to 125.

### Example 3: a restatement delta

Payroll for March ran on 31 March, after the raise was recorded but before the correction.
The bitemporal table computes both what was paid and what should have been paid, and therefore the back pay:

```sql
CREATE TABLE payroll_days AS
SELECT d::DATE AS pay_day FROM range(DATE '2026-03-01', DATE '2026-04-01', INTERVAL 1 DAY) r(d);
CREATE MACRO march_pay(t) AS (
  SELECT SUM(s.day_rate) FROM payroll_days p JOIN rate_bt s
    ON s.employee_id = 'E1' AND p.pay_day >= s.valid_from AND p.pay_day < s.valid_to
   AND t >= s.tx_from AND t < s.tx_to);

SELECT march_pay(TIMESTAMP '2026-03-31 18:00') AS march_paid_as_known_31_mar,
       march_pay(TIMESTAMP '2026-06-01 00:00') AS march_as_known_today,
       march_pay(TIMESTAMP '2026-06-01 00:00') - march_pay(TIMESTAMP '2026-03-31 18:00') AS back_pay_owed;
```

| march_paid_as_known_31_mar | march_as_known_today | back_pay_owed |
| ---: | ---: | ---: |
| 3720.00 | 3875.00 | 155.00 |

31 days at 120 is 3720 and at 125 is 3875, so 155 is owed.
The same pattern drives financial restatements and regulatory "as reported versus as restated" disclosures: run the identical query at two transaction times and diff the results.

### Example 4: enforce the bitemporal key

```sql
SELECT COUNT(*) AS overlapping_pairs
FROM rate_bt a JOIN rate_bt b
  ON a.employee_id = b.employee_id AND a.rowid < b.rowid
 AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to
 AND a.tx_from < b.tx_to AND b.tx_from < a.tx_to;
```

| overlapping_pairs |
| ---: |
| 0 |

Two rows conflict only when they overlap in both axes; overlapping in valid time alone is normal, because different beliefs about the same period coexist at different transaction times.
`a.rowid < b.rowid` (DuckDB's row identifier; use any unique surrogate key elsewhere) counts each pair once without assuming the two rows start at different points.
Pairing on `(a.valid_from, a.tx_from) < (b.valid_from, b.tx_from)` instead would miss the most likely defect, two conflicting rows inserted for the same effective date in the same transaction, and report 0 for it.
Run this after every load; in PostgreSQL 18 or MariaDB the currently-believed slice can instead be protected with a `WITHOUT OVERLAPS` key.

## Pitfalls

- Using one timestamp column for both "effective" and "recorded", so back-dated changes and corrections are indistinguishable.
- Updating rows in place to fix mistakes, which makes previously published numbers irreproducible.
- Using closed intervals, so boundary instants match two rows in either axis.
- Taking `tx_from` from the source's `updated_at`, which can go backwards or be back-filled; transaction time must be assigned by the system that records it, monotonically.
- Treating table-format or warehouse time travel as a permanent audit trail, when retention and vacuum delete it.
- Building ML features or backtests with valid-time joins only, leaking corrections that were not known at decision time.
- Forgetting to re-insert the untouched slice of an old belief when a change covers only part of its valid interval, which creates gaps in the current view.
- Calling SQL Server's system-time columns "valid time" because of their documentation names.

## Interview questions

> [!question]- model-temporal-two-axes | What is the difference between valid time and transaction time?
> Valid time is when a fact is true in the world and can be back-dated or future-dated by the business.
> Transaction time is when the database recorded it and only ever moves forward.

> [!question]- model-temporal-why-bitemporal | Why can a single-axis SCD2 not handle a back-dated correction correctly?
> If versions open at load time, the change lands on the wrong date; if they open at the effective date, the correction overwrites what was previously believed.
> Only storing both axes gives correct history and reproducible past reports at once.

> [!question]- model-temporal-quadrants | Name the four bitemporal query quadrants.
> Current state, valid-time history as known now, what was believed at a past time about that time, and what was believed at a past time about any other time.
> Each fixes the valid instant and the transaction instant differently.

> [!question]- model-temporal-update-rule | How is a change applied to a bitemporal table?
> Close `tx_to` on every currently-believed row whose valid interval overlaps the change, then insert restated rows, including untouched slices, with `tx_from` set to now.
> No row is ever deleted or updated otherwise.

> [!question]- model-temporal-key | What uniqueness constraint does a bitemporal table need?
> No two rows for one entity may overlap in both valid time and transaction time.
> In SQL:2011 this is a `WITHOUT OVERLAPS` key on the valid period among current rows, with the system managing transaction time.

> [!question]- model-temporal-sql2011 | What did SQL:2011 add for temporal data, and where is it implemented?
> System-versioned tables with `FOR SYSTEM_TIME` queries, and application-time periods with `FOR PORTION OF` and `WITHOUT OVERLAPS`.
> SQL Server has system versioning, MariaDB and Db2 have both, and PostgreSQL 18 added `WITHOUT OVERLAPS` constraints but not system versioning.

> [!question]- model-temporal-time-travel | Is Snowflake or Delta time travel a substitute for modeled transaction time?
> No.
> It is bounded by retention and vacuum, records pipeline commit time rather than business knowledge time, and is meant for recovery rather than permanent audit.

> [!question]- model-temporal-ml-leakage | How does bitemporal data prevent leakage in ML training sets?
> Features for a decision at time t are computed only from rows with `tx_from <= t`, so corrections learned later do not leak into training.
> Valid-time-only joins silently use the corrected values.

> [!question]- model-temporal-restatement | How do you compute an "as reported versus as restated" difference?
> Run the same aggregate with the transaction instant set to the original reporting time and to now, then subtract.
> The bitemporal table returns both without any snapshot copies.

## Further reading

- Richard T. Snodgrass, *Developing Time-Oriented Database Applications in SQL* (Morgan Kaufmann, 1999) - the classic treatment of valid, transaction and bitemporal tables in SQL.
- Tom Johnston and Randall Weis, *Managing Time in Relational Databases* (Morgan Kaufmann, 2010) - bitemporal patterns for enterprise data.
- Microsoft Learn, [Temporal tables](https://learn.microsoft.com/en-us/sql/relational-databases/tables/temporal-tables) - SQL Server system versioning and the `FOR SYSTEM_TIME` subclauses.
- MariaDB documentation, [Bitemporal tables](https://mariadb.com/kb/en/bitemporal-tables/) - combining system versioning with application-time periods.
- IBM Db2, [Temporal tables and data versioning](https://www.ibm.com/docs/en/SSEPEK_12.0.0/admin/src/tpc/db2z_temporaltables.html) - `SYSTEM_TIME`, `BUSINESS_TIME` and bitemporal tables.
- PostgreSQL, [PostgreSQL 18 released](https://www.postgresql.org/about/news/postgresql-18-released-3142/) - temporal `WITHOUT OVERLAPS` and `PERIOD` constraints.

## Related in the library

- [The-Quant-Prep: Trade Representation and Lifecycle](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/02-Trade-Representation-and-Lifecycle.md) - applied in finance: a bitemporal trade store, back-dated amendments and correction replay.
- [The-Quant-Prep: Point-in-Time Data and Survivorship](https://github.com/shreejitverma/The-Quant-Prep/blob/main/09-Alpha-Research-and-Portfolio/02-Point-in-Time-Data-and-Survivorship.md) - applied in finance: valid versus knowledge time and restatements in research data.
