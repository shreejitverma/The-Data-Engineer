---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [dimension-design-patterns, dml-merge-and-upserts]
est_hours: 3
aliases: [SCD, SCD2, Type 2 dimension, Slowly changing dimension]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 2 and 5, Kimball Group - Dimensional Modeling Techniques https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/, dbt documentation - Snapshots (dbt v1.9 and later) https://docs.getdbt.com/docs/build/snapshots, DuckDB documentation - MERGE INTO https://duckdb.org/docs/stable/sql/statements/merge_into, Examples executed on DuckDB v2.0.1]
---

# Slowly Changing Dimensions

## TL;DR

- A slowly changing dimension (SCD) policy decides, per attribute, what happens to history when a dimension attribute changes: keep the original (Type 0), overwrite (Type 1), add a versioned row (Type 2) or keep a previous-value column (Type 3); Types 4, 6 and 7 combine these.
- Type 2 gives each version its own surrogate key and a half-open validity interval `[valid_from, valid_to)`, so facts loaded with the key valid at event time report "as was" forever.
- A MERGE that both expires the current row and inserts the new version needs each changed source row twice, once matched and once unmatched; a row hash makes the comparison cheap and the load idempotent.
- An as-of query is `t >= valid_from AND t < valid_to`; it returns exactly one row per member only if intervals never overlap and each member has at most one current row, so test both on every load.
- Choose the policy with the business: "as was" (Type 2) and "as is" (Type 1) give different, equally valid revenue by region, and Type 6 lets one table answer both.

## Learning objectives

- Explain SCD types 0, 1, 2, 3, 4, 6 and 7 and pick one per attribute.
- Implement SCD Type 2 with MERGE and with snapshot tooling.
- Query an SCD2 table as of a point in time and join facts to the version valid at event time.
- Avoid overlapping validity intervals and duplicate current rows, and detect them with tests.

## Core concepts

### The problem

Dimension attributes change: customers move, products are recategorised, sales reps change territory.
If the warehouse simply overwrites the dimension, every historical fact is silently re-attributed: last year's Pune revenue becomes Mumbai revenue because the customer moved this week.
Sometimes that is exactly what the business wants ("report everything by the current sales territory"), and sometimes it is a falsification of history ("what was revenue by territory last year, as the territories were then").
An SCD policy makes that choice explicit, per attribute, instead of leaving it to whichever load pattern the engineer happened to write.

### The types

| Type | On change | History | Typical use | Cost |
| :--- | :--- | :--- | :--- | :--- |
| 0 | Never change the value | Original value only | Date of birth, original signup channel | None |
| 1 | Overwrite in place | None; facts re-attribute to the new value | Corrections, attributes nobody analyses historically | Restates past reports |
| 2 | Expire the current row and insert a new version with a new surrogate key | Full, "as was" | Territory, segment, address for regulatory reporting | More rows; as-of joins in the fact load |
| 3 | Move the old value to a `prior_` column, overwrite the current one | One previous value | A planned reorganisation compared before and after | Only one level of history |
| 4 | Move volatile attributes to a mini-dimension referenced by the fact | On the fact, through the mini-dimension key | Fast-changing bands on a huge dimension | Banding; two keys on facts |
| 6 | Type 2 rows plus a `current_` column overwritten on every version (1 + 2 + 3) | Full, plus current value on every row | Report "as was" and "as is" from one table | Type 1 updates touch all versions |
| 7 | Facts carry both the version surrogate key and the durable member key | Full, with a separate current-row view | Same as 6, without updating history rows | Two keys and two dimension views |

Type 4 is the mini-dimension pattern from [Dimension Design Patterns](05-Dimension-Design-Patterns.md).
Type 5 (a mini-dimension plus a Type 1 pointer from the base dimension to the current mini-dimension row) exists in the Kimball catalogue but is rarely asked about.
Real dimensions mix types: Type 1 for name spelling fixes, Type 2 for city and tier, Type 0 for signup date.

### Anatomy of a Type 2 dimension

| Column | Purpose |
| :--- | :--- |
| `customer_key` | Surrogate key of this version; facts store it |
| `customer_id` | Durable natural key shared by all versions of the member |
| Tracked attributes | The values that were true during the interval |
| `row_hash` | Hash of the tracked attributes, for cheap change detection |
| `valid_from`, `valid_to` | Half-open interval `[valid_from, valid_to)`; current rows use a far-future sentinel such as `9999-12-31` |
| `is_current` | Convenience flag equal to `valid_to = sentinel` |

Half-open intervals matter: with `valid_to` of one version equal to `valid_from` of the next, a timestamp belongs to exactly one version, while closed intervals (`BETWEEN`) double-match the boundary instant.
A sentinel instead of `NULL` keeps as-of predicates simple and index-friendly; dbt snapshots default to `NULL` for current rows and offer `dbt_valid_to_current` to use a sentinel instead.

```mermaid
stateDiagram-v2
    [*] --> Current: new natural key, insert version
    Current --> Current: same row hash, no action
    Current --> Expired: row hash changed, set valid_to and is_current false
    Expired --> [*]
    Current --> Deleted: missing from a full snapshot, close interval
    Deleted --> [*]
```

Every change produces two writes in one load: the old version is closed and a new current version is opened at the same timestamp.

### Which timestamp opens a version

`valid_from` can be the source's change timestamp (`updated_at`), the extraction time or the batch's logical date.
The source change timestamp is the most accurate, but only if the source maintains it reliably; dbt calls this the timestamp strategy.
Without one, compare column values (dbt's check strategy, or the row hash used here) and accept that the version opens at load time, so a change made at 09:00 and loaded at midnight misattributes facts in between.
When the business needs the true effective date, including back-dated changes, the dimension needs a second time axis, which is [Temporal and Bitemporal Modeling](13-Temporal-and-Bitemporal-Modeling.md).

### Loading Type 2 with MERGE

A single `MERGE` can update and insert, but each source row can drive only one action per target row, and a change needs two: expire the old version and insert the new one.
The standard trick feeds every changed source row twice:

```mermaid
flowchart LR
    S[Staged snapshot with row_hash] --> A[Branch 1: merge_key = natural key]
    S --> B[Branch 2: merge_key = NULL, only for changed members]
    A --> M[MERGE ON natural key AND is_current]
    B --> M
    M -->|matched and hash differs| U[Expire current version]
    M -->|not matched| I[Insert new version]
```

Branch 1 matches the current version and expires it when the hash differs; it also inserts genuinely new members because they match nothing.
Branch 2 has a `NULL` key, never matches, and therefore inserts the new version of each changed member.
Unchanged members match with equal hashes and do nothing, which is what makes the load idempotent.
MERGE semantics and engine differences are covered in [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md).

### Snapshot tooling

dbt snapshots implement the same pattern declaratively.
Since dbt v1.9 they are defined in YAML (earlier versions used a Jinja `snapshot` block); this configuration is illustrative and was not run here:

```yaml
snapshots:
  - name: customers_snapshot
    relation: source('crm', 'customers')
    config:
      schema: snapshots
      unique_key: customer_id
      strategy: timestamp
      updated_at: updated_at
      dbt_valid_to_current: "to_date('9999-12-31')"
      hard_deletes: invalidate
```

dbt adds `dbt_scd_id`, `dbt_updated_at`, `dbt_valid_from` and `dbt_valid_to`; `hard_deletes` accepts `ignore` (the default), `invalidate` (close the current row) or `new_record` (add a row flagged by `dbt_is_deleted`), and replaces the older `invalidate_hard_deletes` setting.
A snapshot captures source history; the conformed, surrogate-keyed dimension is usually a model built on top of it.
Running snapshots, scheduling and full refreshes are covered in [dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md).

### What breaks a Type 2 dimension

- **Overlapping intervals.**
  A non-idempotent load runs twice, or two loads run concurrently, and a member gets two versions valid at the same instant; every as-of join then duplicates facts.
- **Duplicate current rows.**
  The same root cause seen from the "current" view; `WHERE is_current` joins fan out.
- **Gaps.**
  A version is closed without its successor being opened (a failed second statement in a two-statement load), so facts in the gap find no version and are dropped or sent to unknown.
- **Out-of-order loads.**
  Loading Tuesday's snapshot after Wednesday's closes Wednesday's version with Tuesday's values; backfills must be replayed in order or handled bitemporally.
- **Noise versions.**
  Hashing columns that change without business meaning (a `last_seen_at`, trailing whitespace, float formatting) creates a version per load and makes the dimension grow without information.

All five are cheap to detect with SQL, as Example 5 shows, and the checks belong in the pipeline as tests that fail the load.

## Worked examples

All examples run in one `duckdb` CLI (v2.0.1) session, in order.

### Example 1: a Type 2 dimension loaded from daily snapshots

```sql
CREATE SEQUENCE customer_key_seq START 1;
CREATE TABLE dim_customer (
  customer_key INTEGER PRIMARY KEY,
  customer_id  VARCHAR NOT NULL,
  city         VARCHAR,
  tier         VARCHAR,
  row_hash     VARCHAR NOT NULL,
  valid_from   TIMESTAMP NOT NULL,
  valid_to     TIMESTAMP NOT NULL,
  is_current   BOOLEAN NOT NULL
);
-- three full daily extracts from the CRM: C1 moves on day 2 and upgrades on day 3,
-- C3 appears on day 2, C2 disappears from the day 3 extract
CREATE TABLE source_snapshots AS SELECT * FROM (VALUES
  (TIMESTAMP '2026-03-01', 'C1', 'Pune',   'Silver'),
  (TIMESTAMP '2026-03-01', 'C2', 'Boston', 'Silver'),
  (TIMESTAMP '2026-03-02', 'C1', 'Mumbai', 'Silver'),
  (TIMESTAMP '2026-03-02', 'C2', 'Boston', 'Silver'),
  (TIMESTAMP '2026-03-02', 'C3', 'Lyon',   'Bronze'),
  (TIMESTAMP '2026-03-03', 'C1', 'Mumbai', 'Gold'),
  (TIMESTAMP '2026-03-03', 'C3', 'Lyon',   'Bronze')
) t(snapshot_ts, customer_id, city, tier);
```

The load for one batch stages the snapshot with a row hash, then runs the two-branch MERGE:

```sql
CREATE OR REPLACE TEMP TABLE stg AS
SELECT customer_id, city, tier, md5(concat_ws('|', coalesce(city, '<null>'), coalesce(tier, '<null>'))) AS row_hash, snapshot_ts AS load_ts
FROM source_snapshots WHERE snapshot_ts = getvariable('batch_ts');

MERGE INTO dim_customer d
USING (
  SELECT customer_id AS merge_key, * FROM stg
  UNION ALL
  SELECT NULL AS merge_key, s.*
  FROM stg s JOIN dim_customer c ON c.customer_id = s.customer_id AND c.is_current
  WHERE c.row_hash <> s.row_hash
) x
ON d.customer_id = x.merge_key AND d.is_current
WHEN MATCHED AND d.row_hash <> x.row_hash THEN
  UPDATE SET valid_to = x.load_ts, is_current = FALSE
WHEN NOT MATCHED THEN
  INSERT (customer_key, customer_id, city, tier, row_hash, valid_from, valid_to, is_current)
  VALUES (nextval('customer_key_seq'), x.customer_id, x.city, x.tier, x.row_hash,
          x.load_ts, TIMESTAMP '9999-12-31', TRUE);
```

The hash wraps each column in `coalesce` because `concat_ws` silently skips `NULL` arguments.
Without it, a member moving from city `NULL` and tier `Gold` to city `Gold` and tier `NULL` hashes to the same value (both inputs become the string `Gold`), and the change is never recorded.
A delimiter that can appear inside the values causes the same kind of collision; [Keys: Surrogate, Natural and Hash](14-Keys-Surrogate-Natural-and-Hash.md) shows that case.
Sequence values in a multi-row `MERGE` are assigned in no guaranteed order, so a rerun can number the new versions differently from the tables below (about 1 run in 12 on DuckDB v2.0.1 here); only uniqueness is guaranteed, which is exactly why a surrogate key must never carry meaning.

Run it three times, after `SET VARIABLE batch_ts = TIMESTAMP '2026-03-01';`, then `'2026-03-02'`, then `'2026-03-03'`:

```sql
SELECT customer_key, customer_id, city, tier, valid_from, valid_to, is_current
FROM dim_customer ORDER BY customer_id, valid_from;
```

| customer_key | customer_id | city | tier | valid_from | valid_to | is_current |
| ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | C1 | Pune | Silver | 2026-03-01 00:00:00 | 2026-03-02 00:00:00 | false |
| 6 | C1 | Mumbai | Silver | 2026-03-02 00:00:00 | 2026-03-03 00:00:00 | false |
| 9 | C1 | Mumbai | Gold | 2026-03-03 00:00:00 | 9999-12-31 00:00:00 | true |
| 2 | C2 | Boston | Silver | 2026-03-01 00:00:00 | 9999-12-31 00:00:00 | true |
| 5 | C3 | Lyon | Bronze | 2026-03-02 00:00:00 | 9999-12-31 00:00:00 | true |

C1 has three contiguous versions, each with its own surrogate key, and each `valid_to` equals the next `valid_from`.
The keys have gaps because `nextval` is evaluated for source rows that end up not inserting; surrogate keys only need to be unique, never dense.

### Example 2: idempotent rerun and hard deletes

Running the day 3 batch again changes nothing, because every staged hash now equals its current version:

```sql
SELECT COUNT(*) AS rows, COUNT(*) FILTER (WHERE is_current) AS current_rows FROM dim_customer;
```

| rows | current_rows |
| ---: | ---: |
| 5 | 3 |

C2 is absent from the day 3 extract.
Because the extract is a full snapshot, absence means deletion, and the current version is closed (the equivalent of dbt's `hard_deletes: invalidate`):

```sql
UPDATE dim_customer SET valid_to = getvariable('batch_ts'), is_current = FALSE
WHERE is_current AND customer_id NOT IN (SELECT customer_id FROM stg);

SELECT customer_key, customer_id, city, valid_from, valid_to, is_current
FROM dim_customer WHERE customer_id = 'C2';
```

| customer_key | customer_id | city | valid_from | valid_to | is_current |
| ---: | :--- | :--- | :--- | :--- | :--- |
| 2 | C2 | Boston | 2026-03-01 00:00:00 | 2026-03-03 00:00:00 | false |

Never apply this step to an incremental extract, where absence only means "unchanged"; for CDC sources, use the delete events instead.

### Example 3: as-of queries and the fact load

The dimension as of noon on 2 March:

```sql
SELECT customer_id, city, tier
FROM dim_customer
WHERE TIMESTAMP '2026-03-02 12:00' >= valid_from AND TIMESTAMP '2026-03-02 12:00' < valid_to
ORDER BY customer_id;
```

| customer_id | city | tier |
| :--- | :--- | :--- |
| C1 | Mumbai | Silver |
| C2 | Boston | Silver |
| C3 | Lyon | Bronze |

The fact load uses the same predicate with each event's own timestamp, so each fact gets the version valid when it happened:

```sql
CREATE TABLE sales AS SELECT * FROM (VALUES
  ('T1', 'C1', TIMESTAMP '2026-03-01 10:00', 100.00),
  ('T2', 'C1', TIMESTAMP '2026-03-02 15:00',  60.00),
  ('T3', 'C1', TIMESTAMP '2026-03-03 09:00',  40.00),
  ('T4', 'C2', TIMESTAMP '2026-03-02 11:00',  80.00)
) t(transaction_id, customer_id, event_ts, amount);

CREATE TABLE fact_sales AS
SELECT s.transaction_id, d.customer_key, s.event_ts, s.amount
FROM sales s JOIN dim_customer d
  ON d.customer_id = s.customer_id AND s.event_ts >= d.valid_from AND s.event_ts < d.valid_to;

SELECT f.transaction_id, f.customer_key, d.city, d.tier, f.amount
FROM fact_sales f JOIN dim_customer d USING (customer_key) ORDER BY f.transaction_id;
```

| transaction_id | customer_key | city | tier | amount |
| :--- | ---: | :--- | :--- | ---: |
| T1 | 1 | Pune | Silver | 100.00 |
| T2 | 6 | Mumbai | Silver | 60.00 |
| T3 | 9 | Mumbai | Gold | 40.00 |
| T4 | 2 | Boston | Silver | 80.00 |

After the load, report queries join on `customer_key` alone; the interval logic runs once per fact, not once per report.
In DuckDB, Snowflake and other engines with `ASOF JOIN`, the range join can be written as an as-of join on `valid_from`, but the explicit predicate is portable.

### Example 4: as was, as is and Type 6

```sql
WITH latest AS (
  SELECT customer_id, city FROM dim_customer
  QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY valid_from DESC) = 1
),
as_was AS (
  SELECT d.city, SUM(f.amount) AS revenue_as_was
  FROM fact_sales f JOIN dim_customer d USING (customer_key) GROUP BY ALL
),
as_is AS (
  SELECT l.city, SUM(f.amount) AS revenue_as_is
  FROM fact_sales f JOIN dim_customer d USING (customer_key) JOIN latest l USING (customer_id) GROUP BY ALL
)
SELECT city, COALESCE(revenue_as_was, 0) AS revenue_as_was, COALESCE(revenue_as_is, 0) AS revenue_as_is
FROM as_was FULL JOIN as_is USING (city) ORDER BY city;
```

| city | revenue_as_was | revenue_as_is |
| :--- | ---: | ---: |
| Boston | 80.00 | 80.00 |
| Mumbai | 100.00 | 200.00 |
| Pune | 100.00 | 0.00 |

Both columns are correct answers to different questions: "where were customers when they bought" versus "where are those customers now".
A Type 1 dimension can only produce the second column, which is why choosing Type 1 for an analysed attribute silently destroys the first.
Type 6 stores the latest value on every version (`current_city`), and Type 7 reaches the same result by joining the fact's durable `customer_id` to a current-row view; either way the `latest` CTE above becomes a column instead of a query.

### Example 5: integrity tests that catch broken history

```sql
CREATE MACRO scd2_violations() AS TABLE
SELECT 'overlapping versions' AS check_name, COUNT(*) AS violations
FROM dim_customer a JOIN dim_customer b
  ON a.customer_id = b.customer_id AND a.customer_key < b.customer_key
 AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to
UNION ALL
SELECT 'multiple current rows', COUNT(*)
FROM (SELECT customer_id FROM dim_customer WHERE is_current GROUP BY customer_id HAVING COUNT(*) > 1)
UNION ALL
SELECT 'non-contiguous versions', COUNT(*)
FROM (SELECT valid_to, LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS next_from
      FROM dim_customer)
WHERE next_from IS NOT NULL AND next_from <> valid_to
UNION ALL
SELECT 'empty or inverted intervals', COUNT(*) FROM dim_customer WHERE valid_from >= valid_to;

SELECT * FROM scd2_violations() ORDER BY check_name;
```

| check_name | violations |
| :--- | ---: |
| empty or inverted intervals | 0 |
| multiple current rows | 0 |
| non-contiguous versions | 0 |
| overlapping versions | 0 |

Now simulate the classic bug, an append-only load that inserts a new version without closing the old one:

```sql
INSERT INTO dim_customer VALUES
  (nextval('customer_key_seq'), 'C3', 'Paris', 'Bronze', md5('Paris|Bronze'),
   TIMESTAMP '2026-03-02 12:00', TIMESTAMP '9999-12-31', TRUE);

SELECT * FROM scd2_violations() ORDER BY check_name;
```

| check_name | violations |
| :--- | ---: |
| empty or inverted intervals | 0 |
| multiple current rows | 1 |
| non-contiguous versions | 1 |
| overlapping versions | 1 |

Three checks fire on one bad row; any fact for C3 after noon on 2 March would now join twice.
In dbt these become `unique` tests on `customer_key` and on `(customer_id, valid_from)`, plus a custom test for overlaps.

## Pitfalls

- Building the change-detection hash with `concat_ws` and no `coalesce`, so `NULL`s vanish from the input and some real changes produce an identical hash.
- Using closed intervals (`BETWEEN valid_from AND valid_to`) so boundary instants match two versions.
- Expiring and inserting in two separate statements without a transaction, leaving gaps or duplicates when the second fails.
- Treating absence from an incremental extract as a delete.
- Hashing volatile or formatting-sensitive columns, creating a new version on every load.
- Forgetting to normalise values before hashing (trim, case, NULL handling); `concat_ws` skips NULLs, so `('a', NULL)` and `(NULL, 'a')` hash the same unless NULLs are replaced with a marker first.
- Looking up the current row for facts in the fact load, which makes a Type 2 dimension behave like Type 1.
- Loading snapshots out of order during a backfill, which writes old values as the newest version.
- Running two loads of the same dimension concurrently.
- Choosing Type 1 for attributes the business analyses over time, which cannot be undone because the old values are gone.

## Interview questions

> [!question]- model-scd-type1-vs-type2 | What is the analytical difference between SCD Type 1 and Type 2?
> Type 1 overwrites, so all facts report under the latest value ("as is").
> Type 2 adds a version with a new surrogate key, so facts keep the value valid when they happened ("as was").

> [!question]- model-scd-merge-twice | Why does an SCD2 MERGE feed each changed source row twice?
> A change needs two actions, expire the current version and insert a new one, but one source row can drive only one action per target match.
> The copy with a NULL merge key never matches, so it inserts the new version, while the keyed copy expires the old one.

> [!question]- model-scd-half-open | Why use half-open validity intervals with a far-future sentinel?
> With `[valid_from, valid_to)` and contiguous versions, every instant belongs to exactly one version.
> A sentinel instead of NULL keeps the as-of predicate a simple range comparison.

> [!question]- model-scd-as-of-join | How do you load a fact so it references the right Type 2 version?
> Join on the natural key and `event_ts >= valid_from AND event_ts < valid_to`, and store the resulting surrogate key.
> Reports then join on the surrogate key only and always see the version valid at the event.

> [!question]- model-scd-integrity | Which tests should run after every SCD2 load?
> No overlapping intervals per natural key, at most one current row per natural key, contiguous versions and no empty intervals.
> Any violation makes as-of joins duplicate or drop facts.

> [!question]- model-scd-idempotent | What makes an SCD2 load idempotent?
> Change detection against the current version, by row hash or by column comparison, so rerunning a batch finds nothing changed and writes nothing.
> An append that inserts versions unconditionally creates duplicates on every retry.

> [!question]- model-scd-type6 | What problem does Type 6 solve?
> It lets one dimension answer both "as was" and "as is" by storing a current-value column, overwritten on every version, next to the historical value.
> The cost is that each change updates all historical rows of the member.

> [!question]- model-scd-hard-deletes | How should a Type 2 dimension handle a member that disappears from the source?
> From a full snapshot or a CDC delete event, close the current version, optionally adding a deleted flag or a deletion version.
> From an incremental extract, absence means unchanged, so do nothing.

> [!question]- model-scd-noise-versions | An SCD2 dimension grows by millions of rows a day with no real changes. Why?
> The change detection includes columns that change without business meaning, such as a last-seen timestamp, or compares unnormalised values.
> Restrict the hash to tracked attributes and normalise them before hashing.

> [!question]- model-scd-valid-from-choice | Should valid_from be the load time or the source change time?
> The source change time when the source maintains it reliably, because facts between the change and the load are then attributed correctly.
> Otherwise use load time and accept the lag; back-dated effective dates need a bitemporal design.

> [!question]- model-scd-null-safe-hash | Why must an SCD change-detection hash coalesce NULLs before concatenating?
> Because `concat_ws` drops `NULL` arguments, so different rows can produce the same input string.
> City `NULL` with tier `Gold` and city `Gold` with tier `NULL` both become `Gold`, hash identically, and the change is silently lost.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 5 - the SCD types introduced on the procurement case, with ch. 2 summarising Types 0 to 7.
- Kimball Group, [Dimensional Modeling Techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/) - one-paragraph definitions of each SCD type.
- dbt documentation, [Snapshots](https://docs.getdbt.com/docs/build/snapshots) - YAML snapshot configuration, strategies, `dbt_valid_to_current` and `hard_deletes` (v1.9 and later).
- DuckDB documentation, [MERGE INTO](https://duckdb.org/docs/stable/sql/statements/merge_into) - the statement used in the examples.
- [Temporal and Bitemporal Modeling](13-Temporal-and-Bitemporal-Modeling.md) - when one time axis is not enough.
