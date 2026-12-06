---
type: concept
track: [analytics, pipelines]
tier: core
status: solid
prereqs: [dbt-fundamentals, slowly-changing-dimensions]
est_hours: 2.5
aliases: [dbt incremental, is_incremental, microbatch, dbt snapshots, incremental strategy]
sources: [dbt documentation - Configure incremental models https://docs.getdbt.com/docs/build/incremental-models, dbt documentation - About incremental strategy https://docs.getdbt.com/docs/build/incremental-strategy, dbt documentation - Snowflake configurations https://docs.getdbt.com/reference/resource-configs/snowflake-configs, dbt documentation - Incremental microbatch (v1.9 and later) https://docs.getdbt.com/docs/build/incremental-microbatch, dbt documentation - Snapshots (YAML config v1.9 and later) https://docs.getdbt.com/docs/build/snapshots, Examples executed with dbt-core 1.12.8 and dbt-duckdb 1.11.1 on DuckDB and re-run on dbt 2.0.14 (checked 2026-12-06)]
---

# dbt Incremental Models and Snapshots

## TL;DR

- An incremental model processes only new or changed source rows on each run and merges them into the existing table; it trades build cost for correctness logic you now own.
- The filter inside `{% if is_incremental() %}` decides which rows are reprocessed, and the strategy (`append`, `merge`, `delete+insert`, `insert_overwrite`, `microbatch`) decides how they land.
- Late-arriving data is the main correctness risk: filtering on `event_time > max(event_time)` silently drops late rows, so reprocess a lookback window and dedupe with `unique_key`, or filter on load time.
- `microbatch` (dbt 1.9 and later) splits work into time batches by `event_time`, makes each batch an idempotent replace, retries failed batches, and backfills with `--event-time-start` and `--event-time-end`.
- Snapshots record Type 2 history of a mutable source: `timestamp` strategy when there is a trustworthy `updated_at`, `check` when there is not; since 1.9 they are configured in YAML and `hard_deletes` controls deletions.
- A full refresh rebuilds an incremental model from scratch; snapshots ignore it entirely because their history cannot be recomputed.

## Learning objectives

- Write incremental models with the append, merge, delete+insert, insert_overwrite and microbatch strategies, and pick one by platform and data shape.
- Handle late-arriving data with lookback windows and idempotent merges.
- Use snapshots to build SCD Type 2 history, including deletions.
- Run full refreshes and schema changes safely.

## Core concepts

### Why incremental exists, and what it costs

A `table` model recomputes everything on every run.
For a 5-billion-row event fact, that means scanning all history hourly to add one hour of data.
An incremental model instead runs its SELECT with an extra filter on incremental runs and writes the result into the existing table.
Build cost drops from proportional-to-history to proportional-to-new-data.

The cost is correctness responsibility.
A table model is correct by construction: it is a pure function of its inputs.
An incremental model's state is the accumulation of every past run, so a bug in the filter, a late row or a schema change can leave it permanently different from what a full rebuild would produce.
The test of a correct incremental model is that it converges to the same result as a full refresh.

### The anatomy of an incremental model

```sql
{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='merge') }}

select event_id, user_id, event_type, event_ts
from {{ source('raw', 'events') }}
{% if is_incremental() %}
where event_ts > (select max(event_ts) from {{ this }}) - interval '3 days'
{% endif %}
```

`is_incremental()` is true only when the target table already exists as a table, the model is configured as incremental, and `--full-refresh` was not passed.
`{{ this }}` is the model's own existing relation, so the filter reads the high-water mark from the target.
The SQL must be valid both with and without the filter, because the first run and every full refresh skip it.

```mermaid
flowchart TD
    A[dbt run] --> B{Target exists and no full refresh?}
    B -- no --> C[Run SELECT without filter, create table]
    B -- yes --> D[Run SELECT with incremental filter into temp relation]
    D --> E{Strategy}
    E -- append --> F[INSERT all temp rows]
    E -- merge --> G[MERGE on unique_key: update matches, insert rest]
    E -- delete+insert --> H[DELETE target rows whose key is in temp, then INSERT]
    E -- insert_overwrite --> I[Replace whole partitions present in temp]
    E -- microbatch --> J[One replace per time batch, batches independent]
```

### Strategies

| Strategy | Mechanism | Needs | Good for | Watch out |
| :--- | :--- | :--- | :--- | :--- |
| `append` | Insert every selected row | Nothing | Immutable events where reprocessing never happens | Any overlap creates duplicates; no late-data correction |
| `merge` | `MERGE` matching on `unique_key` | `unique_key` | Upserts of mutable entities and deduped events | Full scan of the target to find matches unless pruned with `incremental_predicates`; without `unique_key` it behaves like append |
| `delete+insert` | Delete target rows whose key appears in the new batch, then insert | `unique_key` | Platforms where `MERGE` is slow or absent, batch replacement by key | Two statements; duplicates in the source batch are inserted as duplicates |
| `insert_overwrite` | Replace entire partitions touched by the new rows; on Snowflake, replace the whole table | Partitioned target (BigQuery, Spark, Databricks, Athena) | Partitioned facts reprocessed by day | Every row of a touched partition must be in the new batch, or it is lost; on Snowflake an incremental filter wipes all prior history |
| `microbatch` | Split by `event_time` into batches; each batch replaces its time slice | `event_time`, `begin`, `batch_size` | Large time-series facts, backfills, late data | Upstream models need `event_time` configured, or each batch scans them fully |

Strategy support by adapter, from the dbt documentation (checked 2026-12-06):

| Adapter | append | merge | delete+insert | insert_overwrite | microbatch |
| :--- | :---: | :---: | :---: | :---: | :---: |
| dbt-snowflake | yes | yes | yes | whole table | yes |
| dbt-bigquery | no | yes | no | yes | yes |
| dbt-databricks | yes | yes | yes | yes | yes |
| dbt-redshift | yes | yes | yes | no | yes |
| dbt-postgres | yes | yes | yes | no | yes |
| dbt-spark | yes | yes | no | yes | yes |
| dbt-duckdb | yes | yes | yes | no | yes |

`unique_key` can be a list of columns (`['user_id', 'session_number']`); prefer a list to a concatenated string expression.
Key columns must never be NULL, because NULL never matches in a merge and each run inserts a duplicate.
On large targets, `incremental_predicates` adds a filter on the destination side of the merge, such as `DBT_INTERNAL_DEST.session_start > dateadd(day, -7, current_date)`, so the warehouse prunes the target instead of scanning it.

### Late-arriving data

Events arrive late for ordinary reasons: mobile clients batch offline events, CDC pipelines lag, upstream jobs rerun.
If the filter is `event_ts > max(event_ts)`, a row that arrives after the high-water mark has passed its timestamp is never selected.
No error, no warning: the row is simply missing until someone runs a full refresh.

Three fixes, in order of preference:

1. **Filter on load time, not event time.**
   If the source has a loader timestamp (`_loaded_at`, CDC commit time), filter on that: every row is new exactly once, however old its event time.
   Combine with `merge` on the natural key to absorb redelivered rows.
2. **Reprocess a lookback window.**
   Filter on `event_ts > max(event_ts) - interval 'N days'` and `merge` on `unique_key`, so rows inside the window are re-read and deduped.
   N is a business decision: the latency of your latest legitimate data, measured, plus margin.
   Rows later than N days are still lost, so pair it with a periodic full refresh or a reconciliation check.
3. **Use microbatch with `lookback`.**
   The framework reprocesses the last `lookback` batches (default 1) on each run.

The general theory of lateness, watermarks and reprocessing is in [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).

### Microbatch

Microbatch, available from dbt 1.9, inverts the usual incremental model: you write the SELECT for all time and dbt filters it.

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    event_time='event_date',
    batch_size='day',
    lookback=2,
    begin='2026-03-01'
) }}

select cast(event_ts as date) as event_date, event_type, count(*) as events
from {{ source('raw', 'events') }}
group by all
```

- `event_time` names the time column of this model; upstream sources and models that set their own `event_time` are filtered automatically to each batch's window.
- `batch_size` is `hour`, `day`, `month` or `year`; `begin` is the start of history for initial builds.
- Each batch is an idempotent replace of its time slice, implemented per adapter: `delete+insert` on Snowflake and Redshift, `insert_overwrite` on BigQuery and Spark, `replace_where` on Databricks, `merge` on Postgres.
- Failed batches can be rerun alone with `dbt retry`; `concurrent_batches` controls parallelism.
- Backfill a range with `dbt run --event-time-start ... --event-time-end ...`; both flags are required together, and all values are UTC.
- dbt recommends `full_refresh: false` on microbatch models and targeted backfills instead of `--full-refresh`.

The design is sound because a batch is a pure function of a time window, so rerunning it is always safe.
Its limit: the output must be partitionable by the same time column as the input; a model that needs all history per row (a customer's first order) is not a microbatch candidate.

### Schema changes in incremental models

The existing table has the old columns; the new SELECT may not.
`on_schema_change` decides what happens:

| Value | Behavior |
| :--- | :--- |
| `ignore` (default) | Documented as "new columns are not added, removed columns fail"; the exact failure depends on the adapter's insert statement |
| `fail` | Error whenever the schemas diverge |
| `append_new_columns` | Add new columns; never drop old ones |
| `sync_all_columns` | Add new and drop missing columns, including type changes |

None of these backfill new columns for rows outside the current batch.
Model contracts on incremental models require `append_new_columns` or `fail`.

### Full refresh

`dbt run --full-refresh --select model+` drops and rebuilds the model and every incremental descendant.
It is the convergence fix for missed late data and the only way to populate a new column across history.
It is also the most expensive command in the project, and on a source with retention limits (a raw table that keeps only 30 days) it destroys history the incremental model held.
Guard such models with `full_refresh: false`, which overrides the flag.

### Snapshots

A snapshot answers "what did this row look like on date X?" for a source that updates in place.
On each run dbt compares the current source with the snapshot table and closes changed rows by setting `dbt_valid_to`, inserting the new version with a fresh `dbt_valid_from`.
It produces Type 2 history; the design questions of SCD types belong to [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md).

```yaml
# snapshots/customers_snapshot.yml  (YAML snapshots: dbt 1.9 and later)
snapshots:
  - name: customers_snapshot
    relation: source('raw', 'customers')
    config:
      schema: snapshots
      unique_key: customer_id
      strategy: timestamp
      updated_at: updated_at
      hard_deletes: invalidate
```

| Strategy | Detects change by | Use when | Risk |
| :--- | :--- | :--- | :--- |
| `timestamp` | `updated_at` greater than the stored value | The source maintains a reliable update timestamp | A source that updates rows without bumping `updated_at` hides changes |
| `check` | Comparing `check_cols` (or `all`) with stored values | No trustworthy timestamp | Cost grows with columns compared; `all` treats any new column as a change |

Both strategies see only the state at run time, so two changes between runs collapse into one version.
If you need every intermediate change, snapshot the CDC log instead (see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md)).

Meta columns: `dbt_valid_from`, `dbt_valid_to` (NULL for current rows unless `dbt_valid_to_current` sets a sentinel such as `9999-12-31`), `dbt_scd_id` and `dbt_updated_at`; `hard_deletes: new_record` adds `dbt_is_deleted`.

| `hard_deletes` (1.9 and later) | Effect when a key disappears from the source |
| :--- | :--- |
| `ignore` (default) | Nothing; the last version stays current forever |
| `invalidate` | Close the current row by setting `dbt_valid_to` |
| `new_record` | Insert a new row flagged `dbt_is_deleted = true` |

Snapshot rules that follow from "history cannot be rebuilt":

- Snapshot sources or a light staging model, not marts: logic changes downstream should not rewrite history.
- Keep `unique_key` genuinely unique; test it on the source.
- Put snapshots in their own schema, and never drop them; they ignore `--full-refresh`.
- Since 1.9 `target_schema` is optional and snapshots follow `generate_schema_name`, so dev and prod snapshots no longer collide.

### dbt v1 and v2

dbt v2 (the Fusion engine, GA 2026-09-16) keeps the same configuration language for incremental models, microbatch and YAML snapshots; the strategies run as the adapter implements them.
The project behind this note's examples ran on dbt-core 1.12.8 and then, unchanged apart from one source property moved under `config:` (see [dbt Fundamentals](02-dbt-Fundamentals.md)), built successfully on dbt 2.0.14, including the merge models, the microbatch model and the snapshot.
On that first v2 build, with no `--event-time-start`, the microbatch model processed one daily batch per day from `begin` (2026-03-01) to the run date, 281 batches, which is the documented behaviour for an initial build and a reminder to set `begin` deliberately.
What v2 removes is tolerance for deprecated configuration, so migrate replaced settings first (for example `invalidate_hard_deletes`, replaced by `hard_deletes` in 1.9) and run `dbt parse --show-all-deprecations` on v1 to list what the project still uses.

## Worked examples

All output is real, from dbt-core 1.12.8 with dbt-duckdb 1.11.1.
The source is `raw.events` with an event timestamp and a loader timestamp.

### Example 1: a naive filter loses late data

Two incremental models share the same SELECT and `merge` on `event_id`.
`fct_events_naive` filters `event_ts > max(event_ts)`; `fct_events_lookback` subtracts a three-day lookback.

Run 1 loads three events (1 to 3, on March 1 to 3).
Before run 2 the loader delivers event 4 (March 4), a late event 5 whose timestamp is March 2 18:00, and a correction of event 2 from `view` to `add_to_cart`.

The compiled incremental SQL for the lookback model:

```sql
select event_id, user_id, event_type, event_ts
from "shop"."raw"."events"
where event_ts > (select max(event_ts) from "shop"."dev"."fct_events_lookback") - interval '3 days'
```

The statement dbt-duckdb then ran:

```sql
MERGE INTO "shop"."dev"."fct_events_lookback" AS DBT_INTERNAL_DEST
    USING "fct_events_lookback__dbt_tmp20261206032428821835" AS DBT_INTERNAL_SOURCE
    ON (DBT_INTERNAL_SOURCE.event_id = DBT_INTERNAL_DEST.event_id)
WHEN MATCHED THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME
```

Both runs succeeded, and the tables differ:

| model | event_id | user_id | event_type | event_ts |
| :--- | ---: | :--- | :--- | :--- |
| naive | 1 | u1 | view | 2026-03-01 10:00:00 |
| naive | 2 | u2 | view | 2026-03-02 11:00:00 |
| naive | 3 | u1 | purchase | 2026-03-03 12:00:00 |
| naive | 4 | u3 | view | 2026-03-04 09:00:00 |
| lookback | 1 | u1 | view | 2026-03-01 10:00:00 |
| lookback | 2 | u2 | add_to_cart | 2026-03-02 11:00:00 |
| lookback | 3 | u1 | purchase | 2026-03-03 12:00:00 |
| lookback | 4 | u3 | view | 2026-03-04 09:00:00 |
| lookback | 5 | u2 | purchase | 2026-03-02 18:00:00 |

The naive model missed the late purchase (event 5) and the correction to event 2, because both have timestamps below the March 3 high-water mark.
The lookback model re-read everything after February 28 12:00, inserted event 5, and the merge updated event 2 in place instead of duplicating it.
A purchase missing from a revenue fact is exactly the kind of error no one notices until finance reconciles.

### Example 2: full refresh converges

```text
$ dbt run -s fct_events_naive --full-refresh
1 of 1 OK created sql incremental model dev.fct_events_naive ................... [OK in 2.59s]
```

| event_id | event_type | event_ts |
| ---: | :--- | :--- |
| 1 | view | 2026-03-01 10:00:00 |
| 2 | add_to_cart | 2026-03-02 11:00:00 |
| 3 | purchase | 2026-03-03 12:00:00 |
| 4 | view | 2026-03-04 09:00:00 |
| 5 | purchase | 2026-03-02 18:00:00 |

After a rebuild the naive model matches the lookback model.
That equality is the property to test periodically on important incremental models: rebuild into a scratch schema and compare.

### Example 3: microbatch on DuckDB

With the microbatch model from the Core concepts section and a source that declares `event_time: event_ts`:

```text
$ dbt run -s fct_events_daily_mb --event-time-start 2026-03-01 --event-time-end 2026-03-05
1 of 1 START sql microbatch model dev.fct_events_daily_mb ...................... [RUN]
Batch 1 of 4 START batch 2026-03-01 of dev.fct_events_daily_mb ....................... [RUN]
Batch 1 of 4 OK created batch 2026-03-01 of dev.fct_events_daily_mb .................. [OK in 0.59s]
Batch 2 of 4 START batch 2026-03-02 of dev.fct_events_daily_mb ....................... [RUN]
Batch 3 of 4 START batch 2026-03-03 of dev.fct_events_daily_mb ....................... [RUN]
Batch 3 of 4 OK created batch 2026-03-03 of dev.fct_events_daily_mb .................. [OK in 0.07s]
Batch 2 of 4 OK created batch 2026-03-02 of dev.fct_events_daily_mb .................. [OK in 0.12s]
Batch 4 of 4 START batch 2026-03-04 of dev.fct_events_daily_mb ....................... [RUN]
Batch 4 of 4 OK created batch 2026-03-04 of dev.fct_events_daily_mb .................. [OK in 0.02s]
1 of 1 OK created sql microbatch model dev.fct_events_daily_mb ................. [SUCCESS in 0.83s]
```

The compiled SQL for the March 2 batch shows dbt wrapping the source in the batch window:

```sql
select
    cast(event_ts as date) as event_date,
    event_type,
    count(*) as events
from (select * from "shop"."raw"."events" where event_ts >= '2026-03-02 00:00:00+00:00' and event_ts < '2026-03-03 00:00:00+00:00')
group by all
```

| event_date | event_type | events |
| :--- | :--- | ---: |
| 2026-03-01 | view | 1 |
| 2026-03-02 | add_to_cart | 1 |
| 2026-03-02 | purchase | 1 |
| 2026-03-03 | purchase | 1 |
| 2026-03-04 | view | 1 |

The first batch ran alone and the middle batches ran in parallel, with the last batch run after them.
The model author never wrote a date filter; the late March 2 purchase lands in the March 2 batch whenever that batch is reprocessed.

### Example 4: adding a column to an incremental model

Add `event_type = 'purchase' as is_purchase` to the lookback model and load one more event.
With the default `on_schema_change` the run fails on dbt-duckdb, because its merge inserts by name:

```text
Runtime Error in model fct_events_lookback (models/events/fct_events_lookback.sql)
  Binder Error: Table "fct_events_lookback" does not have a column with name "is_purchase"
```

With `on_schema_change='append_new_columns'` and a one-day lookback (`--vars '{lookback_days: 1}'`):

| event_id | event_type | event_ts | is_purchase |
| ---: | :--- | :--- | :--- |
| 1 | view | 2026-03-01 10:00:00 | NULL |
| 2 | add_to_cart | 2026-03-02 11:00:00 | NULL |
| 3 | purchase | 2026-03-03 12:00:00 | true |
| 4 | view | 2026-03-04 09:00:00 | false |
| 5 | purchase | 2026-03-02 18:00:00 | NULL |
| 6 | purchase | 2026-03-05 10:00:00 | true |

Only rows inside the lookback window (after March 3 09:00) were re-merged and received a value; older rows are NULL.
A consumer computing "share of purchases" now gets a wrong answer without an error.
Populate history with a full refresh or a one-off backfill before anyone uses the new column.

### Example 5: a snapshot across a source change

Run 1 snapshots three customers.
Then the source changes: customer 2 is upgraded from silver to gold (with `updated_at` bumped to February 1), customer 3 is hard-deleted, and customer 4 is added.

```sql
select customer_id, tier, dbt_valid_from, dbt_valid_to
from dev_snapshots.customers_snapshot
order by customer_id, dbt_valid_from;
```

| customer_id | tier | dbt_valid_from | dbt_valid_to |
| ---: | :--- | :--- | :--- |
| 1 | gold | 2026-01-01 09:00:00 | NULL |
| 2 | silver | 2026-01-01 09:00:00 | 2026-02-01 09:00:00 |
| 2 | gold | 2026-02-01 09:00:00 | NULL |
| 3 | bronze | 2026-01-01 09:00:00 | 2026-12-06 03:26:46.246908 |
| 4 | silver | 2026-02-01 09:00:00 | NULL |

- Customer 2's history is split at the source's own `updated_at`, so the validity boundary reflects when the change happened, not when the snapshot ran.
- Customer 3 was closed by `hard_deletes: invalidate` at the snapshot run time, because a deletion carries no source timestamp.
- The schema is `dev_snapshots`, not `snapshots`: the default `generate_schema_name` prefixes the custom schema with the target schema, so a developer's snapshot does not overwrite production history.

A point-in-time join then reads `where dbt_valid_from <= :as_of and (dbt_valid_to > :as_of or dbt_valid_to is null)`.

## Pitfalls

- Filtering on event time with `>` max and no lookback, which silently drops late rows as Example 1 shows.
- Using `append` for data that can be redelivered, creating duplicates on every retry.
- NULLs in `unique_key` columns, which never match in a merge and duplicate on every run.
- `insert_overwrite` with a batch that contains only some rows of a partition, which deletes the rest of that partition.
- `insert_overwrite` on Snowflake, which is not partition-based: dbt-snowflake runs `INSERT OVERWRITE INTO`, truncating the whole table, so an incremental filter keeps only the latest batch.
- Microbatch models whose upstream models lack `event_time`, so every batch scans the full upstream table.
- Adding a column to an incremental model and trusting it before backfilling, as Example 4 shows.
- Running `--full-refresh` on a model whose source retains less history than the model, destroying data that cannot be reloaded.
- Snapshotting a mart, so a logic change downstream writes a fake "change" into history.
- Trusting `updated_at` from a source that updates rows without touching it; test it or use `check`.
- Running snapshots less often than the source changes and assuming the history is complete.

## Interview questions

> [!question]- ae-dbt-incr-correctness-property | What property should a correct incremental model have, and how do you test it?
> It should converge to the same result a full refresh would produce.
> Test it by periodically rebuilding into a scratch schema with `--full-refresh` and comparing row counts and checksums with production.

> [!question]- ae-dbt-incr-late-data | Why does `where event_ts > (select max(event_ts) from {{ this }})` lose data?
> A row that arrives after the high-water mark already passed its event time is never selected again.
> Filter on load time instead, or reprocess a lookback window and merge on a unique key.

> [!question]- ae-dbt-incr-merge-vs-delete-insert | When would you choose delete+insert over merge?
> When the platform's MERGE is slow or unavailable, or when you want to replace a whole batch of keys rather than update row by row.
> It needs a `unique_key` too, and duplicates inside the new batch are inserted as duplicates.

> [!question]- ae-dbt-incr-insert-overwrite-risk | What is the main risk of insert_overwrite?
> It replaces every partition touched by the new rows, so if the batch holds only part of a partition the rest of that partition is deleted.
> Always select complete partitions, typically whole days, on each run.

> [!question]- ae-dbt-incr-microbatch | What does microbatch change compared with a hand-written incremental filter?
> You write the query for all time and dbt filters inputs by `event_time` into independent batches, each an idempotent replace of its time slice.
> That gives automatic lookback, per-batch retries with `dbt retry`, and backfills with `--event-time-start` and `--event-time-end`.

> [!question]- ae-dbt-incr-schema-change | You add a column to a large incremental model with on_schema_change='append_new_columns'. What is wrong with the table afterwards?
> The column exists but is NULL for every row outside the batch that was reprocessed.
> Backfill it with a full refresh or a targeted update before anyone queries it.

> [!question]- ae-dbt-incr-snapshot-strategy | When do you use the check strategy instead of timestamp for a snapshot?
> When the source has no trustworthy `updated_at` column.
> Check compares listed columns on each run, which costs more and with `all` treats a newly added column as a change.

> [!question]- ae-dbt-incr-snapshot-hard-deletes | A customer is deleted in the source. What does a snapshot record?
> With the default `hard_deletes: ignore`, nothing: the last version stays current forever.
> With `invalidate` dbt closes the row by setting `dbt_valid_to`; with `new_record` it inserts a row flagged `dbt_is_deleted`.

> [!question]- ae-dbt-incr-snapshot-full-refresh | Why do snapshots ignore --full-refresh?
> Their history is observations taken over time, and the source no longer holds the old versions, so it cannot be recomputed.
> That is also why snapshots live in their own schema and should snapshot sources, not derived models.

> [!question]- ae-dbt-incr-unique-key-null | An incremental merge model gains duplicate rows on every run. What is the most likely cause?
> A `unique_key` column is NULL for some rows, and NULL never matches in a merge, so those rows are inserted again each run.
> Coalesce the key or build a non-null surrogate key, and add `not_null` and `unique` tests on it.

## Further reading

- dbt documentation, [Configure incremental models](https://docs.getdbt.com/docs/build/incremental-models) - `is_incremental`, `unique_key`, `on_schema_change`.
- dbt documentation, [About incremental strategy](https://docs.getdbt.com/docs/build/incremental-strategy) - the per-adapter strategy matrix and `incremental_predicates`.
- dbt documentation, [Incremental microbatch](https://docs.getdbt.com/docs/build/incremental-microbatch) - configs, backfills and retries.
- dbt documentation, [Snapshots](https://docs.getdbt.com/docs/build/snapshots) - YAML configuration, strategies and `hard_deletes`.
- [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) - SCD types and point-in-time queries.
- [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md) - the SQL that incremental strategies generate.
- [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) - planning large reprocessing runs.
