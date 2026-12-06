---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [ingestion-patterns]
est_hours: 1.5
aliases: [ELT tools, Fivetran, Airbyte, Meltano, Singer, dlt, Data connectors]
sources: [Fivetran documentation - Usage-based pricing https://fivetran.com/docs/usage-based-pricing, Fivetran documentation - Schema change settings https://fivetran.com/docs/using-fivetran/features/data-blocking-column-hashing/config, Fivetran press release - Fivetran and dbt Labs complete merger (2026-06-01), Airbyte documentation - Airbyte Protocol https://docs.airbyte.com/platform/understanding-airbyte/airbyte-protocol, Airbyte documentation - Sync modes https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes, Singer specification https://hub.meltano.com/singer/spec/, dlt documentation - Incremental loading https://dlthub.com/docs/general-usage/incremental-loading, Examples executed on DuckDB v2.0.1 and dlt 1.33.0]
---

# Managed ELT and Connector Frameworks

## TL;DR

- Connectors to SaaS APIs and operational databases are undifferentiated work with a long maintenance tail: auth changes, API deprecations, schema drift and rate limits; buying or reusing them frees engineers for modeling and quality.
- Fivetran is a fully managed service priced on monthly active rows (MAR); Airbyte is an open-source and cloud platform built on a connector protocol; Meltano orchestrates Singer taps and targets; dlt is a Python library you embed in your own code.
- All of them implement the same contract: extract with a persisted cursor, emit records and state, and load with append, overwrite or merge semantics, so the reliability questions from the rest of this section still apply.
- Usage-based pricing punishes noisy sources: a column that changes on every login can multiply billed rows without adding analytical value.
- Build a custom connector when the source is internal, high-volume, latency-critical or poorly served by the catalog, and build it on a framework so state, retries and schema handling are not reinvented.

## Learning objectives

- Compare Fivetran, Airbyte, Meltano and Singer, and dlt on operating model, extensibility and cost model.
- Evaluate connector reliability, schema drift handling and cost.
- Decide when to build a custom connector.
- Operate managed connectors in production.

## Core concepts

### Why connector frameworks exist

A single SaaS connector looks like a weekend of work: authenticate, page through an endpoint, write JSON.
Then the vendor rotates its auth scheme, deprecates an API version, adds a nested object, changes a rate limit and starts returning a `200` with an error body.
Multiply by the 30 to 100 sources a mid-size company uses, and connector maintenance becomes a team's full-time job that produces no differentiated value.
Connector frameworks amortize that work across many customers or contributors and give you a uniform way to run, monitor and pay for ingestion.
What they cannot remove is the semantics of the source: an API with no change cursor still forces full re-reads, and a database with no log access still forces query-based extraction.

### The shared contract

Nearly every framework uses the same three-part model that the Singer specification popularized:

```mermaid
flowchart LR
    S[Source connector: tap] -->|SCHEMA, RECORD, STATE messages| D[Destination connector: target]
    D -->|confirms STATE after commit| R[(State store)]
    R -->|cursor for next run| S
    D --> W[(Warehouse or lake tables)]
```

- **Singer** defines JSON messages on stdout: `SCHEMA` describes a stream, `RECORD` carries a row, `STATE` records progress.
  A tap writes them, a target reads them from stdin, and targets pass `STATE` on only after the records before it are processed.
- **Airbyte** extends the idea into the Airbyte Protocol with message types `RECORD`, `STATE`, `LOG`, `SPEC`, `CONNECTION_STATUS`, `CATALOG` and `TRACE`, and actor commands `spec`, `check`, `discover`, `read` and `write`.
  The platform resumes a source only from a state the destination confirmed, the same "commit data, then position" rule as everywhere else in this section.
- **dlt** puts the contract inside a Python library: resources yield records, `dlt.sources.incremental` keeps the cursor in pipeline state, and the pipeline normalizes, infers a schema and loads.

Because the model is shared, the evaluation questions are shared too: where is state stored, is it confirmed only after a durable write, what are the write semantics, and what happens on schema change.

### The landscape

| Tool | Operating model | Extend it with | Cost model | Best fit |
| :--- | :--- | :--- | :--- | :--- |
| Fivetran | Fully managed SaaS | Connector SDK for custom sources | Monthly active rows per connection, plus transformations | Teams that want zero connector operations and can afford usage pricing |
| Airbyte | Open-source platform you host, or Airbyte Cloud | Connector Builder and CDKs | Self-hosted infrastructure cost, or cloud pricing | Teams that need many connectors with control over hosting and code |
| Meltano with Singer | Open-source CLI and project (`meltano.yml`) that runs taps and targets | Write or fork a Singer tap | Your own infrastructure | Engineering-heavy teams that want everything as code |
| dlt | Python library embedded in your code or orchestrator | Plain Python generators | Your own compute | Custom and internal sources, notebooks to production, teams already in Python |

Two market facts shape choices as of December 2026.
Fivetran's usage-based pricing was updated on 2025-03-01 (contracts signed earlier move on renewal).
Fivetran and dbt Labs completed their merger on 2026-06-01, so ingestion and transformation from that vendor are converging; evaluate lock-in across both layers, not just one.

### How managed connectors handle the hard parts

**Sync modes.**
Airbyte names its modes explicitly: Full Refresh Overwrite, Full Refresh Append, Full Refresh Overwrite + Deduped, Incremental Append, and Incremental Append + Deduped.
They map directly onto the load strategies in [Full and Incremental Loads](02-Full-and-Incremental-Loads.md): overwrite is a full reload, incremental append needs downstream deduplication, deduped modes are upserts on the primary key.
dlt's equivalents are `write_disposition` values `append`, `replace` and `merge`, with merge strategies including `delete-insert`, `upsert` and `scd2`.

**Database sources.**
Most tools offer both cursor-based extraction and log-based CDC for PostgreSQL, MySQL and SQL Server.
Prefer CDC where the database allows it, for the reasons in [Change Data Capture](03-Change-Data-Capture.md), and remember that a managed CDC connector still holds a replication slot on your database; its outage is your WAL growth.

**Schema drift.**
Managed tools add new columns automatically by default and differ in what they do with removed columns and type changes (typically keep the old column, or widen the type).
Fivetran lets you choose per connection whether new schemas, tables and columns flow through ("Allow all"), only new columns on existing tables flow ("Allow columns"), or nothing new flows until approved ("Block all").
dlt exposes schema contracts per table and column, so a pipeline can evolve freely in development and freeze in production.
Whatever the tool, put a contract check between raw connector tables and modeled tables, because "the connector added a column" is not the same as "the model is correct", see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).

**History.**
Some managed tools can keep a history of every row version in the destination (Fivetran calls it history mode), which gives you SCD2-style history without writing snapshot logic.
It is convenient, but billed rows and storage grow with change volume, and the history is only as granular as the sync frequency unless the source is CDC.

### Cost models and why noisy columns matter

Fivetran's documentation defines MAR as "the number of distinct rows synced from the source system to your destination system in a given calendar month", counted once per month per primary key however many times the row changes, and counted separately per connection, table and destination.
Distinct-rows pricing is benign for tables that change a little, and painful for tables where a technical column changes constantly: a `last_seen_at` heartbeat, a `version` counter touched by an ORM on every read, or a full re-sync after a schema change.
Example 1 quantifies it.
The levers are to exclude noisy columns or tables at the connector, to move very high-churn tables to self-managed CDC, and to watch MAR per table, not per account.

### Build versus buy

| Signal | Lean towards a managed connector | Lean towards building |
| :--- | :--- | :--- |
| Source type | Popular SaaS app with a maintained catalog connector | Internal service, bespoke partner feed, niche API |
| Volume and churn | Low to moderate MAR | Very high churn where usage pricing dominates |
| Latency | Minutes to hours | Seconds; event or CDC streaming you already run |
| Correctness needs | Standard objects, standard sync modes | Custom reconciliation, unusual deletes, regulatory lineage |
| Team | Few engineers, many sources | Strong platform team, a few critical sources |

"Building" should still mean building on a framework: a dlt pipeline, an Airbyte connector made with its builder, or a Singer tap, so cursor state, retries, schema handling and observability come from tested code.
A bespoke script that re-implements checkpointing is how teams end up rediscovering every pitfall in [API Extraction Pipelines](05-API-Extraction-Pipelines.md).

### Operating connectors in production

- **Ownership.**
  Every connection needs an owner who receives its alerts and approves its schema changes.
- **Freshness monitoring outside the tool.**
  Check `max(_loaded_at)` or the newest source timestamp in the destination table against an SLO; the tool's own "sync succeeded" status does not prove new data arrived, see [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md).
- **Reconciliation.**
  Periodically compare row counts or key sets with the source for critical tables; managed connectors also miss deletes when the source API does not expose them.
- **Orchestration.**
  Trigger connector syncs from the orchestrator (most tools have an API and an Airflow or Dagster integration) so transformations run after the data they depend on, not on a parallel cron.
- **Change control.**
  Treat connection configuration, selected tables and columns, and sync frequency as code where the tool allows it (Terraform providers or configuration files), because a click in a UI can double the bill or drop a column.
- **Cost guardrails.**
  Budget alerts per connection, and a review before any full re-sync of a large table.

## Worked examples

### Example 1: what a heartbeat column does to monthly active rows

Thirty days of changes on a 200,000-row accounts table: business columns change on about 1% of rows per day, while a `last_seen_at` column touched by the application changes on about 30% of rows per day.
The query counts row changes and distinct rows changed, which is how MAR-style pricing counts.
It ran on DuckDB v2.0.1.

```sql
CREATE TABLE changes AS
SELECT d AS day, k AS account_id, 'business columns' AS kind
FROM range(30) t(d), range(200000) s(k) WHERE (k * 31 + d * 17) % 100 = 0
UNION ALL
SELECT d, k, 'last_seen_at heartbeat'
FROM range(30) t(d), range(200000) s(k) WHERE (k * 7 + d * 13) % 10 < 3;

SELECT coalesce(kind, 'all columns synced') AS change_source,
       count(*) AS row_changes,
       count(DISTINCT account_id) AS distinct_rows_changed
FROM changes GROUP BY ROLLUP (kind) ORDER BY grouping(kind), kind;
```

| change_source | row_changes | distinct_rows_changed |
| :--- | ---: | ---: |
| business columns | 60000 | 60000 |
| last_seen_at heartbeat | 1800000 | 200000 |
| all columns synced | 1860000 | 200000 |

If the connector syncs every column, every account is active every month: 200,000 billed rows instead of 60,000, a factor of 3.3, for a column no report uses.
Excluding `last_seen_at` at the connector (or moving the table to log-based CDC with column filtering you control) brings it back to the business change rate.
The same arithmetic explains why a full re-sync after a schema change can produce a one-month spike.

### Example 2: an incremental merge pipeline with dlt

dlt 1.33.0 loading into a local DuckDB file, run with `uv run --with "dlt[duckdb]"`.
The resource declares a primary key, a merge disposition and an incremental cursor on `updated_at`.

```python
import dlt

SOURCE = [
    {"id": 1, "status": "placed", "updated_at": "2026-03-01T10:00:00Z"},
    {"id": 2, "status": "placed", "updated_at": "2026-03-01T10:05:00Z"},
]

@dlt.resource(primary_key="id", write_disposition="merge")
def orders(updated_at=dlt.sources.incremental("updated_at", initial_value="1970-01-01T00:00:00Z")):
    # a real source would pass updated_at.last_value to the API as a filter
    yield [r for r in SOURCE if r["updated_at"] >= updated_at.last_value]

pipeline = dlt.pipeline(pipeline_name="orders_demo", destination="duckdb", dataset_name="raw_crm",
                        pipelines_dir=".dlt_pipelines")
pipeline.run(orders())                       # run 1

SOURCE[0] = {"id": 1, "status": "shipped", "updated_at": "2026-03-01T11:00:00Z"}
SOURCE.append({"id": 3, "status": "placed", "updated_at": "2026-03-01T11:30:00Z", "coupon": "SPRING"})
pipeline.run(orders())                       # run 2
```

```text
run 1 loaded rows: 2
run 2 loaded rows: 2
[(1, 'shipped', None), (2, 'placed', None), (3, 'placed', 'SPRING')]
['id', 'status', 'updated_at', '_dlt_load_id', '_dlt_id', 'coupon']
stored cursor: 2026-03-01T11:30:00Z
```

Three behaviors from this section show up.
The second run's `>=` filter re-yielded order 2 at the boundary (10:05), and dlt's incremental deduplicated it, so only orders 1 and 3 were loaded.
The merge updated order 1 in place rather than appending a second row.
The new `coupon` field became a new column automatically, which is convenient in development and exactly the behavior a production schema contract should gate.

## Pitfalls

- Choosing a tool by connector count instead of checking the specific connectors you need for delete handling, sync modes and API coverage.
- Treating "sync succeeded" as "data is fresh and complete" without independent freshness and reconciliation checks.
- Letting every new column flow into production models unreviewed.
- Syncing every column of high-churn tables under usage-based pricing.
- Triggering full re-syncs of large tables casually, then discovering the cost on the invoice.
- A managed CDC connector whose replication slot nobody on the data team monitors.
- Writing bespoke extraction scripts for internal sources when a framework would provide state, retries and schema handling.
- Running connector syncs and transformations on independent schedules, so models read half-synced data.

## Interview questions

> [!question]- ingest-elt-contract | What contract do Singer, Airbyte and dlt share?
> A source emits records plus state describing its progress, and a destination loads records and confirms state only after they are durably written.
> The next run resumes from the confirmed state, which makes syncs at-least-once and resumable.

> [!question]- ingest-elt-mar | Why can one heartbeat column multiply a MAR-priced bill?
> MAR counts each distinct row changed in a month once.
> A column like `last_seen_at` touches most rows every month, so nearly every row becomes billable even when no business column changed.

> [!question]- ingest-elt-build-buy | When would you build a custom connector instead of buying one?
> For internal or niche sources the catalog serves poorly, very high-churn tables where usage pricing dominates, latency needs beyond scheduled syncs, or unusual correctness requirements.
> Build on a framework so state, retries and schema handling are not reinvented.

> [!question]- ingest-elt-sync-modes | Map Airbyte's sync modes to load strategies.
> Full Refresh Overwrite is a full reload, Full Refresh Append and Incremental Append are appends that need downstream deduplication, and the Deduped modes are upserts on the primary key.

> [!question]- ingest-elt-schema-drift | A managed connector adds new source columns automatically. Why is that not enough?
> Schema propagation keeps raw tables loading, but models, tests and consumers still assume the old contract.
> Gate raw-to-modeled promotion with contract checks and review, or block new columns in production until approved.

> [!question]- ingest-elt-monitoring | How do you monitor a managed connector beyond its own status page?
> Check destination freshness against an SLO, reconcile counts or keys with the source for critical tables, watch billed rows per table, and orchestrate downstream models from sync completion.

> [!question]- ingest-elt-dlt-boundary | Why did the second dlt run in the example load only two rows even though three matched the filter?
> The `>=` cursor re-read the boundary row with the previous maximum timestamp, and dlt's incremental deduplicated it against the last run.
> The inclusive start avoids missing ties, and deduplication keeps it from producing duplicates.

## Further reading

- Fivetran documentation, [Usage-based pricing](https://fivetran.com/docs/usage-based-pricing) - how MAR is counted.
- Airbyte documentation, [Airbyte Protocol](https://docs.airbyte.com/platform/understanding-airbyte/airbyte-protocol) and [Sync modes](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes).
- [Singer specification](https://hub.meltano.com/singer/spec/) - the tap and target message contract.
- dlt documentation, [Incremental loading](https://dlthub.com/docs/general-usage/incremental-loading) - write dispositions, merge strategies and cursors.
- [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md) - where managed ELT sits in the wider stack.
- [Data Engineering Tools Landscape](../19-Resources/09-Data-Engineering-Tools-Landscape.md) - a broader map of ingestion tools.
