---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [data-observability]
est_hours: 2
aliases: [Data lineage, Column-level lineage, OpenLineage, Marquez, Impact analysis]
sources: [OpenLineage specification core schema 2-0-2 https://openlineage.io/spec/2-0-2/OpenLineage.json, OpenLineage ColumnLineageDatasetFacet 1-2-0 https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet, OpenLineage repository releases (1.55.0 October 2026) https://github.com/OpenLineage/OpenLineage, Marquez repository https://github.com/MarquezProject/marquez, sqlglot documentation - lineage https://sqlglot.com/sqlglot/lineage.html, Examples executed with sqlglot 30.38.0 and duckdb 2.0.1 and jsonschema 4.26.0]
---

# Data Lineage and OpenLineage

## TL;DR

- Lineage is the graph of which datasets and columns were derived from which, by which job and run; it answers "what breaks if I change this" (impact analysis) and "where did this bad number come from" (root-cause analysis).
- Table-level lineage is cheap and usually enough for alert routing; column-level lineage is needed for PII propagation, precise impact of a column change and trustworthy root cause, and is much harder to get right.
- Lineage comes from two places: static analysis of code (parsing SQL), which is complete but can be wrong about what actually ran, and runtime events emitted by the engine as jobs run, which reflect reality but only cover instrumented systems.
- OpenLineage is the open standard for runtime lineage events: a `RunEvent` with `eventType` (`START`, `RUNNING`, `COMPLETE`, `ABORT`, `FAIL`, `OTHER`), a `run`, a `job`, `inputs` and `outputs`, extended by typed facets such as schema and column lineage.
- Marquez is the reference metadata server that stores OpenLineage events and serves the lineage graph; catalogs and observability tools consume the same events.

## Learning objectives

- Distinguish table-level and column-level lineage and say when each is needed.
- Explain the OpenLineage object model and the role of Marquez.
- Derive lineage from SQL parsing and from runtime events, and compare the two.
- Use lineage for impact analysis and root-cause analysis.

## Core concepts

### Why lineage exists

A modern warehouse holds thousands of tables built by hundreds of jobs across several tools.
Two questions come up every week and are impossible to answer reliably by reading code:

- **Impact analysis (downstream).**
  "If the checkout team drops `amount_cents`, or if I change how `stg_orders.amount` is computed, which models, dashboards and ML features change?"
- **Root-cause analysis (upstream).**
  "The country revenue KPI is wrong this morning; which upstream table or job introduced the error?"

Lineage records the dependency graph so both questions become graph traversals.
It also drives governance tasks: propagating a PII tag from a source column to every column derived from it, proving to an auditor how a reported number was produced, and finding unused tables to delete.

### Table-level versus column-level lineage

| | Table-level | Column-level |
| :--- | :--- | :--- |
| Edge | dataset A was read by the job that wrote dataset B | column A.x contributed to column B.y |
| Typical source | query logs, orchestrator task definitions, job instrumentation | SQL parsing, engine query plans |
| Good for | alert routing, blast radius, job scheduling, ownership | PII propagation, precise change impact, metric certification |
| Failure mode | over-approximates: a table depends on a column it never reads | hard to compute through UDFs, `SELECT *`, dynamic SQL and Python |
| Cost | low | high: needs a full SQL parser with schema knowledge |

Column-level lineage has two kinds of edge, and the OpenLineage column-lineage facet names them:

- **Direct**: the output value is derived from the input value (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`).
- **Indirect**: the input influences the output without being its source (`JOIN`, `GROUP_BY`, `FILTER`, `SORT`, `WINDOW`, `CONDITIONAL`).

Indirect edges matter more than they look: a bug in a join key or a filter column changes every output number while no direct edge connects them.

### Static and runtime lineage

```mermaid
flowchart LR
    subgraph Static[Static analysis]
        CODE[SQL in repo, dbt manifest] --> PARSE[SQL parser with schema]
        PARSE --> SG[Design-time lineage]
    end
    subgraph Runtime[Runtime events]
        AF[Airflow task] --> EV[OpenLineage RunEvent]
        SP[Spark job] --> EV
        DBT[dbt run] --> EV
        EV --> BK[Lineage backend such as Marquez]
    end
    SG --> G[(Lineage graph)]
    BK --> G
    G --> IA[Impact analysis]
    G --> RCA[Root-cause analysis]
    G --> CAT[Catalog and governance]
```

- **Static (parse the code).**
  A SQL parser resolves each output column back to input columns, given the schemas of the inputs.
  It covers every model, including ones that have not run, so it works for impact analysis on a pull request.
  It is wrong when the code that ran differs from the code in the repository, and it struggles with dynamic SQL, `SELECT *` without schema, UDFs and non-SQL transformations.
- **Runtime (instrument the engine).**
  Integrations hook into the scheduler or engine (Airflow's OpenLineage provider, the Spark listener, a dbt wrapper) and emit an event per run with the actual inputs and outputs.
  The graph reflects what really happened, including run ids that tie data to a specific execution, but anything not instrumented is a gap, and the event is only as precise as the integration's extraction.
- **Query-log mining** is a third, warehouse-specific source: parse the query history the warehouse already records, which catches ad hoc and BI queries that no pipeline instruments.

Mature platforms combine sources and reconcile disagreements, because each one has blind spots.

### The OpenLineage object model

OpenLineage is an LF AI and Data Foundation project that defines a JSON event format for lineage, so that every producer (schedulers, engines) and consumer (Marquez, catalogs, observability tools) speaks one protocol instead of N-by-M integrations.
The core schema (`https://openlineage.io/spec/2-0-2/OpenLineage.json` at the time of writing; client releases are at 1.55.0 as of October 2026) defines:

| Object | Identity | Meaning |
| :--- | :--- | :--- |
| Job | `namespace` plus `name` | a recurring process, such as an Airflow task or a dbt model |
| Run | `runId` (UUID) | one execution of a job |
| Dataset | `namespace` plus `name` | a table, file or topic, named consistently across producers (for example `postgres://host:5432` plus `db.schema.table`) |
| Facet | key under `facets` | an extensible, separately versioned piece of metadata attached to a run, job or dataset |

A `RunEvent` adds `eventType`, `eventTime`, `producer`, `schemaURL`, `inputs` and `outputs`.
The spec requires one `START` and one terminal event (`COMPLETE`, `ABORT` or `FAIL`) per run, with optional `RUNNING` and `OTHER` events in between.
Facets carry the detail: `schema` and `columnLineage` on datasets, `sql` and `sourceCodeLocation` on jobs, `nominalTime`, `parent` and `errorMessage` on runs, and data quality metrics and output statistics on inputs and outputs.
Because facets are versioned independently, producers can add metadata without breaking consumers, and custom facets are allowed.

```mermaid
sequenceDiagram
    participant S as Scheduler or engine
    participant B as Lineage backend
    S->>B: RunEvent START (run, job, inputs)
    S->>B: RunEvent RUNNING (optional progress facets)
    S->>B: RunEvent COMPLETE (outputs with schema, columnLineage, outputStatistics)
    B->>B: Upsert job, run, dataset versions and edges
```

### Marquez

Marquez is an open-source metadata service, now a graduated LF AI and Data project, that is the reference implementation of an OpenLineage backend.
It receives events over HTTP, stores jobs, runs, datasets and their versions (in PostgreSQL), and serves a lineage API and UI.
Its value is the versioned history: each run links to the exact dataset versions it read and wrote, so you can ask which run produced a bad partition and which runs consumed it.
Marquez's last tagged release is 0.50.0 (October 2024), so many teams send OpenLineage events to a catalog or observability product instead; the protocol is the durable part, the backend is replaceable.

### Using lineage for impact and root cause

- **Impact analysis** walks downstream from a changed column or table and lists affected assets with their owners and criticality; in CI it can comment on a pull request with the dashboards a change touches.
- **Root-cause analysis** walks upstream from a bad asset to the first ancestor that shows the same anomaly, combining lineage with the observability signals from [Data Observability](05-Data-Observability.md).
- **Incident blast radius** walks downstream from the root cause with run-level lineage to list exactly which partitions consumed the bad data and need backfilling, which feeds [SLAs, SLOs and Data Incident Management](08-SLAs-SLOs-and-Data-Incident-Management.md).
- **Governance** propagates classifications such as PII along column edges, a topic owned by [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md).

Lineage graphs are recursive structures, and impact queries are recursive traversals; [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) covers the SQL technique.

## Worked examples

### Example 1: lineage from SQL with sqlglot

The models are a staging layer and one fact table (sqlglot 30.38.0, run with `uv run --with sqlglot python lineage.py`):

```python
import sqlglot
from sqlglot import exp
from sqlglot.lineage import lineage

models = {
    "stg_orders": "SELECT id AS order_id, customer_id, amount_cents / 100.0 AS amount, status, created_at FROM raw.orders",
    "stg_customers": "SELECT id AS customer_id, country, email FROM raw.customers",
    "fct_revenue": """
        SELECT c.country,
               CAST(o.created_at AS DATE) AS day,
               SUM(CASE WHEN o.status = 'refunded' THEN -o.amount ELSE o.amount END) AS net_revenue
        FROM stg_orders o
        JOIN stg_customers c ON o.customer_id = c.customer_id
        WHERE o.status <> 'cancelled'
        GROUP BY 1, 2""",
}

for name, sql in models.items():
    tables = sorted({".".join(p for p in (t.db, t.name) if p) for t in sqlglot.parse_one(sql).find_all(exp.Table)})
    print(f"{name:14s} <- {tables}")

schema = {
    "stg_orders": {"order_id": "int", "customer_id": "int", "amount": "double", "status": "text", "created_at": "timestamp"},
    "stg_customers": {"customer_id": "int", "country": "text", "email": "text"},
}
for column in ("net_revenue", "country"):
    node = lineage(column, models["fct_revenue"], schema=schema)
    leaves = sorted({n.name for n in node.walk() if not n.downstream})
    print(f"fct_revenue.{column} <- {leaves}")
```

```text
stg_orders     <- ['raw.orders']
stg_customers  <- ['raw.customers']
fct_revenue    <- ['stg_customers', 'stg_orders']
fct_revenue.net_revenue <- ['o.amount', 'o.status']
fct_revenue.country <- ['c.country']
```

The table-level result is exactly right.
The column-level result finds the direct sources of `net_revenue`, including `status` because it appears inside the `CASE`, but it does not report the join key `customer_id` or the `WHERE status <> 'cancelled'` filter, which also change every revenue number.
That is the indirect-lineage gap: a parser that only follows projections understates the impact of join and filter columns.

### Example 2: impact and root-cause queries over a lineage table

The next script turns sqlglot output for four models (adding `rpt_country_kpis`, which sums `net_revenue` by country) into an edge table in DuckDB and traverses it with recursive CTEs (sqlglot 30.38.0, duckdb 2.0.1):

```python
import duckdb
import sqlglot
from sqlglot import exp
from sqlglot.lineage import lineage

models = {
    # stg_orders, stg_customers and fct_revenue exactly as in Example 1, plus:
    "rpt_country_kpis": "SELECT country, SUM(net_revenue) AS revenue_30d FROM fct_revenue GROUP BY country",
}

edges = []  # (source_table, source_column, target_table, target_column)
for target, sql in models.items():
    tree = sqlglot.parse_one(sql)
    alias_to_table = {t.alias_or_name: ".".join(p for p in (t.db, t.name) if p) for t in tree.find_all(exp.Table)}
    for out_col in tree.named_selects:
        for leaf in lineage(out_col, sql, schema=None).walk():
            if leaf.downstream:
                continue
            alias, _, col = leaf.name.rpartition(".")
            edges.append((alias_to_table.get(alias, alias), col, target, out_col))

con = duckdb.connect()
con.execute("CREATE TABLE column_lineage(src_table VARCHAR, src_col VARCHAR, dst_table VARCHAR, dst_col VARCHAR)")
con.executemany("INSERT INTO column_lineage VALUES (?, ?, ?, ?)", sorted(set(edges)))
```

Impact analysis: everything downstream of the source column the checkout team wants to drop.

```sql
WITH RECURSIVE downstream(tbl, col, depth, path) AS (
    SELECT 'raw.orders', 'amount_cents', 0, 'raw.orders.amount_cents'
    UNION ALL
    SELECT e.dst_table, e.dst_col, d.depth + 1, d.path || ' -> ' || e.dst_table || '.' || e.dst_col
    FROM downstream d
    JOIN column_lineage e ON e.src_table = d.tbl AND e.src_col = d.col
)
SELECT depth, tbl || '.' || col AS affected_column, path
FROM downstream WHERE depth > 0
ORDER BY depth, affected_column;
```

```text
14 column edges
1 stg_orders.amount | raw.orders.amount_cents -> stg_orders.amount
2 fct_revenue.net_revenue | raw.orders.amount_cents -> stg_orders.amount -> fct_revenue.net_revenue
3 rpt_country_kpis.revenue_30d | raw.orders.amount_cents -> stg_orders.amount -> fct_revenue.net_revenue -> rpt_country_kpis.revenue_30d
```

Root-cause candidates: everything upstream of the KPI that looks wrong.

```sql
WITH RECURSIVE upstream(tbl, col, depth) AS (
    SELECT 'rpt_country_kpis', 'revenue_30d', 0
    UNION ALL
    SELECT e.src_table, e.src_col, u.depth + 1
    FROM upstream u JOIN column_lineage e ON e.dst_table = u.tbl AND e.dst_col = u.col
)
SELECT depth, tbl || '.' || col FROM upstream WHERE depth > 0 ORDER BY depth, 2;
```

```text
1 fct_revenue.net_revenue
2 stg_orders.amount
2 stg_orders.status
3 raw.orders.amount_cents
3 raw.orders.status
```

Output was identical across two runs.
The root-cause list narrows a warehouse of thousands of columns to five suspects, and depth gives the investigation order.
It also inherits Example 1's gap: `raw.orders.customer_id` and `raw.customers.country` are not listed as suspects for `revenue_30d`, although a broken join key would corrupt it; a production system adds indirect edges or falls back to table-level lineage for root cause.

### Example 3: an OpenLineage RunEvent with column lineage, validated against the spec

This is the `COMPLETE` event a scheduler integration would emit after building `fct_revenue`, including the indirect edges the parser missed:

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-03-07T06:12:44.120Z",
  "producer": "https://example.com/pipelines/revenue/v1.4.0",
  "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
  "run": {"runId": "0192f6c1-7a3e-7c1b-9a51-3c0d2e4b8f10"},
  "job": {"namespace": "airflow-prod", "name": "revenue_daily.build_fct_revenue"},
  "inputs": [
    {"namespace": "duckdb://analytics", "name": "main.stg_orders"},
    {"namespace": "duckdb://analytics", "name": "main.stg_customers"}
  ],
  "outputs": [
    {
      "namespace": "duckdb://analytics",
      "name": "main.fct_revenue",
      "facets": {
        "columnLineage": {
          "_producer": "https://example.com/pipelines/revenue/v1.4.0",
          "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
          "fields": {
            "net_revenue": {
              "inputFields": [
                {"namespace": "duckdb://analytics", "name": "main.stg_orders", "field": "amount",
                 "transformations": [{"type": "DIRECT", "subtype": "AGGREGATION"}]},
                {"namespace": "duckdb://analytics", "name": "main.stg_orders", "field": "status",
                 "transformations": [{"type": "INDIRECT", "subtype": "CONDITIONAL"}]}
              ]
            },
            "country": {
              "inputFields": [
                {"namespace": "duckdb://analytics", "name": "main.stg_customers", "field": "country",
                 "transformations": [{"type": "DIRECT", "subtype": "IDENTITY"}]}
              ]
            }
          },
          "dataset": [
            {"namespace": "duckdb://analytics", "name": "main.stg_orders", "field": "customer_id",
             "transformations": [{"type": "INDIRECT", "subtype": "JOIN"}]},
            {"namespace": "duckdb://analytics", "name": "main.stg_orders", "field": "status",
             "transformations": [{"type": "INDIRECT", "subtype": "FILTER"}]}
          ]
        }
      }
    }
  ]
}
```

The facet's `dataset` array records inputs that affect the whole output, such as join keys and filters, which is exactly where the parser in Example 1 was blind.
The validator below loads local copies of the published core schema (2-0-2) and column-lineage facet schema (1-2-0) and checks the event (jsonschema 4.26.0):

```python
import json
import sys
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

core = json.load(open("OpenLineage.json"))
col = json.load(open("ColumnLineage.json"))
registry = Registry().with_resources([(core["$id"], Resource.from_contents(core)),
                                      (col["$id"], Resource.from_contents(col))])
event = json.load(open(sys.argv[1]))

run_event = Draft202012Validator({"$ref": core["$id"] + "#/$defs/RunEvent"}, registry=registry)
facet = Draft202012Validator({"$ref": col["$id"] + "#/$defs/ColumnLineageDatasetFacet"}, registry=registry)

errors = list(run_event.iter_errors(event))
for out in event.get("outputs", []):
    if "columnLineage" in out.get("facets", {}):
        errors += list(facet.iter_errors(out["facets"]["columnLineage"]))
print("valid" if not errors else "\n".join(f"{list(e.path)}: {e.message}" for e in errors))
```

The event above prints `valid`.
Changing `eventType` to `SUCCESS` and deleting `job.namespace` prints:

```text
['eventType']: 'SUCCESS' is not one of ['START', 'RUNNING', 'COMPLETE', 'ABORT', 'FAIL', 'OTHER']
['job']: 'namespace' is a required property
```

Validating events in the producer's CI keeps a lineage backend from silently dropping malformed events, which would leave invisible holes in the graph.

## Pitfalls

- Treating table-level lineage as column-level, so a change to one column flags every downstream asset and people stop reading impact reports.
- Trusting projection-only column lineage for root cause; join keys and filters are indirect inputs that change every number.
- Relying only on static parsing, which misses what actually ran, or only on runtime events, which miss uninstrumented systems.
- Inconsistent dataset naming across producers, so the same table appears as two nodes and the graph breaks into islands; OpenLineage's naming conventions exist to prevent this.
- Emitting a `START` event without a terminal event, which leaves runs that look perpetually in progress.
- Building lineage and never wiring it into alerts, pull requests or incident tooling, so nobody consults it.
- Ignoring BI tools and ad hoc queries, where most of the downstream blast radius actually sits.

## Interview questions

> [!question]- dq-lineage-why | What two questions does lineage answer, and in which direction does each traverse the graph?
> Impact analysis walks downstream: what changes if I change this table or column.
> Root-cause analysis walks upstream: where could this bad value have come from.
> Both become graph traversals once lineage is recorded.

> [!question]- dq-lineage-table-vs-column | When is table-level lineage enough, and when do you need column-level?
> Table-level is enough for alert routing, blast radius and ownership.
> Column-level is needed for PII propagation, precise impact of a single column change and metric certification.
> Column-level costs far more to compute and is fragile through UDFs and SELECT *.

> [!question]- dq-lineage-indirect | Why do indirect lineage edges matter?
> Join keys, filters and grouping columns do not flow into output values, but a bug in them changes every output number.
> A parser that follows only projections misses them and understates impact and root-cause candidates.
> OpenLineage records them as INDIRECT transformations or in the facet's dataset-wide inputs.

> [!question]- dq-lineage-static-vs-runtime | Compare static (parsed) lineage with runtime (event) lineage.
> Static lineage covers all code, including unrun changes, so it suits pull-request impact analysis, but it can diverge from what actually ran.
> Runtime lineage records what really ran with run ids, but only for instrumented systems.
> Production platforms combine both and query logs.

> [!question]- dq-lineage-openlineage-model | Describe the OpenLineage RunEvent.
> It has an eventType of START, RUNNING, COMPLETE, ABORT, FAIL or OTHER, an eventTime, a producer and a schemaURL.
> It references a run by runId, a job by namespace and name, and input and output datasets by namespace and name.
> Facets attach extensible, separately versioned metadata such as schema and column lineage.

> [!question]- dq-lineage-why-standard | Why does lineage need an open standard like OpenLineage?
> Without one, every scheduler and engine needs a custom integration with every catalog and observability tool, an N-by-M problem.
> A shared event format lets each producer emit once and each consumer read once.
> Separately versioned facets let the format grow without breaking consumers.

> [!question]- dq-lineage-marquez | What does Marquez add on top of OpenLineage events?
> It stores jobs, runs and dataset versions and serves the lineage graph through an API and UI.
> Its run-level history links each run to the exact dataset versions it read and wrote.
> That answers which run produced a bad partition and which runs consumed it.

> [!question]- dq-lineage-naming | Why does dataset naming consistency matter in lineage?
> If two producers name the same table differently, the graph splits into disconnected nodes and traversals stop at the gap.
> OpenLineage defines naming conventions per data source for this reason.
> Validate names in CI just like event schemas.

## Further reading

- [OpenLineage documentation](https://openlineage.io/docs/) and the [column lineage facet](https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet).
- [OpenLineage repository](https://github.com/OpenLineage/OpenLineage) - the spec JSON schemas, facets and integrations.
- [Marquez repository](https://github.com/MarquezProject/marquez) - the reference lineage backend.
- [sqlglot lineage module](https://sqlglot.com/sqlglot/lineage.html) - column lineage from SQL.
- [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md) - where lineage is presented and used for governance.

## Related in the library

- [The-Quant-Prep: Regulatory Reporting Pipeline](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/12-Regulatory-Reporting-Pipeline.md) - applied in finance: BCBS 239 lineage and traceability expectations for risk data.
- [The-Quant-Prep: Market and Reference Data Platform](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/03-Market-and-Reference-Data-Platform.md) - applied in finance: traceability of cleaned market data back to vendor sources.
