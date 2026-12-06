---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [data-architecture-principles]
est_hours: 1.5
aliases: [Data fabric, Data virtualization, Query federation, Federated query]
sources: [Gartner - Data fabric (glossary and research topic page) https://www.gartner.com/en/data-analytics/topics/data-fabric, Trino 484 documentation - Pushdown https://trino.io/docs/current/optimizer/pushdown.html, Trino 484 documentation - Fault-tolerant execution https://trino.io/docs/current/admin/fault-tolerant-execution.html, Trino documentation - Use cases https://trino.io/docs/current/overview/use-cases.html, Sethi et al. - Presto - SQL on Everything (ICDE 2019), DuckDB documentation - SQLite extension https://duckdb.org/docs/stable/core_extensions/sqlite, Examples executed on DuckDB v2.0.1]
---

# Data Fabric and Data Virtualization

## TL;DR

- Data virtualization answers queries over data where it lives, through one logical layer, instead of copying it into a central store first; query federation is its engine: one SQL query split across several source systems.
- A federated engine pushes filters, projections and sometimes aggregations and joins down to each source, then moves the remaining rows over the network and finishes the query itself.
- Federation is limited by the weakest source: its query capability, its load tolerance, network transfer, and the lack of a consistent snapshot across systems.
- Gartner describes a data fabric as a design concept, an integrated layer of data and connecting processes driven by active metadata, not a product you can buy whole.
- Federate for exploration, low-volume or freshness-critical lookups and data you are not allowed to copy; replicate for repeated, heavy, latency-sensitive or historical workloads.
- Most real platforms combine both: replicate the core into a lakehouse or warehouse and federate the long tail.

## Learning objectives

- Explain data virtualization and query federation, and what happens inside a federated query.
- Describe the data fabric concept and its metadata-driven approach, and distinguish it from data mesh.
- Use federated engines such as Trino and explain their limits.
- Decide between federation and replication for a given workload with explicit criteria.

## Core concepts

### The problem: data in many places

Large organizations have data in dozens of systems: operational databases, SaaS applications, several warehouses after acquisitions, object stores in different clouds.
Copying all of it into one place costs pipelines, storage, latency and governance effort, and some of it cannot be copied at all because of residency rules or contracts.
Data virtualization offers an alternative: present a single logical view and fetch data from the sources at query time.

### How query federation works

```mermaid
sequenceDiagram
    participant U as Analyst
    participant F as Federated engine (coordinator)
    participant P as PostgreSQL connector
    participant O as Object store connector
    U->>F: SELECT ... FROM pg.crm.customers JOIN lake.sales.orders WHERE ...
    F->>F: Parse, resolve catalogs, plan, decide pushdown per connector
    F->>P: SELECT id, segment FROM customers WHERE segment = 'enterprise'
    F->>O: Read only needed columns and row groups of orders
    P-->>F: Filtered customer rows
    O-->>F: Filtered order rows
    F->>F: Join and aggregate in the engine's workers
    F-->>U: Result
```

The engine's planner decides, per source, how much of the query the source can do itself:

| Pushdown | What moves to the source | Why it matters |
| :--- | :--- | :--- |
| Projection | Only the referenced columns are read | Less data scanned and transferred |
| Predicate | `WHERE` filters run in the source | Often the biggest saving; can use the source's indexes |
| Limit and top-N | `LIMIT` and `ORDER BY ... LIMIT` run in the source | Avoids transferring rows that will be discarded |
| Aggregation | `GROUP BY` and aggregates run in the source | Transfers one row per group instead of every row |
| Join | A join between two tables of the same source runs there | Avoids pulling both tables into the engine |

In Trino, every one of these pushdowns is connector-specific: support depends on the connector and the underlying system, and `EXPLAIN` shows whether it happened (for example, a pushed-down predicate leaves no `ScanFilterProject` operator for that clause, and a pushed aggregation appears inside the `TableScan` instead of as an `Aggregate` operator) (Trino 484 documentation, December 2026).
Joins across different sources can never be pushed down, so cross-system joins always move data into the engine.

### Limits of federation

- **The weakest source sets the pace.**
  A query that joins a fast columnar lake with a slow SaaS API runs at the API's speed.
- **Load lands on production systems.**
  Every dashboard refresh becomes queries against operational databases, competing with customer traffic.
- **Network transfer dominates.**
  Whatever cannot be pushed down crosses the network on every query, often across regions or clouds with egress charges.
- **No consistent snapshot.**
  Each source is read at a slightly different moment, so a join between two live systems can observe states that never coexisted.
- **No history.**
  Sources usually hold current state only, so "as of last quarter" questions need data that was captured and kept somewhere.
- **Uneven capabilities.**
  Pushdown, types, collations and functions differ by source, so the same SQL can behave or perform differently per connector.
- **Failure coupling.**
  If any source is down, every query touching it fails.
  Trino's fault-tolerant execution is off by default (`retry-policy=NONE`); the `QUERY` and `TASK` retry policies retry on worker failure, and `TASK` requires an exchange manager to spool intermediate data, but none of them make an unavailable source available.

Trino's own documentation is explicit about its scope: it is a tool for querying large amounts of data with distributed queries, not a general-purpose relational database and not a replacement for OLTP databases.

### Where federation shines

- **Exploration and discovery**, before deciding whether a source deserves a pipeline.
- **Joining the lakehouse with small reference data** that lives in an operational system and changes often.
- **Freshness-critical lookups** where minutes-old replicated data would be wrong and the volume is small.
- **Data that may not be copied**, because of residency or contractual rules, queried in place with only aggregates leaving.
- **Migration bridges**, where a virtual view hides the move of a table from an old system to a new one.
- **Querying a lakehouse itself**: Trino over Iceberg tables is federation in the technical sense but behaves like a warehouse, because the source is designed for scans; see [Distributed Query Engines: Trino and Presto](../08-Batch-Processing/09-Distributed-Query-Engines-Trino-and-Presto.md).

Other forms of federation exist inside single products: PostgreSQL foreign data wrappers, warehouse federated queries against operational databases, and external tables over object storage all apply the same idea with the same limits.

### Data fabric

Gartner describes a data fabric as a design concept that serves as an integrated layer (fabric) of data and connecting processes, driven by metadata and distinguished by active metadata discovery and semantic inference.
The distinctive idea is active metadata: technical, operational, business and social metadata that is not just collected (passive) but analyzed to drive actions, such as recommending a join, flagging a schema change, choosing whether to federate or replicate, or applying a policy everywhere a classified column appears.
Gartner is explicit that a data fabric is a design, not a product you can buy as a single package.

```mermaid
flowchart TB
    subgraph Meta[Active metadata layer]
        K[Knowledge graph of datasets, columns, owners, lineage, usage]
        A[Analytics and recommendations over metadata]
    end
    subgraph Deliver[Delivery styles chosen per use case]
        V[Virtualization and federation]
        R[Replication and ETL or ELT]
        S[Streaming and CDC]
    end
    subgraph Sources[Sources across clouds and on premises]
        S1[Databases]
        S2[SaaS]
        S3[Lakes and warehouses]
    end
    Sources --> Meta
    Meta --> Deliver
    Deliver --> C[Consumers: BI, apps, ML]
    C -. usage metadata .-> Meta
```

Fabric and mesh are often contrasted, but they answer different questions:

| | Data fabric | Data mesh |
| :--- | :--- | :--- |
| Core idea | Automate integration through a metadata layer across all sources | Decentralize ownership of analytical data to domains |
| Primary lever | Technology: metadata, catalogs, integration automation | Organization: ownership, product thinking, federated governance |
| Where data moves | Chosen per use case: virtualized, replicated or streamed | Served by domain data products through their interfaces |
| Risk | Becoming a rebranded integration tool suite with weak metadata | Becoming a rebranded lake with new names for old tables |

They are compatible: a mesh needs a platform with good metadata, discovery and policy enforcement, which is much of what a fabric describes; see [Data Mesh](07-Data-Mesh.md) and [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md).

### Federation versus replication

| Criterion | Favors federation | Favors replication |
| :--- | :--- | :--- |
| Query frequency | Occasional, exploratory | Repeated, scheduled, dashboard-driven |
| Data volume per query after pushdown | Small | Large |
| Freshness requirement | Seconds-fresh current state | Minutes to hours is acceptable |
| Source load tolerance | Source can absorb analytical queries | Source is a busy production system |
| History needed | Current state only | Point-in-time and trend analysis |
| Consistency across sources | Not required | Required, for example reconciliations |
| Legal constraints | Data may not be copied | Copying is allowed |
| Performance requirement | Seconds to minutes acceptable | Sub-second dashboards |

Replication has its own costs (pipelines, storage, staleness, a second copy to secure), covered in [Database Replication for Analytics](../07-Ingestion-and-Integration/08-Database-Replication-for-Analytics.md) and [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).
The choice can change over time: start federated, measure usage, and replicate the sources whose query volume and load justify a pipeline.

## Worked examples

### Example 1: a federated query across two systems

DuckDB can act as a small federated engine: here it joins customers in an operational SQLite database with 100,000 orders in a Parquet file.
Run in the `duckdb` CLI (v2.0.1) with the `sqlite` extension; `crm.db` was created with four customers and `orders.parquet` with 100,000 generated orders across November 2026.

```sql
LOAD sqlite;
ATTACH 'crm.db' AS crm (TYPE sqlite, READ_ONLY);
SELECT c.segment, c.country, COUNT(*) AS orders, SUM(o.amount) AS revenue
FROM read_parquet('orders.parquet') o
JOIN crm.customers c USING (customer_id)
WHERE o.order_date >= DATE '2026-11-25' AND c.segment = 'enterprise'
GROUP BY c.segment, c.country
ORDER BY c.country;
```

| segment | country | orders | revenue |
| :--- | :--- | ---: | ---: |
| enterprise | FI | 4999 | 290001.00 |
| enterprise | UK | 5000 | 289965.00 |
| enterprise | US | 4999 | 290053.00 |

`EXPLAIN` for the same query (without the final `ORDER BY`) shows the pushdown decisions:

```text
╭─ Hash Join ───────┴───────────────────╮
│ Join Type: INNER                      │
│ Conditions: customer_id = customer_id │
│ ~5,000 rows                           │
╰───────────────────┬───────────────────╯
                    ├───────────────────────────────────────╮
╭─ Read Parquet ────┴───────────────────╮  ╭─ Sqlite Scan ──┴────────────────╮
│ Function: READ_PARQUET                │  │ Table: customers                │
│ Projections: customer_id, amount      │  │ File: crm.db                    │
│ Filters:                              │  │ Projections: customer_id,       │
│ order_date >= '2026-11-25'::DATE      │  │              segment, country   │
│ ~20,000 rows                          │  │ Filters: segment = 'enterprise' │
╰───────────────────────────────────────╯  │ ~1 row                          │
                                           ╰─────────────────────────────────╯
```

The excerpt is the bottom of the real plan; the projection and hash aggregate operators above the join are omitted.
Each scan reads only the columns it needs and carries its filter; the Parquet reader can also use row-group statistics to skip data, although here dates are spread across every row group so nothing is skipped.
The join itself cannot be pushed to either source, because it spans two systems, so the filtered rows of both sides are brought into the engine and joined there.
That is the shape of every cross-source federated query, whether the engine is DuckDB on a laptop or a Trino cluster.

### Example 2: the same query in Trino

With a PostgreSQL catalog and an Iceberg catalog configured, the Trino version is ordinary SQL with three-part names.
This is illustrative and was not run for this note:

```sql
SELECT c.segment, c.country, count(*) AS orders, sum(o.amount) AS revenue
FROM iceberg.sales.orders AS o
JOIN postgresql.crm.customers AS c ON o.customer_id = c.customer_id
WHERE o.order_date >= DATE '2026-11-25' AND c.segment = 'enterprise'
GROUP BY c.segment, c.country;
```

`EXPLAIN` on it should show the `segment` predicate inside the PostgreSQL `TableScan` if the connector pushed it down, partition and file pruning on the Iceberg side, and a distributed join in Trino's workers.
If the PostgreSQL scan shows a separate filter operator instead, every customer row is crossing the network on each run.

### Example 3: federate or replicate a dashboard?

A sales dashboard joins the CRM's PostgreSQL database with lakehouse orders.
It refreshes every 5 minutes during a 10-hour business day for 40 users with their own filters, and each refresh pulls about 5 MB from PostgreSQL after pushdown.

- Federated: $40 \times (600 / 5) = 4{,}800$ refreshes per day, so about $4{,}800 \times 5 = 24{,}000$ MB, roughly 24 GB per day read from the production CRM, in bursts at 09:00.
- Replicated with CDC: the CRM table changes by perhaps 50 MB per day, so the pipeline moves about 50 MB per day and the dashboard reads the lakehouse copy.
- The freshness requirement decides the rest: if "within 5 minutes" is acceptable, replication wins on load, cost and consistency; if sales needs the exact current deal stage, keep a small federated lookup for that one column and replicate everything else.

The volumes are assumptions for the example; the method is to multiply refresh frequency by users by bytes per refresh and compare with the source's change rate.

## Pitfalls

- Pointing dashboards at production databases through a federation layer and discovering the load during an incident.
- Assuming pushdown happens without reading `EXPLAIN`; one unsupported function in a predicate can turn a filtered scan into a full table transfer.
- Joining two live systems and treating the result as a consistent snapshot.
- Using federation for historical analysis when the sources only keep current state.
- Buying a product labeled "data fabric" and expecting integration and metadata problems to solve themselves.
- Treating virtualization as a way to avoid data modeling; virtual views over messy sources are still messy.
- Ignoring cross-region and cross-cloud egress costs on federated queries that move large intermediate results.

## Interview questions

> [!question]- arch-fabric-virtualization | What is data virtualization, and what engine does it rely on?
> Answering queries over data where it lives, through one logical layer, instead of copying it centrally first.
> It relies on query federation: one query is split into per-source subqueries and the remaining work is finished in the federated engine.

> [!question]- arch-fabric-pushdown | Which operations can a federated engine push to a source, and which can it never push?
> Projections, predicates, limits and top-N, aggregations, and joins between tables of the same source, depending on the connector.
> Joins across two different sources can never be pushed down and always move data into the engine.

> [!question]- arch-fabric-federation-limits | What are the main limits of query federation?
> The slowest source sets the pace, queries load production systems, unpushed data crosses the network every time, there is no consistent cross-source snapshot, and sources rarely keep history.
> Any source outage also fails every query that touches it.

> [!question]- arch-fabric-definition | What is a data fabric according to Gartner?
> A design concept: an integrated layer of data and connecting processes driven by continuous analysis of active metadata.
> It is not a single product, and it chooses virtualization, replication or streaming per use case.

> [!question]- arch-fabric-vs-mesh | How does a data fabric differ from a data mesh?
> A fabric is a technology-led approach that automates integration through metadata across all sources.
> A mesh is an organization-led approach that decentralizes ownership to domains, and the two can coexist.

> [!question]- arch-fabric-federate-or-replicate | Give three signs that a federated source should be replicated instead.
> It is queried repeatedly by dashboards, each query moves a lot of data after pushdown, and the source is a busy production system.
> Needing history or cross-source consistency are further signs.

> [!question]- arch-fabric-trino-ft | Does enabling Trino's fault-tolerant execution protect a federated query from a source outage?
> No.
> Retry policies recover from worker failures by retrying queries or tasks, but an unavailable source still fails the query.

## Further reading

- Trino documentation, [Pushdown](https://trino.io/docs/current/optimizer/pushdown.html) and [Fault-tolerant execution](https://trino.io/docs/current/admin/fault-tolerant-execution.html).
- Raghav Sethi et al., "Presto: SQL on Everything", ICDE 2019 - the architecture behind Presto and Trino.
- Gartner, [Data fabric](https://www.gartner.com/en/data-analytics/topics/data-fabric) - the concept and active metadata.
- DuckDB documentation, [SQLite extension](https://duckdb.org/docs/stable/core_extensions/sqlite) - federation on a laptop.
- [Data Architecture Principles](01-Data-Architecture-Principles.md) - the decision framing used for federate versus replicate.
