---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [lakehouse-architecture]
est_hours: 1.5
aliases: [Zero-copy sharing, Secure data sharing, Delta Sharing, Data clean room, Multi-tenancy, Cost attribution]
sources: [Snowflake documentation - About Secure Data Sharing https://docs.snowflake.com/en/user-guide/data-sharing-intro, Delta Sharing protocol specification https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md, Delta Lake documentation - Delta Sharing https://docs.delta.io/latest/delta-sharing.html, AWS Clean Rooms User Guide - What is AWS Clean Rooms and Analysis rules https://docs.aws.amazon.com/clean-rooms/latest/userguide/analysis-rules.html, Snowflake documentation - Data Clean Rooms introduction https://docs.snowflake.com/en/user-guide/cleanrooms/introduction, AWS Well-Architected SaaS Lens - silo pool and bridge models https://docs.aws.amazon.com/wellarchitected/latest/saas-lens/silo-pool-and-bridge-models.html, Snowflake documentation - Reader accounts https://docs.snowflake.com/en/user-guide/data-sharing-reader-create, Examples executed on DuckDB v2.0.1]
---

# Data Sharing and Multi Tenancy

## TL;DR

- Zero-copy sharing lets a consumer query a provider's live tables without an export: Snowflake Secure Data Sharing grants read-only access to objects in place, and the open Delta Sharing protocol serves table files to any client through short-lived URLs or credentials.
- Sharing replaces file drops and API extracts with one governed copy, but the provider still owns schema stability, row filtering, revocation and egress costs.
- Multi-tenant data platforms choose an isolation model per tenant class: silo (an account or database per tenant), bridge (a schema per tenant on shared compute), or pool (shared tables keyed by tenant id with row-level security).
- In a pooled model the tenant key must be part of every table, every join and every policy; one join on a non-tenant key leaks another tenant's data.
- Data clean rooms let two parties compute agreed aggregates over their combined data without either seeing the other's rows, using approved queries, minimum aggregation thresholds and sometimes differential privacy.
- Cost attribution needs tagging at the query level and an allocation rule for shared and idle capacity; per-tenant compute is the simplest attribution and the most expensive isolation.

## Learning objectives

- Explain zero-copy data sharing in Snowflake and in the Delta Sharing protocol, and what each costs the provider and consumer.
- Design multi-tenant data platforms with isolation guarantees that match each tenant's requirements.
- Describe data clean rooms and the controls that make them safe.
- Handle governance and cost attribution across tenants.

## Core concepts

### The problem: copies everywhere

Before native sharing, data left an organization as files: nightly CSV extracts to SFTP, API endpoints built for one partner, or copies loaded into the partner's warehouse.
Each copy goes stale, needs a pipeline on both sides, escapes the provider's access control, and has to be found and deleted when the agreement ends.
Inside one company, the same pattern appears between business units and between a SaaS vendor and its customers who want their own data in their own warehouse.
Zero-copy sharing keeps one copy under the provider's control and grants access to it.

### Snowflake Secure Data Sharing

From Snowflake's documentation (December 2026):

- **No data is copied or transferred** between accounts; the provider creates a share, and the consumer creates a read-only database from it and queries it with their own virtual warehouse.
- **Costs split cleanly**: the provider keeps paying for storage, and the consumer pays only for the compute it uses to query.
- **Shared objects are read-only** and include databases, tables (including dynamic, external, Iceberg and Delta Lake tables), secure views and user-defined functions.
- **Reader accounts** let a provider share with organizations that have no Snowflake account; they belong to the provider, which pays for all credits their warehouses consume.
- **Direct shares work only within one region**; sharing across regions or clouds uses a listing with cross-cloud auto-fulfillment, which makes the data available in the consumer's region and incurs additional costs for the provider.

The usual pattern is to share secure views rather than base tables, so the provider can filter rows per consumer, hide columns and change the underlying tables without breaking the consumer.

### Delta Sharing

Delta Sharing is an open protocol for sharing tables across platforms (Delta Lake documentation and protocol specification, December 2026).

```mermaid
sequenceDiagram
    participant C as Recipient client (Spark, pandas, BI tool)
    participant S as Sharing server (provider)
    participant O as Provider object storage
    C->>S: GET /shares, /schemas, /tables (bearer token from profile file)
    C->>S: POST .../tables/orders/query with predicates and version
    S->>S: Check grants, apply partition and predicate filtering
    S-->>C: Table metadata plus short-lived pre-signed URLs to data files
    C->>O: Read Parquet files directly with the URLs
    O-->>C: Data
```

- A recipient is a principal with a bearer token, usually delivered in a profile file, and every REST call carries it.
- Under URL-based access the server returns pre-signed URLs for individual data files and the client reads them directly from storage; the protocol also defines directory-based access with temporary credentials.
- Shared tables are read-only for recipients, and the provider can share history and filter what is exposed.
- Because the data path is plain object storage reads, the provider pays storage egress when recipients are in another region or cloud.

The architectural difference from Snowflake's model: Snowflake sharing works between accounts on one platform and the consumer runs Snowflake compute; Delta Sharing works with any client that speaks the protocol, at the cost of the provider operating or buying a sharing server.

### What sharing does not solve

- **Contracts**: a consumer's queries break when the provider renames a column, so shared objects need versioning just like any interface; see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).
- **Row and column policy**: the provider must decide what each consumer may see and enforce it in the shared view or share configuration.
- **Revocation and audit**: access can be revoked instantly, but anything the consumer already copied out is gone; logs of consumer queries may not be visible to the provider.
- **Cost surprises**: egress, cross-region replication and reader-account compute land on the provider.

### Multi-tenant data platforms

A multi-tenant data platform serves many customers (tenants) from shared infrastructure: a SaaS company offering analytics to its customers, or an internal platform serving business units.
Kubernetes-level tenancy, quotas and tenant-scoped API queries are covered in The-Distinguished-Engineer ([multi-tenancy and quotas](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_05_Multi_Tenancy_Isolation_and_Resource_Quotas.md), [tenant-scoped queries and PostgreSQL row-level security](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/15-API-Authorization-and-OWASP-Security/Defeating-BOLA-API1-2023-Tenant-Scoped-Queries-and-PostgreSQL-RLS.md)); the data platform version uses the vocabulary of AWS's SaaS Lens, where silo and pool are the two ends and bridge is a hybrid between them; for data platforms the common bridge is a schema per tenant on shared compute:

```mermaid
flowchart TB
    subgraph Silo[Silo: account or database and compute per tenant]
        T1[Tenant A storage and compute]
        T2[Tenant B storage and compute]
    end
    subgraph Bridge[Bridge: schema per tenant, shared compute]
        SC[Shared warehouse] --> SA[schema tenant_a]
        SC --> SB[schema tenant_b]
    end
    subgraph Pool[Pool: shared tables with tenant_id and row-level security]
        P[orders: tenant_id, order_id, ...] --> RLS[Row access policy on tenant_id]
    end
```

| | Silo | Bridge | Pool |
| :--- | :--- | :--- | :--- |
| Isolation | Strongest: separate storage, compute and often keys | Separate objects, shared compute | Logical only: one bug in a filter leaks data |
| Noisy neighbors | None | Compute contention | Compute and storage layout contention |
| Cost per tenant | Highest, idle capacity per tenant | Medium | Lowest, best utilization |
| Operations | Many accounts or databases to deploy, migrate and monitor | Many schemas; migrations run per schema | One schema; one migration |
| Cost attribution | Trivial: each tenant has its own meter | Needs query tagging | Needs query tagging and allocation |
| Per-tenant customization | Easy | Possible | Hard |
| Fits | Regulated or very large tenants, residency requirements | Medium tenants needing separation | Many small tenants |

Most platforms are tiered: pool for the long tail, silo for enterprise customers who pay for isolation or need data residency, and the tenant's tier stored in metadata so pipelines route data accordingly.

### Isolation guarantees in a pooled design

- **Tenant id in every table**, including dimension and lookup tables, never inferred through joins.
- **Tenant id in every join condition**, so a filter on one side carries through; Example 1 shows the leak when it is missing.
- **Row-level security enforced by the platform**, through row access policies or secure views keyed on the session's tenant, rather than `WHERE` clauses written in each query; see [Access Control and Row and Column Security](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md).
- **Tenant-aware physical layout**: cluster or partition by tenant so one tenant's queries do not scan everyone's data, and large tenants do not create skew.
- **Tenant-aware deletion and retention**: offboarding a tenant must delete its rows from every table and every snapshot history; see [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md).
- **Tests**: automated checks that every model carries the tenant key and that a query as tenant A never returns tenant B's ids.

### Data clean rooms

A clean room answers a joint question, such as "how many of my customers saw your ads", without either party seeing the other's rows.
Two current products illustrate the controls (vendor documentation, December 2026):

- **AWS Clean Rooms** members create a collaboration and associate configured tables, each with an analysis rule: aggregation (only `COUNT`, `SUM`, `AVG` style aggregates, with minimum aggregation thresholds), list (row-level overlap lists for enrichment) or custom (only queries from approved analysis templates, optionally with minimum aggregation thresholds and differential privacy).
  The most restrictive rule across all referenced tables applies, and the collaboration creator chooses which member pays for query compute.
- **Snowflake Data Clean Rooms** are collaborations in which data providers offer data offerings (live views whose specification controls exposed columns and policies) and analysis runners can run only the templates (JinjaSQL queries) assigned to them on the offerings they are permitted to use.

The common building blocks: matching on hashed or tokenized identifiers, pre-approved query templates, aggregate-only outputs with minimum group sizes, disallowed output columns, audit logs of every query, and, where offered, differential privacy noise to resist repeated-query attacks.
Thresholds alone are not a complete defense: two allowed aggregates that differ by one person can reveal that person, which is the attack differential privacy is designed to bound.

### Governance and cost attribution across tenants

- **Tag everything**: every query carries the tenant (and workload) it served, through query tags, session variables or per-tenant service identities.
- **Choose an allocation rule** for shared compute: by execution time, by bytes scanned, or by credits per query where the platform reports it, and decide who pays for idle time and for shared pipelines.
- **Separate what is attributable from what is shared**: tenant-specific queries and storage are direct costs; platform pipelines that serve everyone are overhead allocated by a stated rule, for example by data volume.
- **Expose it**: per-tenant cost and usage dashboards make pricing, quotas and noisy-neighbor conversations factual; see [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).
- **Enforce quotas**: per-tenant resource monitors or query limits stop one tenant from consuming the shared warehouse.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1).

### Example 1: a cross-tenant leak through a join

Orders and products are pooled tables keyed by `tenant_id`, and product ids are only unique within a tenant.
A tenant-scoped view filters orders by tenant but joins products on `product_id` alone:

```sql
CREATE TABLE orders (tenant_id VARCHAR, order_id INTEGER, product_id INTEGER, amount DECIMAL(10,2));
CREATE TABLE products (tenant_id VARCHAR, product_id INTEGER, product_name VARCHAR);
INSERT INTO orders VALUES ('acme', 1, 10, 100), ('acme', 2, 11, 50), ('globex', 1, 10, 70);
INSERT INTO products VALUES ('acme', 10, 'Anvil'), ('acme', 11, 'Rocket skates'),
                            ('globex', 10, 'Secret prototype'), ('globex', 11, 'Hammock');

CREATE VIEW acme_orders_buggy AS
SELECT o.order_id, p.product_name, o.amount
FROM orders o JOIN products p ON o.product_id = p.product_id
WHERE o.tenant_id = 'acme';
SELECT * FROM acme_orders_buggy ORDER BY order_id, product_name;
```

| order_id | product_name | amount |
| ---: | :--- | ---: |
| 1 | Anvil | 100.00 |
| 1 | Secret prototype | 100.00 |
| 2 | Hammock | 50.00 |
| 2 | Rocket skates | 50.00 |

Acme now sees Globex's product names, and its revenue is double-counted, because the tenant filter applied only to `orders`.
Adding the tenant key to the join fixes both:

```sql
CREATE VIEW acme_orders AS
SELECT o.order_id, p.product_name, o.amount
FROM orders o JOIN products p ON o.tenant_id = p.tenant_id AND o.product_id = p.product_id
WHERE o.tenant_id = 'acme';
SELECT * FROM acme_orders ORDER BY order_id;
```

| order_id | product_name | amount |
| ---: | :--- | ---: |
| 1 | Anvil | 100.00 |
| 2 | Rocket skates | 50.00 |

A row access policy on both tables, keyed on the session's tenant, would have prevented the leak even with the buggy join, which is why pooled designs enforce isolation in the platform rather than in each query.
A useful automated test: run every tenant-facing model as tenant A and assert that no returned row has a tenant id or key belonging to another tenant.

### Example 2: allocating a shared warehouse bill

One shared warehouse is metered per hour; each query is tagged with the tenant it served.
Each hour's credits, including idle time, are allocated in proportion to execution seconds in that hour.

```sql
CREATE TABLE metering AS SELECT * FROM (VALUES
  (TIMESTAMP '2026-12-01 09:00', 4.0), (TIMESTAMP '2026-12-01 10:00', 4.0), (TIMESTAMP '2026-12-01 11:00', 2.0)
) t(hour, credits);
CREATE TABLE query_history AS SELECT * FROM (VALUES
  ('acme',   TIMESTAMP '2026-12-01 09:05', 1200), ('acme',   TIMESTAMP '2026-12-01 09:40', 600),
  ('globex', TIMESTAMP '2026-12-01 09:20', 600),  ('acme',   TIMESTAMP '2026-12-01 10:10', 300),
  ('initech',TIMESTAMP '2026-12-01 10:15', 2700), ('globex', TIMESTAMP '2026-12-01 11:30', 900)
) t(tenant_id, start_time, exec_seconds);

WITH per_hour AS (
  SELECT date_trunc('hour', start_time) AS hour, tenant_id, SUM(exec_seconds) AS secs
  FROM query_history GROUP BY ALL),
shares AS (
  SELECT p.hour, p.tenant_id, p.secs,
         m.credits * p.secs / SUM(p.secs) OVER (PARTITION BY p.hour) AS credits_allocated
  FROM per_hour p JOIN metering m USING (hour))
SELECT tenant_id, SUM(secs) AS exec_seconds, ROUND(SUM(credits_allocated), 2) AS credits,
       ROUND(100 * SUM(credits_allocated) / (SELECT SUM(credits) FROM metering), 1) AS pct_of_bill
FROM shares GROUP BY tenant_id ORDER BY tenant_id;
```

| tenant_id | exec_seconds | credits | pct_of_bill |
| :--- | ---: | ---: | ---: |
| acme | 2100 | 3.4 | 34.0 |
| globex | 1500 | 3.0 | 30.0 |
| initech | 2700 | 3.6 | 36.0 |

Globex used the fewest execution seconds but pays almost as much as Initech, because it was the only tenant in the 11:00 hour and absorbs that hour's idle time.
Whether that is fair is a policy choice: allocating idle time to whoever kept the warehouse awake encourages tenants to batch their queries, while spreading idle time across all tenants by usage share treats it as platform overhead.
Either rule is defensible; an unstated rule is not, because tenants will compare their bills.

### Example 3: a clean-room overlap with a minimum threshold

A retailer and a publisher each hold customer lists keyed by hashed email; 11 customers appear in both.
The approved analysis returns overlap counts by retailer segment and publisher audience, suppressing any cell with fewer than 3 people:

```sql
CREATE TABLE retailer AS SELECT md5('cust' || i) AS email_hash,
       CASE WHEN i % 3 = 0 THEN 'loyalty' ELSE 'standard' END AS segment
FROM range(1, 41) t(i);
CREATE TABLE publisher AS SELECT md5('cust' || i) AS email_hash,
       CASE WHEN i % 4 = 0 THEN 'sports' WHEN i % 4 = 1 THEN 'news' ELSE 'travel' END AS audience
FROM range(30, 61) t(i);

SELECT r.segment, p.audience, COUNT(*) AS overlap
FROM retailer r JOIN publisher p USING (email_hash)
GROUP BY ALL HAVING COUNT(*) >= 3
ORDER BY r.segment, p.audience;
```

| segment | audience | overlap |
| :--- | :--- | ---: |
| standard | travel | 4 |

The suppressed cells, which the clean room would never return, hold the other 7 overlapping customers:

| segment | audience | overlap |
| :--- | :--- | ---: |
| loyalty | news | 1 |
| loyalty | sports | 1 |
| loyalty | travel | 2 |
| standard | news | 1 |
| standard | sports | 2 |

The threshold hides small groups, where a count of 1 combined with outside knowledge identifies a person.
It also shows the cost: with small overlaps most of the signal is suppressed, which is why clean-room analyses are planned at coarse grain.
And it is not sufficient alone: if the publisher could also run the same query with one extra customer added to its side, the difference between the two answers would reveal that customer's segment, which is why real clean rooms restrict queries to approved templates and may add differential privacy noise.

## Pitfalls

- Sharing base tables instead of secure views, so every internal schema change breaks consumers and row filtering is impossible.
- Assuming sharing is free for the provider; cross-region replication, egress and reader-account compute are provider costs.
- Forgetting that revocation does not recall data a consumer already copied out.
- Joining pooled tables on keys that are only unique within a tenant, without the tenant key.
- Enforcing tenant isolation with per-query `WHERE` clauses instead of platform-level row policies.
- Partitioning pooled tables without regard to tenant size, so the largest tenant creates skew and everyone's queries scan its data.
- Offboarding a tenant by deleting current rows while its data survives in table snapshots, backups and downstream copies.
- Relying only on minimum thresholds in a clean room that allows arbitrary queries.
- Allocating shared costs with an unstated rule, which turns every invoice into a dispute.

## Interview questions

> [!question]- arch-share-zero-copy | What does "zero-copy" mean in Snowflake Secure Data Sharing, and who pays for what?
> The consumer queries the provider's objects in place through a read-only database; no data is copied between accounts.
> The provider pays storage and the consumer pays for the compute it uses to query.

> [!question]- arch-share-delta-protocol | How does a Delta Sharing recipient read a table?
> It calls the provider's sharing server with a bearer token, and under URL-based access the server checks grants and returns short-lived pre-signed URLs to the table's data files.
> The client then reads those Parquet files directly from object storage, so any engine that implements the protocol can be a recipient.

> [!question]- arch-share-views-not-tables | Why share secure views rather than base tables?
> Views let the provider filter rows and hide columns per consumer and change the underlying tables without breaking consumers.
> The view becomes the versioned contract.

> [!question]- arch-share-isolation-models | Compare silo, bridge and pool isolation for a multi-tenant data platform.
> Silo gives each tenant its own storage and compute: strongest isolation and simplest attribution, highest cost.
> Bridge gives each tenant a schema on shared compute.
> Pool puts all tenants in shared tables keyed by tenant id with row-level security: cheapest, but one missing filter leaks data.

> [!question]- arch-share-pool-leak | How can a pooled multi-tenant model leak data even when every query filters by tenant?
> A join on a key that is unique only within a tenant matches rows from other tenants, because the filter applies to one side only.
> Put the tenant key in every join and enforce row-level policies on every table.

> [!question]- arch-share-clean-room | What controls make a data clean room safe?
> Matching on hashed or tokenized ids, approved query templates, aggregate-only outputs with minimum group sizes, disallowed output columns, audit logs, and optionally differential privacy.
> Thresholds alone fail against differencing queries, so query restriction and noise matter.

> [!question]- arch-share-cost-attribution | How do you attribute a shared warehouse's cost to tenants?
> Tag every query with its tenant, choose an allocation basis such as execution time or bytes scanned, and state how idle time and shared pipelines are allocated.
> Per-tenant compute makes attribution trivial but costs more.

> [!question]- arch-share-cross-region | What changes when a Snowflake consumer is in a different region from the provider?
> A direct share only works within one region.
> The provider uses a listing with cross-cloud auto-fulfillment, which makes the data available in the consumer's region and adds cost on the provider's side.

## Further reading

- Snowflake documentation, [About Secure Data Sharing](https://docs.snowflake.com/en/user-guide/data-sharing-intro).
- [Delta Sharing protocol](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md) and Delta Lake documentation, [Delta Sharing](https://docs.delta.io/latest/delta-sharing.html).
- AWS Clean Rooms User Guide, [Analysis rules](https://docs.aws.amazon.com/clean-rooms/latest/userguide/analysis-rules.html).
- Snowflake documentation, [Data Clean Rooms introduction](https://docs.snowflake.com/en/user-guide/cleanrooms/introduction).
- Cynthia Dwork and Aaron Roth, *The Algorithmic Foundations of Differential Privacy* (2014) - why thresholds alone are not enough.
- [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md) - hashing, tokenization and their limits.

## Related in the library

- [The-Distinguished-Engineer: Multi-tenancy, isolation and resource quotas](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_05_Multi_Tenancy_Isolation_and_Resource_Quotas.md) - tenancy at the Kubernetes and platform level.
- [The-Distinguished-Engineer: Tenant-scoped queries and PostgreSQL RLS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/15-API-Authorization-and-OWASP-Security/Defeating-BOLA-API1-2023-Tenant-Scoped-Queries-and-PostgreSQL-RLS.md) - row-level security and broken object-level authorization in APIs.
- [The-Distinguished-Engineer: Multi-tenancy and region routing in API contracts](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Multi-Tenancy-and-Region-Routing-in-API-Contracts.md) - tenant and region routing at the API layer.
