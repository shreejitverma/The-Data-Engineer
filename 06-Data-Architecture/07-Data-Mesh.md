---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [data-architecture-principles]
est_hours: 2
aliases: [Data mesh, Data product, Federated computational governance]
sources: [Zhamak Dehghani - How to Move Beyond a Monolithic Data Lake to a Distributed Data Mesh (martinfowler.com 2019-05-20) https://martinfowler.com/articles/data-monolith-to-mesh.html, Zhamak Dehghani - Data Mesh Principles and Logical Architecture (martinfowler.com 2020-12-03) https://martinfowler.com/articles/data-mesh-principles.html, Zhamak Dehghani - Data Mesh - Delivering Data-Driven Value at Scale (O'Reilly 2022), Skelton and Pais - Team Topologies (IT Revolution 2019), Bitol - Open Data Product Standard https://bitol-io.github.io/open-data-product-standard/latest, Examples executed on DuckDB v2.0.1]
---

# Data Mesh

## TL;DR

- Data mesh is a socio-technical approach to analytical data at scale, defined by Zhamak Dehghani through four principles: domain-oriented ownership, data as a product, a self-serve data platform, and federated computational governance.
- It targets the bottleneck of a central data team that owns every pipeline but understands no domain, and a pipeline split by technical stage rather than by business domain.
- A data product is the unit of the mesh: code, data, metadata and infrastructure owned by one domain team, served through explicit output interfaces with contracts and service levels.
- Governance is federated (domains plus a central guild set global rules) and computational (the rules are enforced automatically by the platform, not by review meetings).
- Mesh is mostly an organizational change; the technology is ordinary (lakehouse tables, catalogs, contracts, CI), and buying a "mesh product" does not create one.
- It pays off with many domains, many data producers and a central team that has become the queue; for small companies it is overhead.

## Learning objectives

- State the four data mesh principles and the failure each one addresses.
- Define a data product, its interfaces and the qualities consumers can rely on.
- Explain federated computational governance and the role of the self-serve platform.
- Evaluate when data mesh helps and when it is organizational overhead.

## Core concepts

### The problem: the central data team as a bottleneck

Dehghani's 2019 article diagnosed three failure modes of centralized data platforms, whether warehouse or lake:

- **Centralized and monolithic.**
  One platform and one team ingest and own data from every domain, with no domain boundaries.
- **Coupled pipeline decomposition.**
  Work is split by technical stage (ingestion, cleansing, serving), so any new feature cuts across every stage and every team.
- **Siloed, hyper-specialized ownership.**
  Data engineers sit between producers they do not control and consumers they do not understand, and become the queue for every request.

As the number of sources and consumers grows, the central team's backlog grows faster than it can hire, and data quality problems are fixed far from where they are caused.
The response borrows from domain-driven design and microservices: move ownership of analytical data to the domains that produce and understand it.

### The four principles

| Principle | What it says | Problem it addresses | Cost |
| :--- | :--- | :--- | :--- |
| Domain-oriented decentralized ownership | The domain that produces or best understands data owns its analytical data and pipelines | The central team lacks domain knowledge and is a bottleneck | Every domain needs data skills; duplicated effort across domains |
| Data as a product | Domains serve data as products with consumers, quality guarantees and documentation | Domains treat analytical data as exhaust nobody is accountable for | Product thinking, service levels and support work in each domain |
| Self-serve data infrastructure as a platform | A platform team provides tools that make building, deploying and operating data products easy | Each domain reinventing storage, pipelines and access control | A strong platform team and real investment before domains benefit |
| Federated computational governance | Global rules are decided by a federation of domain and platform representatives and enforced automatically | Decentralization producing incompatible, insecure silos | Agreement on standards; building policy as code |

The principles only work together.
Ownership without a platform makes every domain build infrastructure; ownership without governance produces silos; a platform without ownership is just a central team with better tools.

```mermaid
flowchart TB
    subgraph Gov[Federated computational governance]
        G[Global policies: identity, classification, interoperability, quality, SLOs, as code]
    end
    subgraph Plat[Self-serve data platform]
        P1[Storage and table formats]
        P2[Pipelines and orchestration templates]
        P3[Catalog, lineage, access control]
        P4[Policy checks in CI and at runtime]
    end
    subgraph D1[Checkout domain]
        DP1[Data product: order events]
        DP2[Data product: daily order facts]
    end
    subgraph D2[Payments domain]
        DP3[Data product: settlements]
    end
    subgraph D3[Marketing domain]
        DP4[Data product: campaign attribution]
    end
    G --> P4
    Plat --> D1
    Plat --> D2
    Plat --> D3
    DP1 --> DP2
    DP1 --> DP4
    DP3 --> DP4
```

### The data product

Dehghani's 2020 article defines the data product as the architectural quantum of the mesh: the smallest unit that can be independently deployed and has everything it needs to do its job.
It has three parts:

- **Code** for the pipelines that consume and transform upstream data, the APIs that serve data and metadata, and the enforcement of traits such as access control.
- **Data and metadata**, the analytical data in whatever forms consumers need (tables, files, events) plus documentation, schemas and quality metrics.
- **Infrastructure** to build, deploy and run the code and to store and serve the data.

In the 2022 book a data product consumes upstream data through input data ports and serves results through output data ports with explicitly defined contracts.
For a data engineer, the output ports are concrete: a published lakehouse table, a warehouse view, a Kafka topic, an API, each with a schema contract, versioning policy and service levels; see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).

The 2019 article lists the qualities that make a data product usable:

| Quality | What it means in practice |
| :--- | :--- |
| Discoverable | Registered in a catalog with a description and owner, searchable by consumers |
| Addressable | A stable, unique address (table name, topic, URI) that does not change when internals change |
| Trustworthy and truthful | Published service levels for freshness, completeness and quality, with monitoring that proves them |
| Self-describing semantics and syntax | Schema, field meanings and example queries available without asking the producer |
| Interoperable and governed by global standards | Uses the shared identifiers, formats and conventions so products can be joined |
| Secure and governed by global access control | Access granted through the platform's policies, not ad hoc grants |

Source-aligned data products (order events as the checkout service emits them) differ from aggregate or consumer-aligned products (customer lifetime value built from several domains); both have owners, but the latter often belong to the consuming domain.

### Federated computational governance

Decentralization without shared rules gives you silos that cannot be joined.
Federated governance means the rules are set by a group of domain data product owners plus platform and subject-matter experts, and are limited to what must be global: identity and access, classification of sensitive data, interoperability standards such as shared customer ids and timestamp conventions, and minimum quality and documentation.
Computational means each rule is code the platform runs, in CI when a data product changes and at runtime when it is accessed: a product without an owner cannot be published, a column tagged PII is masked by default, a breaking schema change fails the build.
Everything that is not global (internal modeling, tools inside a product, refresh schedules) stays the domain's decision.

### The self-serve platform

The platform team builds products for data product developers: templates that create a new data product with storage, pipeline scaffolding, catalog registration, monitoring and access control already wired in.
Its success metric is how quickly and safely a domain team with modest data skills can ship and run a data product.
In Team Topologies terms, domains are stream-aligned teams and the data platform is a platform team, with an enabling team often coaching domains through their first products.

### When mesh helps and when it is overhead

Mesh helps when most of these hold:

- Many domains (roughly ten or more) produce data that others consume.
- The central data team is the measured bottleneck: requests wait weeks, and the backlog grows.
- Data quality problems are caused in source domains and noticed far downstream.
- Domains have, or can hire, engineers able to own pipelines.
- Leadership will fund a platform team and assign data ownership in domain goals.

Mesh is overhead when:

- The company is small enough that one data team knows every domain.
- Domains have no engineering capacity, so "ownership" means a backlog item nobody works on.
- There is no platform, so each domain reinvents infrastructure.
- It is adopted as a rebranding of a lake, with the same central team now calling its tables data products.

Partial adoption is common and often right: keep a central platform and governance, give a few mature domains full ownership of their source-aligned products, and let a central analytics team keep cross-domain products.

## Worked examples

### Example 1: the bottleneck in numbers

Ten domains each send the central data team 4 requests per week for new or changed datasets, 40 per week in total.
The team completes 30 per week.

- The backlog grows by $40 - 30 = 10$ requests per week.
- After 12 weeks it holds 120 requests, and a new request waits about $120 / 30 = 4$ weeks before work starts.
- Hiring to break even means a third more capacity, and the arrival rate grows with every new domain and product.

The central queue is the structural problem mesh addresses: moving source-aligned work to the ten domains turns one queue into ten smaller ones that grow with each domain's own capacity.
The domains' capacity is the catch; if they have no engineers, the queue just moves.

### Example 2: a data product descriptor

Each domain declares its data product in a file in its own repository; the platform reads it to provision storage, register the catalog entry, schedule the pipeline and run policy checks.
The format below is illustrative, not a standard; the Linux Foundation Bitol project publishes the Open Data Product Standard (ODPS) and Open Data Contract Standard (ODCS) for teams that want a shared schema.

```yaml
product: orders.daily_order_facts
domain: checkout
owner: team-checkout
version: 1.4.2
description: One row per order per day with status, amount and channel.
inputs:
  - orders.order_events            # another data product, not a raw table
outputs:
  - type: iceberg_table
    address: lakehouse.checkout.daily_order_facts
    schema: schemas/daily_order_facts.yaml
    compatibility: backward
slo:
  freshness_minutes: 1440
  completeness_check: row count within 2 percent of order_events
classification: internal
interoperability:
  customer_key: global_customer_id
  timestamps: UTC
```

The descriptor makes the product's qualities checkable: an address, a versioned schema, an owner, service levels, classification and the shared identifiers that make it joinable with other domains' products.

### Example 3: governance as code

The platform evaluates every registered product against the global policies.
Run in the `duckdb` CLI (v2.0.1); in practice the registry is built from the descriptors and the check runs in each domain's CI.

```sql
CREATE TABLE data_products AS SELECT * FROM (VALUES
  ('orders.order_events',      'checkout',  'team-checkout', '2.1.0', 15,   true,  'confidential', true),
  ('orders.daily_order_facts', 'checkout',  'team-checkout', '1.4.2', 1440, true,  'internal',     true),
  ('payments.settlements',     'payments',  'team-payments', '3.0.0', 60,   true,  'restricted',   true),
  ('marketing.campaign_touch', 'marketing', NULL,            '0.9.0', NULL, false, NULL,           false),
  ('logistics.shipments',      'logistics', 'team-shipping', 'v7',    240,  true,  'internal',     false)
) t(product, domain, owner, version, freshness_slo_minutes, has_schema_contract, classification, uses_global_customer_id);

WITH checks AS (
  SELECT product, 'owner required' AS policy, owner IS NOT NULL AS passed FROM data_products
  UNION ALL SELECT product, 'semantic version', regexp_matches(version, '^[0-9]+\.[0-9]+\.[0-9]+$') FROM data_products
  UNION ALL SELECT product, 'freshness SLO declared', freshness_slo_minutes IS NOT NULL FROM data_products
  UNION ALL SELECT product, 'schema contract', has_schema_contract FROM data_products
  UNION ALL SELECT product, 'classification set', classification IS NOT NULL FROM data_products
  UNION ALL SELECT product, 'global customer id', uses_global_customer_id FROM data_products
)
SELECT product, COUNT(*) FILTER (WHERE passed) AS passed, COUNT(*) AS total,
       string_agg(policy, ', ' ORDER BY policy) FILTER (WHERE NOT passed) AS failed_policies
FROM checks GROUP BY product ORDER BY passed, product;
```

| product | passed | total | failed_policies |
| :--- | ---: | ---: | :--- |
| marketing.campaign_touch | 1 | 6 | classification set, freshness SLO declared, global customer id, owner required, schema contract |
| logistics.shipments | 4 | 6 | global customer id, semantic version |
| orders.daily_order_facts | 6 | 6 | NULL |
| orders.order_events | 6 | 6 | NULL |
| payments.settlements | 6 | 6 | NULL |

The marketing product is a table someone published without becoming a product owner; under computational governance it would be blocked from publication rather than discussed in a meeting.
The logistics product is owned and documented but not interoperable: it uses its own customer key, so joining shipments to orders needs a mapping, which is exactly what the global identifier policy exists to prevent.
Note what the policies do not check: how logistics models shipments internally, which engine it uses, or how often it refreshes beyond its declared SLO.

### Example 4: evaluating a mesh proposal

A 120-person company with one 6-person data team proposes adopting data mesh after a conference talk.
It has four product domains, none with data engineers, and the data team's backlog is two weeks.

- The bottleneck is mild, and the domains have no capacity to own pipelines, so decentralizing ownership would move work to people who cannot do it.
- The parts worth adopting now are the cheap, principle-level ones: treat key datasets as products with owners and SLOs, add contracts on the source tables domains already produce, and automate the few global policies.
- The trigger to revisit is measurable: backlog wait above a few weeks, or domains hiring their own data engineers.

## Pitfalls

- Renaming a central data lake's tables "data products" without changing who owns them.
- Decentralizing ownership before a self-serve platform exists, so every domain builds its own infrastructure.
- Federating governance as committees and documents instead of automated policies, which recreates the bottleneck as a review queue.
- Making every rule global, which removes the domain autonomy mesh depends on; or making none global, which produces unjoinable silos.
- Assigning ownership to domains with no data engineering capacity or no goals that reward it.
- Treating source-aligned products as raw dumps of operational tables, which exposes internal schemas and couples consumers to them.
- Buying a tool marketed as a data mesh and expecting it to deliver an organizational change.

## Interview questions

> [!question]- arch-mesh-principles | What are the four data mesh principles?
> Domain-oriented decentralized ownership, data as a product, self-serve data infrastructure as a platform, and federated computational governance.
> They only work together: ownership needs a platform to be feasible and governance to stay interoperable.

> [!question]- arch-mesh-problem | What problem does data mesh address?
> A central data team that owns every pipeline but understands no domain becomes a bottleneck, and pipelines split by technical stage make every change cross-cutting.
> Mesh moves ownership to the domains that produce and understand the data.

> [!question]- arch-mesh-data-product | What is a data product?
> The mesh's architectural quantum: code, data and metadata, and infrastructure owned by one domain, served through output interfaces with contracts and service levels.
> It must be discoverable, addressable, trustworthy, self-describing, interoperable and secure.

> [!question]- arch-mesh-computational-governance | What makes governance "federated" and "computational"?
> Federated: rules are set by domain owners together with platform and subject experts, and limited to what must be global.
> Computational: the platform enforces them automatically in CI and at access time instead of through review meetings.

> [!question]- arch-mesh-what-is-global | Which decisions should be global in a mesh, and which stay with domains?
> Global: identity and access, sensitive data classification, shared identifiers and formats, minimum quality and documentation.
> Local: internal modeling, tools inside a product, and refresh schedules within declared service levels.

> [!question]- arch-mesh-when-not | When is data mesh the wrong choice?
> When the company is small enough for one team to know every domain, when domains lack engineering capacity, or when there is no platform to build on.
> In those cases it adds coordination cost without removing a real bottleneck.

> [!question]- arch-mesh-platform-role | What does the self-serve platform team provide?
> Templates and services that create a data product with storage, pipelines, catalog registration, monitoring, access control and policy checks already wired in.
> It is measured by how quickly and safely a domain team can ship and run a product.

> [!question]- arch-mesh-interoperability | Why is a shared customer identifier a global policy?
> Without it, products from different domains cannot be joined without bespoke mapping tables.
> Interoperability is the main thing decentralization puts at risk.

## Further reading

- Zhamak Dehghani, [How to Move Beyond a Monolithic Data Lake to a Distributed Data Mesh](https://martinfowler.com/articles/data-monolith-to-mesh.html) (2019) - the original diagnosis and data product qualities.
- Zhamak Dehghani, [Data Mesh Principles and Logical Architecture](https://martinfowler.com/articles/data-mesh-principles.html) (2020) - the four principles and the data product as architectural quantum.
- Zhamak Dehghani, *Data Mesh: Delivering Data-Driven Value at Scale* (O'Reilly, 2022).
- Matthew Skelton and Manuel Pais, *Team Topologies* (IT Revolution, 2019) - stream-aligned and platform teams.
- [Roles, Teams and the Modern Data Stack](../01-Foundations/02-Roles-Teams-and-the-Modern-Data-Stack.md) - centralized, embedded and hub-and-spoke team structures.
- [Data Governance Fundamentals](../14-Governance-and-Security/01-Data-Governance-Fundamentals.md) - governance roles and operating models.
