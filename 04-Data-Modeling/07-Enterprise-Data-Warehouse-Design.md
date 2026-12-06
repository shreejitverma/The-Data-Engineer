---
type: concept
track: [analytics, pipelines, ml]
tier: advanced
status: solid
prereqs: [dimensional-modeling]
est_hours: 2
aliases: [Bus matrix, Enterprise bus architecture, Kimball vs Inmon, Corporate information factory, Drill across]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1 2 and 4, Inmon - Building the Data Warehouse 4th ed. (Wiley 2005), Kimball Group - Enterprise Data Warehouse Bus Architecture https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/kimball-data-warehouse-bus-architecture/, Examples executed on DuckDB v2.0.1]
---

# Enterprise Data Warehouse Design

## TL;DR

- Inmon's approach builds a normalized, integrated enterprise data warehouse first and derives departmental marts from it; Kimball's builds dimensional marts process by process and integrates them through shared, conformed dimensions.
- The enterprise bus matrix lists business processes as rows and conformed dimensions as columns; it is the plan, the scope negotiation and the integration contract of a Kimball-style warehouse on one page.
- Conformed dimensions are what make two fact tables comparable: drill across by aggregating each fact to the shared grain separately, then joining the results, never by joining fact tables directly.
- Roll out incrementally, one bus-matrix row at a time, building each conformed dimension once and reusing it; conformance is a governance agreement as much as a table.
- Most modern warehouses are hybrids: a normalized or vault-style integration layer for raw history and identity, with conformed dimensional marts for consumption.

## Learning objectives

- Compare the Kimball and Inmon approaches and their hybrids.
- Build an enterprise bus matrix for an organisation.
- Explain the role of conformed dimensions across business processes and drill across correctly.
- Plan an incremental warehouse rollout.

## Core concepts

### The integration problem

A single star answers questions about one business process.
An enterprise asks questions across processes: return rate (sales and returns), sell-through (sales and inventory), cost to serve (orders and support tickets).
Those questions only work if every process describes products, customers, stores and dates the same way.
Without a plan for that, each department builds its own mart with its own customer list, and the enterprise ends up with "data marts in silos" whose numbers cannot be reconciled.
The two classic architectures are two answers to the question "where does integration happen".

### Inmon: integrate first

Bill Inmon, often called the father of the data warehouse, defines it as subject-oriented, integrated, time-variant and non-volatile, and builds it as an enterprise-wide, normalized (roughly 3NF) store.
In his corporate information factory, operational sources feed a staging area, then the integrated EDW, and departmental data marts (often dimensional) are derived from the EDW.

### Kimball: integrate through conformed dimensions

Ralph Kimball's bus architecture skips the central normalized store.
Each business process becomes a dimensional model at atomic grain, and integration comes from building every shared dimension once, as a conformed dimension, and reusing it in every star.
The set of stars plugged into the same conformed dimensions is the enterprise data warehouse; the "bus" metaphor is the shared dimensions that every process plugs into.

```mermaid
flowchart LR
    subgraph Inmon
        S1[Sources] --> ST1[Staging] --> EDW[Normalized integrated EDW] --> M1[Dependent marts]
    end
    subgraph Kimball
        S2[Sources] --> ST2[Staging and ETL] --> CD[Conformed dimensions]
        ST2 --> F1[Sales star]
        ST2 --> F2[Returns star]
        CD --- F1
        CD --- F2
    end
```

### Comparison

| Aspect | Inmon | Kimball |
| :--- | :--- | :--- |
| Integration point | Normalized EDW | Conformed dimensions |
| First deliverable | Enterprise model and EDW, then marts | A business process star, usable immediately |
| Time to first value | Longer | Shorter |
| Change absorption | Good in the normalized layer; marts rebuilt | New attributes and processes plug into the bus; changing conformed dimensions is expensive |
| Consumer model | Marts, often dimensional | Dimensional throughout |
| Main risk | Long project before anyone sees value | Inconsistent dimensions if conformance is not governed |
| Where history lives | EDW | Atomic facts and Type 2 dimensions |

Both camps agree on more than the debate suggests: both want integrated, historical, atomic data, and both serve consumers with dimensional models.
The difference is whether a normalized enterprise layer sits between the sources and the stars.

### Modern hybrids

Cloud storage and ELT made "land everything raw, keep it forever" cheap, which changed the trade-off.
A common shape today is:

- A raw or bronze layer with append-only source history (see [Modeling in the Lakehouse](10-Modeling-in-the-Lakehouse.md)).
- An integration layer that resolves identity and applies business rules, either normalized (Inmon-like), a [Data Vault](08-Data-Vault.md), or simply dbt staging and intermediate models.
- Conformed dimensional marts or wide tables for consumers (Kimball-like), often behind a [semantic layer](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md).

The bus matrix remains useful in every variant, because consumer-facing conformance is the same problem whatever sits underneath.
Platform architecture (storage and compute separation, workload isolation) is covered in [Data Warehouse Architecture](../06-Data-Architecture/02-Data-Warehouse-Architecture.md).

### The enterprise bus matrix

Rows are business processes (each one a fact table or a family of them), columns are candidate conformed dimensions, and a mark means the process uses that dimension.
A retailer's first draft:

| Business process | Date | Product | Store | Customer | Promotion | Vendor | Employee | Channel |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Retail sales | X | X | X | X | X | | X | X |
| Returns | X | X | X | X | | | X | X |
| Store inventory snapshot | X | X | X | | | X | | |
| Purchase orders | X | X | X | | | X | X | |
| Web sessions | X | X | | X | X | | | X |
| Customer support tickets | X | X | | X | | | X | X |

How to read and use it:

- **Columns with many marks are the integration backbone.**
  Date, product and customer appear in almost every row, so they must be conformed first and governed most strictly.
- **Each row is a project.**
  Scope one row per iteration; the marks tell you which conformed dimensions it can reuse and which it must build.
- **Shared columns define the drill-across questions.**
  Sales and returns share date, product, store, customer, employee and channel, so a return rate can be sliced by any of them; inventory and web sessions share only date and product.
- **It is a negotiation tool.**
  Business owners agree on the row priority, and data stewards for each column agree on the dimension's definition, keys and attribute values.

A detailed version adds the declared grain per row and the specific role-playing dates (order date, ship date) per mark.

### Conformed dimensions and drilling across

Two dimensions are conformed when they are identical, or when one is an exact rollup subset of the other (a month dimension built from the date dimension, a category dimension built from product), as defined in [Dimension Design Patterns](05-Dimension-Design-Patterns.md).
Facts can also be conformed: if "revenue" appears in two fact tables, it must mean the same thing, or be named differently.

Drilling across means answering a question that needs two fact tables:

1. Query each fact table separately, aggregated to the shared conformed attributes.
2. Join the two result sets on those attributes with a full outer join.

Joining two fact tables directly on their shared keys is a many-to-many join at any grain coarser than both facts' keys, and it inflates both sides; Example 2 shows the damage.
BI tools and semantic layers implement drill-across as separate subqueries for exactly this reason.

### Planning an incremental rollout

```mermaid
flowchart LR
    A[Interview business and draft the bus matrix] --> B[Prioritise rows by value and data readiness]
    B --> C[Build conformed date product and customer once]
    C --> D[Deliver the first process star at atomic grain]
    D --> E[Next row reuses conformed dimensions and adds its own]
    E --> F[Drill-across reports as soon as two rows share dimensions]
    F --> E
```

- Start with a process that is both valuable and has clean, accessible source data; retail sales or orders is usual.
- Build the conformed dimensions that row needs as enterprise assets from day one, with keys and attributes agreed for the whole bus, not just for the first mart.
- Deliver each row at atomic grain so later questions do not force a rebuild.
- Assign a steward per conformed dimension and treat changes to it as versioned contracts (see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md)).
- Add a conformance test to the pipeline for any team that maintains its own copy of a conformed dimension, as in Example 3.

The trade-off of incremental delivery is rework risk: a conformed dimension designed for the first process may need attributes or grain changes for the third.
Investing early in the most-marked columns of the matrix limits that risk without delaying the first delivery much.

## Worked examples

All examples run as-is in one `duckdb` CLI (v2.0.1) session.
Two processes from the bus matrix, sales and returns, share conformed product and month dimensions.

```sql
CREATE TABLE dim_product AS SELECT * FROM (VALUES
  (1, 'P1', 'Kettle',  'Small appliances'),
  (2, 'P2', 'Toaster', 'Small appliances'),
  (3, 'P3', 'Lamp',    'Lighting')
) t(product_key, product_id, product_name, category);
CREATE TABLE dim_month AS SELECT * FROM (VALUES (202603, '2026-03'), (202604, '2026-04')) t(month_key, year_month);
CREATE TABLE fact_sales AS SELECT * FROM (VALUES
  (202603, 1, 10, 300.00), (202603, 2, 5, 225.00), (202603, 3, 8, 200.00),
  (202604, 1,  6, 180.00), (202604, 3, 4, 100.00)
) t(month_key, product_key, units_sold, sales_amount);
CREATE TABLE fact_returns AS SELECT * FROM (VALUES
  (202603, 1, 1, 30.00), (202603, 1, 1, 30.00), (202603, 3, 2, 50.00),
  (202604, 2, 1, 45.00)
) t(month_key, product_key, units_returned, refund_amount);
```

### Example 1: drill across sales and returns

```sql
WITH s AS (
  SELECT m.year_month, p.category, SUM(f.units_sold) AS units_sold
  FROM fact_sales f JOIN dim_month m USING (month_key) JOIN dim_product p USING (product_key)
  GROUP BY ALL),
r AS (
  SELECT m.year_month, p.category, SUM(f.units_returned) AS units_returned
  FROM fact_returns f JOIN dim_month m USING (month_key) JOIN dim_product p USING (product_key)
  GROUP BY ALL)
SELECT year_month, category,
       COALESCE(units_sold, 0) AS units_sold, COALESCE(units_returned, 0) AS units_returned,
       ROUND(COALESCE(units_returned, 0) / NULLIF(units_sold, 0), 3) AS return_rate
FROM s FULL JOIN r USING (year_month, category)
ORDER BY year_month, category;
```

| year_month | category | units_sold | units_returned | return_rate |
| :--- | :--- | ---: | ---: | ---: |
| 2026-03 | Lighting | 8 | 2 | 0.25 |
| 2026-03 | Small appliances | 15 | 2 | 0.133 |
| 2026-04 | Lighting | 4 | 0 | 0.0 |
| 2026-04 | Small appliances | 6 | 1 | 0.167 |

Each fact is aggregated on its own to (month, category), so neither can inflate the other.
The full outer join keeps combinations present in only one process, such as April lighting with no returns.
The join on `category` is only meaningful because both stars use the same product dimension; that is conformance doing its job.

### Example 2: why fact tables must not be joined directly

```sql
SELECT p.category, SUM(s.units_sold) AS units_sold, SUM(r.units_returned) AS units_returned
FROM fact_sales s
JOIN fact_returns r ON r.month_key = s.month_key AND r.product_key = s.product_key
JOIN dim_product p ON p.product_key = s.product_key
WHERE s.month_key = 202603
GROUP BY ALL ORDER BY p.category;
```

| category | units_sold | units_returned |
| :--- | ---: | ---: |
| Lighting | 8 | 2 |
| Small appliances | 20 | 2 |

March small-appliance sales were 15, not 20.
P1 has two return rows in March, so its 10 sold units were counted twice, and P2, with no returns, was dropped by the inner join.
Two errors in opposite directions can even cancel out on a test dataset, which is why this bug survives review; drill across instead.

### Example 3: test that a departmental copy conforms

Marketing maintains its own product list for campaign tooling.
Before its data is combined with enterprise facts, check it against the conformed dimension:

```sql
CREATE TABLE marketing_dim_product AS SELECT * FROM (VALUES
  ('P1', 'Kettle',  'Small appliances'),
  ('P2', 'Toaster', 'Kitchen electricals'),
  ('P3', 'Lamp',    'Lighting'),
  ('P9', 'Heater',  'Climate')
) t(product_id, product_name, category);

SELECT COALESCE(e.product_id, m.product_id) AS product_id,
       e.category AS enterprise_category, m.category AS marketing_category,
       CASE WHEN e.product_id IS NULL THEN 'missing from enterprise'
            WHEN m.product_id IS NULL THEN 'missing from marketing'
            ELSE 'attribute differs' END AS issue
FROM dim_product e FULL JOIN marketing_dim_product m USING (product_id)
WHERE e.product_id IS NULL OR m.product_id IS NULL OR e.category IS DISTINCT FROM m.category
ORDER BY product_id;
```

| product_id | enterprise_category | marketing_category | issue |
| :--- | :--- | :--- | :--- |
| P2 | Small appliances | Kitchen electricals | attribute differs |
| P9 | NULL | Climate | missing from enterprise |

Any row here means a campaign report grouped by marketing's category will not reconcile with sales grouped by the enterprise category.
The fix is organisational as much as technical: marketing either consumes the conformed dimension or its steward agrees a change to it.

## Pitfalls

- Building departmental marts with their own copies of shared dimensions, then trying to integrate them later.
- Designing a conformed dimension for the first mart only, so the second process needs a breaking change.
- Joining two fact tables directly instead of drilling across.
- Treating the bus matrix as documentation produced once, rather than the living roadmap and scope contract.
- Starting an Inmon-style enterprise model so broad that nothing reaches users for a year.
- Calling dimensions "conformed" when only their names match and their keys or attribute values differ.
- Conforming facts by name only, so "revenue" means gross in one star and net in another.
- Skipping stewardship: without an owner, every team edits the conformed dimension for its own needs.

## Interview questions

> [!question]- model-edw-kimball-vs-inmon | What is the core difference between the Kimball and Inmon architectures?
> Inmon integrates sources in a normalized enterprise warehouse first and derives marts from it.
> Kimball integrates through conformed dimensions shared by process-oriented dimensional stars, which together are the warehouse.

> [!question]- model-edw-bus-matrix | What is an enterprise bus matrix and what is it used for?
> A grid of business processes as rows and conformed dimensions as columns, marking which process uses which dimension.
> It prioritises the rollout, shows which dimensions must be conformed first and which drill-across questions are possible.

> [!question]- model-edw-drill-across | How do you compute a metric that needs two fact tables?
> Aggregate each fact separately to the shared conformed attributes, then full outer join the results.
> Joining the fact tables directly is many-to-many and inflates or drops rows.

> [!question]- model-edw-conformed-why | Why are conformed dimensions the integration mechanism in a Kimball warehouse?
> Facts from different processes can only be compared when their dimension keys and attribute values mean the same thing.
> Building each shared dimension once and reusing it guarantees that by construction.

> [!question]- model-edw-first-row | Which business process should a new warehouse model first?
> One with high business value and clean, accessible source data, usually sales or orders.
> Build its conformed dimensions for the whole bus, not just for that mart.

> [!question]- model-edw-hybrid | What does a typical modern warehouse take from each school?
> An Inmon-like integration layer (raw history, normalized or Data Vault) for identity and auditability.
> Kimball-style conformed dimensional marts for consumption.

> [!question]- model-edw-conformed-facts | What is a conformed fact?
> A measure that appears in several fact tables with the same definition and units, so it can be compared or combined.
> Measures with different definitions must get different names.

> [!question]- model-edw-incremental-risk | What is the main risk of incremental, row-by-row warehouse delivery and how do you limit it?
> Conformed dimensions designed for the first process may need breaking changes for later ones.
> Design the most widely shared dimensions for the whole bus matrix up front and govern changes as contracts.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 1 (Kimball and Inmon architectures compared), ch. 2 (techniques overview) and ch. 4 (the bus matrix and conformed dimensions).
- W. H. Inmon, *Building the Data Warehouse*, 4th ed. (Wiley, 2005) - the integrated, normalized EDW approach.
- Kimball Group, [Enterprise Data Warehouse Bus Architecture](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/kimball-data-warehouse-bus-architecture/) - the bus matrix and conformance in Kimball's words.
- [Data Warehouse Architecture](../06-Data-Architecture/02-Data-Warehouse-Architecture.md) - the platform side of the warehouse.
