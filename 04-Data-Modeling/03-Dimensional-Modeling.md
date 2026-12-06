---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [normalization-and-denormalization]
est_hours: 3
aliases: [Kimball, Star schema, Snowflake schema, Four-step process]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1-3, Kimball Group - Dimensional Modeling Techniques https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/, Adamson - Star Schema The Complete Reference ch. 1-3, Examples executed on DuckDB v2.0.1]
---

# Dimensional Modeling

## TL;DR

- A dimensional model splits data into facts (numeric measurements of a business process event, at a declared grain) and dimensions (the descriptive context you filter and group by).
- Kimball's four steps are: select the business process, declare the grain, identify the dimensions, identify the facts; the grain is declared before any column is chosen.
- A star schema has one fact table joined to denormalized dimensions by surrogate keys, so every query has the same shape: filter and group on dimension attributes, aggregate fact columns.
- A snowflake normalizes dimensions into sub-tables; it returns the same answers with more joins and rarely saves meaningful space on columnar engines.
- Dimensional models suit BI tools and people because the join paths are fixed and few, attribute names match business vocabulary, and additive facts aggregate correctly along any dimension.

## Learning objectives

- Apply the Kimball four-step design process to a business process.
- Build star and snowflake schemas and explain their trade-offs.
- Declare fact grain and choose dimensions and measures consistent with it.
- Explain why dimensional models suit BI tools and humans.

## Core concepts

### The problem a dimensional model solves

A normalized operational schema answers "what is the current state of order 101" in one indexed lookup, and answers "revenue by month, department and region for weekdays" with a seven-table join that only someone who knows the application can write.
Analysts ask the second kind of question all day, through BI tools that generate SQL from drag-and-drop.
Ralph Kimball's dimensional modeling, popularised in *The Data Warehouse Toolkit* (first edition 1996, third edition 2013), reorganises data around business processes so that every such question has the same simple shape.
The cost is redundancy in the dimensions and an ETL layer that must maintain keys and history, which [Normalization and Denormalization](02-Normalization-and-Denormalization.md) explains is an acceptable trade in a rebuildable read layer.

### Facts and dimensions

- A **fact table** records measurements of a business process event, one row per event at the declared grain: a sales line, a payment, a daily account balance.
  Its columns are foreign keys to dimensions, optional degenerate dimensions such as a transaction number, and numeric measures.
- A **dimension table** describes the who, what, where, when and why of the event: customer, product, store, date, promotion.
  It is wide (often dozens of textual attributes), short relative to the fact, and denormalized so each attribute is one join away.
- **Measures** are the numbers you aggregate; the best are additive across every dimension, such as quantity and amount.
  Measures that cannot be summed across some dimensions (balances, ratios) are covered in [Fact Table Types](04-Fact-Table-Types.md).

Dimensions are joined to facts on **surrogate keys**, meaningless integers owned by the warehouse rather than the source's natural keys.
They insulate the warehouse from source key changes, allow several versions of a dimension member for history, and let a special row represent "unknown"; [Keys: Surrogate, Natural and Hash](14-Keys-Surrogate-Natural-and-Hash.md) covers why and how.

### The four-step design process

```mermaid
flowchart LR
    A[1. Select the business process] --> B[2. Declare the grain]
    B --> C[3. Identify the dimensions]
    C --> D[4. Identify the facts]
    D -->|a measure or dimension does not fit the grain| B
```

1. **Select the business process.**
   Model an operational activity that generates events (retail sales, order fulfilment, claims processing), not a department or a report.
   One process becomes one fact table, so the same process is not modeled twice by two teams.
2. **Declare the grain.**
   State exactly what one fact row represents, preferably the atomic grain the source captures: "one row per product scanned on a POS transaction".
   This is the general grain discipline from [Data Modeling Fundamentals](01-Data-Modeling-Fundamentals.md) applied to a fact table.
3. **Identify the dimensions.**
   Ask which descriptive context has a single value for each row at that grain: date, product, store, customer, promotion, cashier.
   A candidate with many values per row (all promotions applied to a basket) does not fit and needs a bridge or a different grain.
4. **Identify the facts.**
   Keep only measures that are true at the declared grain: quantity and extended amount per scanned line, but not a basket-level discount unless it is allocated to lines.

The loop back from step 4 to step 2 is the important part.
When a measure or a dimension does not fit, the answer is never to bend the grain silently; either choose a different grain or create a separate fact table at the grain where it fits.

### Star and snowflake

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : "date_key"
    DIM_PRODUCT ||--o{ FACT_SALES : "product_key"
    DIM_STORE ||--o{ FACT_SALES : "store_key"
    DIM_CUSTOMER ||--o{ FACT_SALES : "customer_key"
    FACT_SALES {
        int date_key
        int product_key
        int store_key
        int customer_key
        string transaction_id
        int quantity
        decimal sales_amount
        decimal cost_amount
    }
    DIM_PRODUCT {
        int product_key
        string product_id
        string product_name
        string category
        string department
    }
```

In a **star**, the product dimension carries `category` and `department` directly, so the product hierarchy costs one join.
In a **snowflake**, those levels move to their own tables (`dim_category`, `dim_department`) and the hierarchy costs three joins.

| Aspect | Star | Snowflake |
| :--- | :--- | :--- |
| Joins per hierarchy | One | One per level |
| Storage on columnar engines | Slightly larger dimensions; dimensions are small anyway | Marginally smaller |
| BI usability | Simple, predictable | Users must know the chain of joins |
| Hierarchy maintenance | Rename touches many dimension rows | Rename touches one row |
| Shared sub-dimensions | Duplicated attributes | Possible to reuse (for example a geography table) |

Kimball recommends stars and accepts limited snowflaking only for large, shared sub-dimensions ("outriggers").
On modern columnar warehouses the storage argument for snowflaking has nearly disappeared, as the measured example in [Normalization and Denormalization](02-Normalization-and-Denormalization.md) shows, while the extra joins remain.

### Why dimensional models suit BI tools and people

- **One query shape.**
  Every analytical question is "filter and group on dimension attributes, aggregate fact measures", so a BI tool can generate SQL for any combination of attributes without knowing the domain.
- **Fixed, few join paths.**
  Every dimension joins to the fact by one key, so there is exactly one way to join and no ambiguous paths that produce different answers.
- **Business vocabulary.**
  Columns are named and decoded for people (`loyalty_tier = 'Gold'`, not `lt_cd = 3`), which is also what makes semantic layers easy to build on top; see [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md).
- **Graceful extension.**
  A new attribute is a new dimension column, a new dimension is a new foreign key, and a new measure at the same grain is a new fact column, none of which changes existing query results.
- **Engine support.**
  Optimizers recognise star joins: small dimensions are broadcast or hashed, and dimension filters can be pushed into the fact scan as runtime join filters, which is why star schemas remain fast at scale; see [MPP Warehouse Query Execution](../08-Batch-Processing/12-MPP-Warehouse-Query-Execution.md).

### What the rest of this section adds

A dimensional design is rarely finished with one star.
Different fact table shapes are in [Fact Table Types](04-Fact-Table-Types.md), dimension patterns such as role-playing, junk and bridge tables in [Dimension Design Patterns](05-Dimension-Design-Patterns.md), history in [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md), and sharing dimensions across stars through the bus matrix in [Enterprise Data Warehouse Design](07-Enterprise-Data-Warehouse-Design.md).

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1).
The design follows the four steps: the process is retail sales, the grain is one row per product line on a POS transaction, the dimensions are date, product, store and customer, and the facts are quantity, sales amount and cost amount.

```sql
CREATE TABLE dim_date AS
SELECT CAST(strftime(d, '%Y%m%d') AS INT) AS date_key, d::DATE AS full_date,
       strftime(d, '%Y-%m') AS year_month, dayname(d) AS day_name,
       isodow(d) IN (6, 7) AS is_weekend
FROM range(DATE '2026-03-01', DATE '2026-03-08', INTERVAL 1 DAY) r(d);
CREATE TABLE dim_product AS SELECT * FROM (VALUES
  (1, 'P1', 'Kettle',  'Small appliances', 'Kitchen'),
  (2, 'P2', 'Toaster', 'Small appliances', 'Kitchen'),
  (3, 'P3', 'Lamp',    'Lighting',         'Living'),
  (4, 'P4', 'Rug',     'Textiles',         'Living')
) t(product_key, product_id, product_name, category, department);
CREATE TABLE dim_store AS SELECT * FROM (VALUES
  (1, 'S01', 'Pune Central', 'West'),
  (2, 'S02', 'Mumbai Docks', 'West'),
  (3, 'S03', 'Delhi North',  'North')
) t(store_key, store_id, store_name, region);
CREATE TABLE dim_customer AS SELECT * FROM (VALUES
  (0, 'UNKNOWN', 'Unknown', 'Unknown'),
  (1, 'C1', 'Asha', 'Gold'),
  (2, 'C2', 'Ben',  'Silver')
) t(customer_key, customer_id, customer_name, loyalty_tier);
CREATE TABLE fact_sales AS SELECT * FROM (VALUES
  (20260301, 1, 1, 1, 'T1001', 1, 2,  60.00, 36.00),
  (20260301, 3, 1, 1, 'T1001', 2, 1,  25.00, 10.00),
  (20260302, 2, 2, 2, 'T1002', 1, 1,  45.00, 27.00),
  (20260303, 1, 3, 0, 'T1003', 1, 3,  90.00, 54.00),
  (20260303, 4, 3, 0, 'T1003', 2, 1, 120.00, 70.00),
  (20260307, 3, 2, 1, 'T1004', 1, 2,  50.00, 20.00),
  (20260307, 1, 1, 2, 'T1005', 1, 1,  30.00, 18.00)
) t(date_key, product_key, store_key, customer_key, transaction_id, line_no, quantity, sales_amount, cost_amount);
```

### Example 1: the canonical star query

```sql
SELECT d.year_month, p.department, s.region,
       SUM(f.quantity) AS units, SUM(f.sales_amount) AS revenue,
       SUM(f.sales_amount - f.cost_amount) AS gross_margin
FROM fact_sales f
JOIN dim_date d     ON f.date_key = d.date_key
JOIN dim_product p  ON f.product_key = p.product_key
JOIN dim_store s    ON f.store_key = s.store_key
WHERE NOT d.is_weekend
GROUP BY ALL ORDER BY d.year_month, p.department, s.region;
```

| year_month | department | region | units | revenue | gross_margin |
| :--- | :--- | :--- | ---: | ---: | ---: |
| 2026-03 | Kitchen | North | 3 | 90.00 | 36.00 |
| 2026-03 | Kitchen | West | 1 | 45.00 | 18.00 |
| 2026-03 | Living | North | 1 | 120.00 | 50.00 |

1 March 2026 is a Sunday and 7 March a Saturday, so the `is_weekend` attribute removes four lines without any date arithmetic in the query.
That is the point of a date dimension: calendar logic is computed once in a table, not re-derived in every report.
Swapping `p.department` for `p.category` or `s.region` for `s.store_name` changes nothing else in the query, which is what lets a BI tool generate it.

### Example 2: a snowflake returns the same answer with more joins

```sql
CREATE TABLE dim_department AS
SELECT ROW_NUMBER() OVER (ORDER BY department) AS department_key, department
FROM (SELECT DISTINCT department FROM dim_product);
CREATE TABLE dim_category AS
SELECT ROW_NUMBER() OVER (ORDER BY category) AS category_key, category, dd.department_key
FROM (SELECT DISTINCT category, department FROM dim_product) c JOIN dim_department dd USING (department);
CREATE TABLE dim_product_sf AS
SELECT p.product_key, p.product_id, p.product_name, c.category_key
FROM dim_product p JOIN dim_category c USING (category);

CREATE VIEW star AS
SELECT p.department, SUM(f.sales_amount) AS revenue
FROM fact_sales f JOIN dim_product p USING (product_key) GROUP BY ALL;
CREATE VIEW snowflake AS
SELECT dd.department, SUM(f.sales_amount) AS revenue
FROM fact_sales f JOIN dim_product_sf p USING (product_key)
JOIN dim_category c USING (category_key) JOIN dim_department dd USING (department_key) GROUP BY ALL;

SELECT 'star' AS schema, department, revenue FROM star
UNION ALL SELECT 'snowflake', department, revenue FROM snowflake
ORDER BY schema DESC, department;
```

| schema | department | revenue |
| :--- | :--- | ---: |
| star | Kitchen | 225.00 |
| star | Living | 195.00 |
| snowflake | Kitchen | 225.00 |
| snowflake | Living | 195.00 |

A symmetric `EXCEPT` between the two views returns `differing_rows = 0`.
The snowflake query needs three joins for a question the star answers with one, and every BI user must know the chain `product -> category -> department`.

### Example 3: a degenerate dimension recovers the basket

The transaction number has no attributes of its own, so it stays on the fact as a degenerate dimension instead of becoming a one-column dimension table.

```sql
SELECT f.transaction_id, COUNT(*) AS lines, SUM(f.sales_amount) AS basket_value,
       STRING_AGG(p.product_name, ', ' ORDER BY f.line_no) AS products
FROM fact_sales f JOIN dim_product p USING (product_key)
GROUP BY f.transaction_id ORDER BY f.transaction_id;
```

| transaction_id | lines | basket_value | products |
| :--- | ---: | ---: | :--- |
| T1001 | 2 | 85.00 | Kettle, Lamp |
| T1002 | 1 | 45.00 | Toaster |
| T1003 | 2 | 210.00 | Kettle, Rug |
| T1004 | 1 | 50.00 | Lamp |
| T1005 | 1 | 30.00 | Kettle |

Because the grain is the line, not the basket, basket analysis is still possible by grouping on the degenerate key.
A basket-grain fact table could not answer "which products sell together".

### Example 4: referential integrity and the unknown member

```sql
SELECT 'customer' AS dimension, COUNT(*) FILTER (WHERE c.customer_key IS NULL) AS orphan_fact_rows
FROM fact_sales f LEFT JOIN dim_customer c USING (customer_key)
UNION ALL SELECT 'product', COUNT(*) FILTER (WHERE p.product_key IS NULL)
FROM fact_sales f LEFT JOIN dim_product p USING (product_key)
ORDER BY dimension;

SELECT c.loyalty_tier, COUNT(*) AS lines, SUM(f.sales_amount) AS revenue
FROM fact_sales f JOIN dim_customer c USING (customer_key) GROUP BY ALL ORDER BY c.loyalty_tier;
```

| dimension | orphan_fact_rows |
| :--- | ---: |
| customer | 0 |
| product | 0 |

| loyalty_tier | lines | revenue |
| :--- | ---: | ---: |
| Gold | 3 | 135.00 |
| Silver | 2 | 75.00 |
| Unknown | 2 | 210.00 |

The anonymous transaction T1003 points at customer key 0, an explicit "Unknown" row, instead of a NULL foreign key.
Every fact row therefore joins with an inner join, and the 210.00 of anonymous revenue is visible as its own group instead of silently disappearing.
The same orphan check for date and store also returns 0; run it as a test on every load.
Unknown, late-arriving and inferred members are covered in [Dimension Design Patterns](05-Dimension-Design-Patterns.md).

### Example 5: aggregates are built from the atomic grain

```sql
CREATE TABLE agg_sales_day_store AS
SELECT date_key, store_key, SUM(quantity) AS units, SUM(sales_amount) AS revenue, COUNT(*) AS line_count
FROM fact_sales GROUP BY ALL;

SELECT (SELECT COUNT(*) FROM fact_sales) AS atomic_rows,
       (SELECT COUNT(*) FROM agg_sales_day_store) AS aggregate_rows,
       (SELECT SUM(sales_amount) FROM fact_sales) AS atomic_revenue,
       (SELECT SUM(revenue) FROM agg_sales_day_store) AS aggregate_revenue;
```

| atomic_rows | aggregate_rows | atomic_revenue | aggregate_revenue |
| ---: | ---: | ---: | ---: |
| 7 | 5 | 420.00 | 420.00 |

The aggregate loses product and customer, so it can no longer answer product questions, but it reconciles exactly to the atomic fact on every measure it keeps.
Keeping the atomic table and adding aggregates is the dimensional answer to "detail or speed": you get both, and the reconciliation query is the test that keeps them in sync.

## Pitfalls

- Modeling a report or a department instead of a business process, so two teams build overlapping fact tables with different numbers.
- Declaring a coarse grain ("daily sales by store") as the only fact table, which makes product and basket questions impossible later.
- Mixing grains in one fact table, such as order-level shipping charges on line rows.
- Leaving codes and flags undecoded in dimensions (`Y`/`N`, numeric status codes), which pushes decoding logic into every report.
- Using NULL foreign keys on facts instead of an unknown member row, so inner joins silently drop revenue.
- Joining on natural keys from the source, which breaks history and fails when the source reuses or changes keys.
- Snowflaking every hierarchy on a columnar warehouse, paying extra joins for negligible storage savings.
- Putting measures in dimensions (a customer's "lifetime value" updated in place) where they cannot be aggregated over time correctly.

## Interview questions

> [!question]- model-dim-four-steps | What are Kimball's four design steps, in order?
> Select the business process, declare the grain, identify the dimensions, identify the facts.
> Grain comes before columns because it decides which dimensions and measures can be true for one row.

> [!question]- model-dim-fact-vs-dim | How do you decide whether an attribute belongs in a fact or a dimension?
> Numeric values measured by the event and meant to be aggregated are facts.
> Descriptive context used to filter, group or label, including most text, belongs in dimensions.

> [!question]- model-dim-star-vs-snowflake | Why does Kimball prefer a star to a snowflake?
> A star gives one join per dimension and a predictable query shape for people and BI tools.
> A snowflake returns the same answers with more joins and saves little storage, especially on columnar engines.

> [!question]- model-dim-measure-does-not-fit | A stakeholder wants an order-level shipping fee on a line-grain sales fact. What do you do?
> Either allocate the fee to lines with a documented rule so it is additive at line grain, or build a separate order-grain fact.
> Copying the order-level fee onto every line mixes grains and overcounts when summed.

> [!question]- model-dim-atomic-grain | Why start with the atomic grain rather than the grain of today's reports?
> Atomic data can answer any future question by aggregation, while a coarse grain permanently discards detail.
> Speed is recovered with aggregates built from and reconciled to the atomic fact.

> [!question]- model-dim-bi-fit | Why do BI tools work so well on star schemas?
> Every query is "filter and group on dimension attributes, aggregate fact measures" over fixed single-key join paths.
> The tool can generate correct SQL for any attribute combination without domain knowledge.

> [!question]- model-dim-degenerate | What is a degenerate dimension and why keep it on the fact?
> A dimension key with no attributes of its own, such as a transaction or invoice number.
> It groups fact rows into their parent document without a pointless one-column dimension table.

> [!question]- model-dim-unknown-member | Why use an unknown member row instead of a NULL foreign key?
> Every fact row then joins with an inner join, so no measure silently disappears.
> The unknown bucket also makes the data-quality gap visible in reports.

> [!question]- model-dim-surrogate | Why do dimensions join to facts on surrogate keys rather than source natural keys?
> Surrogates insulate the warehouse from source key changes and reuse, allow several historical versions of one member, and support special rows such as unknown.
> Integer keys also keep the large fact table narrow.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 1-3 - the dimensional primer, the techniques overview and the retail sales case this note follows.
- Kimball Group, [Dimensional Modeling Techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/) - the official one-page definitions of every technique.
- Christopher Adamson, *Star Schema: The Complete Reference* (McGraw-Hill, 2010), ch. 1-3 - star versus snowflake and outriggers in more depth.
- [Data Modeling Interview Problems](../18-Interview-Prep/04-Data-Modeling-Interview-Problems.md) - design stars for common interview domains.
