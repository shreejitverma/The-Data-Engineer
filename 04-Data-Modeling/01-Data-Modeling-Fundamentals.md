---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [relational-model-and-sql-basics]
est_hours: 2
aliases: [Conceptual logical physical model, ER modeling, Grain]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1-2, Simsion and Witt - Data Modeling Essentials 3rd ed., Chen - The Entity-Relationship Model 1976 ACM TODS 1(1), Kleppmann - Designing Data-Intensive Applications ch. 2, Examples executed on DuckDB v2.0.1]
---

# Data Modeling Fundamentals

## TL;DR

- A data model is a contract: it fixes what one row means, which keys identify it and how rows relate, so every consumer computes the same answer from the same data.
- Conceptual models name business entities and relationships, logical models add attributes, keys and cardinality, and physical models add types, partitioning and engine-specific layout.
- Cardinality and optionality decide join behaviour: joining across a one-to-many relationship repeats the parent row, which silently inflates any parent-level measure.
- Grain is the precise meaning of one row ("one row per order line"), and declaring it comes first because every key, measure and join follows from it.
- Business processes produce events (orders, payments, shipments) that become facts; the nouns those events reference (customer, product, store) become entities or dimensions.

## Learning objectives

- Distinguish conceptual, logical and physical models and say which decisions belong at each level.
- Draw entity-relationship diagrams with correct cardinality and optionality and read them as join behaviour.
- Explain grain, write a grain statement and test a table against it.
- Map business processes to the entities they reference and the events they emit.

## Core concepts

### Why model at all

Without an explicit model, every query author re-derives the meaning of each table from its column names and from whatever rows happen to be in it.
Two analysts then join the same tables differently and publish two revenue numbers, and nobody can say which is right because nothing written down defines "right".
A data model removes that ambiguity by fixing three things: what a row represents, which columns identify it, and how it relates to rows in other tables.
The cost is up-front design work and a schema that resists casual change, which is exactly the property you want for data many teams depend on.

Operational systems and analytical systems model for different goals.
An OLTP schema optimises for correct, concurrent writes of single business transactions, which is why it is normalized; an analytical schema optimises for scanning and aggregating history, which is why it is usually dimensional or wide.
[OLTP vs OLAP and HTAP](../03-Database-Internals/06-OLTP-vs-OLAP-and-HTAP.md) covers the workload side; this section covers the modeling side.

### Three levels of model

| Level | Audience | Contains | Leaves out | Typical artefact |
| :--- | :--- | :--- | :--- | :--- |
| Conceptual | Business owners, product | Entities, relationships, business rules in plain words | Attributes, keys, types | Box-and-line diagram, glossary |
| Logical | Data and analytics engineers | Attributes, primary and foreign keys, cardinality, optionality, grain | Storage engine, partitioning, indexes | ER diagram, dbt model contracts |
| Physical | Engine and platform owners | Data types, nullability, partitioning, clustering, sort keys, compression | Business vocabulary | DDL, table-format properties |

The levels exist so that decisions are made once and by the right people.
"Can an order have no customer?" is a conceptual business rule; "is `customer_id` nullable?" is its logical consequence; "cluster the fact table by `order_date`" is a physical choice that must not change the answer to any query.
A frequent failure is skipping straight to physical DDL, which hard-codes accidental decisions (a free-text status column, a missing key) that later look like requirements.

### Entity-relationship modeling, the data-engineering reading

Peter Chen's 1976 entity-relationship model describes the world as entities (things with identity), attributes and relationships, and crow's foot notation is the common way to draw it.
The full notation, integrity rules and a schema design case study live in the sibling DBMS notes linked at the end; the point for data engineering is that every relationship line is a statement about join behaviour.

```mermaid
erDiagram
    CUSTOMER ||--o{ ORDER : places
    ORDER ||--|{ ORDER_LINE : contains
    PRODUCT ||--o{ ORDER_LINE : "appears on"
    ORDER ||--o{ SHIPMENT : "ships in"
```

Each end of a line carries two marks: the inner mark is optionality (zero allowed or not) and the outer mark is cardinality (one or many).
Read `CUSTOMER ||--o{ ORDER` as "each order belongs to exactly one customer, and a customer has zero or more orders".
Those marks translate directly into pipeline behaviour:

- **Optionality** decides inner versus outer joins.
  A customer with zero orders disappears from an inner join, so "customers by order count" must be a left join from customers.
- **Cardinality** decides fan-out.
  Joining orders to shipments repeats each order once per shipment, so any order-level measure summed after that join is overcounted.
- **Many-to-many** relationships (product to promotion, patient to diagnosis) have no correct direct join; they need an associative table, which dimensional modeling calls a bridge (see [Dimension Design Patterns](05-Dimension-Design-Patterns.md)).

Source systems rarely document their cardinality, and the documentation that exists is often wrong.
A data engineer verifies cardinality by profiling the data, as Example 1 does, and then enforces it with tests rather than trusting the diagram.

### Grain: the first decision

The grain of a table is the business meaning of one row, stated precisely enough that you can tell whether two rows are duplicates.
"One row per order line as captured by the order system" is a grain; "order data" is not.
Grain comes first because everything else depends on it:

- The primary key is the set of columns that is unique at that grain.
- A measure belongs in the table only if it is true at that grain; an order-level shipping fee does not belong on an order-line row unless it is allocated.
- A dimension can attach only if it has a single value per row at that grain.
- Joins between tables of different grain must aggregate one side first or accept fan-out.

Finer grain is almost always the safer choice for stored data, because you can aggregate a fine grain up but never disaggregate a coarse one.
The cost is volume: a per-event table can be thousands of times larger than its daily rollup, which is why aggregates are built on top of an atomic table rather than instead of it.
The dimensional version of this rule, the "declare the grain" step of Kimball's four-step process, is in [Dimensional Modeling](03-Dimensional-Modeling.md).

> [!IMPORTANT]
> A table whose rows mean different things (header rows and line rows, daily and monthly rows, current and historical rows without a flag) has mixed grain.
> Mixed grain is the most common root cause of numbers that are "a bit too high" and it cannot be fixed downstream without knowing which rows are which.

### From business processes to entities and events

Model the business, not the source schema.
Start from business processes, which are the verbs of the organisation: a customer places an order, a warehouse ships it, finance invoices it, the customer pays.
Each process emits events at a natural grain, and each event references nouns: the customer, the product, the warehouse, the date.

```mermaid
flowchart LR
    P[Business process] --> E[Event at a declared grain]
    E --> M[Measures true at that grain]
    E --> N[Nouns the event references]
    N --> D[Entities or dimensions with attributes]
    E --> F[Fact or event table]
```

This split drives most of analytical modeling.
Events are immutable once they have happened, so they append; entities have state that changes, so they need a strategy for history (see [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md)).
A practical workshop question for each process is: "what is the smallest thing that happens, what do we measure when it happens, and what do we need to slice it by?"

### Choosing a modeling style

The fundamentals above apply to every style; the styles differ in what they optimise.

| Style | Optimises for | Home note |
| :--- | :--- | :--- |
| Normalized (3NF) | Write correctness, no redundancy | [Normalization and Denormalization](02-Normalization-and-Denormalization.md) |
| Dimensional (star) | Query simplicity and BI performance | [Dimensional Modeling](03-Dimensional-Modeling.md) |
| Data Vault | Auditable integration of many changing sources | [Data Vault](08-Data-Vault.md) |
| Wide table (OBT) | Fewest joins on columnar engines | [Wide Tables and One Big Table](09-Wide-Tables-and-One-Big-Table.md) |
| Event and activity | Behavioural analytics over a single stream | [Event and Activity Modeling](11-Event-and-Activity-Modeling.md) |
| Access-pattern NoSQL | Predictable single-key reads at scale | [Access-Pattern-Driven NoSQL Modeling](12-Access-Pattern-Driven-NoSQL-Modeling.md) |

Most warehouses combine several: normalized or vault-style integration in the middle, dimensional or wide tables for consumption.

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1) on this small order domain:

```sql
CREATE TABLE customers AS SELECT * FROM (VALUES
  (1, 'Asha',  'IN'),
  (2, 'Ben',   'US'),
  (3, 'Chloe', 'FR')
) t(customer_id, name, country);
CREATE TABLE orders AS SELECT * FROM (VALUES
  (101, 1, DATE '2026-03-01', 120.00),
  (102, 1, DATE '2026-03-02',  80.00),
  (103, 2, DATE '2026-03-02', 200.00)
) t(order_id, customer_id, order_date, order_total);
CREATE TABLE order_lines AS SELECT * FROM (VALUES
  (101, 1, 'P1', 2,  60.00),
  (101, 2, 'P2', 1,  60.00),
  (102, 1, 'P3', 4,  80.00),
  (103, 1, 'P1', 5, 200.00)
) t(order_id, line_no, product_id, qty, line_amount);
CREATE TABLE shipments AS SELECT * FROM (VALUES
  (9001, 101, DATE '2026-03-03'),
  (9002, 101, DATE '2026-03-05'),
  (9003, 103, DATE '2026-03-04')
) t(shipment_id, order_id, ship_date);
```

### Example 1: profile cardinality instead of trusting the diagram

```sql
SELECT 'customer -> orders' AS relationship,
       MIN(n) AS min_children, MAX(n) AS max_children,
       COUNT(*) FILTER (WHERE n = 0) AS parents_without_children
FROM (SELECT c.customer_id, COUNT(o.order_id) AS n
      FROM customers c LEFT JOIN orders o USING (customer_id) GROUP BY c.customer_id)
UNION ALL
SELECT 'order -> shipments', MIN(n), MAX(n), COUNT(*) FILTER (WHERE n = 0)
FROM (SELECT o.order_id, COUNT(s.shipment_id) AS n
      FROM orders o LEFT JOIN shipments s USING (order_id) GROUP BY o.order_id)
ORDER BY relationship;
```

| relationship | min_children | max_children | parents_without_children |
| :--- | ---: | ---: | ---: |
| customer -> orders | 0 | 2 | 1 |
| order -> shipments | 0 | 2 | 1 |

`min_children = 0` proves the relationship is optional on the child side, so inner joins will drop parents.
`max_children = 2` on order to shipments proves it is one-to-many, not one-to-one as a "ship date on the order" mental model assumes.
Run this profile on real source data before designing any join, and keep it as a test afterwards.

### Example 2: fan-out across a one-to-many join

```sql
SELECT 'orders only' AS query, SUM(order_total) AS revenue FROM orders
UNION ALL
SELECT 'orders join shipments', SUM(o.order_total)
FROM orders o JOIN shipments s USING (order_id)
UNION ALL
SELECT 'orders join lines', SUM(o.order_total)
FROM orders o JOIN order_lines l USING (order_id)
ORDER BY query;
```

| query | revenue |
| :--- | ---: |
| orders join lines | 520.00 |
| orders join shipments | 440.00 |
| orders only | 400.00 |

Order 101 has two shipments and two lines, so each join repeats its 120.00 once more.
The shipment join also drops order 102, which has no shipment, so its number is both inflated and incomplete.
The fix is to aggregate the many side to the grain of the measure before joining, or to keep the measure at the grain where it is true.

### Example 3: mixed grain from copying a header measure onto lines

```sql
CREATE TABLE order_lines_wide AS
SELECT l.order_id, l.line_no, l.product_id, l.line_amount, o.order_total
FROM order_lines l JOIN orders o USING (order_id);

SELECT SUM(line_amount) AS sum_line_amount,
       SUM(order_total) AS naive_sum_order_total,
       SUM(order_total) FILTER (WHERE line_no = 1) AS header_once
FROM order_lines_wide;
```

| sum_line_amount | naive_sum_order_total | header_once |
| ---: | ---: | ---: |
| 400.00 | 520.00 | 400.00 |

`order_total` is an order-grain fact stored on a line-grain table, so the table now has two grains in one row.
`header_once` recovers the right answer only because the reader knows the trick; a BI tool summing the column will not.
Either drop the header measure, or allocate it to lines (here the line amounts already sum to the order total), so every measure is additive at the table's grain.

### Example 4: test the declared grain

```sql
SELECT 'order_lines (order_id, line_no)' AS declared_grain,
       COUNT(*) AS row_count,
       COUNT(DISTINCT (order_id, line_no)) AS distinct_keys
FROM order_lines
UNION ALL
SELECT 'order_lines (order_id, product_id)', COUNT(*), COUNT(DISTINCT (order_id, product_id))
FROM order_lines
UNION ALL
SELECT 'orders join shipments (order_id)', COUNT(*), COUNT(DISTINCT order_id)
FROM orders JOIN shipments USING (order_id)
ORDER BY declared_grain;
```

| declared_grain | row_count | distinct_keys |
| :--- | ---: | ---: |
| order_lines (order_id, line_no) | 4 | 4 |
| order_lines (order_id, product_id) | 4 | 4 |
| orders join shipments (order_id) | 3 | 2 |

A grain holds when `row_count = distinct_keys`.
The join result fails for `order_id`, confirming it is no longer at order grain.
`(order_id, product_id)` passes on this sample, but the business allows the same product on two lines of one order, so it is not the grain: a uniqueness test proves a candidate key false, never true.
Encode the real grain as a uniqueness test in the pipeline (a dbt `unique` test or an equivalent assertion) so a source change that breaks it fails loudly.

## Pitfalls

- Copying the source system's schema into the warehouse and calling it a model; it encodes the application's write concerns, not the business's questions.
- Declaring grain after choosing columns, which produces tables with measures from two different grains.
- Trusting documented cardinality; a "one-to-one" relationship that becomes one-to-many after a product change inflates every downstream sum.
- Using inner joins across optional relationships and losing entities with no events, such as customers who never ordered.
- Storing only aggregated data because "nobody needs the detail", which makes every new question a re-ingestion project.
- Letting physical concerns leak into the logical model, for example splitting an entity across tables because one engine had a column limit.
- Modeling around today's dashboard rather than around the business process, so the next dashboard needs a new table.

## Interview questions

> [!question]- model-fund-three-levels | What belongs in a conceptual, a logical and a physical data model?
> Conceptual: entities, relationships and business rules in business language.
> Logical: attributes, keys, cardinality, optionality and grain, still engine-independent.
> Physical: types, nullability, partitioning, clustering and other engine-specific layout that must not change query answers.

> [!question]- model-fund-grain-first | Why is grain the first modeling decision?
> Grain defines what one row means, so it determines the primary key, which measures are valid and which dimensions can attach.
> Changing it later changes every downstream number, while choosing it first lets every other decision be checked against it.

> [!question]- model-fund-finer-grain | Why do warehouses usually store the finest available grain?
> You can always aggregate a fine grain to a coarse one but never recover detail from an aggregate.
> The cost is storage and scan volume, which is handled with aggregates built on top of the atomic table.

> [!question]- model-fund-fan-out | A revenue query that joins orders to shipments reports more than the orders table. What happened?
> Order to shipment is one-to-many, so the join repeats each order once per shipment and sums its revenue several times.
> Aggregate shipments to order grain first, or keep revenue at a grain where it is true.

> [!question]- model-fund-optionality | How does relationship optionality affect pipeline SQL?
> A zero-allowed side means some parents have no children, so an inner join silently drops them.
> Use an outer join from the side that must be complete and handle the resulting NULLs explicitly.

> [!question]- model-fund-mixed-grain | What is mixed grain and why is it dangerous?
> A table whose rows or columns are true at different grains, such as an order total stored on every order line.
> Any additive aggregation over the coarser measure overcounts, and the error is invisible without knowing the trick.

> [!question]- model-fund-grain-test | How do you test that a table is at its declared grain?
> Assert that the declared key columns are unique, for example count of rows equals count of distinct keys, and run it on every load.
> A passing test on a sample does not prove a key; the grain comes from the business rule and the test only catches violations.

> [!question]- model-fund-process-mapping | How do you turn a business process into a model?
> Identify the event the process emits at its finest natural grain, the measures true at that grain, and the nouns it references.
> Events become append-only fact or event tables and the nouns become entities or dimensions with a history strategy.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 1-2 - business processes, grain and the modeling vocabulary used in this section.
- Graeme Simsion and Graham Witt, *Data Modeling Essentials*, 3rd ed. (Morgan Kaufmann, 2005) - conceptual, logical and physical modeling in depth.
- Peter Chen, "The Entity-Relationship Model: Toward a Unified View of Data", ACM TODS 1(1), 1976 - the original ER paper.
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), ch. 2 - relational, document and graph data models compared.
- [Data Modeling Interview Problems](../18-Interview-Prep/04-Data-Modeling-Interview-Problems.md) - practice declaring grain under interview conditions.

## Related in the library

- [The-Distinguished-Engineer: Integrity and ER diagrams](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/02-integrity-er-diagram.md) - ER notation, entity and referential integrity rules.
- [The-Distinguished-Engineer: Schema design](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/02-schema-design.md) - a relational schema design case study at course level.
