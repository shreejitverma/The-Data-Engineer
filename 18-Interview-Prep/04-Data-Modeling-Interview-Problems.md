---
type: problem-set
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [dimensional-modeling, slowly-changing-dimensions]
est_hours: 4
aliases: [Data modeling interview questions, Schema design interview]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1-10, Linstedt and Olschimke - Building a Scalable Data Warehouse with Data Vault 2.0 ch. 4, Snodgrass - Developing Time-Oriented Database Applications in SQL ch. 10, DuckDB documentation - ASOF JOIN https://duckdb.org/docs/stable/sql/query_syntax/from, AWS documentation - DynamoDB core components https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.CoreComponents.html, Examples executed on DuckDB v2.0.1]
---

# Data Modeling Interview Problems

## TL;DR

- Every modeling answer starts with the business process and the grain, said as one sentence: "one row per order line" or "one row per account per day".
- Facts hold measures at the declared grain; dimensions hold the descriptive context; anything that does not fit the grain belongs in another fact table.
- Decide history per attribute (overwrite or version) and say why, because "do we need the value as it was?" is the follow-up in almost every round.
- Name the measure's additivity: additive, semi-additive (balances and inventory over time) or non-additive (ratios, distinct counts).
- When a relationship is many-to-many, reach for a bridge table with weights, and say how you prevent double counting.

## Learning objectives

- Model business domains into star schemas under interview conditions, starting from the grain.
- Declare grain, choose fact table types and handle history with slowly changing dimensions.
- Answer follow-up questions on scale, late data, corrections and change.
- Critique a given model and propose concrete fixes.

## Core concepts

### How a modeling round runs

A modeling round is usually 45 minutes on a whiteboard or in a document: a business prompt, ten minutes of clarifying questions, a schema, then follow-ups that stress the schema ("a customer moves country", "an order is cancelled after shipping", "the CFO wants it in euros").
Interviewers score the order of your thinking as much as the final diagram.

```mermaid
flowchart LR
    A[Business process and questions] --> B[Declare the grain]
    B --> C[Pick dimensions]
    C --> D[Pick facts and their additivity]
    D --> E[History policy per attribute]
    E --> F[Stress test with follow-ups]
```

This is Kimball's four-step design process (process, grain, dimensions, facts) plus two steps that interviews always add: history and stress tests.
The concepts themselves live in [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md), [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md), [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md) and [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md); this note applies them.

### Clarifying questions that change the model

| Question | What it decides |
| :--- | :--- |
| What decisions will this data drive, and which top five questions must it answer? | Business process and grain. |
| What is the lowest level of detail the source provides? | Atomic grain; always model at the lowest available grain. |
| Do reports need attributes as they were at the time, or as they are now? | SCD Type 1 versus Type 2 per attribute. |
| Can records change after the fact (cancellations, refunds, corrections)? | Transaction versus accumulating snapshot, and correction strategy. |
| How late can data arrive, and can dimensions arrive after facts? | Inferred members and reprocessing windows. |
| What volume and query latency are expected? | Partitioning, clustering and whether to denormalize into wide tables. |
| Who consumes it: BI tool, data scientists, an API? | Star schema, one big table or access-pattern model. |

### Grammar of a good answer

- **Grain sentence.**
  "One row per order line, at the time the order is placed."
- **Keys.**
  Surrogate keys on dimensions, natural keys kept as attributes, and a degenerate dimension (such as `order_id`) on the fact; [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) covers the choice.
- **Measures.**
  Each with its additivity and unit.
- **History.**
  Which attributes are Type 1 and which are Type 2.
- **Physical notes.**
  Partition by the date most queries filter on, cluster by the most selective join key.

## Worked examples

Problems that include a query were run on DuckDB v2.0.1 with `duckdb -no-agent -markdown < file.sql`, and the outputs shown are real.
The other problems are fully reasoned designs; DDL is DuckDB-compatible and was executed to check its syntax.

### Problem 1 (easy): e-commerce orders star schema

**Prompt.**
"Design a model so the business can analyse revenue by product, customer segment, channel and day."

**Clarify.**
Lines or orders?
Lines, because products live on lines.
Do segment changes need history?
Yes, revenue should stay with the segment the customer had when they ordered.

**Grain.**
One row per order line at order time.

```mermaid
erDiagram
    DIM_DATE ||--o{ FCT_ORDER_LINE : order_date_key
    DIM_CUSTOMER ||--o{ FCT_ORDER_LINE : customer_sk
    DIM_PRODUCT ||--o{ FCT_ORDER_LINE : product_sk
    DIM_ORDER_FLAGS ||--o{ FCT_ORDER_LINE : order_flags_sk
    FCT_ORDER_LINE {
        string order_id
        int line_number
        int quantity
        decimal net_amount
    }
```

```sql
CREATE TABLE dim_date (date_key INTEGER PRIMARY KEY, full_date DATE NOT NULL, year SMALLINT, month SMALLINT, is_weekend BOOLEAN);
CREATE TABLE dim_customer (customer_sk BIGINT PRIMARY KEY, customer_id VARCHAR NOT NULL, segment VARCHAR, country VARCHAR,
  valid_from TIMESTAMP NOT NULL, valid_to TIMESTAMP NOT NULL, is_current BOOLEAN NOT NULL);
CREATE TABLE dim_product (product_sk BIGINT PRIMARY KEY, product_id VARCHAR NOT NULL, name VARCHAR, category VARCHAR, brand VARCHAR);
CREATE TABLE dim_order_flags (order_flags_sk SMALLINT PRIMARY KEY, payment_method VARCHAR, is_gift BOOLEAN, channel VARCHAR);
CREATE TABLE fct_order_line (
  order_date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
  customer_sk BIGINT NOT NULL REFERENCES dim_customer(customer_sk),
  product_sk BIGINT NOT NULL REFERENCES dim_product(product_sk),
  order_flags_sk SMALLINT NOT NULL REFERENCES dim_order_flags(order_flags_sk),
  order_id VARCHAR NOT NULL,          -- degenerate dimension
  line_number SMALLINT NOT NULL,
  quantity INTEGER NOT NULL,
  unit_price DECIMAL(12,2) NOT NULL,
  discount_amount DECIMAL(12,2) NOT NULL,
  net_amount DECIMAL(12,2) NOT NULL,
  PRIMARY KEY (order_id, line_number)
);
```

**Answer notes.**
`order_id` stays on the fact as a degenerate dimension because the order has no attributes of its own beyond the flags.
Low-cardinality flags (payment method, gift, channel) go into one junk dimension instead of four tiny dimensions or many fact columns.
`quantity`, `discount_amount` and `net_amount` are additive; `unit_price` is not, so reports compute average price as `SUM(net_amount) / SUM(quantity)`.
Order-level amounts such as shipping fees do not fit the line grain; allocate them to lines by a stated rule or keep them in a separate order-grain fact.

**Follow-up: "Returns happen weeks later."**
Model returns as their own transaction fact at return-line grain, keyed to the original order line, so the original revenue row is never updated and the return date has its own date key.

### Problem 2 (medium): ride-sharing trips

**Prompt.**
"Model trips for a ride-sharing company: fares, durations, cancellations, drivers and riders, by city and time."

**Grain.**
One row per trip request, including cancelled ones, because cancellation rate is a top question.

```mermaid
erDiagram
    DIM_RIDER ||--o{ FCT_TRIP : rider_sk
    DIM_DRIVER ||--o{ FCT_TRIP : driver_sk
    DIM_LOCATION ||--o{ FCT_TRIP : pickup_location_sk
    DIM_LOCATION ||--o{ FCT_TRIP : dropoff_location_sk
    DIM_DATE ||--o{ FCT_TRIP : request_date_key
    FCT_TRIP {
        string trip_id
        string status
        timestamp requested_at
        timestamp picked_up_at
        timestamp dropped_off_at
        decimal fare_amount
        int distance_m
    }
```

**Answer notes.**
`dim_location` is a role-playing dimension used twice (pickup and dropoff), usually at zone or hexagon level rather than raw coordinates; keep raw coordinates on the fact only if analysts need them.
`driver_sk` is nullable for trips cancelled before assignment; use a "not assigned" member row rather than `NULL` so inner joins do not drop those trips.
Store request time in UTC plus the city's local date key, since "trips on Friday night" is a local-time question; see [Dates, Times and Time Zones in SQL](../02-SQL/09-Dates-Times-and-Time-Zones-in-SQL.md).
Partition by request date and cluster by city, the two most common filters.

**Follow-up: "We need the GPS trace."**
That is a different grain (one row per ping) at three to four orders of magnitude more rows; put it in its own event table keyed by `trip_id`, not on the trip fact.

### Problem 3 (medium): subscriptions, MRR and churn

**Prompt.**
"A SaaS company wants monthly recurring revenue (MRR), new, expansion, contraction and churned MRR."

**Grain decision.**
Two facts: a transaction fact of subscription events (one row per plan change) and a monthly periodic snapshot (one row per subscription per month with MRR).

**Answer notes.**
MRR is a balance, so it is semi-additive: sum it across subscriptions within a month, never across months.
The snapshot makes MRR movement a simple comparison of consecutive months per subscription: new (0 to positive), expansion (increase), contraction (decrease) and churn (positive to 0).
Computing movements from raw events at query time is possible but fragile, because mid-month changes, proration and backdated cancellations all need the same rules in every query.
Keep currency and the plan's billing period on the snapshot so annual plans are normalized to a monthly amount in one place.

**Follow-up: "A cancellation is backdated to last month."**
Rebuild the affected snapshot months from the event fact; the snapshot is derived, so it is reproducible from events.

### Problem 4 (easy): designing the customer SCD Type 2 dimension

**Prompt.**
"Which customer attributes would you version, and what columns does the dimension need?"

**Answer.**

| Attribute | Policy | Reason |
| :--- | :--- | :--- |
| Name, email | Type 1 (overwrite) | Corrections, and history has no analytical value; also limits personal data copies. |
| Segment, country, loyalty tier | Type 2 (new row) | Revenue must stay with the value at the time of the transaction. |
| Date of birth | Type 1 | A change is a correction, not an event. |
| Signup date | Type 0 (never changes) | Immutable fact about the customer. |

Required housekeeping columns: `customer_sk` (surrogate key), `customer_id` (natural key), `valid_from`, `valid_to` (half-open, with a far-future sentinel), `is_current`, and a row hash of the Type 2 columns for change detection.
A point-in-time join to this dimension is Problem 13 in [SQL Interview Problems](02-SQL-Interview-Problems.md).

**Follow-up: "Analysts want current segment on historical orders too."**
Add a Type 1 `current_segment` column to every row of the customer (a hybrid, often called Type 6), or join through the natural key to the current row.

### Problem 5 (medium): joint bank accounts and a bridge table

**Prompt.**
"Accounts can have several holders, and the business wants balances by holder state."

A naive join through the bridge double-counts joint accounts; a weighting factor on the bridge allocates each balance once:

```sql
CREATE TABLE dim_account AS SELECT * FROM (VALUES (1,'joint-1'),(2,'solo-2')) t(account_sk,account_no);
CREATE TABLE dim_holder AS SELECT * FROM (VALUES (10,'Ana','NY'),(11,'Bo','CA'),(12,'Cy','NY')) t(holder_sk,name,state);
CREATE TABLE bridge_account_holder AS SELECT * FROM (VALUES (1,10,0.5),(1,11,0.5),(2,12,1.0)) t(account_sk,holder_sk,weight);
CREATE TABLE fct_balance AS SELECT * FROM (VALUES (1,1000.0),(2,300.0)) t(account_sk,balance);

SELECT h.state,
       SUM(f.balance) AS naive_balance,
       SUM(f.balance * b.weight) AS weighted_balance
FROM fct_balance f
JOIN bridge_account_holder b USING (account_sk)
JOIN dim_holder h USING (holder_sk)
GROUP BY h.state
UNION ALL
SELECT 'TOTAL', SUM(f.balance * cnt), SUM(f.balance)
FROM fct_balance f JOIN (SELECT account_sk, COUNT(*) AS cnt FROM bridge_account_holder GROUP BY account_sk) c USING (account_sk)
ORDER BY 1;
```

| state | naive_balance | weighted_balance |
| :--- | ---: | ---: |
| CA | 1000.0 | 500.0 |
| NY | 1300.0 | 800.0 |
| TOTAL | 2300.0 | 1300.0 |

**Answer notes.**
The naive per-state numbers add up to 2300 against a true total of 1300, because the joint account is counted once per holder.
Weights in each account's group must sum to 1, which is a data test worth stating.
Sometimes the unweighted number is the right answer ("total balance of accounts that have any NY holder"); offer both and label them, which is the "impact report versus allocated report" distinction.

### Problem 6 (medium): order fulfilment with an accumulating snapshot

**Prompt.**
"Operations wants to know where each order is in the pipeline and how long each stage takes."

**Grain.**
One row per order, updated as milestones occur.

```sql
CREATE TABLE fct_order_fulfilment AS SELECT * FROM (VALUES
 ('o1', TIMESTAMP '2026-11-01 09:00', TIMESTAMP '2026-11-01 09:05', TIMESTAMP '2026-11-02 14:00', TIMESTAMP '2026-11-04 10:00'),
 ('o2', TIMESTAMP '2026-11-01 10:00', TIMESTAMP '2026-11-01 10:02', TIMESTAMP '2026-11-03 08:00', NULL),
 ('o3', TIMESTAMP '2026-11-02 11:00', NULL, NULL, NULL)
) t(order_id, ordered_at, paid_at, shipped_at, delivered_at);

SELECT order_id,
       CASE WHEN delivered_at IS NOT NULL THEN 'delivered' WHEN shipped_at IS NOT NULL THEN 'shipped'
            WHEN paid_at IS NOT NULL THEN 'paid' ELSE 'ordered' END AS current_milestone,
       ROUND(date_diff('minute', ordered_at, shipped_at) / 60.0, 1) AS hours_to_ship,
       ROUND(date_diff('minute', shipped_at, delivered_at) / 60.0, 1) AS hours_in_transit
FROM fct_order_fulfilment ORDER BY order_id;
```

| order_id | current_milestone | hours_to_ship | hours_in_transit |
| :--- | :--- | ---: | ---: |
| o1 | delivered | 29.0 | 44.0 |
| o2 | shipped | 46.0 | NULL |
| o3 | ordered | NULL | NULL |

**Answer notes.**
An accumulating snapshot is the one fact type whose rows are updated, so it fits a lakehouse table with `MERGE` and a well-defined set of milestones.
Lag measures are `NULL` until both milestones exist, and averages must exclude those rows rather than treat them as zero.
Keep the underlying milestone events in a transaction fact too: the snapshot answers "where is it now", the events answer "what happened when", including repeated or reversed steps the snapshot cannot represent.

### Problem 7 (easy): inventory and semi-additive measures

**Prompt.**
"What was our inventory last week?"

```sql
CREATE TABLE fct_inventory_daily AS SELECT * FROM (VALUES
 (DATE '2026-11-01','sku-1','wh-a',100),(DATE '2026-11-01','sku-1','wh-b',50),
 (DATE '2026-11-02','sku-1','wh-a',80), (DATE '2026-11-02','sku-1','wh-b',60),
 (DATE '2026-11-03','sku-1','wh-a',70), (DATE '2026-11-03','sku-1','wh-b',40)
) t(snapshot_date,sku,warehouse,on_hand);

SELECT 'sum over days (wrong)' AS measure, SUM(on_hand) AS units FROM fct_inventory_daily
UNION ALL
SELECT 'closing balance', SUM(on_hand) FROM fct_inventory_daily WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM fct_inventory_daily)
UNION ALL
SELECT 'average daily on hand', ROUND(AVG(daily), 1) FROM (SELECT snapshot_date, SUM(on_hand) AS daily FROM fct_inventory_daily GROUP BY snapshot_date)
ORDER BY measure;
```

| measure | units |
| :--- | ---: |
| average daily on hand | 133.3 |
| closing balance | 110.0 |
| sum over days (wrong) | 400.0 |

**Answer notes.**
`on_hand` is additive across warehouses and products but not across days, so "inventory last week" means a closing balance or an average, never a sum (400 units never existed at once).
Encode the rule in the semantic layer (last value over time, sum over other dimensions) so dashboard users cannot get it wrong; [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md) shows how.
Daily snapshots of every SKU in every warehouse grow as $\text{days} \times \text{SKUs} \times \text{warehouses}$; at 1,000,000 SKUs and 50 warehouses that is 50 million rows per day, which pushes toward storing only changed rows or monthly snapshots for old history.

### Problem 8 (medium): clickstream event model

**Prompt.**
"Model product analytics events from web and mobile apps with hundreds of event types."

**Answer.**
One wide event table at the grain of one row per event: `event_id`, `event_name`, `event_ts` (client) and `received_ts` (server), `user_id` and `anonymous_id`, `session_id`, platform and app version, page or screen, and a semi-structured `properties` column for event-specific fields.
Hundreds of event types make one table per event type unmanageable; the semi-structured column keeps the schema stable while a tracking plan defines which properties each event must carry.
Promote heavily used properties to typed columns, and build curated facts (sessions, orders, funnels) downstream.
Deduplicate on `event_id`, because mobile SDKs retry, and partition by `received_ts` date with late events handled as in [Event and Activity Modeling](../04-Data-Modeling/11-Event-and-Activity-Modeling.md) and [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md).

**Follow-up: "Link anonymous browsing to the user after login."**
Keep an identity map (`anonymous_id` to `user_id` with first-seen time) and resolve at query or modeling time, rather than rewriting historical events.

### Problem 9 (easy): factless fact for promotion coverage

**Prompt.**
"Which products were on promotion but did not sell?"

```sql
CREATE TABLE fct_promotion_coverage AS SELECT * FROM (VALUES
 (DATE '2026-11-20','p1','s1'),(DATE '2026-11-20','p2','s1'),(DATE '2026-11-20','p3','s1')
) t(date,product_id,store_id);
CREATE TABLE fct_sales AS SELECT * FROM (VALUES (DATE '2026-11-20','p1','s1',3),(DATE '2026-11-20','p4','s1',1)) t(date,product_id,store_id,qty);

SELECT c.product_id
FROM fct_promotion_coverage c
WHERE NOT EXISTS (SELECT 1 FROM fct_sales s
                  WHERE s.date = c.date AND s.product_id = c.product_id AND s.store_id = c.store_id)
ORDER BY c.product_id;
```

| product_id |
| :--- |
| p2 |
| p3 |

**Answer notes.**
The sales fact only records what happened, so "what did not happen" needs a separate record of what could have happened: the coverage table, a fact with keys but no measures.
Attendance (student, class, day) and eligibility (customer, offer, day) are the same shape.

### Problem 10 (medium): facts that arrive before their dimension

**Prompt.**
"Orders reference customers that the CRM extract has not delivered yet; what do you load?"

**Answer.**
Insert an inferred member: a dimension row with the natural key, a new surrogate key and placeholder attributes (`'unknown'`), flagged `is_inferred = true`, and load the fact against it.
When the real customer arrives, update the inferred row in place (Type 1 style, since the placeholder carried no history) and clear the flag.
The alternative, holding facts back until dimensions arrive, delays every report for the slowest source, and loading facts with a single generic "unknown" key loses the link permanently.
Monitor the count and age of inferred members; a growing number means an upstream feed is broken.
[Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) covers the pipeline side.

### Problem 11 (medium): multi-currency revenue

**Prompt.**
"Payments arrive in many currencies; finance reports in USD."

```sql
CREATE TABLE fct_payment AS SELECT * FROM (VALUES
 ('pay1',DATE '2026-11-30','EUR',100.00),('pay2',DATE '2026-11-30','USD',50.00),('pay3',DATE '2026-12-01','GBP',20.00)
) t(payment_id,payment_date,currency,amount_local);
CREATE TABLE dim_fx_rate AS SELECT * FROM (VALUES
 (DATE '2026-11-30','EUR',1.05),(DATE '2026-11-30','USD',1.00),(DATE '2026-11-30','GBP',1.27),(DATE '2026-12-01','EUR',1.06)
) t(rate_date,currency,usd_per_unit);

SELECT p.payment_id, p.currency, p.amount_local, r.rate_date AS rate_used,
       ROUND(p.amount_local * r.usd_per_unit, 2) AS amount_usd
FROM fct_payment p
ASOF LEFT JOIN dim_fx_rate r ON r.currency = p.currency AND r.rate_date <= p.payment_date
ORDER BY p.payment_id;
```

| payment_id | currency | amount_local | rate_used | amount_usd |
| :--- | :--- | ---: | :--- | ---: |
| pay1 | EUR | 100.00 | 2026-11-30 | 105.00 |
| pay2 | USD | 50.00 | 2026-11-30 | 50.00 |
| pay3 | GBP | 20.00 | 2026-11-30 | 25.40 |

**Answer notes.**
Store the transaction amount and currency on the fact, always; conversion is a derived view, and rates get restated.
There is no GBP rate for December 1, so the `ASOF` join falls back to the latest earlier rate; whether that is acceptable (or must fail) is a finance policy to ask about, and the rate actually used should be visible.
Decide whether reports use the rate on the transaction date or a period-end rate; finance often needs both, so keep the rate table by date and convert in the semantic layer or in a reporting-currency column populated at load time with the rate date recorded.

### Problem 12 (medium): product category hierarchy with a closure table

**Prompt.**
"Categories nest to arbitrary depth and revenue must roll up to every level."

```sql
CREATE TABLE category AS SELECT * FROM (VALUES
 (1,'All',NULL),(2,'Electronics',1),(3,'Phones',2),(4,'Laptops',2),(5,'Garden',1)
) t(category_id,name,parent_id);
CREATE TABLE category_closure AS
WITH RECURSIVE c AS (
  SELECT category_id AS ancestor_id, category_id AS descendant_id, 0 AS depth FROM category
  UNION ALL
  SELECT c.ancestor_id, k.category_id, c.depth + 1
  FROM c JOIN category k ON k.parent_id = c.descendant_id
)
SELECT * FROM c;
CREATE TABLE fct_sales AS SELECT * FROM (VALUES (3,500),(4,1200),(5,80),(3,300)) t(category_id,amount);

SELECT a.name AS rollup_category, SUM(f.amount) AS revenue
FROM fct_sales f
JOIN category_closure cc ON cc.descendant_id = f.category_id
JOIN category a ON a.category_id = cc.ancestor_id
GROUP BY a.name ORDER BY revenue DESC, a.name;
```

| rollup_category | revenue |
| :--- | ---: |
| All | 2080 |
| Electronics | 2000 |
| Laptops | 1200 |
| Phones | 800 |
| Garden | 80 |

**Answer notes.**
A closure table stores every ancestor and descendant pair, so any level's rollup is a plain join with no recursion at query time.
For a fixed, shallow hierarchy (category, subcategory, item), flattened level columns on the product dimension are simpler and what BI tools expect.
Ragged hierarchies (leaves at different depths) are where flattening breaks and the closure or bridge approach is needed; [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) compares the encodings.

### Problem 13 (medium): critique a model

**Prompt.**
"Here is our sales table; what would you change?"

```sql
CREATE TABLE sales (
  id INTEGER, customer_name VARCHAR, customer_country VARCHAR, product_name VARCHAR,
  category VARCHAR, order_date VARCHAR, total DOUBLE, items_json VARCHAR, discount_pct DOUBLE
);
```

**Answer.**

| Issue | Consequence | Fix |
| :--- | :--- | :--- |
| Grain is unclear: `total` is per order but `product_name` suggests one product. | Multi-product orders are either duplicated or lose products. | Split into an order-line fact; keep order totals derivable. |
| `items_json` hides the lines. | Every query must parse JSON; no product-level analysis. | Explode into the order-line fact at load. |
| Customer attributes are embedded by name. | Name changes split one customer in two; no history of country. | `dim_customer` with surrogate key and SCD2 on country. |
| `order_date` is text. | Sorting and range filters break; no time zone. | `DATE` or `TIMESTAMPTZ` plus a date key. |
| `total` is `DOUBLE`. | Floating-point rounding in money. | `DECIMAL(p, s)` with currency. |
| `discount_pct` is stored without the amount. | Percentages cannot be summed or averaged correctly. | Store `discount_amount` (additive); derive the rate. |
| `id` has no stated meaning. | Duplicates cannot be detected. | Natural key (`order_id`, `line_number`) with a uniqueness test. |

Leading with the grain problem shows you know which defect causes the others.

### Problem 14 (medium): star schema or one big table?

**Prompt.**
"Our BI team wants one wide table per subject instead of a star schema; agree or disagree?"

**Answer.**
Both, layered: keep the star schema as the governed, conformed model, and publish wide tables built from it for the tools and users that need them.
Wide tables win on query simplicity and on columnar engines that prune unused columns cheaply, and they avoid repeated join logic in dashboards.
They lose on change: a Type 2 attribute change or a renamed category means rewriting history in every wide table, and conformed dimensions drift when each wide table copies them.
The deciding questions are how often dimension attributes change and how many consumers need consistent definitions; [Wide Tables and One Big Table](../04-Data-Modeling/09-Wide-Tables-and-One-Big-Table.md) has the full trade-off.

### Problem 15 (hard): integrating several regulated source systems

**Prompt.**
"A bank has three core systems, each with its own customer records, and auditors need full history of every source value."

**Answer.**
A Data Vault raw layer fits: hubs for business keys (customer, account), links for relationships (customer holds account), and satellites per source system holding descriptive attributes with load timestamp and record source.
New sources add satellites without changing existing tables, and every value is insert-only with its lineage, which is what auditors ask for.
The cost is query complexity: analysts should never query the vault directly, so a business vault and star-schema marts sit on top.
Hash keys computed from normalized business keys let the three systems load in parallel without a central sequence; [Data Vault](../04-Data-Modeling/08-Data-Vault.md) and [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) cover hub and hash-key design.
If there is one source and no audit requirement, a vault adds layers with little benefit; say so.

### Problem 16 (hard): access-pattern model for a key-value store

**Prompt.**
"Model orders in DynamoDB for an order service: get an order with its lines, list a customer's recent orders, list open orders by status."

**Answer.**
List the access patterns first, because a key-value store only serves queries its keys were designed for.

| Access pattern | Key design |
| :--- | :--- |
| Get order with lines | Partition key `ORDER#<id>`, sort key `META` for the header and `LINE#<n>` for lines; one query on the partition. |
| Customer's recent orders | Partition key `CUSTOMER#<id>`, sort key `ORDER#<iso_ts>#<id>`, queried in descending order with a limit. |
| Open orders by status | Global secondary index on `status` and `created_at`, written only for open orders (a sparse index). |

A high-volume status value such as `OPEN` concentrates writes on one index partition, so shard it (`OPEN#0` to `OPEN#9`) and query the shards in parallel.
This model serves the service; analytics still needs the data exported to the lakehouse in a relational shape, typically through change streams.
[Access-Pattern-Driven NoSQL Modeling](../04-Data-Modeling/12-Access-Pattern-Driven-NoSQL-Modeling.md) covers the method.

### Problem 17 (hard): correcting the past with bitemporal data

**Prompt.**
"On March 10 we learned that a price change to 12.00 had actually taken effect on February 1, and reports already published in February must remain reproducible."

```sql
CREATE TABLE price_history AS SELECT * FROM (VALUES
 ('sku-1', 10.00, DATE '2026-01-01', DATE '9999-12-31', TIMESTAMP '2026-01-01 00:00', TIMESTAMP '2026-03-10 00:00'),
 ('sku-1', 10.00, DATE '2026-01-01', DATE '2026-02-01', TIMESTAMP '2026-03-10 00:00', TIMESTAMP '9999-12-31 00:00'),
 ('sku-1', 12.00, DATE '2026-02-01', DATE '9999-12-31', TIMESTAMP '2026-03-10 00:00', TIMESTAMP '9999-12-31 00:00')
) t(sku, price, valid_from, valid_to, recorded_from, recorded_to);

SELECT 'as known on 2026-03-01' AS view, price FROM price_history
WHERE sku = 'sku-1' AND DATE '2026-02-15' >= valid_from AND DATE '2026-02-15' < valid_to
  AND TIMESTAMP '2026-03-01' >= recorded_from AND TIMESTAMP '2026-03-01' < recorded_to
UNION ALL
SELECT 'as known today', price FROM price_history
WHERE sku = 'sku-1' AND DATE '2026-02-15' >= valid_from AND DATE '2026-02-15' < valid_to
  AND TIMESTAMP '2026-12-06' >= recorded_from AND TIMESTAMP '2026-12-06' < recorded_to
ORDER BY view;
```

| view | price |
| :--- | ---: |
| as known on 2026-03-01 | 10.00 |
| as known today | 12.00 |

**Answer notes.**
Valid time (`valid_from`, `valid_to`) says when the price was true in the world; transaction time (`recorded_from`, `recorded_to`) says when the database believed it.
The correction closes the old belief at March 10 and inserts two new rows, so nothing is overwritten and both questions remain answerable: the February report reproduces with 10.00, and today's view of February says 12.00.
An SCD Type 2 dimension has only one time axis and cannot express "what did we believe then"; that is the reason to pay the extra complexity, covered in [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md).
Table-format time travel (Iceberg or Delta snapshots) gives transaction time for free within the retention window, but not valid time.

## Pitfalls

- Drawing tables before declaring the grain, then mixing order-level and line-level measures in one fact.
- Summing semi-additive measures (balances, inventory, MRR) across time.
- Joining facts through a many-to-many bridge without weights or an explicit "impact" label.
- Using `NULL` foreign keys instead of "unknown" or "not applicable" member rows, so inner joins drop facts.
- Versioning every attribute as Type 2, which multiplies dimension rows for changes nobody analyses.
- Storing money as floating point, or converting currency at load time without keeping the original amount.
- Copying conformed dimension attributes into many wide tables and letting them drift.
- Modeling a key-value store like a relational schema, without listing access patterns first.
- Overwriting history in place when reports must be reproducible, instead of adding transaction time.

## Interview questions

> [!question]- int-modp-grain-first | Why declare the grain before choosing dimensions and facts?
> The grain fixes what one fact row means, which decides which dimensions apply and which measures are valid.
> Without it, measures at different levels end up in one table and aggregate incorrectly.

> [!question]- int-modp-degenerate | What is a degenerate dimension and when do you use one?
> A dimension key with no dimension table, such as `order_id` on an order-line fact.
> Use it when the identifier is needed for grouping or drill-through but has no attributes of its own.

> [!question]- int-modp-junk-dimension | When do you create a junk dimension?
> When a fact has several low-cardinality flags and indicators that do not belong to any real dimension.
> Combining them in one small dimension keeps the fact narrow and avoids many tiny tables.

> [!question]- int-modp-semi-additive | Why can inventory on hand not be summed over days?
> It is a balance, so each day's value already includes the previous days' stock.
> Sum it across products and warehouses, but use closing or average values across time.

> [!question]- int-modp-accumulating | When is an accumulating snapshot the right fact type?
> When a process has a fixed set of milestones and users ask where each item is and how long stages take.
> It has one row per item, updated as milestones occur, with lag measures between them.

> [!question]- int-modp-bridge-weights | How do you avoid double counting through a many-to-many bridge table?
> Add a weighting factor per pair that sums to 1 for each fact key and multiply measures by it.
> Report unweighted totals only when explicitly labelled as impact totals.

> [!question]- int-modp-factless | How do you answer "which promoted products did not sell"?
> Record promotion coverage in a factless fact table of eligible product, store and day combinations.
> Anti-join it to the sales fact, since a sales fact cannot record what did not happen.

> [!question]- int-modp-inferred-member | What is an inferred member and why use it?
> A placeholder dimension row created from the natural key when a fact arrives before its dimension record.
> Facts load on time with a real surrogate key, and the row is completed when the dimension arrives.

> [!question]- int-modp-scd-choice | How do you decide between SCD Type 1 and Type 2 for an attribute?
> Type 2 when analysis must attribute facts to the value at the time, such as segment or region.
> Type 1 for corrections and attributes whose history has no analytical value, such as a misspelled name.

> [!question]- int-modp-multicurrency | Why keep the local amount and currency on a fact even if reports are in USD?
> Conversion rates get restated and reporting conventions differ, such as transaction-date versus period-end rates.
> The original amount makes every converted figure reproducible.

> [!question]- int-modp-closure-table | What does a closure table buy for hierarchy rollups?
> It stores every ancestor-descendant pair, so rollups to any level are simple joins without recursion.
> It handles ragged hierarchies that flattened level columns cannot represent.

> [!question]- int-modp-obt-tradeoff | What is the main cost of one big table compared with a star schema?
> Dimension changes must be rewritten into every wide table, and copied attributes drift between tables.
> The gain is simpler, often faster queries on columnar engines.

> [!question]- int-modp-data-vault-when | When is Data Vault worth its complexity?
> When many sources must be integrated with full auditable history and frequent source changes.
> With one stable source and no audit requirement, a star schema on a staging layer is simpler.

> [!question]- int-modp-nosql-first-step | What is the first step in modeling for DynamoDB or Cassandra?
> List the access patterns with their keys, filters and sort orders.
> The table and index keys are designed to serve exactly those queries, because ad hoc queries are not supported efficiently.

> [!question]- int-modp-bitemporal | What does bitemporal modeling give you that SCD Type 2 does not?
> A second time axis recording when the database believed each fact, separate from when it was true.
> Corrections then preserve the earlier belief, so past reports stay reproducible.

> [!question]- int-modp-unknown-member | Why use an "unknown" dimension row instead of a NULL foreign key?
> Inner joins drop facts with `NULL` keys, silently undercounting totals.
> A dedicated member keeps the facts and makes the missing context visible in reports.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd edition (Wiley, 2013) - chapters 1 to 6 for the core patterns (accumulating snapshots in chapters 4 and 6) and chapters 7 to 10 for bridges and hierarchies.
- Dan Linstedt and Michael Olschimke, *Building a Scalable Data Warehouse with Data Vault 2.0* (Morgan Kaufmann, 2015).
- Richard Snodgrass, *Developing Time-Oriented Database Applications in SQL* (Morgan Kaufmann, 2000) - valid and transaction time.
- Alex DeBrie, *The DynamoDB Book* (2020) - access-pattern modeling for key-value stores.
- [Data Modeling Fundamentals](../04-Data-Modeling/01-Data-Modeling-Fundamentals.md) and [Modeling in the Lakehouse](../04-Data-Modeling/10-Modeling-in-the-Lakehouse.md) - the concepts these problems apply.
