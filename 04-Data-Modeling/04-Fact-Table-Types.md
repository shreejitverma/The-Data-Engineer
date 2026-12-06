---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [dimensional-modeling]
est_hours: 2
aliases: [Periodic snapshot, Accumulating snapshot, Factless fact table, Semi-additive measure]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 2 4 and 6, Kimball Group - Dimensional Modeling Techniques https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/, Examples executed on DuckDB v2.0.1]
---

# Fact Table Types

## TL;DR

- Three fact table shapes cover almost every business process: transaction facts (one row per event, insert only), periodic snapshots (one row per entity per period, regardless of activity) and accumulating snapshots (one row per process instance, updated as milestones happen).
- Factless fact tables have no measures; they record that something happened (attendance, a click) or was possible (a promotion was running), and coverage questions are answered by comparing them with activity facts.
- Additive measures sum across every dimension, semi-additive measures (balances, inventory levels) sum across entities but not across time, and non-additive measures (ratios, distinct counts) must be stored as their additive components.
- Late-arriving facts must join to the dimension version valid at the event time, not the current one, and they force a reload of the period they belong to.
- Choose the type from the question: "what happened" is transactional, "what was the level" is a periodic snapshot, "how long between steps" is an accumulating snapshot.

## Learning objectives

- Design transaction, periodic snapshot and accumulating snapshot fact tables and say which question each answers.
- Use factless fact tables for coverage and for events without measures.
- Classify measures as additive, semi-additive and non-additive and aggregate each correctly.
- Handle late-arriving facts in the model.

## Core concepts

### Why one fact shape is not enough

A transaction fact records every event, which sounds complete, but some questions are expensive or impossible to answer from events alone.
"What was every account's balance on the last day of each month?" requires replaying all deposits and withdrawals since the account opened.
"How long do orders spend between packing and shipping?" requires pairing events across rows.
"Which promoted products did not sell?" asks about events that never happened, so no event table contains the answer.
Each of the other fact types is a deliberate, precomputed shape for one of these question families, at the cost of extra pipeline logic and storage.

### The three main types

| Aspect | Transaction | Periodic snapshot | Accumulating snapshot |
| :--- | :--- | :--- | :--- |
| Grain | One row per event | One row per entity per period | One row per process instance |
| Example | Sales line, payment, click | Daily account balance, monthly inventory | Order from placement to delivery, claim from filing to payout |
| Row count grows with | Activity | Entities times periods, even with no activity | Number of instances |
| Load pattern | Insert only | Insert one period at a time | Insert, then update in place as milestones arrive |
| Date dimensions | One event date | One snapshot date | Several role-playing milestone dates |
| Typical measures | Additive amounts and counts | Semi-additive levels plus period totals | Lags between milestones, counts of completed steps |
| Answers | What happened | What was the level | How long and where is it stuck |

```mermaid
stateDiagram-v2
    [*] --> Ordered: insert row
    Ordered --> Packed: update packed_at
    Packed --> Shipped: update shipped_at
    Shipped --> Delivered: update delivered_at
    Delivered --> [*]
```

The accumulating snapshot is the only fact type that updates rows, which matters physically: on immutable or columnar storage an update rewrites files, so it suits processes with a bounded life and a modest number of open instances.
The state diagram above is literally its load logic: each milestone fills one column of an existing row.

### Factless fact tables

A factless fact table has foreign keys and no numeric measures, because the event itself is the fact.

- **Event tracking.**
  Student attendance, a web page view or an insurance policy inquiry; the measure is `COUNT(*)`.
- **Coverage.**
  Which products were on promotion in which store on which day, or which students were enrolled in which courses; it records what could have happened.

Coverage tables exist because "what did not happen" cannot be read from an activity table.
Promoted products with no sales are the coverage rows that have no matching sales row, an anti-join that Example 3 runs.

### Additivity

| Class | Sums across | Examples | Aggregate over time with |
| :--- | :--- | :--- | :--- |
| Additive | Every dimension | Quantity, sales amount, cost | `SUM` |
| Semi-additive | Some dimensions, not time | Account balance, inventory on hand, headcount | `AVG` of period totals, closing value (`arg_max` by date) or opening value |
| Non-additive | No dimension | Unit price, margin percentage, ratios, distinct counts | Recompute from additive components |

Store the components of a non-additive measure, not the measure.
A return rate stored as a percentage cannot be rolled up from store to region correctly, but `orders_returned` and `orders_placed` can be summed at any level and divided afterwards.
Distinct counts are non-additive for the same reason; store the detail or a mergeable sketch such as HyperLogLog, and see [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md) for defining such ratio metrics once.

### Late-arriving facts

A fact is late when it is loaded after facts with later event times, for example a store that uploads its POS file three days late or a mobile event that was buffered offline.
Two modeling rules follow:

- **Join to history, not to the current row.**
  The fact must take the surrogate key of the dimension version that was valid at the event time, which requires an as-of join against a Type 2 dimension (see [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md)).
  Taking the current row attributes the sale to the customer's present loyalty tier, which rewrites history.
- **Reload the period, not just the row.**
  Periodic snapshots and aggregates built from the affected period are now wrong, so partition the fact by event date and rebuild every downstream partition that the late rows touch.

Detecting lateness, choosing lookback windows and measuring late rates are pipeline concerns covered in [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).
A late-arriving dimension member (a fact referencing a customer the warehouse has not seen yet) is the mirror problem, handled with inferred members in [Dimension Design Patterns](05-Dimension-Design-Patterns.md).

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1).
The transaction fact itself is the `fact_sales` star in [Dimensional Modeling](03-Dimensional-Modeling.md); these examples cover the other shapes.

### Example 1: a periodic snapshot and the semi-additive trap

```sql
CREATE TABLE fact_account_balance_daily AS SELECT * FROM (VALUES
  (DATE '2026-03-01', 'A1', 100.00), (DATE '2026-03-01', 'A2', 50.00),
  (DATE '2026-03-02', 'A1', 120.00), (DATE '2026-03-02', 'A2', 50.00),
  (DATE '2026-03-03', 'A1',  90.00), (DATE '2026-03-03', 'A2', 80.00)
) t(snapshot_date, account_id, balance);

SELECT snapshot_date, SUM(balance) AS total_balance
FROM fact_account_balance_daily GROUP BY ALL ORDER BY snapshot_date;
```

| snapshot_date | total_balance |
| :--- | ---: |
| 2026-03-01 | 150.00 |
| 2026-03-02 | 170.00 |
| 2026-03-03 | 170.00 |

Summing balances across accounts within one snapshot date is correct: the bank held 170.00 on 3 March.

```sql
SELECT account_id,
       SUM(balance) AS wrong_sum_over_time,
       ROUND(AVG(balance), 2) AS avg_daily_balance,
       arg_max(balance, snapshot_date) AS closing_balance
FROM fact_account_balance_daily GROUP BY ALL ORDER BY account_id;
```

| account_id | wrong_sum_over_time | avg_daily_balance | closing_balance |
| :--- | ---: | ---: | ---: |
| A1 | 310.00 | 103.33 | 90.00 |
| A2 | 180.00 | 60.0 | 80.00 |

Summing across days produces 310.00, a number A1 never held.
Over time, a balance is averaged or taken at the period's close, and the BI layer must know which; this is why semi-additive measures should be declared in the semantic layer rather than left to `SUM` defaults.

### Example 2: an accumulating snapshot loaded in two batches

Milestone events arrive from the order system over several loads:

```sql
CREATE TABLE fact_order_fulfilment (
  order_id VARCHAR PRIMARY KEY, ordered_at TIMESTAMP, packed_at TIMESTAMP,
  shipped_at TIMESTAMP, delivered_at TIMESTAMP, order_amount DECIMAL(10,2));
CREATE TABLE milestone_events AS SELECT * FROM (VALUES
  (1, 1, 'O1', 'ordered',   TIMESTAMP '2026-03-01 09:00', 40.00),
  (2, 1, 'O2', 'ordered',   TIMESTAMP '2026-03-01 11:30', 75.00),
  (3, 1, 'O1', 'packed',    TIMESTAMP '2026-03-01 15:00', NULL),
  (4, 1, 'O1', 'shipped',   TIMESTAMP '2026-03-02 08:00', NULL),
  (5, 2, 'O3', 'ordered',   TIMESTAMP '2026-03-02 10:00', 20.00),
  (6, 2, 'O2', 'packed',    TIMESTAMP '2026-03-03 09:00', NULL),
  (7, 2, 'O1', 'delivered', TIMESTAMP '2026-03-04 17:00', NULL)
) t(event_seq, batch_id, order_id, milestone, event_ts, amount);
```

Each load pivots its events to one row per order and merges them, filling only milestones that are present in the batch:

```sql
MERGE INTO fact_order_fulfilment f
USING (
  SELECT order_id,
         MAX(event_ts) FILTER (WHERE milestone = 'ordered')   AS ordered_at,
         MAX(event_ts) FILTER (WHERE milestone = 'packed')    AS packed_at,
         MAX(event_ts) FILTER (WHERE milestone = 'shipped')   AS shipped_at,
         MAX(event_ts) FILTER (WHERE milestone = 'delivered') AS delivered_at,
         MAX(amount) AS order_amount
  FROM milestone_events WHERE batch_id = 1 GROUP BY order_id
) e ON f.order_id = e.order_id
WHEN MATCHED THEN UPDATE SET
  packed_at = COALESCE(e.packed_at, f.packed_at),
  shipped_at = COALESCE(e.shipped_at, f.shipped_at),
  delivered_at = COALESCE(e.delivered_at, f.delivered_at)
WHEN NOT MATCHED THEN INSERT VALUES
  (e.order_id, e.ordered_at, e.packed_at, e.shipped_at, e.delivered_at, e.order_amount);
```

After batch 1:

| order_id | ordered_at | packed_at | shipped_at | delivered_at |
| :--- | :--- | :--- | :--- | :--- |
| O1 | 2026-03-01 09:00:00 | 2026-03-01 15:00:00 | 2026-03-02 08:00:00 | NULL |
| O2 | 2026-03-01 11:30:00 | NULL | NULL | NULL |

Running the same statement with `batch_id = 2`, then computing lag measures:

```sql
SELECT order_id, ordered_at, packed_at, shipped_at, delivered_at,
       ROUND(date_diff('minute', ordered_at, packed_at) / 60.0, 1) AS hours_to_pack,
       ROUND(date_diff('minute', ordered_at, delivered_at) / 60.0, 1) AS hours_to_deliver,
       CASE WHEN delivered_at IS NOT NULL THEN 'delivered'
            WHEN shipped_at IS NOT NULL THEN 'in transit'
            WHEN packed_at IS NOT NULL THEN 'packed'
            ELSE 'open' END AS pipeline_stage
FROM fact_order_fulfilment ORDER BY order_id;
```

| order_id | ordered_at | packed_at | shipped_at | delivered_at | hours_to_pack | hours_to_deliver | pipeline_stage |
| :--- | :--- | :--- | :--- | :--- | ---: | ---: | :--- |
| O1 | 2026-03-01 09:00:00 | 2026-03-01 15:00:00 | 2026-03-02 08:00:00 | 2026-03-04 17:00:00 | 6.0 | 80.0 | delivered |
| O2 | 2026-03-01 11:30:00 | 2026-03-03 09:00:00 | NULL | NULL | 45.5 | NULL | packed |
| O3 | 2026-03-02 10:00:00 | NULL | NULL | NULL | NULL | NULL | open |

O2 is the pipeline bottleneck at 45.5 hours to pack, which a single `WHERE pipeline_stage = 'packed'` finds; on a transaction table the same question needs a pivot over every event of every order.
The `COALESCE` makes the merge safe to rerun: replaying a batch writes the same timestamps again.
In a warehouse the milestone columns would be role-playing date keys plus timestamps, and [MERGE syntax and semantics](../02-SQL/11-DML-MERGE-and-Upserts.md) apply as usual.

### Example 3: factless coverage, promoted but not sold

```sql
CREATE TABLE fact_promotion_coverage AS SELECT * FROM (VALUES
  (DATE '2026-03-02', 'S01', 'P1', 'SPRING10'),
  (DATE '2026-03-02', 'S01', 'P2', 'SPRING10'),
  (DATE '2026-03-02', 'S02', 'P1', 'SPRING10'),
  (DATE '2026-03-02', 'S02', 'P3', 'SPRING10')
) t(date_day, store_id, product_id, promo_code);
CREATE TABLE fact_sales AS SELECT * FROM (VALUES
  (DATE '2026-03-02', 'S01', 'P1', 3,  90.00),
  (DATE '2026-03-02', 'S02', 'P3', 1,  25.00),
  (DATE '2026-03-02', 'S02', 'P4', 2, 240.00)
) t(date_day, store_id, product_id, quantity, sales_amount);

SELECT date_day, store_id, product_id, promo_code
FROM fact_promotion_coverage c
WHERE NOT EXISTS (SELECT 1 FROM fact_sales s
                  WHERE s.date_day = c.date_day AND s.store_id = c.store_id AND s.product_id = c.product_id)
ORDER BY store_id, product_id;
```

| date_day | store_id | product_id | promo_code |
| :--- | :--- | :--- | :--- |
| 2026-03-02 | S01 | P2 | SPRING10 |
| 2026-03-02 | S02 | P1 | SPRING10 |

Neither row could come from the sales fact alone, because the answer is the absence of sales.
The coverage table is also what lets the promotion dimension sit on a sales fact without guessing: P4's sale in S02 was not promoted, which only the coverage table can say.

### Example 4: store components of non-additive measures

```sql
CREATE TABLE fact_store_day AS SELECT * FROM (VALUES
  ('S01', DATE '2026-03-02',  9,  10),
  ('S02', DATE '2026-03-02', 10, 100)
) t(store_id, date_day, orders_returned, orders_placed);

SELECT ROUND(AVG(orders_returned::DOUBLE / orders_placed), 3) AS avg_of_ratios,
       ROUND(SUM(orders_returned)::DOUBLE / SUM(orders_placed), 3) AS ratio_of_sums
FROM fact_store_day;
```

| avg_of_ratios | ratio_of_sums |
| ---: | ---: |
| 0.5 | 0.173 |

The company return rate is 19 returns out of 110 orders, 17.3 percent.
Averaging the stores' rates gives 50 percent because the tiny store counts as much as the large one.
Storing the numerator and denominator makes the correct answer available at every level of aggregation.

### Example 5: a late-arriving fact needs the historical dimension version

```sql
CREATE TABLE dim_customer_scd2 AS SELECT * FROM (VALUES
  (11, 'C1', 'Silver', TIMESTAMP '2025-01-01', TIMESTAMP '2026-03-05'),
  (12, 'C1', 'Gold',   TIMESTAMP '2026-03-05', TIMESTAMP '9999-12-31')
) t(customer_key, customer_id, loyalty_tier, valid_from, valid_to);
CREATE TABLE late_sales AS SELECT * FROM (VALUES
  ('T9001', 'C1', TIMESTAMP '2026-03-03 14:00', TIMESTAMP '2026-03-09 02:00', 55.00)
) t(transaction_id, customer_id, event_ts, loaded_at, sales_amount);

SELECT s.transaction_id, s.event_ts, s.loaded_at,
       cur.customer_key AS key_if_current_row, cur.loyalty_tier AS tier_if_current_row,
       hist.customer_key AS key_as_of_event, hist.loyalty_tier AS tier_as_of_event
FROM late_sales s
JOIN dim_customer_scd2 cur ON cur.customer_id = s.customer_id AND cur.valid_to = TIMESTAMP '9999-12-31'
JOIN dim_customer_scd2 hist ON hist.customer_id = s.customer_id
     AND s.event_ts >= hist.valid_from AND s.event_ts < hist.valid_to;
```

| transaction_id | event_ts | loaded_at | key_if_current_row | tier_if_current_row | key_as_of_event | tier_as_of_event |
| :--- | :--- | :--- | ---: | :--- | ---: | :--- |
| T9001 | 2026-03-03 14:00:00 | 2026-03-09 02:00:00 | 12 | Gold | 11 | Silver |

The sale happened while C1 was Silver but loaded after the upgrade to Gold.
The usual "look up the current surrogate key" step of a fact load would credit Gold with it; the as-of join assigns key 11.
The 3 March partition of any daily aggregate must then be rebuilt, even though the load ran on 9 March.

## Pitfalls

- Summing a semi-additive balance or inventory level across time, as in Example 1.
- Storing ratios, percentages or distinct counts as fact columns instead of their additive components.
- Building a periodic snapshot only for entities with activity, so "zero" periods disappear and averages are inflated; a snapshot has a row per entity per period by definition.
- Using an accumulating snapshot for open-ended processes with no end state, so the set of rows being updated grows forever.
- Using transaction facts to answer coverage questions, which cannot see events that did not occur.
- Looking up the current dimension row for late facts, which silently restates history.
- Appending late facts without rebuilding the snapshots and aggregates for the period they belong to.
- Putting several processes with different grains into one "events" fact table with a type column and nullable measures.

## Interview questions

> [!question]- model-fact-three-types | Name the three fact table types and the question each answers best.
> Transaction facts answer what happened, one row per event.
> Periodic snapshots answer what the level was, one row per entity per period.
> Accumulating snapshots answer how long between milestones, one row per process instance updated as it progresses.

> [!question]- model-fact-semi-additive | Why can account balances not be summed over time, and what do you do instead?
> A balance is a level at a point in time, so adding two days' balances counts the same money twice.
> Sum across accounts within one date, and over time use the average, closing or opening value.

> [!question]- model-fact-accumulating-update | What is unusual about loading an accumulating snapshot, and when is it a poor fit?
> Rows are updated in place as each milestone arrives, unlike insert-only fact types.
> It fits processes with a defined end and a bounded set of open instances; on immutable storage each update rewrites files.

> [!question]- model-fact-factless-coverage | How do you find promoted products that did not sell?
> Keep a factless coverage table of product, store, date and promotion, then anti-join it to the sales fact.
> The sales fact alone cannot answer it because the answer is the absence of rows.

> [!question]- model-fact-non-additive | How should a return rate be stored in a fact table?
> As its additive components, returns and orders, and divided at query time.
> Averaging stored rates weights small and large groups equally and gives the wrong total.

> [!question]- model-fact-late-arriving | A sale from three days ago arrives today. What must the load do differently?
> Join to the dimension version valid at the event time, not the current row, so history is not restated.
> Then rebuild the affected period's partitions, snapshots and aggregates.

> [!question]- model-fact-snapshot-density | Should a daily inventory snapshot contain rows for products with no movement?
> Yes; a periodic snapshot has one row per entity per period by definition.
> Dropping inactive rows makes levels look like zero or missing and breaks averages over time.

> [!question]- model-fact-choose-type | A business asks for average time from claim filing to payout. Which fact type do you build and why?
> An accumulating snapshot with one row per claim and role-playing milestone dates.
> The lag becomes a column subtraction instead of pairing events across many rows.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 4 (inventory: the three fact types and semi-additivity) and ch. 6 (order management: accumulating snapshots).
- Kimball Group, [Dimensional Modeling Techniques](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/) - definitions of each fact table type and of additivity.
- [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) - the pipeline side of late facts.
