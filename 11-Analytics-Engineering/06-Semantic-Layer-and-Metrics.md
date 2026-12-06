---
type: concept
track: [analytics, pipelines]
tier: advanced
status: solid
prereqs: [dbt-fundamentals, dimensional-modeling]
est_hours: 2
aliases: [Semantic layer, MetricFlow, Metrics layer, Headless BI, dbt Semantic Layer]
sources: [dbt documentation - dbt Semantic Layer (Starter and Enterprise plans; checked 2026-12-06) https://docs.getdbt.com/docs/use-dbt-semantic-layer/dbt-sl, dbt documentation - Metrics overview https://docs.getdbt.com/docs/build/metrics-overview, dbt documentation - Migrate to the latest YAML spec (dbt 1.12 and v2) https://docs.getdbt.com/docs/build/latest-metrics-spec, dbt Labs - Open sourcing MetricFlow under Apache 2.0 2025-10-14 https://www.getdbt.com/blog/dbt-labs-affirms-commitment-to-open-semantic-interchange-by-open-sourcing-metricflow, dbt Labs - The OSI spec updates 2026-01-29 https://www.getdbt.com/blog/the-osi-spec-updates, Looker documentation - Understanding symmetric aggregates https://docs.cloud.google.com/looker/docs/best-practices/understanding-symmetric-aggregates, Snowflake documentation - Semantic views https://docs.snowflake.com/en/user-guide/views-semantic/overview, Databricks documentation - Unity Catalog metric views (page dated 2026-11-24) https://docs.databricks.com/aws/en/metric-views, Cube Core repository https://github.com/cube-js/cube, Examples executed on DuckDB v2.0.1 and with metricflow 0.214.0 and dbt-metricflow 0.16.0 on dbt-core 1.12.8]
---

# Semantic Layer and Metrics

## TL;DR

- A semantic layer stores metric definitions (what to aggregate, how, over which joins and time grains) once, and generates SQL for any requested combination of metrics and dimensions, so every consumer gets the same number.
- It exists because metrics are not columns: ratios, distinct counts and averages are non-additive, and joins across grains fan out, so pre-aggregated tables and hand-written dashboard SQL disagree.
- The building blocks are entities (join keys with a type: primary, unique, foreign, natural), dimensions (categorical or time), and metrics (simple, ratio, cumulative, derived, conversion).
- MetricFlow, the engine behind the dbt Semantic Layer, became Apache 2.0 on 2025-10-14; the hosted Semantic Layer API needs a dbt platform Starter or Enterprise plan, while the `mf` CLI runs locally against dbt Core.
- The main choices are a transformation-tool layer (dbt Semantic Layer), a standalone service (Cube), a BI-embedded model (LookML, Power BI semantic models) or a warehouse-native object (Snowflake semantic views, Databricks metric views).
- Governance is the hard part: one owner per metric, definitions in version control, certification, and BI tools that read the layer instead of redefining metrics.

## Learning objectives

- Explain why semantic layers exist, with the fan-out and non-additivity failures they prevent.
- Define metrics, dimensions and entities in MetricFlow and recognize their equivalents in other tools.
- Compare the dbt Semantic Layer, Cube, LookML and warehouse-native semantic objects.
- Govern metric definitions across BI tools, notebooks and AI agents.

## Core concepts

### The problem: metrics are not columns

A mart table can store `revenue` per order.
It cannot store "average order value by week for customers acquired in Q1", because that number depends on the grouping chosen at query time and cannot be summed from finer-grained averages.
Teams that try to pre-compute every combination end up with dozens of rollup tables, each with slightly different logic.
Teams that let each dashboard write its own SQL end up with the same metric defined five ways.

Three technical traps make hand-written metric SQL wrong in ways that are hard to see:

1. **Fan-out.**
   Joining a fact to a finer-grained table (orders to order items) repeats each order once per item, so summing an order-level measure after the join inflates it.
2. **Non-additive metrics.**
   Ratios, averages and distinct counts cannot be re-aggregated: the mean of daily averages is not the period average, and the sum of daily distinct users is not the period's distinct users.
3. **Chasm traps.**
   Two facts that share a dimension (orders and support tickets per customer) joined in one query multiply each other's rows; each must be aggregated to the dimension's grain first, then joined.

A semantic layer encodes the grain of every table (through entities) and the aggregation rule of every metric, so it can aggregate each fact at its own grain before joining and compute ratios from summed components.
The modeling ideas underneath, grain and conformed dimensions, are in [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md).

### How a semantic layer works

```mermaid
flowchart LR
    Y[Metric and semantic model definitions in Git] --> C[Semantic graph: entities, dimensions, metrics, join paths]
    Q[Request: metrics revenue and aov by week and region] --> P[Query planner]
    C --> P
    P --> S[Generated SQL: aggregate each fact at its grain, join on entities, compute ratios last]
    S --> W[(Warehouse)]
    W --> R[Result to BI, notebook, API or AI agent]
```

The consumer asks for metrics and dimensions by name.
The planner finds a join path between the tables that hold them using entity types, refuses paths that would fan out, aggregates measures before joining, and emits SQL for the target warehouse dialect.
Caching or pre-aggregation can sit between the planner and the warehouse.

### MetricFlow concepts

MetricFlow is the query planner behind the dbt Semantic Layer.
dbt Labs relicensed it under Apache 2.0 on 2025-10-14 and positioned it as a reference implementation for the Open Semantic Interchange (OSI), a vendor-neutral specification for datasets, metrics, dimensions and relationships whose first version was published under Apache 2.0 (dbt blog, 2026-01-29) with Snowflake, Databricks and Salesforce among the partners.

| Concept | Meaning | Example |
| :--- | :--- | :--- |
| Semantic model | A dbt model annotated with entities, dimensions and metrics | `orders` |
| Entity | A join key with a type: `primary` (unique and complete), `unique`, `foreign`, `natural` | `order_id` as primary `order`, `customer_id` as foreign `customer` |
| Dimension | A categorical or time attribute to group and filter by | `order_status`, `order_date` |
| `agg_time_dimension` | The time column a metric is plotted on; queried as `metric_time` | `order_date` |
| Time spine | A model with one row per day (or finer) used for cumulative metrics and filling gaps | `metricflow_time_spine` |

Metric types:

| Type | Definition | Example |
| :--- | :--- | :--- |
| Simple | One aggregation (`sum`, `count`, `count_distinct`, `average`, `min`, `max`, `median`, `percentile`, `sum_boolean`) over one expression | `revenue = sum(amount)` |
| Ratio | Numerator metric over denominator metric, each aggregated first | `average_order_value = revenue / order_count` |
| Cumulative | A simple metric accumulated over a window or all time | Rolling 7-day active users |
| Derived | An expression over other metrics, optionally with time offsets | Revenue growth week over week |
| Conversion | Share of entities doing a base event that do a conversion event within a window | Visit to purchase within 7 days |

The YAML specification changed in dbt 1.12 and dbt v2: semantic models are declared on the model itself (`semantic_model: {enabled: true}`), entities and dimensions are declared on columns, measures are replaced by `type: simple` metrics with `agg` and `expr`, and `type_params` is deprecated in favour of top-level keys.
`dbt-autofix deprecations --semantic-layer` migrates most projects; cross-project references are not yet supported in the new spec (docs checked 2026-12-06).

### Where the semantic layer lives: the options

| Option | Where definitions live | How consumers query | Strengths | Costs |
| :--- | :--- | :--- | :--- | :--- |
| dbt Semantic Layer (MetricFlow) | YAML in the dbt project, next to the models | Semantic Layer APIs, BI integrations, MCP server for AI tools; `mf` CLI locally | Metrics versioned and tested with the models they read; open-source engine | Hosted API and caching need a dbt platform Starter or Enterprise plan |
| Cube | Cube data model files (YAML or JavaScript) in a separate service | SQL API, REST and GraphQL APIs | Pre-aggregations and caching built in; serves embedded analytics; Cube Core backend is Apache 2.0 | Another service to deploy and keep in sync with the warehouse models |
| LookML (Looker) | LookML views and explores in Git | Looker, and Looker's connectors for other BI tools | Mature modeling language; symmetric aggregates make fan-out joins safe | Definitions are tied to Looker licensing |
| Power BI or Tableau semantic models | Inside the BI tool's model | That BI tool | Native performance features in the tool | Every other consumer must redefine the metrics |
| Snowflake semantic views | Schema-level `SEMANTIC VIEW` objects with tables, relationships, facts, dimensions and metrics | SQL and Cortex Analyst | No extra service; governed by warehouse privileges | Snowflake only |
| Databricks metric views | YAML registered in Unity Catalog | SQL with the `MEASURE` function, dashboards, Genie | Governed by Unity Catalog | Databricks only; joins between metric views were still Beta on 2026-11-24 |

The decision turns on who the consumers are.
If everyone uses one BI tool, its native model may be enough.
If metrics feed several BI tools, notebooks, an embedded product and AI agents, a tool-independent layer (dbt Semantic Layer, Cube or an OSI-based exchange) avoids redefining metrics per tool.
Warehouse-native semantic objects suit single-platform shops and AI assistants inside that platform.

### Symmetric aggregates: a BI-side fix for fan-out

Looker handles fan-out differently from MetricFlow.
When a join may duplicate rows of a table with a declared primary key, Looker rewrites sums as `SUM(DISTINCT big_unique_number + value) - SUM(DISTINCT big_unique_number)`, where the large number is derived from a hash of the primary key, so each duplicated row counts once.
It is correct but costs extra compute, and it depends entirely on correct primary key declarations.
MetricFlow instead refuses join paths that would fan out and aggregates each table at its own grain.

### Governance of metric definitions

Technology removes the mechanical reasons for drift; governance removes the human ones.

- **One owner per metric.**
  The owner approves definition changes, and the owner's name lives in the metric's `meta`.
- **Definitions in version control.**
  A definition change is a pull request with review, a changelog entry and a test, not an edit in a BI tool.
- **Certification.**
  Mark governed metrics and the dashboards that use them as certified; uncertified exploration is allowed but labelled.
- **Consumers read, never redefine.**
  BI tools connect to the semantic layer or to governed marts, and calculated fields that redefine a certified metric fail review.
- **Validation in CI.**
  `mf validate-configs` (or `dbt sl validate` on the platform) checks that metrics and semantic models resolve before merge.
- **Change communication.**
  When a definition changes, history changes with it; announce it and keep the old definition available as a separately named metric if trend continuity matters.

The BI side of this, dashboards that still disagree and how to find out why, is in [BI and Dashboard Engineering](08-BI-and-Dashboard-Engineering.md).

## Worked examples

### Example 1: fan-out inflates revenue

Five orders on two days, and their line items (DuckDB v2.0.1):

```sql
CREATE TABLE orders AS SELECT * FROM (VALUES
  (1, 'c1', DATE '2026-05-01', 100.0),
  (2, 'c2', DATE '2026-05-01',  50.0),
  (3, 'c1', DATE '2026-05-02',  30.0),
  (4, 'c3', DATE '2026-05-02', 200.0),
  (5, 'c2', DATE '2026-05-01',  10.0)
) t(order_id, customer_id, order_date, amount);
CREATE TABLE order_items AS SELECT * FROM (VALUES
  (1, 'apple', 2), (1, 'pear', 1), (1, 'plum', 4),
  (2, 'apple', 1),
  (3, 'pear', 3), (3, 'plum', 1),
  (4, 'apple', 10),
  (5, 'pear', 1)
) t(order_id, sku, qty);

SELECT 'joined then summed' AS method, SUM(o.amount) AS revenue, SUM(i.qty) AS units
FROM orders o JOIN order_items i USING (order_id)
UNION ALL
SELECT 'aggregated per grain', (SELECT SUM(amount) FROM orders), (SELECT SUM(qty) FROM order_items)
ORDER BY method;
```

| method | revenue | units |
| :--- | ---: | ---: |
| aggregated per grain | 390.0 | 23 |
| joined then summed | 620.0 | 23 |

Order 1 has three items, so its 100 is counted three times, and order 3's 30 twice: 390 + 200 + 30 = 620.
Units are correct either way because `qty` lives at the item grain.
A dashboard that wants "revenue and units" in one tile is exactly where this happens.

The symmetric aggregate rewrite fixes it on the joined rows:

```sql
SELECT
  SUM(o.amount) AS naive_revenue,
  SUM(DISTINCT o.order_id::HUGEINT * 1000000000 + (o.amount * 100)::HUGEINT)
    - SUM(DISTINCT o.order_id::HUGEINT * 1000000000) AS symmetric_revenue_cents,
  SUM(i.qty) AS units
FROM orders o JOIN order_items i USING (order_id);
```

| naive_revenue | symmetric_revenue_cents | units |
| ---: | ---: | ---: |
| 620.0 | 39000 | 23 |

39000 cents is the correct 390.00.
This simplified version uses `order_id` times a large constant as the per-key offset; Looker uses a hash of the primary key.

### Example 2: non-additive metrics

```sql
WITH daily AS (
  SELECT order_date, SUM(amount) AS revenue, COUNT(*) AS orders, SUM(amount) / COUNT(*) AS aov
  FROM orders GROUP BY order_date
)
SELECT 'mean of daily AOV' AS method, ROUND(AVG(aov), 2) AS aov FROM daily
UNION ALL
SELECT 'sum(revenue) / sum(orders)', ROUND(SUM(revenue) / SUM(orders), 2) FROM daily
ORDER BY method;

SELECT (SELECT SUM(n) FROM (SELECT COUNT(DISTINCT customer_id) AS n FROM orders GROUP BY order_date)) AS sum_of_daily_distinct,
       (SELECT COUNT(DISTINCT customer_id) FROM orders) AS distinct_over_period;
```

| method | aov |
| :--- | ---: |
| mean of daily AOV | 84.17 |
| sum(revenue) / sum(orders) | 78.0 |

| sum_of_daily_distinct | distinct_over_period |
| ---: | ---: |
| 4 | 3 |

May 1 had three orders worth 160 (AOV 53.33) and May 2 two orders worth 230 (AOV 115); averaging the two daily AOVs weights a two-order day like a three-order day.
Customer c1 ordered on both days, so summing daily distinct counts counts them twice.
A rollup table with a stored `aov` or `distinct_customers` column invites exactly these errors when someone re-aggregates it.

### Example 3: the same metrics in MetricFlow

The same data as dbt models, with semantic definitions in the dbt 1.12 YAML spec (run with dbt-core 1.12.8, dbt-metricflow 0.16.0 and metricflow 0.214.0 on DuckDB):

```yaml
models:
  - name: metricflow_time_spine
    time_spine:
      standard_granularity_column: date_day
    columns:
      - name: date_day
        granularity: day

  - name: orders
    semantic_model:
      enabled: true
    agg_time_dimension: order_date
    columns:
      - name: order_id
        entity: {type: primary, name: order}
      - name: customer_id
        entity: {type: foreign, name: customer}
      - name: order_date
        granularity: day
        dimension: {type: time}
    metrics:
      - name: revenue
        type: simple
        agg: sum
        expr: amount
      - name: order_count
        type: simple
        agg: count
        expr: 1
      - name: customers_with_orders
        type: simple
        agg: count_distinct
        expr: customer_id

  - name: order_items
    semantic_model:
      enabled: true
    agg_time_dimension: order_date
    columns:
      - name: order_item_id
        entity: {type: primary, name: order_item}
      - name: order_id
        entity: {type: foreign, name: order}
      - name: order_date
        granularity: day
        dimension: {type: time}
      - name: sku
        dimension: {type: categorical}
    metrics:
      - name: units
        type: simple
        agg: sum
        expr: qty

metrics:
  - name: average_order_value
    type: ratio
    numerator: revenue
    denominator: order_count
```

Revenue and units together, each aggregated at its own grain:

```text
$ mf query --metrics revenue,units --group-by metric_time__day
metric_time__day       revenue    units
-------------------  ---------  -------
2026-05-01T00:00:00        160        9
2026-05-02T00:00:00        230       14
```

The ratio metric over the whole period and by day:

```text
$ mf query --metrics average_order_value,revenue,order_count
  average_order_value    revenue    order_count
---------------------  ---------  -------------
                   78        390              5

$ mf query --metrics average_order_value --group-by metric_time__day
metric_time__day       average_order_value
-------------------  ---------------------
2026-05-01T00:00:00                53.3333
2026-05-02T00:00:00               115
```

The period AOV is 78, the correct ratio of totals, not 84.17.
`--explain` shows why: the ratio is computed after both components are summed at the requested grain.

```sql
SELECT
  metric_time__day
  , CAST(revenue AS DOUBLE) / CAST(NULLIF(order_count, 0) AS DOUBLE) AS average_order_value
FROM (
  SELECT
    metric_time__day
    , SUM(__revenue) AS revenue
    , SUM(__order_count) AS order_count
  FROM (
    SELECT
      DATE_TRUNC('day', order_date) AS metric_time__day
      , amount AS __revenue
      , 1 AS __order_count
    FROM "mf"."main"."orders" orders_src_10000
  ) subq_3
  GROUP BY
    metric_time__day
) subq_5
```

Distinct customers per day sum to 4, but asking for the period returns 3, because MetricFlow recomputes the distinct count at the requested grain:

```text
$ mf query --metrics customers_with_orders --group-by metric_time__day
metric_time__day       customers_with_orders
-------------------  -----------------------
2026-05-01T00:00:00                        2
2026-05-02T00:00:00                        2

$ mf query --metrics customers_with_orders
  customers_with_orders
-----------------------
                      3
```

Finally, asking for revenue by SKU, which would fan out, is refused:

```text
$ mf query --metrics revenue --group-by order_item__sku
ERROR: Got error(s) during query resolution.
    The given input does not match any of the available group-by-items for
    SimpleMetric('revenue'). Common issues are:
      * Incorrect names.
      * No valid join paths exist from the measure to the group-by-item.
        (fan-out join support is pending).
```

The layer would rather return an error than the inflated 620.
If revenue by SKU is a real need, model it explicitly: allocate order revenue to items in a model at the item grain and define an item-level metric.

## Pitfalls

- Storing averages, ratios or distinct counts in rollup tables and letting people re-aggregate them.
- Defining the same metric in the semantic layer and again as BI calculated fields, which recreates drift with extra steps.
- Declaring an entity `primary` when the column is not unique, which makes the planner produce fan-out it believes is safe.
- Building heavily denormalized marts and then adding a semantic layer on top; MetricFlow works best on normalized models with clear grains, as dbt's structure guide notes.
- Changing a metric definition silently, which rewrites history in every dashboard at once.
- Choosing a semantic layer before agreeing on definitions; the tool encodes decisions, it does not make them.
- Ignoring the query path: a semantic layer in front of a warehouse still needs pre-aggregation or caching for high-concurrency dashboards.
- Assuming the dbt Semantic Layer API is available on dbt Core; locally you get the `mf` CLI, and the hosted APIs need a dbt platform plan.

## Interview questions

> [!question]- ae-semantic-why | Why can't you just store metrics as columns in a mart?
> Many metrics are non-additive: ratios, averages and distinct counts change with the grouping and cannot be re-aggregated from stored values.
> A semantic layer stores the rule instead of the number and computes it at whatever grain is requested.

> [!question]- ae-semantic-fan-out | What is a fan-out and how does a semantic layer prevent it?
> Joining a coarse table to a finer one repeats coarse rows, so summing a coarse measure after the join inflates it.
> The layer knows each table's grain through entities, aggregates each fact at its own grain before joining, and refuses join paths that would fan out.

> [!question]- ae-semantic-ratio-metric | Why is a ratio metric defined as numerator and denominator rather than as an expression per row?
> The ratio must be computed after both components are summed at the requested grain.
> Averaging per-row or per-day ratios weights groups incorrectly, as the mean of daily AOV shows.

> [!question]- ae-semantic-entity-types | What does declaring an entity as primary tell MetricFlow?
> That the column is unique and present on every row, so the table can be joined from foreign entities without duplicating rows.
> Declaring a non-unique column as primary makes the planner produce inflated results it believes are safe.

> [!question]- ae-semantic-symmetric-aggregates | How do Looker symmetric aggregates keep sums correct across fan-out joins?
> They add a large unique number derived from the primary key to each value, sum distinct values, and subtract the sum of distinct offsets, so duplicates count once.
> It needs a correct primary key and costs extra compute.

> [!question]- ae-semantic-choose | How do you choose between the dbt Semantic Layer, Cube, LookML and a warehouse-native semantic view?
> Pick by who consumes the metrics.
> One BI tool can use its own model; many tools, notebooks, embedded products and agents need a tool-independent layer; a single-platform shop can use the warehouse's semantic objects.

> [!question]- ae-semantic-metricflow-license | What changed for MetricFlow in October 2025, and what still needs a paid plan?
> MetricFlow was relicensed under Apache 2.0 on 2025-10-14 as part of the Open Semantic Interchange effort.
> The hosted dbt Semantic Layer APIs, caching and integrations still require a dbt platform Starter or Enterprise plan.

> [!question]- ae-semantic-governance | Name the governance practices that keep metric definitions consistent.
> One owner per metric, definitions changed only through reviewed pull requests, certification of governed metrics and dashboards, consumers that read rather than redefine, and validation in CI.
> Technology removes mechanical drift; these practices remove the human kind.

## Further reading

- dbt documentation, [dbt Semantic Layer](https://docs.getdbt.com/docs/use-dbt-semantic-layer/dbt-sl) and [Metrics overview](https://docs.getdbt.com/docs/build/metrics-overview).
- dbt documentation, [Migrate to the latest YAML spec](https://docs.getdbt.com/docs/build/latest-metrics-spec) - the dbt 1.12 and v2 semantic model syntax.
- Looker documentation, [Understanding symmetric aggregates](https://docs.cloud.google.com/looker/docs/best-practices/understanding-symmetric-aggregates).
- Snowflake documentation, [Semantic views](https://docs.snowflake.com/en/user-guide/views-semantic/overview); Databricks documentation, [Unity Catalog metric views](https://docs.databricks.com/aws/en/metric-views).
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed., ch. 1 to 3 - grain, additive and non-additive facts.
- [Fact Table Types](../04-Data-Modeling/04-Fact-Table-Types.md) - additive, semi-additive and non-additive measures.

## Related in the library

- [The-Data-Scientist: Metrics Design, North Star and Metric Trees](https://github.com/shreejitverma/The-Data-Scientist/blob/main/16-Product-Analytics/01-Metrics-Design-North-Star-and-Metric-Trees.md) - choosing and decomposing metrics; this note covers defining them once in code.
