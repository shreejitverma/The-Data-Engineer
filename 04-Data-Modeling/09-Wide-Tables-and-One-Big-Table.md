---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [dimensional-modeling]
est_hours: 1.5
aliases: [OBT, One big table, Wide table, Nested and repeated fields]
sources: [BigQuery documentation - Use nested and repeated fields https://docs.cloud.google.com/bigquery/docs/best-practices-performance-nested, Melnik et al. - Dremel Interactive Analysis of Web-Scale Datasets VLDB 2010, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1, Apache Parquet documentation - Encodings https://parquet.apache.org/docs/file-format/data-pages/encodings/, Examples executed on DuckDB v2.0.1]
---

# Wide Tables and One Big Table

## TL;DR

- A one big table (OBT) pre-joins a fact with all of its dimension attributes into a single wide table, so consumers query one table with no joins.
- Columnar engines make it viable: a query reads only the columns it names, and repeated dimension values cost about $\lceil \log_2(\text{distinct}) \rceil$ bits per row after dictionary encoding, so the table is wider but each query can read fewer bytes than the star.
- The costs move elsewhere: dimension changes require rebuilding the wide table, attribute history is frozen at build time, governance of hundreds of columns is harder, and joining children with different grains into one row creates fan-out.
- Nested and repeated fields (arrays of structs) keep child rows inside the parent row, so an order with lines and payments stays one row and sums stay correct.
- Expose wide tables as a derived consumption layer built from a dimensional or normalized core, never as the only copy of the data.

## Learning objectives

- Explain the one-big-table pattern and why columnar engines make it viable.
- Compare wide tables with star schemas for cost, performance and governance.
- Use nested and repeated fields to avoid fan-out.
- Decide which layer of a warehouse should expose wide tables.

## Core concepts

### Why teams flatten stars

A star schema needs one join per dimension, and the people and tools consuming it often struggle with that: spreadsheet users, notebooks, ML feature pipelines, reverse-ETL syncs and some BI tools prefer one table with every attribute already attached.
Distributed engines also pay for joins with shuffles or broadcasts, and a large dimension (hundreds of millions of customers) can make each join expensive.
An OBT removes the joins by doing them once, at build time.

### Why columnar storage makes it cheap

In a row store, a 200-column table makes every query read 200 columns, so flattening is ruinous.
In a columnar store (Parquet, ORC, warehouse-native formats), a query reads only the columns it references, and each column is compressed separately.
Dimension attributes repeated across millions of fact rows are low-cardinality, so dictionary and run-length encoding store each distinct value once per column chunk plus a small integer per row; [Normalization and Denormalization](02-Normalization-and-Denormalization.md) measures this.
Two consequences:

- The OBT is larger on disk than the star, typically by a small factor rather than by the raw string sizes.
- A query that filters and groups on a few attributes reads those attribute columns, which are small, instead of the fact's foreign-key columns, which are often high-cardinality and compress poorly; Example 3 shows the effect.

[Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) covers the encodings and late materialization behind this.

### Star versus OBT

| Aspect | Star schema | One big table |
| :--- | :--- | :--- |
| Query shape | Fact plus one join per dimension | Single-table scan |
| Bytes read per query | Fact keys plus referenced dimension columns | Only referenced columns, usually small encoded attributes |
| Storage | Smallest | Larger, often a small multiple of the fact |
| Dimension change | Update one dimension row | Rebuild or update every affected fact row |
| Attribute history | Type 2 dimension gives "as was", Type 1 gives "as is" | Frozen at build time unless rebuilt |
| Governance | Attributes defined once per dimension | Same attribute copied into many wide tables, easy to diverge |
| Consumer friendliness | Requires join knowledge or a semantic layer | Immediate |
| Mixed grains | Separate fact tables | Fan-out risk when children of different grains are joined in |

BigQuery's own guidance makes the same trade explicit: it recommends nested and repeated fields as the way to denormalize, and notes that further denormalizing a star schema may not improve performance significantly.
Measure on your engine and data before assuming either is faster.

### The fan-out trap

An OBT is safe only when every column is true at the table's grain.
Joining an order to its lines and to its payments produces one row per (line, payment) pair; order-level measures repeat on every row and line and payment measures repeat across each other.

```mermaid
flowchart LR
    O[Order: 1 row with shipping fee] --> J[Join lines and payments]
    L[3 lines] --> J
    P[2 payments] --> J
    J --> R[6 rows: fee counted 6 times, each line twice, each payment three times]
```

This is the mixed-grain problem from [Data Modeling Fundamentals](01-Data-Modeling-Fundamentals.md) multiplied.
Example 1 shows a total that is wrong for every measure.

### Nested and repeated fields

Nested types keep child collections inside the parent row: an `orders` row carries a `lines` array of structs and a `payments` array of structs.
The row stays at order grain, order-level measures appear once, and child measures are aggregated within the row (`list_sum`, `ARRAY_LENGTH`, or `UNNEST` when a child-grain answer is needed).
Google's Dremel paper (2010) introduced the repetition and definition levels that let columnar formats store such nested data column by column, which is how Parquet and BigQuery store them; each nested leaf field is still its own column.

Nested fields suit children that are owned by the parent and mostly read with it (lines of an order, items in a cart, events in a session).
They are a poor fit for children that are queried independently at large scale or that update separately, because updating one child rewrites the whole parent row.
SQL dialects differ in syntax for building and flattening them; see [Strings, JSON and Semi-Structured Data](../02-SQL/10-Strings-JSON-and-Semi-Structured-Data.md).

### Which layer exposes wide tables

```mermaid
flowchart LR
    R[Raw and staging] --> C[Core: dimensional or normalized, governed]
    C --> W[Wide tables per use case]
    C --> S[Semantic layer and BI]
    W --> N[Notebooks, ML features, reverse ETL, exports]
```

- Build wide tables from the governed core (stars or a normalized integration layer), so each attribute still has one definition and the OBT can be rebuilt.
- Make each wide table serve a specific consumer and grain: an ML training table per entity and date, a sales OBT for a self-service tool, a customer profile for reverse ETL.
- Choose its history semantics explicitly: rebuild fully to get "as is", or join the Type 2 version keys at build time to get "as was".
- Keep the star (or a semantic layer over it) as the source of truth for metrics; [Semantic Layer and Metrics](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md) can often give BI users a flat view without materialising one.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1).
Examples 1 and 2 share one session.

```sql
CREATE TABLE orders AS SELECT * FROM (VALUES
  ('O1', 'C1', DATE '2026-03-01', 5.00),
  ('O2', 'C2', DATE '2026-03-02', 0.00)
) t(order_id, customer_id, order_date, shipping_fee);
CREATE TABLE order_lines AS SELECT * FROM (VALUES
  ('O1', 1, 'Kettle',  60.00), ('O1', 2, 'Toaster', 45.00), ('O1', 3, 'Lamp', 25.00),
  ('O2', 1, 'Rug',    120.00)
) t(order_id, line_no, product_name, line_amount);
CREATE TABLE payments AS SELECT * FROM (VALUES
  ('O1', 'card', 100.00), ('O1', 'gift_card', 35.00),
  ('O2', 'card', 120.00)
) t(order_id, method, paid_amount);
```

### Example 1: a flat OBT that fans out

```sql
CREATE TABLE obt_order_flat AS
SELECT o.order_id, o.customer_id, o.order_date, o.shipping_fee,
       l.line_no, l.product_name, l.line_amount, p.method, p.paid_amount
FROM orders o JOIN order_lines l USING (order_id) JOIN payments p USING (order_id);

SELECT COUNT(*) AS rows,
       SUM(line_amount) AS sum_line_amount, SUM(paid_amount) AS sum_paid, SUM(shipping_fee) AS sum_shipping
FROM obt_order_flat;

SELECT (SELECT SUM(line_amount) FROM order_lines) AS true_line_amount,
       (SELECT SUM(paid_amount) FROM payments) AS true_paid,
       (SELECT SUM(shipping_fee) FROM orders) AS true_shipping;
```

| rows | sum_line_amount | sum_paid | sum_shipping |
| ---: | ---: | ---: | ---: |
| 7 | 380.00 | 525.00 | 30.00 |

| true_line_amount | true_paid | true_shipping |
| ---: | ---: | ---: |
| 250.00 | 255.00 | 5.00 |

O1 has three lines and two payments, so it becomes six rows, and O2 adds one.
Every measure is wrong, by a different factor, and no single `DISTINCT` or division fixes all three.

### Example 2: nested and repeated fields keep order grain

```sql
CREATE TABLE obt_orders AS
SELECT o.order_id, o.customer_id, o.order_date, o.shipping_fee,
       (SELECT LIST({'line_no': l.line_no, 'product_name': l.product_name, 'line_amount': l.line_amount}
                    ORDER BY l.line_no)
        FROM order_lines l WHERE l.order_id = o.order_id) AS lines,
       (SELECT LIST({'method': p.method, 'paid_amount': p.paid_amount} ORDER BY p.method)
        FROM payments p WHERE p.order_id = o.order_id) AS payments
FROM orders o;

SELECT order_id, len(lines) AS line_count, len(payments) AS payment_count,
       list_sum([x.line_amount for x in lines]) AS order_amount,
       list_sum([x.paid_amount for x in payments]) AS paid,
       shipping_fee
FROM obt_orders ORDER BY order_id;
```

| order_id | line_count | payment_count | order_amount | paid | shipping_fee |
| :--- | ---: | ---: | ---: | ---: | ---: |
| O1 | 3 | 2 | 130.00 | 135.00 | 5.00 |
| O2 | 1 | 1 | 120.00 | 120.00 | 0.00 |

```sql
SELECT SUM(list_sum([x.line_amount for x in lines])) AS line_amount,
       SUM(list_sum([x.paid_amount for x in payments])) AS paid,
       SUM(shipping_fee) AS shipping
FROM obt_orders;
```

| line_amount | paid | shipping |
| ---: | ---: | ---: |
| 250.00 | 255.00 | 5.00 |

Each order is one row, so every total matches the source, and the per-order check "lines plus shipping equals paid" (130 + 5 = 135) is a single-row expression.
When a line-grain answer is needed, unnest only the array you need:

```sql
SELECT order_id, l.product_name, l.line_amount
FROM obt_orders, UNNEST(lines) AS u(l)
ORDER BY order_id, l.line_no;
```

| order_id | product_name | line_amount |
| :--- | :--- | ---: |
| O1 | Kettle | 60.00 |
| O1 | Toaster | 45.00 |
| O1 | Lamp | 25.00 |
| O2 | Rug | 120.00 |

Unnesting lines alone is safe; unnesting lines and payments in the same query recreates the fan-out of Example 1.

### Example 3: what an OBT costs and saves in Parquet

A synthetic star with 10 million sales rows, 10,000 products, 200,000 customers and 200 stores, flattened into an OBT and written to Parquet with zstd.
This runs in a separate session against a database file (`duckdb bench.db`), because it writes several hundred megabytes.

```sql
CREATE TABLE dim_product AS SELECT i AS product_key, 'Product ' || i AS product_name,
  'Category ' || (i % 40) AS category, 'Department ' || (i % 8) AS department FROM range(10000) r(i);
CREATE TABLE dim_customer AS SELECT i AS customer_key, 'Customer ' || i AS customer_name,
  ['Gold', 'Silver', 'Bronze'][1 + i % 3] AS tier, 'Country ' || (i % 50) AS country FROM range(200000) r(i);
CREATE TABLE dim_store AS SELECT i AS store_key, 'Store ' || i AS store_name,
  'Region ' || (i % 6) AS region FROM range(200) r(i);
CREATE TABLE fact_sales AS SELECT i AS sale_id, DATE '2026-01-01' + (i % 365)::INT AS sale_date,
  hash(i) % 10000 AS product_key, hash(i + 1) % 200000 AS customer_key, hash(i + 2) % 200 AS store_key,
  1 + (i % 4) AS quantity, ((hash(i + 3) % 10000) / 100.0)::DECIMAL(10,2) AS amount FROM range(10000000) r(i);
CREATE TABLE obt_sales AS
SELECT f.*, p.product_name, p.category, p.department, c.customer_name, c.tier, c.country, s.store_name, s.region
FROM fact_sales f JOIN dim_product p USING (product_key) JOIN dim_customer c USING (customer_key)
JOIN dim_store s USING (store_key);

COPY fact_sales TO 'fact.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (SELECT * FROM obt_sales ORDER BY sale_id) TO 'obt.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY dim_product TO 'p.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY dim_customer TO 'c.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY dim_store TO 's.parquet' (FORMAT parquet, COMPRESSION zstd);

SELECT regexp_replace(file_name, '.*/', '') AS file,
       ROUND(SUM(total_compressed_size) / 1048576.0, 1) AS compressed_mib
FROM parquet_metadata(['fact.parquet', 'p.parquet', 'c.parquet', 's.parquet', 'obt.parquet'])
GROUP BY ALL ORDER BY file;
```

| file | compressed_mib |
| :--- | ---: |
| c.parquet | 0.3 |
| fact.parquet | 85.7 |
| obt.parquet | 169.5 |
| p.parquet | 0.0 |
| s.parquet | 0.0 |

The OBT is about twice the size of the star.
Now compare the columns each model must read for "revenue by department and region for Gold customers":

```sql
SELECT 'star' AS model, ROUND(SUM(total_compressed_size) / 1048576.0, 1) AS mib_of_columns_read
FROM parquet_metadata(['fact.parquet', 'p.parquet', 'c.parquet', 's.parquet'])
WHERE (file_name LIKE '%fact.parquet' AND path_in_schema IN ('product_key', 'customer_key', 'store_key', 'amount'))
   OR (file_name LIKE '%p.parquet' AND path_in_schema IN ('product_key', 'department'))
   OR (file_name LIKE '%c.parquet' AND path_in_schema IN ('customer_key', 'tier'))
   OR (file_name LIKE '%s.parquet' AND path_in_schema IN ('store_key', 'region'))
UNION ALL
SELECT 'obt', ROUND(SUM(total_compressed_size) / 1048576.0, 1)
FROM parquet_metadata('obt.parquet') WHERE path_in_schema IN ('department', 'region', 'amount', 'tier')
ORDER BY model DESC;
```

| model | mib_of_columns_read |
| :--- | ---: |
| star | 75.7 |
| obt | 27.6 |

The star query must read three foreign-key columns with up to 200,000 distinct, randomly ordered values, which compress poorly, and then build three hash tables.
The OBT query reads three low-cardinality attribute columns plus `amount`, so it scans about a third of the bytes and does no joins, even though the table is twice as large.
Both queries return the same 48 (department, region) groups.
Wall-clock timings on a shared laptop were too noisy to report reliably, so the comparison here is in bytes, which is deterministic; benchmark on your own engine before choosing.

## Pitfalls

- Joining several child tables of different grains into one wide table and summing anything.
- Treating the OBT as the source of truth, so attribute definitions drift between wide tables.
- Forgetting that a rebuilt OBT restates history to current dimension values unless it joins historical versions.
- Building one OBT for every question, producing hundreds of overlapping wide tables with inconsistent logic.
- Nesting children that are updated independently, so each child update rewrites large parent rows.
- `SELECT *` on a wide table, which reads every column and defeats the columnar advantage.
- Unnesting two repeated fields in one query, recreating the fan-out the nesting avoided.
- Assuming an OBT is always faster; on engines with good join performance and small dimensions the difference can be negligible.

## Interview questions

> [!question]- model-obt-why-viable | Why are wide denormalized tables reasonable on columnar engines but not on row stores?
> Columnar engines read only referenced columns, and repeated dimension values compress to a few bits per row with dictionary encoding.
> A row store would read every column of every row for each query.

> [!question]- model-obt-star-vs-obt | What do you give up by replacing a star with an OBT?
> Cheap dimension updates, explicit history semantics, single definitions of attributes and freedom from fan-out.
> In exchange, consumers get join-free queries that often read fewer bytes.

> [!question]- model-obt-fan-out | Why can an order table not simply be joined to both its lines and its payments in one wide table?
> The join produces one row per line and payment pair, so order, line and payment measures are each repeated by different factors.
> Keep one grain per table or nest the children.

> [!question]- model-obt-nested | How do nested and repeated fields avoid fan-out?
> Child rows are stored as an array of structs inside the parent row, so the table stays at parent grain.
> Child measures are aggregated within the row, and only the needed array is unnested for child-grain questions.

> [!question]- model-obt-bytes | How can a twice-larger OBT read fewer bytes than the star it came from?
> The star query reads high-cardinality foreign-key columns, which compress poorly, while the OBT query reads low-cardinality attribute columns that compress well.
> Columnar engines skip every column the query does not reference.

> [!question]- model-obt-layer | Where should a wide table sit in a warehouse?
> In a derived consumption layer built from the governed dimensional or normalized core, scoped to one consumer and grain.
> It must be rebuildable and never the only copy of the data.

> [!question]- model-obt-history | A customer moves region. What happens to a sales OBT?
> If the OBT was built from current dimension values, a rebuild re-attributes past sales to the new region.
> To keep "as was", join the Type 2 version key at build time and do not overwrite historical rows.

> [!question]- model-obt-nested-bad-fit | When are nested fields a poor choice?
> When children are updated independently or queried on their own at large scale.
> Every child change rewrites the parent row, and child-only queries must unnest every parent.

## Further reading

- BigQuery documentation, [Use nested and repeated fields](https://docs.cloud.google.com/bigquery/docs/best-practices-performance-nested) - Google's guidance on denormalizing with nested data and when it does not help.
- Sergey Melnik et al., "Dremel: Interactive Analysis of Web-Scale Datasets", VLDB 2010 - the columnar representation of nested records.
- Apache Parquet, [Encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/) - dictionary and RLE encodings behind the storage numbers.
- [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md) - wide training tables built at entity and point-in-time grain.
