---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [data-modeling-fundamentals]
est_hours: 2
aliases: [Normal forms, 3NF, BCNF, Denormalization]
sources: [Codd - A Relational Model of Data for Large Shared Data Banks 1970 CACM 13(6), Date - An Introduction to Database Systems 8th ed. ch. 11-12, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 1 and 3, Apache Parquet documentation - Encodings https://parquet.apache.org/docs/file-format/data-pages/encodings/, Examples executed on DuckDB v2.0.1]
---

# Normalization and Denormalization

## TL;DR

- Normalization stores each fact once by splitting tables along functional dependencies, which removes insert, update and delete anomalies; it is the right shape for systems that write.
- 3NF and BCNF are the practical targets for operational and integration schemas; the theory is covered in the sibling DBMS notes, and this note covers how a data engineer applies it.
- Denormalization deliberately copies attributes into fewer, wider tables so analytical queries need fewer joins; it is the right shape for systems that mostly read.
- In a columnar file a denormalized attribute costs about $\lceil \log_2(\text{distinct values}) \rceil$ bits per row after dictionary encoding, not its string length, which is why wide analytical tables are cheaper than intuition suggests.
- The real cost of denormalization is consistency: every copy must be rebuilt when the source changes, so denormalize only in derived, rebuildable layers.

## Learning objectives

- Normalize a schema to 1NF, 2NF, 3NF and BCNF using functional dependencies, and test candidate dependencies against data.
- Name the insert, update and delete anomalies normalization prevents and show one in SQL.
- Decide when and how to denormalize for analytics.
- Explain the cost of denormalization in storage and consistency, with numbers.

## Core concepts

### The theory in two sentences

A functional dependency $X \to Y$ says that rows agreeing on $X$ must agree on $Y$, and each normal form removes a class of dependencies that let one fact be stored in many rows.
Normalizing decomposes a table so that every non-key attribute depends on the key, the whole key and nothing but the key, and the decomposition must be lossless so a join reconstructs the original exactly.

| Form | Removes | Quick test |
| :--- | :--- | :--- |
| 1NF | Repeating groups and non-atomic values | Every column holds one value per row |
| 2NF | Partial dependency on part of a composite key | No attribute depends on only some key columns |
| 3NF | Transitive dependency through a non-key attribute | No attribute depends on another non-key attribute |
| BCNF | Any non-trivial dependency whose left side is not a superkey | Every determinant is a candidate key |

The full treatment, with proofs, anomalies by form and worked decompositions, is in the sibling DBMS notes linked at the end.

### Where a data engineer meets normalization

Data engineers rarely design OLTP schemas, but they constantly consume and produce normalized data:

- **Sources are normalized.**
  Application databases arrive in 3NF, so the first analytical job is to understand which joins reassemble a business event, and change data capture delivers each table's changes separately.
- **Flat extracts need un-flattening.**
  CSV exports, spreadsheets and API payloads often arrive as one denormalized table; integrating them with other sources means discovering their dependencies and splitting them into entities.
- **Integration layers stay normalized.**
  A staging or integration layer that merges many sources (an Inmon-style EDW, a Data Vault raw vault, or dbt staging and intermediate models) keeps each attribute in one place so a correction lands once.
- **Consumption layers denormalize.**
  Star schemas, wide tables and feature tables copy attributes for readers; [Dimensional Modeling](03-Dimensional-Modeling.md) and [Wide Tables and One Big Table](09-Wide-Tables-and-One-Big-Table.md) are both structured denormalization.

```mermaid
flowchart LR
    S[Normalized sources and CDC] --> I[Integration layer: normalized, one home per attribute]
    X[Flat extracts and APIs] --> N[Discover dependencies and decompose] --> I
    I --> D[Consumption layer: denormalized stars and wide tables]
    D --> B[BI, ML features, reverse ETL]
```

The pattern is "normalize to integrate, denormalize to serve", and the boundary between the two is a rebuildable transformation.

### Anomalies, translated to pipelines

The three classic anomalies are not academic in a warehouse; each has a pipeline symptom.

- **Update anomaly.**
  A product's category is stored on every sales row, a reclassification updates some rows but not others (a failed partial backfill, a filter by date), and reports now show the product in two categories.
- **Insert anomaly.**
  A new product with no sales yet cannot appear in a sales-only table, so a "products without sales" report is impossible without a separate product entity.
- **Delete anomaly.**
  Purging old sales rows for retention also deletes the only record of a discontinued product's attributes.

In a denormalized consumption table these anomalies are acceptable only because the table is derived: the fix is a rebuild from the normalized layer, not a hand-edit of the copies.

### Data-observed versus business dependencies

You can test whether a dependency holds in the data you have, but only the business can say whether it must hold.
A query can prove that `product_id -> unit_price` is violated; it can never prove the dependency is real.
Price is the standard trap: today every sale of P1 has the same price, but price changes over time, so `unit_price` belongs on the sales line (price at the time of sale) and not on the product.
Model dependencies from business rules, then use data profiling to find where the source violates them.

### When and how to denormalize

Denormalize for a measured read benefit in a layer you can rebuild.
The main techniques, from least to most aggressive:

| Technique | Example | Read benefit | Consistency cost |
| :--- | :--- | :--- | :--- |
| Flatten a hierarchy into one dimension | Product with category and department columns (star, not snowflake) | One join instead of three | Category rename rewrites many dimension rows |
| Copy dimension attributes onto facts | `customer_country` on the sales fact | No join for the most common filter | Attribute frozen at load time unless rebuilt |
| Store derived columns | `net_amount = gross - discount` | No repeated expression logic | Formula change needs a backfill |
| Pre-aggregate | Daily sales by store | Scans thousands of times fewer rows | Must be rebuilt when late data arrives |
| Nest child rows | Order with an array of line structs | No fan-out join | Updates rewrite the whole parent row |

Each row of the table is a trade of write-time and rebuild-time work for read-time work.
That trade is favourable when reads vastly outnumber writes and the data is rebuilt by a pipeline, which describes most analytical tables.

### What denormalization really costs in a columnar store

In a row store, copying a 40-byte category name onto a billion rows costs about 40 GB.
In Parquet or any columnar format, low-cardinality string columns are dictionary encoded: each distinct value is stored once per column chunk, and each row stores a small integer index, bit-packed and run-length encoded.
The per-row cost is therefore roughly $\lceil \log_2(d) \rceil$ bits for $d$ distinct values, before general-purpose compression.
For one million rows that is $10^6 \times 10 / 8 / 1024 \approx 1221$ KiB for $d = 1000$, about 732 KiB for $d = 50$ and about 610 KiB for $d = 20$; Example 4 measures values close to those.
Storage is rarely the reason not to denormalize; staleness, rebuild cost and the risk of inconsistent copies are.
[Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) explains the encodings, and [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md) covers dictionary fallback when a column has too many distinct values.

## Worked examples

All examples run in the `duckdb` CLI (v2.0.1).
Examples 1 to 3 use a flat order extract of the kind an API or spreadsheet delivers:

```sql
CREATE TABLE order_extract AS SELECT * FROM (VALUES
  (101, DATE '2026-03-01', 1, 'Asha', 'Pune',   'P1', 'Kettle',  'Kitchen', 2, 30.00),
  (101, DATE '2026-03-01', 1, 'Asha', 'Pune',   'P2', 'Toaster', 'Kitchen', 1, 60.00),
  (102, DATE '2026-03-02', 1, 'Asha', 'Pune',   'P3', 'Lamp',    'Living',  4, 20.00),
  (103, DATE '2026-03-02', 2, 'Ben',  'Boston', 'P1', 'Kettle',  'Kitchen', 5, 30.00),
  (104, DATE '2026-03-03', 3, 'Chloe','Lyon',   'P1', 'Kettle',  'Kitchen', 1, 30.00)
) t(order_id, order_date, customer_id, customer_name, city, product_id, product_name, category, qty, unit_price);
```

### Example 1: test candidate functional dependencies

A dependency $X \to Y$ holds in the data when no value of $X$ maps to more than one value of $Y$.

```sql
SELECT 'order_id -> customer_id' AS candidate_fd, MAX(n) AS max_rhs_per_lhs
FROM (SELECT order_id, COUNT(DISTINCT customer_id) n FROM order_extract GROUP BY order_id)
UNION ALL
SELECT 'customer_id -> city', MAX(n)
FROM (SELECT customer_id, COUNT(DISTINCT city) n FROM order_extract GROUP BY customer_id)
UNION ALL
SELECT 'product_id -> category', MAX(n)
FROM (SELECT product_id, COUNT(DISTINCT category) n FROM order_extract GROUP BY product_id)
UNION ALL
SELECT 'category -> product_id', MAX(n)
FROM (SELECT category, COUNT(DISTINCT product_id) n FROM order_extract GROUP BY category)
UNION ALL
SELECT 'product_id -> unit_price', MAX(n)
FROM (SELECT product_id, COUNT(DISTINCT unit_price) n FROM order_extract GROUP BY product_id)
ORDER BY candidate_fd;
```

| candidate_fd | max_rhs_per_lhs |
| :--- | ---: |
| category -> product_id | 2 |
| customer_id -> city | 1 |
| order_id -> customer_id | 1 |
| product_id -> category | 1 |
| product_id -> unit_price | 1 |

`category -> product_id` is refuted, as expected.
The others hold in this sample, which makes them candidates, not facts.
`product_id -> unit_price` is the trap from the core concepts: it holds today and fails at the first price change, so price stays on the line.
The surviving business dependencies give the 3NF decomposition: orders (`order_id -> order_date, customer_id`), customers (`customer_id -> customer_name, city`), products (`product_id -> product_name, category`) and order lines keyed by `(order_id, product_id)`.

### Example 2: an update anomaly in a flat table

A reclassification is applied with a filter that misses one row, as a partial backfill would:

```sql
CREATE TABLE flat AS SELECT * FROM order_extract;
UPDATE flat SET category = 'Small appliances' WHERE product_id = 'P1' AND order_id <= 103;

SELECT product_id, COUNT(DISTINCT category) AS categories,
       STRING_AGG(DISTINCT category, ', ' ORDER BY category) AS values_seen
FROM flat GROUP BY product_id HAVING COUNT(DISTINCT category) > 1 ORDER BY product_id;
```

| product_id | categories | values_seen |
| :--- | ---: | :--- |
| P1 | 2 | Kitchen, Small appliances |

The same query is a useful data-quality test on any denormalized table: it fails whenever a copied attribute has drifted from its single source of truth.
In the normalized design the reclassification is a one-row update to `products`, and the anomaly cannot occur.

### Example 3: a lossless decomposition

```sql
CREATE TABLE customers   AS SELECT DISTINCT customer_id, customer_name, city FROM order_extract;
CREATE TABLE products    AS SELECT DISTINCT product_id, product_name, category FROM order_extract;
CREATE TABLE orders      AS SELECT DISTINCT order_id, order_date, customer_id FROM order_extract;
CREATE TABLE order_lines AS SELECT order_id, product_id, qty, unit_price FROM order_extract;

CREATE VIEW rejoined AS
SELECT o.order_id, o.order_date, c.customer_id, c.customer_name, c.city,
       p.product_id, p.product_name, p.category, l.qty, l.unit_price
FROM order_lines l JOIN orders o USING (order_id)
JOIN customers c USING (customer_id) JOIN products p USING (product_id);

SELECT (SELECT COUNT(*) FROM order_extract) AS extract_rows,
       (SELECT COUNT(*) FROM rejoined) AS rejoined_rows,
       (SELECT COUNT(*) FROM (SELECT * FROM order_extract EXCEPT ALL SELECT * FROM rejoined)) AS missing,
       (SELECT COUNT(*) FROM (SELECT * FROM rejoined EXCEPT ALL SELECT * FROM order_extract)) AS spurious;
```

| extract_rows | rejoined_rows | missing | spurious |
| ---: | ---: | ---: | ---: |
| 5 | 5 | 0 | 0 |

`EXCEPT ALL` in both directions compares multisets, so zero missing and zero spurious rows proves the decomposition is lossless on this data.
Had the extract violated `customer_id -> city` (one customer with two cities), `SELECT DISTINCT` would have produced two customer rows and the rejoin would show spurious rows, which is how this check catches a wrong decomposition.

### Example 4: what denormalizing costs in Parquet

One million sales rows reference 1,000 products; the wide file copies three product attributes onto every sale.
`CREATE OR REPLACE` lets this example run in the same session as the earlier ones.

```sql
CREATE OR REPLACE TABLE products AS
SELECT 'P' || LPAD(i::VARCHAR, 4, '0') AS product_id,
       'Product name number ' || i AS product_name,
       'Category ' || (i % 20) || ' - home and kitchen goods' AS category_name,
       'Brand ' || (i % 50) AS brand
FROM range(1000) r(i);
CREATE OR REPLACE TABLE sales AS
SELECT i AS sale_id,
       DATE '2026-01-01' + (i % 365)::INT AS sale_date,
       'P' || LPAD((hash(i) % 1000)::VARCHAR, 4, '0') AS product_id,
       1 + (i % 5) AS qty
FROM range(1000000) r(i);
COPY sales TO 'sales_norm.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY products TO 'products.parquet' (FORMAT parquet, COMPRESSION zstd);
COPY (SELECT s.*, p.product_name, p.category_name, p.brand
      FROM sales s JOIN products p USING (product_id) ORDER BY s.sale_id)
  TO 'sales_wide.parquet' (FORMAT parquet, COMPRESSION zstd);

SELECT regexp_replace(file_name, '.*/', '') AS file,
       ROUND(SUM(total_compressed_size) / 1024.0, 1) AS compressed_kib,
       ROUND(SUM(total_uncompressed_size) / 1024.0, 1) AS uncompressed_kib
FROM parquet_metadata(['sales_norm.parquet', 'products.parquet', 'sales_wide.parquet'])
GROUP BY ALL ORDER BY file;
```

| file | compressed_kib | uncompressed_kib |
| :--- | ---: | ---: |
| products.parquet | 1.7 | 37.9 |
| sales_norm.parquet | 2328.2 | 10603.5 |
| sales_wide.parquet | 4907.0 | 13428.4 |

Per column in the wide file:

```sql
SELECT path_in_schema AS column_name,
       ROUND(SUM(total_compressed_size) / 1024.0, 1) AS compressed_kib
FROM parquet_metadata('sales_wide.parquet')
GROUP BY ALL ORDER BY compressed_kib DESC, column_name;
```

| column_name | compressed_kib |
| :--- | ---: |
| product_name | 1246.2 |
| product_id | 1243.7 |
| sale_id | 1028.4 |
| brand | 738.2 |
| category_name | 594.3 |
| sale_date | 55.0 |
| qty | 1.2 |

The three copied attributes cost 2579 KiB, roughly doubling the file, but the cost tracks cardinality, not string length.
`product_name` (1,000 distinct values, about 20 characters) costs the same as `product_id` (1,000 distinct values, 5 characters), and `category_name`, the longest string, is among the cheapest because it has only 20 distinct values.
The measured sizes sit within a few percent of the $\lceil \log_2(d) \rceil$ estimate from the core concepts.
`sale_date` is tiny for a different reason: `i % 365` gives no two adjacent rows the same date, so the column has no runs, but its dictionary indices repeat a 365-value cycle that ZSTD shrinks from 1115.8 KiB to 55.0 KiB (`qty`, cycling through `i % 5`, is the same effect).
Rewriting the file `ORDER BY sale_date, sale_id` turns the column into 365 long runs that the dictionary encoding's run-length layer stores in 2.9 KiB before ZSTD (2.1 KiB after), a reminder that sort order matters as much as schema for columnar size.

## Pitfalls

- Treating a dependency that holds in today's data as a business rule, the `product_id -> unit_price` trap.
- Hand-correcting a denormalized table instead of fixing the normalized source and rebuilding, which guarantees drift.
- Normalizing the consumption layer into snowflakes "to save space" on a columnar engine, which buys almost no storage and costs every query extra joins.
- Denormalizing high-cardinality, frequently changing attributes onto large facts, which makes every change a large backfill.
- Assuming `SELECT DISTINCT` over a flat extract yields a clean entity table; a single dependency violation produces duplicate keys.
- Forgetting the insert anomaly: an entity that exists only as an attribute of events cannot be reported on when it has no events.
- Skipping a lossless-join check after a decomposition, so a pipeline silently drops or multiplies rows.

## Interview questions

> [!question]- model-norm-why-normalize | What problem does normalization solve?
> It stores each fact once, so inserts, updates and deletes cannot leave copies that disagree.
> That makes it the right shape for systems that write and for integration layers that must absorb corrections in one place.

> [!question]- model-norm-3nf-vs-bcnf | When can a 3NF table still violate BCNF?
> When an attribute set that is not a superkey determines part of a candidate key, which 3NF allows because the determined attribute is prime.
> Example: with candidate keys (student, course) and (student, teacher), the dependency teacher -> course is allowed by 3NF but violates BCNF.
> It needs overlapping composite candidate keys, which is rare in practice, so 3NF is the usual target.

> [!question]- model-norm-observed-fd | Profiling shows product_id always determines unit_price. Should price move to the product table?
> No.
> The dependency holds in today's data but not as a business rule, because prices change over time.
> Price at the time of sale is a fact of the sale line.

> [!question]- model-norm-update-anomaly-pipeline | How does an update anomaly show up in a warehouse?
> A copied attribute, such as category on every sales row, is changed by a partial update or backfill and the copies now disagree.
> Reports show one entity under two values; the fix is to rebuild from the single source, not to patch the copies.

> [!question]- model-norm-denormalize-when | When is denormalization the right choice?
> When reads vastly outnumber writes and the table is derived by a pipeline that can rebuild it.
> The consistency risk is then bounded by the rebuild, and the read path saves joins on every query.

> [!question]- model-norm-columnar-cost | Roughly how much does copying a string attribute onto a billion-row Parquet fact cost?
> About $\lceil \log_2(d) \rceil$ bits per row for $d$ distinct values after dictionary encoding, independent of string length.
> For 1,000 distinct values that is about 10 bits per row, roughly 1.2 GB per billion rows before general compression.

> [!question]- model-norm-real-cost | If storage is cheap, what is the real cost of denormalization?
> Consistency and rebuild cost: every copy goes stale when the source changes and must be recomputed or backfilled.
> High-cardinality or fast-changing attributes make those rebuilds large and frequent.

> [!question]- model-norm-lossless | How do you check that a decomposition is lossless?
> Rejoin the decomposed tables and compare with the original using `EXCEPT ALL` in both directions.
> Zero missing and zero spurious rows means the join reconstructs the original multiset exactly.

> [!question]- model-norm-layering | Where should a warehouse be normalized and where denormalized?
> Normalize where sources are integrated so each attribute has one home and corrections land once.
> Denormalize in rebuildable consumption layers such as stars and wide tables, where read simplicity matters most.

## Further reading

- E. F. Codd, "A Relational Model of Data for Large Shared Data Banks", CACM 13(6), 1970 - the origin of normalization.
- C. J. Date, *An Introduction to Database Systems*, 8th ed. (Addison-Wesley, 2003), ch. 11-12 - functional dependencies and normal forms.
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 1 and 3 - why dimensional models denormalize and why snowflaking rarely pays.
- Apache Parquet, [Encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/) - dictionary, RLE and bit-packing behind the storage numbers above.

## Related in the library

- [The-Distinguished-Engineer: Normalisation and ACID](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/03-normalisation-acid.md) - functional dependencies, anomalies and 1NF to BCNF in full.
- [The-Distinguished-Engineer: Normalisation in SQL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/03-normalisation-sql.md) - worked normalization exercises in SQL.
