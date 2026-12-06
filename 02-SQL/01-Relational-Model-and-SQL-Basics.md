---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 2
aliases: [Relational algebra, Logical query processing order, SELECT basics]
sources: [Codd - A Relational Model of Data for Large Shared Data Banks CACM 13(6) 1970, Date - SQL and Relational Theory 3rd ed. ch. 1-4, Microsoft Learn - SELECT (Transact-SQL) logical processing order https://learn.microsoft.com/en-us/sql/t-sql/queries/select-transact-sql, DuckDB documentation - Friendly SQL https://duckdb.org/docs/stable/sql/dialect/friendly_sql, Snowflake documentation - Overview of constraints https://docs.snowflake.com/en/sql-reference/constraints-overview, BigQuery documentation - Use primary keys and foreign keys https://docs.cloud.google.com/bigquery/docs/primary-foreign-keys, Examples executed on DuckDB v2.0.1 and PostgreSQL 18.7]
---

# Relational Model and SQL Basics

## TL;DR

- A relation is a set of tuples over named, typed attributes; SQL tables are bags (multisets), so duplicate rows are legal unless a key forbids them.
- Every relational operator takes relations and returns a relation (closure), which is why any query can be nested inside another, saved as a view or materialized as a table.
- SELECT is evaluated logically as `FROM` and `JOIN`, `WHERE`, `GROUP BY`, `HAVING`, window functions, `SELECT`, `DISTINCT`, `ORDER BY`, `LIMIT`; the written order is not the evaluation order.
- A result has no order unless the outermost query has an `ORDER BY` over a unique key; `LIMIT` without one returns an arbitrary subset.
- Keys and constraints are what make a table trustworthy, and most cloud warehouses accept `PRIMARY KEY` and `FOREIGN KEY` declarations without enforcing them, so the pipeline must.

## Learning objectives

- Explain relations, tuples, keys and the closure property of relational algebra.
- State the logical order of evaluation of a SELECT statement and its consequences.
- Write SELECT, WHERE, ORDER BY and LIMIT queries correctly.
- Explain the difference between SQL bags and relational sets.

## Core concepts

### Why the relational model won

Before 1970, databases were navigated: a program followed pointers from a parent record to its children, so every query encoded the physical layout and broke when the layout changed.
Codd's paper "A Relational Model of Data for Large Shared Data Banks" separated what you ask for from how it is stored.
Data lives in relations, queries are expressions over relations, and the system chooses the access path.
That separation is the reason a query written in 1995 still runs after the table is partitioned, indexed, compressed or moved into a columnar warehouse.
For a data engineer it is also the reason a query optimizer exists at all, which [Query Plans and Optimization](12-Query-Plans-and-Optimization.md) covers.

The general DBMS background (data models, schemas, DDL and DML) is covered in The-Distinguished-Engineer's DBMS notes linked at the end; this note concentrates on the semantics that change query results.

### Vocabulary

| Relational term | SQL term | Meaning |
| :--- | :--- | :--- |
| Relation | Table, view or query result | A set of tuples sharing one heading |
| Tuple | Row | One value for every attribute |
| Attribute | Column | A name plus a domain |
| Domain | Data type plus constraints | The set of legal values |
| Heading | Column list | The set of attribute names and types |
| Body | The rows | The set of tuples at a point in time |
| Candidate key | `UNIQUE NOT NULL` column set | A minimal set of attributes that identifies a tuple |
| Primary key | `PRIMARY KEY` | The candidate key chosen as the main identifier |
| Foreign key | `REFERENCES` | Attributes whose values must exist as a key elsewhere |

A candidate key must be minimal: `(order_id, customer_id)` is a superkey of an orders table if `order_id` alone is unique, but it is not a candidate key.
Natural keys come from the domain (an email, an ISIN), and surrogate keys are generated; choosing between them is a modeling decision covered in [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md).

### Closure: every result is a relation

Relational algebra has a small set of operators: selection ($\sigma$, rows), projection ($\pi$, columns), join ($\bowtie$), union ($\cup$), difference ($-$), rename ($\rho$) and, in SQL, grouping and aggregation.
Each takes one or two relations and returns a relation.
This closure property is what lets SQL compose: a subquery in `FROM`, a CTE, a view, a `CREATE TABLE AS SELECT` and a dbt model are the same idea at different lifetimes.

$$\pi_{country,\ revenue}\big(\gamma_{country;\ SUM(amount) \to revenue}(customers \bowtie orders)\big)$$

The expression above is the algebra behind Example 4 below; the optimizer is free to rewrite it into any equivalent expression, for example by aggregating `orders` before the join.

### Sets in theory, bags in practice

In the relational model a relation is a set, so duplicates cannot exist and projection removes them automatically.
SQL chose multisets (bags) for two practical reasons: removing duplicates after every operation costs a sort or a hash, and some questions need duplicates, such as summing the amounts of two identical orders.
The consequences:

- A table without a key can hold identical rows, and nothing in SQL can tell them apart.
- `SELECT col FROM t` keeps duplicates; `SELECT DISTINCT col` removes them.
- `UNION`, `INTERSECT` and `EXCEPT` default to set semantics and remove duplicates, while their `ALL` forms keep bag semantics, as [Set Operations](06-Set-Operations.md) shows.
- `COUNT(*)` counts rows of the bag, while `COUNT(DISTINCT x)` counts the set.

Duplicate rows are the most common silent defect in pipelines: an at-least-once ingestion retry, a join that fans out or a backfill that runs twice all produce rows that look valid.
Deduplication strategies live in [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md).

### Logical order of evaluation

SQL is written `SELECT ... FROM ... WHERE ...`, but it is defined as if evaluated in a different order.

```mermaid
flowchart LR
    A[FROM and JOIN] --> B[WHERE]
    B --> C[GROUP BY]
    C --> D[HAVING]
    D --> E[Window functions]
    E --> F[QUALIFY]
    F --> G[SELECT expressions and aliases]
    G --> H[DISTINCT]
    H --> I[ORDER BY]
    I --> J[LIMIT and OFFSET]
```

Each step sees only what earlier steps produced, which explains the rules people memorize:

- `WHERE` cannot reference an aggregate, because grouping has not happened yet; filter groups with `HAVING`.
- `WHERE` cannot reference a window function; use `QUALIFY` or an outer query, as [Window Functions](07-Window-Functions.md) explains.
- In standard SQL and PostgreSQL, `WHERE` cannot reference a `SELECT` alias, because aliases are created at the `SELECT` step.
- `ORDER BY` can reference aliases, because it runs after `SELECT`.
- After `GROUP BY`, every selected column must be grouped, aggregated or functionally dependent on the grouping key; [Aggregation and Grouping](03-Aggregation-and-Grouping.md) covers this rule.
- `LIMIT` applies last, so it limits the final sorted result, not the input.

This order is logical, not physical.
The optimizer pushes filters into scans, reorders joins and may evaluate a `SELECT` expression before a `WHERE` predicate, so `WHERE x <> 'n/a'` does not protect `CAST(x AS INTEGER)` elsewhere in the query; Microsoft documents exactly this case for SQL Server.
Use a conversion that cannot fail, such as `TRY_CAST`, instead of relying on predicate order.

Some engines relax the rules: DuckDB lets `WHERE`, `GROUP BY` and `HAVING` reference `SELECT` aliases, adds `GROUP BY ALL` and `ORDER BY ALL`, and accepts `FROM`-first queries.
These are conveniences, and code that relies on them will not port to PostgreSQL or SQL Server, as [SQL Dialects Compared](16-SQL-Dialects-Compared.md) discusses.

### Ordering and LIMIT

A relation has no row order, and neither does a SQL result unless the outermost query sorts it.
Parallel scans, hash joins and hash aggregates return rows in whatever order threads finish, so "it was sorted yesterday" is not a guarantee.
Three rules follow:

- Sort in the outermost query; an `ORDER BY` inside a subquery or view does not order the final result.
- Sort by a unique key, or add a unique tiebreaker, before `LIMIT` or pagination; otherwise ties are resolved arbitrarily and pages can overlap or skip rows.
- Prefer keyset pagination (`WHERE (k1, k2) > (:last_k1, :last_k2) ORDER BY k1, k2 LIMIT n`) to large `OFFSET` values, which read and discard every skipped row and drift when rows are inserted between requests.

### Constraints are executable documentation

`NOT NULL`, `UNIQUE`, `PRIMARY KEY`, `FOREIGN KEY` and `CHECK` turn assumptions into errors at write time.
OLTP databases such as PostgreSQL enforce all of them.
Cloud warehouses often do not: Snowflake documents that it does not enforce `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` on standard tables (it does enforce `NOT NULL` and `CHECK`), and BigQuery states that it does not enforce primary and foreign keys and that queries over tables that violate them might return incorrect results.
The optimizer may still trust declared keys, for example to eliminate a join, so a declared but violated key can change results rather than merely fail to help.
In a warehouse, uniqueness and referential integrity therefore become data tests in the pipeline, as in [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md).

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1) on these tables:

```sql
CREATE TABLE customers (
  customer_id INTEGER PRIMARY KEY,
  email       VARCHAR NOT NULL UNIQUE,
  country     VARCHAR NOT NULL
);
CREATE TABLE orders (
  order_id    INTEGER PRIMARY KEY,
  customer_id INTEGER NOT NULL REFERENCES customers (customer_id),
  order_date  DATE NOT NULL,
  amount      DECIMAL(10,2) NOT NULL CHECK (amount > 0)
);
INSERT INTO customers VALUES
  (1, 'ana@example.com', 'PT'),
  (2, 'bo@example.com',  'SE'),
  (3, 'cy@example.com',  'PT');
INSERT INTO orders VALUES
  (10, 1, '2026-01-05', 120.00),
  (11, 1, '2026-01-07',  80.00),
  (12, 2, '2026-01-07', 200.00),
  (13, 3, '2026-01-09',  80.00),
  (14, 3, '2026-01-10',  45.50);
```

### Example 1: constraints reject bad rows

```sql
INSERT INTO customers VALUES (1, 'dup@example.com', 'FR');
INSERT INTO orders VALUES (20, 99, '2026-01-11', 10.00);
INSERT INTO orders VALUES (21, 1, '2026-01-11', -5.00);
```

```text
Constraint Error: Duplicate key "customer_id: 1" violates primary key constraint.
Constraint Error: Violates foreign key constraint because key "customer_id: 99" does not exist in the referenced table
Constraint Error: CHECK constraint failed on table "orders" with expression CHECK((amount > 0))
```

Each statement fails and leaves the table unchanged.
Run the same statements against a Snowflake standard table or a BigQuery table with `NOT ENFORCED` keys and the first two succeed silently, which is why warehouse pipelines test keys explicitly.

### Example 2: projection keeps duplicates

```sql
SELECT country FROM customers ORDER BY country;
SELECT DISTINCT country FROM customers ORDER BY country;
SELECT COUNT(*) AS rows_, COUNT(DISTINCT country) AS distinct_countries FROM customers;
```

| country |
| :--- |
| PT |
| PT |
| SE |

| country |
| :--- |
| PT |
| SE |

| rows_ | distinct_countries |
| ---: | ---: |
| 3 | 2 |

Relational projection of `customers` onto `country` would return two tuples; SQL returns three rows until you ask for `DISTINCT`.
The same bag semantics apply to sums:

```sql
SELECT SUM(amount) AS sum_all, SUM(DISTINCT amount) AS sum_distinct FROM orders;
```

| sum_all | sum_distinct |
| ---: | ---: |
| 525.50 | 445.50 |

Orders 11 and 13 both have amount 80.00, so `SUM(DISTINCT amount)` drops one of them.
`SUM(DISTINCT ...)` is almost always a bug that hides a fan-out instead of fixing it; [Joins Deep Dive](04-Joins-Deep-Dive.md) shows the root cause.

### Example 3: logical order in one query

```sql
SELECT c.country, o.order_id, o.amount, o.amount * 1.2 AS gross
FROM orders AS o
JOIN customers AS c ON c.customer_id = o.customer_id
WHERE o.order_date >= DATE '2026-01-07'
ORDER BY gross DESC, o.order_id
LIMIT 3;
```

| country | order_id | amount | gross |
| :--- | ---: | ---: | ---: |
| SE | 12 | 200.00 | 240.000 |
| PT | 11 | 80.00 | 96.000 |
| PT | 13 | 80.00 | 96.000 |

The join runs first, `WHERE` removes order 10, `SELECT` computes `gross`, `ORDER BY` uses the alias, and `LIMIT` keeps three rows.
Orders 11 and 13 tie on `gross`, so `o.order_id` is the tiebreaker that makes the third row deterministic.
Referencing aggregates or ungrouped columns in the wrong step fails at bind time:

```sql
SELECT customer_id, SUM(amount) FROM orders WHERE SUM(amount) > 100 GROUP BY customer_id;
SELECT customer_id, order_date FROM orders GROUP BY customer_id;
```

```text
Binder Error: WHERE clause cannot contain aggregates!
Binder Error: column "order_date" must appear in the GROUP BY clause or must be part of an aggregate function.
```

An alias in `WHERE` is a dialect split rather than a universal error:

```sql
SELECT order_id, amount * 1.2 AS gross FROM orders WHERE gross > 100;
```

DuckDB 2.0.1 accepts it and returns orders 10 and 12; PostgreSQL 18.7 rejects it with `ERROR: column "gross" does not exist`.

### Example 4: closure lets queries nest

```sql
SELECT country, SUM(amount) AS revenue
FROM (
  SELECT c.country, o.amount
  FROM orders AS o JOIN customers AS c USING (customer_id)
) AS order_lines
GROUP BY country
ORDER BY country;
```

| country | revenue |
| :--- | ---: |
| PT | 325.50 |
| SE | 200.00 |

The inner query returns a relation, so the outer query treats it like a table.
Replace the subquery with a CTE, a view or a `CREATE TABLE order_lines AS ...` and the outer query is unchanged; only the lifetime of the intermediate relation differs.

### Example 5: LIMIT without a unique order

```sql
SELECT order_id, amount FROM orders ORDER BY amount LIMIT 2;
```

| order_id | amount |
| ---: | ---: |
| 14 | 45.50 |
| 13 | 80.00 |

Orders 11 and 13 tie at 80.00, and this run happened to return 13.
Nothing in the query requires that; a different thread count, file layout or engine version may return 11.
`ORDER BY amount, order_id` makes the answer unique.
For paging, keyset pagination continues after the last key seen instead of counting skipped rows:

```sql
SELECT order_id, order_date, amount FROM orders
WHERE (order_date, order_id) > (DATE '2026-01-07', 11)
ORDER BY order_date, order_id
LIMIT 2;
```

| order_id | order_date | amount |
| ---: | :--- | ---: |
| 12 | 2026-01-07 | 200.00 |
| 13 | 2026-01-09 | 80.00 |

The row comparison `(a, b) > (x, y)` is lexicographic, so it resumes exactly after order 11 even though order 12 shares its date.

### Example 6: safe casts instead of predicate order

```sql
CREATE TABLE raw_events AS SELECT * FROM (VALUES (1, '42'), (2, 'n/a'), (3, '7')) t(id, qty_text);
SELECT id, qty_text, TRY_CAST(qty_text AS INTEGER) AS qty
FROM raw_events
ORDER BY id;
```

| id | qty_text | qty |
| ---: | :--- | ---: |
| 1 | 42 | 42 |
| 2 | n/a | NULL |
| 3 | 7 | 7 |

`CAST('n/a' AS INTEGER)` raises `Conversion Error: Could not convert string 'n/a' to INT32`.
`TRY_CAST` returns `NULL` instead, which is correct no matter what order the optimizer evaluates predicates in; count the resulting `NULL`s as a data-quality metric rather than letting them disappear.

## Pitfalls

- Treating a table without a key as a set; duplicates from retries or double loads flow into every downstream aggregate.
- Declaring `PRIMARY KEY` in Snowflake or BigQuery and assuming it is enforced.
- Relying on the order rows come back without an outer `ORDER BY`, including an `ORDER BY` buried in a view.
- Using `LIMIT` or `OFFSET` with a non-unique sort key, which makes paging and "top N" results non-deterministic.
- Deep `OFFSET` pagination over large tables, which rereads every skipped row on every page.
- Writing `SELECT *` in pipeline code, so an upstream column addition or reorder silently changes the output schema.
- Assuming `WHERE` runs before expressions in `SELECT`, and casting dirty text with `CAST` instead of `TRY_CAST`.
- Porting DuckDB-only conveniences such as aliases in `WHERE` or `GROUP BY ALL` to PostgreSQL or SQL Server.
- Hiding a fan-out with `DISTINCT` or `SUM(DISTINCT ...)` instead of fixing the join grain.

## Interview questions

> [!question]- sql-rel-closure | What is the closure property of relational algebra and why does it matter in practice?
> Every relational operator takes relations and returns a relation.
> That is why a query result can be nested as a subquery, named as a CTE or view, or persisted as a table without changing the queries that read it.

> [!question]- sql-rel-bags-vs-sets | How do SQL tables differ from relations in the relational model?
> Relations are sets, so duplicates cannot exist; SQL tables are bags and may hold identical rows.
> SQL chose bags because duplicate removal costs a sort or hash and because some answers, such as sums, need duplicates.

> [!question]- sql-rel-logical-order | In what logical order is a SELECT statement evaluated?
> `FROM` and joins, `WHERE`, `GROUP BY`, `HAVING`, window functions, `QUALIFY`, `SELECT`, `DISTINCT`, `ORDER BY`, then `LIMIT`.
> Each step sees only the output of earlier steps, which explains where aggregates, windows and aliases may appear.

> [!question]- sql-rel-where-aggregate | Why can you not write WHERE SUM(amount) > 100, and what do you write instead?
> `WHERE` filters rows before grouping, so no aggregate exists yet.
> Use `HAVING SUM(amount) > 100`, which filters groups after aggregation.

> [!question]- sql-rel-alias-where | Can a WHERE clause reference a column alias defined in SELECT?
> Not in standard SQL, PostgreSQL or SQL Server, because aliases are created at the SELECT step, after WHERE.
> DuckDB allows it as an extension, so such code does not port.

> [!question]- sql-rel-limit-determinism | A "top 10" query returns different rows on reruns with no data change. Why?
> The `ORDER BY` key has ties at the cut-off, and the engine resolves ties arbitrarily.
> Add a unique tiebreaker to the `ORDER BY`.

> [!question]- sql-rel-keyset-pagination | Why is keyset pagination preferred to OFFSET for large exports?
> `OFFSET n` must produce and discard n rows on every page, so cost grows with depth, and concurrent inserts shift pages.
> Keyset pagination seeks past the last key seen, so each page costs the same and rows are neither skipped nor repeated.

> [!question]- sql-rel-candidate-key | What is the difference between a superkey, a candidate key and a primary key?
> A superkey is any attribute set that identifies a row; a candidate key is a minimal superkey.
> The primary key is the candidate key chosen as the main identifier.

> [!question]- sql-rel-warehouse-constraints | Your Snowflake table has PRIMARY KEY (order_id) declared. Can it contain duplicate order_ids?
> Yes.
> Snowflake does not enforce PRIMARY KEY, UNIQUE or FOREIGN KEY on standard tables, so uniqueness must be tested in the pipeline.

> [!question]- sql-rel-predicate-order | A query filters WHERE qty_text <> 'n/a' and casts qty_text to INTEGER in SELECT, yet fails with a conversion error. Why?
> The evaluation order is logical, not physical, and the optimizer may evaluate the cast before or alongside the filter.
> Use `TRY_CAST` or a `CASE` guard so the expression is safe for every row.

## Further reading

- E. F. Codd, "A Relational Model of Data for Large Shared Data Banks", Communications of the ACM 13(6), 1970 - the original model.
- C. J. Date, *SQL and Relational Theory*, 3rd edition, chapters 1-4 - where SQL departs from the model and why it matters.
- Microsoft Learn, [SELECT (Transact-SQL)](https://learn.microsoft.com/en-us/sql/t-sql/queries/select-transact-sql) - the documented logical processing order and its caveat.
- DuckDB documentation, [Friendly SQL](https://duckdb.org/docs/stable/sql/dialect/friendly_sql) - the dialect extensions used in this section.
- [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md) - the other big departure from the pure relational model.
- [Normalization and Denormalization](../04-Data-Modeling/02-Normalization-and-Denormalization.md) - how keys and functional dependencies shape schemas.
- Practice drills: the archived [Introduction to Relational Databases](../90-Archive/DataCamp-SQL/Introduction-to-Relational-Databases) and [Introduction to SQL Server](../90-Archive/DataCamp-SQL/Introduction-to-SQL-Server) courses.

## Related in the library

- [DBMS: Database Fundamentals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/01-database-fundamentals.md) - DBMS concepts, data models and schemas at course level.
- [DBMS: SQL Primer](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/DBMS/notes/05-sql-primer.md) - DDL, DML and CRUD syntax.
- [Seminal Papers: Databases and Transaction Processing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/15-Technical-Whitepapers/09-Seminal-Computer-Science-Papers/04-Databases-and-Transaction-Processing.md) - a summary of Codd's paper and its successors.
- [The-Data-Scientist: SQL for Data Scientists](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/03-SQL-for-Data-Scientists.md) - querying from Python and analytical SQL as a data scientist uses it; this section owns the language itself.
