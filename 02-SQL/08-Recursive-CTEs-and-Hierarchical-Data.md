---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [subqueries-and-ctes]
est_hours: 2.5
aliases: [Recursive CTE, WITH RECURSIVE, Hierarchical queries, Closure table, Nested sets]
sources: [PostgreSQL documentation - WITH Queries (Recursive Queries and SEARCH and CYCLE) https://www.postgresql.org/docs/current/queries-with.html, PostgreSQL 14 release notes https://www.postgresql.org/docs/release/14.0/, DuckDB documentation - WITH clause and USING KEY https://duckdb.org/docs/stable/sql/query_syntax/with, DuckDB blog - USING KEY in Recursive CTEs (2025-05-23) https://duckdb.org/2025/05/23/using-key.html, Microsoft Learn - WITH common_table_expression (Transact-SQL) https://learn.microsoft.com/en-us/sql/t-sql/queries/with-common-table-expression-transact-sql, PostgreSQL documentation - ltree https://www.postgresql.org/docs/current/ltree.html, Databricks blog - Introducing Apache Spark 4.1, Celko - Trees and Hierarchies in SQL for Smarties 2nd ed., Examples executed on DuckDB v2.0.1]
---

# Recursive CTEs and Hierarchical Data

## TL;DR

- A recursive CTE is an anchor query plus a recursive member joined by `UNION ALL` or `UNION`; the engine runs it as a loop that feeds each iteration's new rows into the next until an iteration produces nothing.
- Termination is your job: trees terminate on their own, graphs with cycles need a visited-path check, a depth cap or `UNION` deduplication, and an engine guard (`MAXRECURSION` in SQL Server) is a safety net, not a design.
- Carry state forward in columns: depth, path, accumulated quantity; that is how you get levels, breadcrumbs and bill-of-materials explosions.
- An adjacency list (`parent_id`) is cheap to write and needs recursion to read; a closure table, materialized path or nested set trades write cost for recursion-free reads.
- In a warehouse, recursion is usually done once per load to flatten a hierarchy into a bridge or closure table that BI queries join without recursion.

## Learning objectives

- Write recursive CTEs with anchor and recursive members and explicit termination conditions.
- Traverse org charts, bills of materials and graphs, with cycle detection.
- Compare adjacency lists, path enumeration, nested sets and closure tables, and pick one for a workload.
- Generate series and calendars recursively, and know when a built-in series function is better.

## Core concepts

### What problem recursion solves

Hierarchies (org charts, product categories, account rollups, bills of materials) and graphs (dependencies, referrals, lineage) are naturally stored as one row per edge: `employee.manager_id` points at another employee.
A fixed number of self-joins answers "who is two levels below Ada", but no fixed query answers "everyone below Ada" when the depth is unknown and changes over time.
Before SQL:1999 added recursive common table expressions, that question needed procedural loops, vendor syntax such as Oracle's `CONNECT BY`, or application code.
A recursive CTE expresses the loop declaratively, so the traversal stays in one statement the optimizer can see.
The cost is that the engine cannot know in advance how many iterations it will run, so a careless query can loop forever or explode in size.

### Anatomy and evaluation

```sql
WITH RECURSIVE org AS (
    SELECT ...  FROM employees WHERE manager_id IS NULL      -- anchor member
    UNION ALL
    SELECT ...  FROM employees e JOIN org o ON e.manager_id = o.emp_id  -- recursive member
)
SELECT * FROM org;
```

Despite the name, engines evaluate recursion iteratively; the PostgreSQL documentation describes the algorithm with a working table and an intermediate table:

```mermaid
flowchart TD
    A[Run the anchor member] --> B[Append its rows to the result and copy them to the working table]
    B --> C{Working table empty?}
    C -- no --> D[Run the recursive member with the CTE name bound to the working table only]
    D --> E[With UNION, drop rows already in the result]
    E --> F[Append new rows to the result; they become the next working table]
    F --> C
    C -- yes --> G[Return the accumulated result]
```

Three consequences follow from that loop:

- **The recursive member sees only the previous iteration**, not the whole result.
  A join to the CTE name is a join to the frontier, which is why each step is cheap and why aggregates inside the recursive member do not mean what they appear to.
- **Termination is an empty iteration.**
  A tree terminates when the frontier reaches the leaves; a cycle keeps the frontier non-empty forever under `UNION ALL`.
- **`UNION` deduplicates against everything produced so far**, so on a graph it terminates as soon as no new rows appear, but only when the rows carry no ever-changing column such as depth or path.

The anchor fixes the column types.
A path column seeded as `name` in the anchor and grown with `||` in the recursive member is fine in DuckDB and PostgreSQL, but SQL Server requires the recursive member's column types to match the anchor exactly, which is why T-SQL code often wraps the anchor in `CAST(... AS VARCHAR(4000))`.

### Termination and cycle control

| Technique | How it stops | Cost | Where |
| :--- | :--- | :--- | :--- |
| Natural tree termination | Leaves have no children | none | any engine, only on acyclic data |
| Depth cap | `WHERE depth < N` in the recursive member | silently truncates deep data | any engine |
| Visited path | Carry an array or string path, reject a node already on it | path grows per row | any engine with arrays or string search |
| `UNION` deduplication | Rows already produced are discarded | hashing every row; useless if rows carry depth or path | any engine |
| `CYCLE` clause | Engine tracks the path and flags the cycle | same as a visited path | PostgreSQL 14 and later (SQL standard syntax) |
| Engine guard | Error after N iterations | aborts the statement | SQL Server `MAXRECURSION`, default 100, 0 means unlimited |

PostgreSQL 14 implemented the SQL-standard `SEARCH` and `CYCLE` clauses.
`CYCLE id SET is_cycle USING path` adds a boolean and a path array to each row and stops expanding a row once its key repeats; `SEARCH DEPTH FIRST BY id SET ordercol` adds a column you can sort by to get depth-first output.
The PostgreSQL documentation also warns that the natural output order is breadth-first only as an implementation detail, so always sort explicitly.

SQL Server spells the CTE without the `RECURSIVE` keyword, allows only `UNION ALL` between the anchor and the recursive member, forbids outer joins, `GROUP BY` and `DISTINCT` in the recursive member, and defaults `MAXRECURSION` to 100 levels per statement.
That 100-level default is a common production surprise: a deep or cyclic hierarchy fails with an error rather than looping, which is good, but a legitimate hierarchy deeper than 100 also fails until you add `OPTION (MAXRECURSION n)`.

### DuckDB USING KEY

Some recursive problems are not "collect every path" but "keep the best value per key": shortest distances, connected components, latest state.
A plain recursive CTE can only append, so it keeps every intermediate distance and may revisit nodes many times.
DuckDB 1.3 added `WITH RECURSIVE t(...) USING KEY (k)`, which turns the result into a keyed dictionary: a new row with key `k` replaces the existing row for `k`, and `recurring.t` lets the recursive member read the accumulated table, not just the last iteration.
In DuckDB 2.0, `UNION` with `USING KEY` forwards only keys that are new or whose payload changed, so recursion stops when the table stops changing.
This is DuckDB-specific syntax; on other engines the same algorithm needs a procedural loop or a graph engine.

### Storage models for hierarchies

```mermaid
flowchart LR
    A[Adjacency list: parent_id per row] -->|recursive CTE per read| R[Subtree and ancestor queries]
    P[Materialized path: /1/2/5/] -->|prefix match| R
    N[Nested sets: lft and rgt] -->|range predicate| R
    C[Closure table: one row per ancestor-descendant pair] -->|equality join| R
    A -->|recursive build at load time| C
```

| Model | Write cost (insert leaf) | Write cost (move subtree) | Subtree read | Storage | Fits |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Adjacency list | one row | one update | recursive CTE | $n$ rows | OLTP source of truth, frequently edited trees |
| Materialized path | one row, path from parent | rewrite every path in the subtree | `LIKE 'prefix%'` or `ltree` operators, indexable | $n$ rows plus path length | breadcrumbs, filesystem-like trees |
| Nested sets | renumber up to half the tree | renumber up to half the tree | `lft BETWEEN` | $n$ rows | read-mostly trees, ordered output |
| Closure table | one row per ancestor (depth $d$ means $d+1$ rows) | delete and reinsert subtree pairs | equality join on `ancestor` | $O(n \cdot \text{avg depth})$ | warehouse bridge tables, BI rollups |

The data-engineering default is to keep the source's adjacency list and build a closure (bridge) table during the load with one recursive CTE.
Every downstream query then becomes a plain equi-join that any engine, BI tool or semantic layer handles, and the recursion runs once per load instead of once per dashboard tile.
PostgreSQL's `ltree` extension stores materialized paths as a type with GiST-indexable ancestor operators (`@>`, `<@`), which makes path enumeration viable for OLTP reads too.
Graph-shaped questions with many hops, weights and cycles (fraud rings, recommendation paths) outgrow all four models; see [Graph Databases](../03-Database-Internals/08-Graph-Databases.md).

### Recursion in warehouses and lakehouses

Recursive CTEs are supported by PostgreSQL, SQL Server, MySQL 8, Oracle, SQLite, Snowflake, BigQuery and DuckDB; Apache Spark added `WITH RECURSIVE` in Spark 4.1.
In an MPP engine each iteration is a distributed join plus a shuffle, so a 30-level hierarchy is 30 rounds of a distributed job; that is fine once per load and wasteful per query.
Engines also cap iterations or rows to stop runaway queries, and the limits differ, so check the dialect before relying on deep recursion.
For ragged hierarchies consumed by BI (cost centers, account trees), a flattened level-per-column table or a closure bridge is the modeling answer; see [Dimension Design Patterns](../04-Data-Modeling/05-Dimension-Design-Patterns.md).

### Generating series

Recursion can also generate rows from nothing: start with one date and add a day until a bound.
Most engines now ship a set-returning function that does the same thing without iteration (`generate_series` in PostgreSQL and DuckDB, `GENERATE_DATE_ARRAY` with `UNNEST` in BigQuery, `GENERATOR` in Snowflake), and those are faster and avoid recursion limits.
Use recursion for series only where no such function exists, for example older SQL Server versions limited to 100 iterations by default.
Calendar tables built from a series are covered in [Dates, Times and Time Zones in SQL](09-Dates-Times-and-Time-Zones-in-SQL.md).

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1) on these tables:

```sql
CREATE TABLE employees AS
SELECT * FROM (VALUES
  (1, 'Ada',  NULL),
  (2, 'Ben',  1),
  (3, 'Cleo', 1),
  (4, 'Dev',  2),
  (5, 'Eve',  2),
  (6, 'Fay',  3),
  (7, 'Gus',  5)
) AS t(emp_id, name, manager_id);

CREATE TABLE bom AS
SELECT * FROM (VALUES
  ('bike',  'frame',    1),
  ('bike',  'wheel',    2),
  ('wheel', 'spoke',   32),
  ('wheel', 'rim',      1),
  ('wheel', 'hub',      1),
  ('hub',   'bearing',  2)
) AS t(parent, child, qty);

CREATE TABLE edges AS
SELECT * FROM (VALUES ('A','B'), ('B','C'), ('C','A'), ('C','D')) AS t(src, dst);
```

### Example 1: walk down an org chart with depth and breadcrumb

```sql
WITH RECURSIVE org AS (
  SELECT emp_id, name, manager_id, 0 AS depth, name AS path
  FROM employees
  WHERE manager_id IS NULL
  UNION ALL
  SELECT e.emp_id, e.name, e.manager_id, o.depth + 1, o.path || ' > ' || e.name
  FROM employees e
  JOIN org o ON e.manager_id = o.emp_id
)
SELECT emp_id, name, depth, path
FROM org
ORDER BY path;
```

| emp_id | name | depth | path |
| ---: | :--- | ---: | :--- |
| 1 | Ada | 0 | Ada |
| 2 | Ben | 1 | Ada > Ben |
| 4 | Dev | 2 | Ada > Ben > Dev |
| 5 | Eve | 2 | Ada > Ben > Eve |
| 7 | Gus | 3 | Ada > Ben > Eve > Gus |
| 3 | Cleo | 1 | Ada > Cleo |
| 6 | Fay | 2 | Ada > Cleo > Fay |

The anchor picks the root; each iteration joins employees to the previous level's rows, so iteration $k$ produces exactly the depth-$k$ employees.
Sorting by the path gives a depth-first, indented-report order; sorting by `depth` gives breadth-first.
Sorting a string path only works when the separator sorts consistently and names are unique among siblings; production code sorts on an array of sibling ordinals instead.

### Example 2: walk up the chain of command

```sql
WITH RECURSIVE chain AS (
  SELECT emp_id, name, manager_id, 0 AS hops
  FROM employees
  WHERE name = 'Gus'
  UNION ALL
  SELECT e.emp_id, e.name, e.manager_id, c.hops + 1
  FROM employees e
  JOIN chain c ON e.emp_id = c.manager_id
)
SELECT hops, emp_id, name FROM chain ORDER BY hops;
```

| hops | emp_id | name |
| ---: | ---: | :--- |
| 0 | 7 | Gus |
| 1 | 5 | Eve |
| 2 | 2 | Ben |
| 3 | 1 | Ada |

Reversing the join direction (`e.emp_id = c.manager_id`) walks toward the root.
Each iteration produces at most one row, because every employee has one manager, so ancestor queries are cheap even on huge trees.

### Example 3: bill of materials with multiplied quantities

```sql
WITH RECURSIVE explode AS (
  SELECT child AS part, qty AS total_qty, 1 AS level
  FROM bom
  WHERE parent = 'bike'
  UNION ALL
  SELECT b.child, e.total_qty * b.qty, e.level + 1
  FROM explode e
  JOIN bom b ON b.parent = e.part
)
SELECT part, level, total_qty
FROM explode
ORDER BY level, part;
```

| part | level | total_qty |
| :--- | ---: | ---: |
| frame | 1 | 1 |
| wheel | 1 | 2 |
| hub | 2 | 2 |
| rim | 2 | 2 |
| spoke | 2 | 64 |
| bearing | 3 | 4 |

The accumulated column carries state down the tree: two wheels each need 32 spokes, so the bike needs 64, and two hubs each need 2 bearings, so it needs 4.
If a part appears under two different parents, it appears twice in the output with different paths; aggregate with `SUM(total_qty) GROUP BY part` for a purchasing list.

### Example 4: a cycle, guarded and unguarded

The graph `A -> B -> C -> A` has a cycle, and `C -> D` leads out of it.
Without a guard, `UNION ALL` never terminates, so this version caps depth at 9 to show what the loop would emit:

```sql
WITH RECURSIVE walk AS (
  SELECT dst AS node, 1 AS hops FROM edges WHERE src = 'A'
  UNION ALL
  SELECT e.dst, w.hops + 1
  FROM walk w JOIN edges e ON e.src = w.node
  WHERE w.hops < 9
)
SELECT COUNT(*) AS rows_emitted, COUNT(DISTINCT node) AS distinct_nodes FROM walk;
```

| rows_emitted | distinct_nodes |
| ---: | ---: |
| 12 | 4 |

Twelve rows for four nodes, and the count grows with the cap for as long as you let it.
Carrying the visited path and refusing to revisit a node fixes it:

```sql
WITH RECURSIVE walk AS (
  SELECT dst AS node, [src, dst] AS path, 1 AS hops
  FROM edges WHERE src = 'A'
  UNION ALL
  SELECT e.dst, list_append(w.path, e.dst), w.hops + 1
  FROM walk w JOIN edges e ON e.src = w.node
  WHERE NOT list_contains(w.path, e.dst)
)
SELECT node, hops, path FROM walk ORDER BY hops, node;
```

| node | hops | path |
| :--- | ---: | :--- |
| B | 1 | [A, B] |
| C | 2 | [A, B, C] |
| D | 3 | [A, B, C, D] |

When you only need reachability, not paths, `UNION` without any changing column terminates by itself because the second visit to `A` produces a duplicate:

```sql
WITH RECURSIVE reach(node) AS (
  SELECT 'A'
  UNION
  SELECT e.dst FROM reach r JOIN edges e ON e.src = r.node
)
SELECT node FROM reach ORDER BY node;
```

| node |
| :--- |
| A |
| B |
| C |
| D |

The path guard is per path, so on a dense graph the number of simple paths can be exponential even though every path terminates; reachability with `UNION` is linear in edges.
Pick the formulation by the question, not by habit.

### Example 5: build a closure table once, then query without recursion

```sql
CREATE TABLE emp_closure AS
WITH RECURSIVE pairs AS (
  SELECT emp_id AS ancestor, emp_id AS descendant, 0 AS depth FROM employees
  UNION ALL
  SELECT p.ancestor, e.emp_id, p.depth + 1
  FROM pairs p JOIN employees e ON e.manager_id = p.descendant
)
SELECT * FROM pairs;

SELECT COUNT(*) AS closure_rows FROM emp_closure;
```

| closure_rows |
| ---: |
| 18 |

Seven employees at depths 0, 1, 1, 2, 2, 2, 3 have $1+2+2+3+3+3+4 = 18$ ancestor pairs including themselves, which matches.
Every subtree question is now an equality join:

```sql
SELECT e.name, c.depth
FROM emp_closure c JOIN employees e ON e.emp_id = c.descendant
WHERE c.ancestor = 2 AND c.depth > 0
ORDER BY c.depth, e.name;
```

| name | depth |
| :--- | ---: |
| Dev | 1 |
| Eve | 1 |
| Gus | 2 |

The same closure table answers rollups ("headcount under each manager") with one `GROUP BY ancestor`:

```sql
SELECT a.name AS manager, COUNT(*) - 1 AS reports_total, MAX(depth) AS levels_below
FROM emp_closure p JOIN employees a ON a.emp_id = p.ancestor
GROUP BY a.name
ORDER BY reports_total DESC, manager;
```

| manager | reports_total | levels_below |
| :--- | ---: | ---: |
| Ada | 6 | 3 |
| Ben | 3 | 2 |
| Cleo | 1 | 1 |
| Eve | 1 | 1 |
| Dev | 0 | 0 |
| Fay | 0 | 0 |
| Gus | 0 | 0 |

The depth-0 self pair is why `COUNT(*) - 1` is the report count; keeping it lets "manager and everyone below" be one predicate.

### Example 6: materialized path and nested sets

A materialized path stores the ancestry in the row, so a subtree is a prefix match:

```sql
CREATE TABLE emp_path AS
WITH RECURSIVE org AS (
  SELECT emp_id, name, '/' || emp_id || '/' AS path
  FROM employees WHERE manager_id IS NULL
  UNION ALL
  SELECT e.emp_id, e.name, o.path || e.emp_id || '/'
  FROM employees e JOIN org o ON e.manager_id = o.emp_id
)
SELECT * FROM org;

SELECT name, path FROM emp_path WHERE path LIKE '/1/2/%' ORDER BY path;
```

| name | path |
| :--- | :--- |
| Ben | /1/2/ |
| Dev | /1/2/4/ |
| Eve | /1/2/5/ |
| Gus | /1/2/5/7/ |

The trailing separator matters: without it, `'/1/2%'` would also match a sibling with id 20.
Nested sets number a depth-first walk, entering a node at `lft` and leaving it at `rgt`, so descendants are exactly the nodes nested inside the interval:

```sql
CREATE TABLE emp_nested AS SELECT * FROM (VALUES
  (1,'Ada',1,14), (2,'Ben',2,9), (4,'Dev',3,4), (5,'Eve',5,8),
  (7,'Gus',6,7), (3,'Cleo',10,13), (6,'Fay',11,12)
) AS t(emp_id, name, lft, rgt);

SELECT c.name, c.lft, c.rgt
FROM emp_nested p JOIN emp_nested c ON c.lft > p.lft AND c.rgt < p.rgt
WHERE p.name = 'Ben'
ORDER BY c.lft;
```

| name | lft | rgt |
| :--- | ---: | ---: |
| Dev | 3 | 4 |
| Eve | 5 | 8 |
| Gus | 6 | 7 |

The descendant count needs no join at all: `(rgt - lft - 1) // 2` gives 6 for Ada, 3 for Ben and 1 for Eve.
The price is on writes: inserting a node under Dev shifts `lft` and `rgt` for every node to its right, which on a large tree is a table-wide update.

### Example 7: generate a calendar, recursively and with a series function

```sql
WITH RECURSIVE cal(d) AS (
  SELECT DATE '2026-02-26'
  UNION ALL
  SELECT d + 1 FROM cal WHERE d < DATE '2026-03-02'
)
SELECT d, dayname(d) AS dow FROM cal ORDER BY d;
```

| d | dow |
| :--- | :--- |
| 2026-02-26 | Thursday |
| 2026-02-27 | Friday |
| 2026-02-28 | Saturday |
| 2026-03-01 | Sunday |
| 2026-03-02 | Monday |

`SELECT CAST(generate_series AS DATE) AS d FROM generate_series(DATE '2026-02-26', DATE '2026-03-02', INTERVAL 1 DAY)` returns the same five dates in one non-recursive operator, and is the version to prefer where it exists.

### Example 8: shortest path with USING KEY (DuckDB)

```sql
CREATE TABLE roads AS SELECT * FROM (VALUES
  ('A','B',4), ('A','C',1), ('C','B',1), ('B','D',1), ('C','D',5)
) AS t(src, dst, km);

WITH RECURSIVE dist(node, km) USING KEY (node) AS (
  SELECT 'A', 0
  UNION
  SELECT r.dst, d.km + r.km
  FROM dist d
  JOIN roads r ON r.src = d.node
  LEFT JOIN recurring.dist cur ON cur.node = r.dst
  WHERE cur.km IS NULL OR d.km + r.km < cur.km
)
SELECT node, km FROM dist ORDER BY node;
```

| node | km |
| :--- | ---: |
| A | 0 |
| B | 2 |
| C | 1 |
| D | 3 |

The direct road `A -> B` costs 4, but `A -> C -> B` costs 2, and the keyed result replaces B's row when the cheaper route arrives.
`recurring.dist` reads the best distance found so far, so a route is only forwarded when it improves a node; with a plain recursive CTE you would generate every path and take `MIN` afterwards.

## Pitfalls

- Traversing a graph that "should be a tree" without a cycle guard; one bad `manager_id` update creates a cycle and the job either loops or hits the engine limit.
- Using `UNION` for cycle protection while also carrying `depth` or `path`, which makes every row distinct, so deduplication never fires.
- Relying on SQL Server's default `MAXRECURSION` of 100 as if it were unlimited; a 101-level hierarchy fails, and `MAXRECURSION 0` removes the only guard.
- Expecting an aggregate or window function in the recursive member to see the whole result; it sees only the current iteration's rows.
- Sorting the result by depth or by the order rows came out and assuming that is depth-first; sort on an explicit path or ordinal.
- Prefix-matching materialized paths without a trailing separator, so `/1/2` also matches `/1/20`.
- Recomputing a deep hierarchy with a recursive CTE inside every dashboard query on an MPP warehouse instead of materializing a closure table per load.
- Forgetting that a node with two parents (a DAG, not a tree) appears once per path, which double-counts it in rollups unless you deduplicate on `(ancestor, descendant)`.
- Letting the path column overflow its anchor type in engines that fix types at the anchor (SQL Server truncation or type-mismatch errors).

## Interview questions

> [!question]- sql-rec-evaluation | How does an engine evaluate a recursive CTE?
> Iteratively: it runs the anchor, then repeatedly runs the recursive member against only the previous iteration's new rows.
> Each iteration's output is appended to the result and becomes the next input.
> It stops when an iteration produces no rows.

> [!question]- sql-rec-union-vs-union-all | When does UNION instead of UNION ALL make a recursive CTE terminate on a cyclic graph, and when does it not help?
> `UNION` discards rows already produced, so a revisit of a node yields nothing new and the loop ends.
> It does not help when the row carries a changing column such as depth or path, because then every revisit is a distinct row.

> [!question]- sql-rec-cycle-guard | How do you stop a path-enumerating recursive CTE from looping on a cycle?
> Carry the visited path (an array or delimited string) and reject an edge whose target is already on the path.
> PostgreSQL 14 and later can do this with `CYCLE id SET is_cycle USING path`.
> A depth cap is a fallback, not a fix, because it silently truncates legitimate deep data.

> [!question]- sql-rec-maxrecursion | A SQL Server job that flattens a cost-center tree fails with a recursion error after a reorg. What is the likely cause?
> The hierarchy now exceeds 100 levels or contains a cycle, and SQL Server's default `MAXRECURSION` is 100.
> Check for a cycle first; if the depth is genuine, set `OPTION (MAXRECURSION n)` with a realistic bound rather than 0.

> [!question]- sql-rec-closure-table | Why do warehouses store hierarchies as closure or bridge tables rather than adjacency lists?
> A closure table turns every subtree or ancestor query into an equality join, which BI tools, semantic layers and any engine handle without recursion.
> The recursion runs once per load instead of in every query, at the cost of $O(n \cdot \text{depth})$ storage and rebuild on change.

> [!question]- sql-rec-model-choice | Which hierarchy model would you choose for a frequently edited product-category tree served to a website, and why?
> An adjacency list as the source of truth, optionally with a materialized path or `ltree` column for fast subtree reads.
> Nested sets would renumber up to half the tree on every insert, and a closure table multiplies write work by depth.

> [!question]- sql-rec-bom-quantity | How do you compute total component quantities in a multi-level bill of materials?
> Carry the running product of quantities down the recursion (`parent_total * qty`).
> Then `SUM` by part, because a part used under several parents appears once per path.

> [!question]- sql-rec-recursive-aggregate | Why does ROW_NUMBER() inside the recursive member not number the whole result?
> The recursive member only ever sees the rows of the current iteration.
> Compute windows and aggregates in the outer query, after the recursion has finished.

> [!question]- sql-rec-series | Should you generate a calendar with a recursive CTE?
> Only if the engine lacks a series function.
> `generate_series`, `GENERATE_DATE_ARRAY` or `GENERATOR` produce the rows in one operator without iteration limits, and a persisted calendar table is better still.

> [!question]- sql-rec-mpp-cost | Why is a recursive CTE expensive in an MPP warehouse or Spark?
> Every iteration is a distributed join with a shuffle, and the number of iterations is unknown up front.
> A 30-level hierarchy is 30 rounds of distributed work, which is acceptable once per load but wasteful per query.

## Further reading

- PostgreSQL documentation, [WITH Queries](https://www.postgresql.org/docs/current/queries-with.html) - the evaluation algorithm and the `SEARCH` and `CYCLE` clauses.
- DuckDB documentation, [WITH clause](https://duckdb.org/docs/stable/sql/query_syntax/with) and the blog post [USING KEY in Recursive CTEs](https://duckdb.org/2025/05/23/using-key.html).
- Microsoft Learn, [WITH common_table_expression](https://learn.microsoft.com/en-us/sql/t-sql/queries/with-common-table-expression-transact-sql) - T-SQL recursion rules and `MAXRECURSION`.
- Joe Celko, *Trees and Hierarchies in SQL for Smarties*, 2nd ed. - the canonical treatment of nested sets, paths and adjacency lists.
- PostgreSQL documentation, [ltree](https://www.postgresql.org/docs/current/ltree.html) - a materialized-path type with indexable ancestor operators.
- [Subqueries and CTEs](05-Subqueries-and-CTEs.md) for non-recursive CTE semantics and [Set Operations](06-Set-Operations.md) for `UNION` versus `UNION ALL`.
- Practice drills: the archived [Hierarchical and Recursive Queries in SQL Server](../90-Archive/DataCamp-SQL/Hierarchical-and-Recursive-Queries-in-SQL-Server) course (T-SQL syntax; translate to `WITH RECURSIVE` when running on DuckDB).
