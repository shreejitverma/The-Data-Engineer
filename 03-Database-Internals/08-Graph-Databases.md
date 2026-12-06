---
type: concept
track: [pipelines, platform, streaming]
tier: advanced
status: solid
prereqs: [how-a-database-works]
est_hours: 1.5
aliases: [Graph database, Property graph, RDF, Cypher, SQL/PGQ, GQL, Graph analytics]
sources: [Robinson Webber and Eifrem - Graph Databases 2nd ed. (O'Reilly 2015) ch. 3 and 6, Angles et al. - Foundations of Modern Query Languages for Graph Databases (ACM Computing Surveys 2017), Malewicz et al. - Pregel A System for Large-Scale Graph Processing (SIGMOD 2010), ISO/IEC 9075-16:2023 SQL/PGQ (Information technology - Database languages SQL - Part 16 Property Graph Queries), ISO/IEC 39075:2024 GQL https://www.iso.org/standard/76120.html, W3C - RDF 1.1 Concepts and Abstract Syntax https://www.w3.org/TR/rdf11-concepts/, W3C - SPARQL 1.1 Query Language https://www.w3.org/TR/sparql11-query/, Neo4j Cypher Manual https://neo4j.com/docs/cypher-manual/current/, DuckPGQ extension https://duckpgq.org/, Examples executed on DuckDB v2.0.1 and on DuckDB 1.4.3 with the duckpgq community extension]
---

# Graph Databases

## TL;DR

- A graph database stores entities as nodes and relationships as first-class edges, so queries that follow chains of relationships of unknown or variable length are written as path patterns instead of chains of self-joins.
- Two models dominate: property graphs (labeled nodes and edges with key-value properties, queried with Cypher, Gremlin, GQL or SQL/PGQ) and RDF triples (subject, predicate, object with global IRIs, queried with SPARQL).
- Native graph engines store adjacency directly, so each hop costs time proportional to the edges touched rather than an index lookup in a growing join; they win on deep, selective traversals from a few starting points.
- Relational engines win when the query touches most of the data, aggregates, or follows a fixed, shallow join path; SQL:2023 added property-graph queries (SQL/PGQ) so relational engines can express path patterns too.
- Graph analytics over the whole graph (PageRank, connected components, community detection) is a batch job for a processing framework (Pregel-style systems, GraphFrames, graph libraries), not an online graph database query.
- The data-engineering work is mostly modeling and loading: deriving nodes and edges from relational and event data, deduplicating identities, and keeping the graph in sync.

## Learning objectives

- Explain property graphs and RDF triples and when each model fits.
- Write basic Cypher pattern-matching queries and their SQL/PGQ equivalents.
- Identify workloads where graph databases outperform relational joins and where they do not.
- Explain graph processing frameworks for analytics at scale.

## Core concepts

### The problem graphs solve

Relational schemas express relationships through foreign keys, and following one relationship is one join.
That is efficient when the path is fixed and short: orders to customers to regions.
It becomes awkward and slow when:

- the path length is variable ("is this account connected to a known fraudster within four transfers?");
- the relationship types along the path vary ("people who worked at a company that acquired a company this person founded");
- the answer is the path itself (shortest route, chain of ownership, lineage from a dashboard back to a source table).

In SQL these become recursive CTEs or many self-joins on an edge table, each hop an index lookup or a hash join, and the optimizer has little to go on because intermediate result sizes depend on the graph's shape.
Graph databases make the relationship a stored object and the traversal the primitive operation.

### Property graphs

A property graph has nodes with one or more labels, directed edges with exactly one type, and key-value properties on both.

```mermaid
flowchart LR
    A["(:Person {name: 'Ana'})"] -->|"[:KNOWS {since: 2019}]"| B["(:Person {name: 'Ben'})"]
    B -->|"[:KNOWS {since: 2020}]"| C["(:Person {name: 'Chen'})"]
    A -->|"[:OWNS]"| ACC["(:Account {id: 'acc-1'})"]
    ACC -->|"[:USED_DEVICE]"| D["(:Device {fingerprint: 'f9a2'})"]
    ACC2["(:Account {id: 'acc-7'})"] -->|"[:USED_DEVICE]"| D
```

Neo4j, Amazon Neptune (property-graph mode), Memgraph, TigerGraph and JanusGraph use this model.
Query languages:

- **Cypher** (Neo4j, and openCypher in several other engines): ASCII-art patterns, `(a:Person)-[:KNOWS]->(b:Person)`.
- **Gremlin** (Apache TinkerPop): an imperative traversal language, `g.V().has('name','Ana').out('KNOWS')`.
- **GQL** (ISO/IEC 39075:2024, published April 2024): the first ISO standard graph query language, whose pattern syntax draws heavily on Cypher.
- **SQL/PGQ** (ISO/IEC 9075-16:2023, part of SQL:2023): defines a property graph as a view over existing tables and queries it with `GRAPH_TABLE (... MATCH ...)` inside SQL.

### RDF triples

RDF represents everything as triples (subject, predicate, object), where subjects and predicates are IRIs (global identifiers) and objects are IRIs or literals.
Because identifiers are global and vocabularies (ontologies such as schema.org or domain ontologies in OWL) are shared, RDF is built for integrating data across organizations and for reasoning that infers new triples from rules.
It is queried with SPARQL, a W3C standard.

| Aspect | Property graph | RDF |
| :--- | :--- | :--- |
| Unit | Node or edge with properties | Triple |
| Edge properties | Native | Need reification or RDF-star style statements about statements |
| Identity | Local ids | Global IRIs |
| Schema | Optional labels and constraints | Ontologies (RDFS, OWL), validation with SHACL |
| Query language | Cypher, Gremlin, GQL, SQL/PGQ | SPARQL |
| Typical use | Application graphs: fraud, recommendations, networks, identity | Knowledge graphs, linked data, master data integration, life sciences |

### Why native graph storage helps traversal

Neo4j popularized index-free adjacency: each node record points directly to its relationship records, so moving from a node to its neighbours is pointer chasing whose cost depends on the node's degree, not on the total size of the edge table.
A relational engine instead finds neighbours through an index on the edge table, costing a B-tree descent per hop per frontier node (see [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md)), or hashes the whole edge table for a hash join.
For a query that starts at one node and explores a few thousand neighbours, the native approach touches only what it needs; for a query that touches every edge, both are scans and a columnar engine is usually faster.

The deeper problem in either model is path explosion.
The number of paths grows as the average degree to the power of the depth, while the number of distinct nodes is bounded by the graph size, so traversals must track visited nodes, bound depth, and prefer "any shortest" or "exists" semantics over enumerating all paths.
Example 2 measures this.

### When a graph database outperforms relational joins

| Workload | Better fit | Reason |
| :--- | :--- | :--- |
| Variable-depth traversal from a few start nodes (fraud rings, network reachability, impact analysis) | Graph database | Cost proportional to the explored neighbourhood |
| Shortest or weighted paths, pattern matching with cycles | Graph database | Built-in path algorithms and semantics |
| Highly connected, heterogeneous data with evolving relationship types | Graph database | New edge types need no schema migration or join tables |
| Aggregates over most rows (revenue by region) | Relational or columnar | Scans and vectorized aggregation |
| Fixed, shallow joins (two or three hops on known keys) | Relational | Optimizers handle them well and SQL is universal |
| Whole-graph metrics (PageRank, components) on billions of edges | Graph processing framework | Iterative bulk computation, not online queries |

The data-engineering default is to keep the system of record relational or in the lakehouse, and to project a graph from it when traversal queries justify a dedicated engine.

### Graph processing frameworks

Whole-graph analytics iterates over every vertex and edge many times, which online graph databases are not built for.
Google's Pregel (2010) introduced the "think like a vertex" bulk synchronous model: in each superstep, every vertex processes messages from its neighbours, updates its state and sends messages, until no messages remain.
Its descendants and relatives include Apache Giraph, Spark GraphX (RDD-based) and GraphFrames (DataFrame-based, maintained as a separate project), plus single-machine libraries such as NetworkX for small graphs and the analytics libraries shipped with graph databases (for example Neo4j Graph Data Science).
Typical jobs are PageRank, connected components for entity resolution, label propagation for community detection, triangle counting and graph embeddings for machine learning features; outputs (a component id per account, a score per node) are written back as columns in the lakehouse and used by ordinary pipelines.
Partitioning a graph across machines is the hard part: real graphs have power-law degree distributions, so a few "supernodes" with millions of edges create skew exactly like a hot key in a join, see [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md).

### Loading and keeping a graph in sync

1. **Decide nodes and edges from the questions.**
   Entities you start from or return become nodes; relationships you traverse become edges; attributes you only filter on stay properties.
2. **Resolve identity first.**
   Duplicate nodes break traversals silently, so deduplicate customers, devices and accounts before loading, often with a connected-components job; see [Master and Reference Data Management](../14-Governance-and-Security/07-Master-and-Reference-Data-Management.md).
3. **Bulk load from files.**
   Graph engines ship bulk importers that read node and edge CSV or Parquet files far faster than transactional inserts; use them for initial loads and rebuilds.
4. **Apply changes idempotently.**
   Stream changes from CDC or events as upserts keyed on stable ids (`MERGE` in Cypher), and handle deletes explicitly.
5. **Watch supernodes.**
   A node such as a shared public Wi-Fi device or a default address connects unrelated entities and dominates traversals; cap or exclude such nodes in the model.

## Worked examples

### Example 1: the same pattern in Cypher and SQL/PGQ

A small social graph: six people, six `knows` edges.
The Cypher version is illustrative and was not run (no Neo4j server was available):

```cypher
// Friends of friends of Ana
MATCH (a:Person {name: 'Ana'})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)
RETURN a.name AS start, b.name AS via, c.name AS friend_of_friend
ORDER BY via, friend_of_friend;

// Shortest chain from Ana to Fay
MATCH p = shortestPath((a:Person {name: 'Ana'})-[:KNOWS*1..5]->(f:Person {name: 'Fay'}))
RETURN length(p) AS hops, [n IN nodes(p) | n.name] AS chain;
```

The SQL/PGQ version ran on DuckDB 1.4.3 with the `duckpgq` community extension (version `ffeee44`), which adds SQL:2023 property-graph syntax over ordinary tables; the same statements failed to parse on DuckDB v2.0.1 with the extension loaded, so check extension compatibility before relying on it:

```sql
CREATE TABLE person (id BIGINT PRIMARY KEY, name VARCHAR);
CREATE TABLE knows (src BIGINT, dst BIGINT, since INTEGER);
INSERT INTO person VALUES (1,'Ana'),(2,'Ben'),(3,'Chen'),(4,'Dee'),(5,'Eli'),(6,'Fay');
INSERT INTO knows VALUES (1,2,2019),(2,3,2020),(3,4,2021),(1,5,2022),(5,4,2023),(4,6,2024);

CREATE PROPERTY GRAPH social
  VERTEX TABLES (person)
  EDGE TABLES (knows SOURCE KEY (src) REFERENCES person (id)
                     DESTINATION KEY (dst) REFERENCES person (id));

FROM GRAPH_TABLE (social
  MATCH (a:person WHERE a.name = 'Ana')-[k:knows]->(b:person)-[k2:knows]->(c:person)
  COLUMNS (a.name AS start, b.name AS via, c.name AS friend_of_friend))
ORDER BY via, friend_of_friend;
```

| start | via | friend_of_friend |
| :--- | :--- | :--- |
| Ana | Ben | Chen |
| Ana | Eli | Dee |

```sql
FROM GRAPH_TABLE (social
  MATCH p = ANY SHORTEST (a:person WHERE a.name = 'Ana')-[k:knows]->{1,5}(b:person WHERE b.name = 'Fay')
  COLUMNS (a.name AS start, b.name AS target, path_length(p) AS hops, vertices(p) AS vertex_rowids));
```

| start | target | hops | vertex_rowids |
| :--- | :--- | ---: | :--- |
| Ana | Fay | 3 | [0 4 3 5] |

The row ids 0, 4, 3 and 5 are Ana, Eli, Dee and Fay, the three-hop route; the four-hop route through Ben and Chen is not returned because `ANY SHORTEST` stops at the first shortest path.
The property graph is only a view over the two tables, which is the point of SQL/PGQ: path queries without moving data out of the relational store.

### Example 2: why traversals need visited sets

DuckDB v2.0.1, a deterministic synthetic transfer graph of 10,000 accounts with 10 outgoing edges each (99,938 distinct edges after removing self-loops and duplicates), walked from account 42 with a plain recursive CTE that does not remember visited nodes:

```sql
CREATE TABLE edges AS
SELECT DISTINCT s AS src, (hash(s * 31 + j) % 10000)::BIGINT AS dst
FROM range(0, 10000) a(s), range(0, 10) b(j)
WHERE (hash(s * 31 + j) % 10000)::BIGINT <> s;

WITH RECURSIVE walk(node, depth) AS (
  SELECT 42::BIGINT, 0
  UNION ALL
  SELECT e.dst, w.depth + 1 FROM walk w JOIN edges e ON e.src = w.node WHERE w.depth < 6
)
SELECT d.hops, count(*) AS paths_enumerated,
       count(DISTINCT w.node) AS distinct_at_this_depth,
       (SELECT count(DISTINCT node) FROM walk w2 WHERE w2.depth <= d.hops) AS distinct_within_hops
FROM walk w JOIN (SELECT DISTINCT depth AS hops FROM walk) d ON w.depth = d.hops
GROUP BY d.hops ORDER BY d.hops;
```

| hops | paths_enumerated | distinct_at_this_depth | distinct_within_hops |
| ---: | ---: | ---: | ---: |
| 0 | 1 | 1 | 1 |
| 1 | 10 | 10 | 11 |
| 2 | 100 | 99 | 110 |
| 3 | 999 | 952 | 1055 |
| 4 | 9983 | 6141 | 6527 |
| 5 | 99781 | 9981 | 9988 |
| 6 | 997157 | 10000 | 10000 |

Paths grow tenfold per hop while distinct accounts saturate at the graph size: at six hops the CTE produced 997,157 rows to discover 10,000 accounts, about 100 rows per useful answer, and the next hop would produce about ten million.
Within five hops almost every account is reachable from almost every other, the "small world" property of real networks, which is why "connected within N hops" is only meaningful for small N or with filters on edge types, amounts or time.
Graph engines and SQL/PGQ path modes (`ANY SHORTEST`, `ANY`, trail and acyclic semantics) avoid this by deduplicating on nodes or stopping at the first match; a hand-written recursive CTE must do it explicitly, for example with `UNION` instead of `UNION ALL` on a node-only result, a depth bound and a filter on visited nodes.

## Pitfalls

- Moving the system of record into a graph database because one query is a traversal; project the graph from the lakehouse or OLTP store instead.
- Writing unbounded variable-length patterns (`[:KNOWS*]`) on real networks, which enumerate paths exponentially.
- Ignoring supernodes, which make every traversal pass through one node and every partitioned job skew onto one worker.
- Loading graphs without entity resolution, so duplicates split one real-world entity into several disconnected nodes.
- Using a graph database for aggregate reporting that a columnar engine answers in a fraction of the time.
- Running whole-graph algorithms as online queries against the production graph database instead of as batch jobs.
- Choosing RDF for an application graph that needs edge properties and fast traversals, or a property graph for cross-organization integration that needs global identifiers and ontologies.
- Assuming community extensions and new standards behave identically across engine versions; verify syntax and path semantics on the version you deploy.

## Interview questions

> [!question]- dbi-graph-property-vs-rdf | Contrast the property graph and RDF models.
> Property graphs have labeled nodes and typed edges with properties on both, local ids, and are queried with Cypher, Gremlin, GQL or SQL/PGQ.
> RDF stores subject-predicate-object triples with global IRIs and shared ontologies, is queried with SPARQL, and suits cross-organization integration and inference.

> [!question]- dbi-graph-when-wins | When does a graph database beat a relational database?
> On variable-depth or path-returning traversals that start from a few nodes and explore a bounded neighbourhood, such as fraud rings or impact analysis.
> Relational and columnar engines win for aggregates over most rows and for fixed, shallow joins.

> [!question]- dbi-graph-index-free | What is index-free adjacency and what does it buy?
> Each node stores direct references to its relationships, so finding neighbours costs time proportional to the node's degree.
> A relational engine instead pays an index lookup or hash join per hop, whose cost grows with the edge table.

> [!question]- dbi-graph-path-explosion | Why can a six-hop traversal be expensive even on a graph of 10,000 nodes?
> Paths grow roughly as average degree to the power of depth, so with degree 10 six hops enumerate about a million paths.
> Distinct nodes saturate at 10,000, so traversals must deduplicate visited nodes, bound depth or ask for any shortest path.

> [!question]- dbi-graph-sql-pgq | What is SQL/PGQ and why does it matter to data engineers?
> Part 16 of SQL:2023, which defines property graphs as views over existing tables and queries them with `GRAPH_TABLE` and `MATCH` patterns.
> It allows path queries on warehouse or OLTP tables without copying data into a separate graph database.

> [!question]- dbi-graph-cypher-basic | Write a Cypher query returning the names of people Ana knows directly or through one intermediary.
> `MATCH (a:Person {name: 'Ana'})-[:KNOWS*1..2]->(p:Person) RETURN DISTINCT p.name`.
> The variable-length pattern covers one and two hops, and `DISTINCT` removes people reachable both ways.

> [!question]- dbi-graph-pregel | How does the Pregel model compute something like PageRank on a huge graph?
> In supersteps, every vertex reads messages from its neighbours, updates its value and sends new messages along its edges, with a barrier between supersteps.
> It repeats until values converge or no messages remain, which parallelizes across machines by partitioning vertices.

> [!question]- dbi-graph-supernode | What is a supernode and how do you handle it in a fraud graph?
> A node with an enormous degree, such as a shared office Wi-Fi device, that connects unrelated entities.
> Exclude or cap it in the model, or require additional edge evidence, otherwise every traversal and partitioned job is dominated by it.

> [!question]- dbi-graph-pipeline | How would you feed a graph database from a lakehouse?
> Resolve identities, derive node and edge tables with stable ids, bulk-load files for the initial build, then apply CDC or event changes as idempotent upserts keyed on those ids.
> Write graph analytics results back to the lakehouse as columns.

## Further reading

- Ian Robinson, Jim Webber and Emil Eifrem, Graph Databases, 2nd ed. (O'Reilly, 2015), chapters 3 (modeling) and 6 (internals and index-free adjacency).
- Renzo Angles et al., "Foundations of Modern Query Languages for Graph Databases", ACM Computing Surveys 50(5), 2017.
- Grzegorz Malewicz et al., "Pregel: A System for Large-Scale Graph Processing", SIGMOD 2010.
- Neo4j, [Cypher Manual](https://neo4j.com/docs/cypher-manual/current/).
- W3C, [RDF 1.1 Concepts and Abstract Syntax](https://www.w3.org/TR/rdf11-concepts/) and [SPARQL 1.1 Query Language](https://www.w3.org/TR/sparql11-query/).
- [Recursive CTEs and Hierarchical Data](../02-SQL/08-Recursive-CTEs-and-Hierarchical-Data.md) - graph-shaped queries in plain SQL.
- [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) - lineage is a graph that data teams query every day.

## Related in the library

- [Graphs (data structures and algorithms)](https://github.com/shreejitverma/The-Distinguished-Engineer/tree/main/03-Data-Structures-Algorithms/01-Topics/Graphs) - BFS, DFS, network flow and other graph algorithms behind traversal engines.
- [The-Data-Scientist: Graph Analytics and Network Science](https://github.com/shreejitverma/The-Data-Scientist/blob/main/15-Applied-Domains/03-Graph-Analytics-and-Network-Science.md) - centrality, communities and other graph analyses run on the data these engines store.
