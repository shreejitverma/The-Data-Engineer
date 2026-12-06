---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [how-a-database-works]
est_hours: 2.5
aliases: [B+tree, B-tree index, Page split, Fill factor, Clustered index]
sources: [Comer - The Ubiquitous B-Tree (ACM Computing Surveys 1979), Graefe - Modern B-Tree Techniques (Foundations and Trends in Databases 2011), Petrov - Database Internals ch. 2 to 4, PostgreSQL 18 documentation - CREATE INDEX https://www.postgresql.org/docs/18/sql-createindex.html, PostgreSQL 18 documentation - pageinspect and pgstattuple https://www.postgresql.org/docs/18/pgstattuple.html, PostgreSQL source REL_18_STABLE src/include/access/nbtree.h, PostgreSQL 18 release notes https://www.postgresql.org/docs/18/release-18.html, MySQL 8.4 Reference Manual - InnoDB Startup Options and System Variables https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html, Examples executed on PostgreSQL 18.7]
---

# B-Tree Storage Engines

## TL;DR

- A B+tree stores sorted keys in fixed-size pages; internal pages hold only separator keys and child pointers, so fan-out is in the hundreds and a billion keys fit in four levels.
- A point lookup costs one page per level plus one heap page, and the internal levels are small enough to stay cached, so it is usually one or two physical reads.
- Inserting into a full page splits it in two; random keys (UUID v4, hashes) split pages all over the tree and leave them about 70% full, while sequential keys append at the right edge and pack pages to the fill factor.
- Fill factor reserves free space at build time so later in-place inserts and updates do not split; it trades a larger, colder index for fewer splits.
- A heap table (PostgreSQL) stores rows in arrival order and every index points into it; a clustered index (InnoDB, SQL Server) stores rows inside the primary-key tree, so primary-key range scans are sequential but secondary lookups pay two tree descents.
- For data engineers, physical order is what makes range scans cheap: 4,000 rows cost 51 pages when the index matches the table's order and 3,886 pages when it does not.

## Learning objectives

- Explain B+tree structure, fan-out and why depth stays small.
- Describe page splits, fill factor and fragmentation, and measure them.
- Compare clustered indexes with heap tables and their effect on range scans and secondary lookups.
- Estimate lookup cost in page reads for a given table size.

## Core concepts

### The problem a B-tree solves

Disks and SSDs read in blocks, and the gap between one random block read and an in-memory comparison is several orders of magnitude.
A binary search tree with one key per node would need about 30 block reads to find one key among a billion.
Bayer and McCreight's B-tree (1970) packs hundreds of keys into each node, sized to one page, so each block read eliminates all but a few hundredths of the remaining key space.
Every mainstream relational engine (PostgreSQL, MySQL InnoDB, SQL Server, Oracle, SQLite) uses the B+tree variant for indexes, and InnoDB and SQL Server also use it for the table itself.
Comer's 1979 survey called it "ubiquitous", and it still is; the main alternative for write-heavy workloads is the [LSM tree](03-LSM-Tree-Storage-Engines.md).

### Structure of a B+tree

```mermaid
flowchart TD
    R["Root page: separators 300 | 600"] --> I1["Internal: 100 | 200"]
    R --> I2["Internal: 400 | 500"]
    R --> I3["Internal: 700 | 800"]
    I1 --> L1["Leaf: keys 1 to 99"]
    I1 --> L2["Leaf: keys 100 to 199"]
    I1 --> L3["Leaf: keys 200 to 299"]
    I2 --> L4["Leaf: keys 300 to 399"]
    L1 -. right sibling .-> L2
    L2 -. right sibling .-> L3
    L3 -. right sibling .-> L4
```

- **Leaf pages** hold every key in sorted order with a pointer to the row (a heap tuple id in PostgreSQL) or the row itself (a clustered index).
- **Internal pages** hold only separator keys and child pointers, which is what makes fan-out high.
- **Sibling links** chain the leaves left to right, so a range scan descends once and then walks the leaf level sequentially.
- All leaves are at the same depth, so every lookup costs the same number of page reads.

Most of the B+tree's invariants (balanced height, minimum occupancy, sorted keys) and the general index-design rules such as the leftmost-prefix rule and covering indexes are covered in [Indexing Strategies](../02-SQL/13-Indexing-Strategies.md).
This note is about what the tree costs physically.

### Fan-out and why depth stays small

If a page holds $f$ entries, a tree of height $h$ addresses $f^h$ keys, so height grows with $\log_f N$.
For a PostgreSQL index on a `bigint` key, each leaf entry is an 8-byte index tuple header, the 8-byte key and a 4-byte line pointer: 20 bytes.
An 8 KiB page minus its 24-byte header and 16-byte B-tree special area holds $\lfloor 8152 / 20 \rfloor = 407$ entries, so at PostgreSQL's default leaf fill factor of 90% a leaf holds 366 keys.
Internal pages are built at a fixed 70% fill factor in PostgreSQL (`BTREE_NONLEAF_FILLFACTOR` in `nbtree.h`), so about 284 children each.

| Rows | Leaf pages | Internal pages | Index levels | Internal pages size |
| ---: | ---: | ---: | ---: | ---: |
| 1,000,000 | 2,733 | 11 | 3 | 0.1 MiB |
| 2,000,000 | 5,465 | 21 | 3 | 0.2 MiB |
| 100,000,000 | 273,225 | 968 | 4 | 7.6 MiB |
| 1,000,000,000 | 2,732,241 | 9,656 | 4 | 75.4 MiB |
| 10,000,000,000 | 27,322,405 | 96,548 | 5 | 754.3 MiB |

The table comes from a short Python model (`n02_fanout.py` below), and the model is close to the database: the 2,000,000-row primary key built in [How a Database Works](01-How-a-Database-Works.md) has exactly the predicted 5,465 leaf pages and 20 non-leaf pages (19 internal plus the root, one fewer than the model's 21) according to `pgstatindex`, and `bt_metap` reports `level = 2`, meaning three levels.
Two consequences follow.
First, depth barely moves: a thousandfold growth from one million to one billion rows adds one level.
Second, the internal levels of even a billion-row index are about 75 MiB, so they stay in the buffer pool and a point lookup typically pays one physical read for the leaf and one for the row.
Wider keys lower fan-out: a 16-byte UUID or a 40-byte composite key shrinks entries per page and can add a level at large sizes.

### Estimating lookup cost in page reads

A useful interview-grade model:

$$\text{pages for a point lookup} = h_{\text{index}} + 1_{\text{heap}}$$

$$\text{pages for a range of } k \text{ rows} \approx h_{\text{index}} + \lceil k / e_{\text{leaf}} \rceil + \text{heap pages touched}$$

where $e_{\text{leaf}}$ is entries per leaf, and the heap term is between $\lceil k / r \rceil$ ($r$ = rows per heap page) when the table is physically ordered by the index key and $k$ when it is not.
The heap term dominates, which is why physical order matters more than index depth for range scans.
For InnoDB, replace the heap term: a primary-key range reads the clustered leaves directly, while a secondary-index lookup first descends the secondary tree to find the primary key, then descends the primary tree.

### Page splits

When an insert targets a full leaf, the engine allocates a new page, moves part of the entries into it and inserts a new separator into the parent; if the parent is full, the split propagates upward, and a split of the root adds a level.
Splits are the B-tree's main write cost:

- A split writes at least three pages (the old leaf, the new leaf and the parent) and logs all of them to the WAL, where a single-entry insert would log one small record.
- The two halves are each about half full, so after many random splits leaves average roughly 70% occupancy, the classic result for random insertion into B-trees.
- The new page is allocated wherever free space is, so logically adjacent leaves are no longer physically adjacent, and a range scan that was sequential I/O becomes random I/O.
  That loss of physical order is what `pgstatindex` reports as `leaf_fragmentation`.

Engines special-case the append pattern.
When the split page is the rightmost leaf, PostgreSQL applies the fill factor to the left half and moves only the overflow right, so monotonically increasing keys (identity columns, timestamps, UUID v7) produce dense, perfectly ordered leaves.
The cost of the append pattern is contention: every inserting session targets the same rightmost page, which matters at tens of thousands of inserts per second on one table.

### Fill factor

Fill factor is the percentage of each page filled when the index (or table) is built or when the rightmost page splits; the rest is reserved.
Defaults differ by engine and object:

| Engine and object | Default | Notes |
| :--- | :--- | :--- |
| PostgreSQL B-tree leaf | 90 | Adjustable from 10 to 100; internal pages fixed at 70 |
| PostgreSQL heap table | 100 | Lowering it leaves room for HOT updates on the same page |
| InnoDB (`innodb_fill_factor`) | 100 | Applies to sorted index builds; 100 still leaves 1/16 of clustered index pages free |

Reserved space absorbs later inserts into the middle of the key range without splits.
The cost is a larger index that needs more memory to cache and more pages per range scan.
Fill factor only matters for keys that land in the middle of existing data: an append-only index on an identity column gains nothing from a low fill factor, while an index on `customer_id` of a table receiving new orders from existing customers gains a lot.

### Fragmentation and bloat, and how they are repaired

Fragmentation means two different things in practice:

- **Low density**: pages that are partly empty after random splits or after deletes, so the index has more pages than its content needs.
- **Out-of-order pages**: logically consecutive leaves stored far apart, so range scans do random I/O.

PostgreSQL's MVCC adds a third source: updated and deleted rows leave dead index entries until vacuum removes them, and PostgreSQL B-trees never merge half-empty pages, they only delete pages that become completely empty.
Repairs are rebuilds: `REINDEX` (with `CONCURRENTLY` to avoid blocking writes), `ALTER TABLE ... ENGINE=InnoDB` or `OPTIMIZE TABLE` in MySQL, and `ALTER INDEX ... REBUILD` in SQL Server.
Vacuum mechanics and HOT updates are covered in [PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md).

### Heap tables versus clustered indexes

```mermaid
flowchart LR
    subgraph PG["PostgreSQL: heap plus indexes"]
        PK1[Primary key B-tree] -->|tuple id| H[(Heap pages in insertion order)]
        SK1[Secondary B-tree] -->|tuple id| H
    end
    subgraph INNO["InnoDB: clustered primary key"]
        SK2[Secondary B-tree] -->|primary key value| CL[(Clustered B-tree: rows stored in PK order)]
    end
```

| Property | Heap table (PostgreSQL, Oracle default, SQL Server without clustered index) | Clustered index (InnoDB, SQL Server, Oracle IOT) |
| :--- | :--- | :--- |
| Row location | Wherever free space was at insert time | Inside the primary-key leaf pages |
| Index entry points to | Physical tuple id | Primary-key value |
| Primary-key range scan | Sequential only if insert order matched key order | Always sequential in key order |
| Secondary-index lookup | One index descent plus one heap page | Secondary descent plus a primary-key descent |
| Row moves on update | Index entries must change unless the update is HOT | Secondary entries unchanged because they store the key |
| Wide or random primary key | Affects only the primary-key index | Bloats every secondary index and splits the table itself |

The data-engineering consequence is about load order.
On a heap table, data loaded in `event_time` order is physically ordered by time, so time-range scans and BRIN indexes are cheap; the same data loaded in random order is not, and no index fixes that without rewriting the table (`CLUSTER` in PostgreSQL is a one-off rewrite under an exclusive lock and is not maintained afterwards).
On InnoDB, a random UUID v4 primary key makes every insert land in a random leaf of the table itself; a monotonic key or UUID v7 keeps inserts appending.
PostgreSQL's planner exposes physical order as `pg_stats.correlation`, from -1 to 1, and uses it to cost index range scans.
InnoDB's clustered layout, buffer pool and doublewrite buffer are covered in [MySQL and InnoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MySQL-and-InnoDB.md).

### Where B-trees sit for data engineers

You rarely design B-tree internals, but you constantly pay for them:

- **CDC and replication sources**: the source table's write amplification and bloat decide how much WAL your CDC connector reads; see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).
- **Bulk loads into indexed tables**: loading 100 million rows into a table with five random-key indexes performs splits in all five; dropping secondary indexes, loading, then building them with a sorted build is usually much faster because a build sorts first and packs pages to the fill factor.
- **Upserts and `MERGE`**: every `MERGE` probe is an index descent; batch them and sort the batch by key so consecutive probes hit the same leaves; see [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md).
- **Analytics on OLTP replicas**: a range predicate on a low-correlation column turns into thousands of random heap reads; columnar engines avoid this by design, see [Row Stores vs Column Stores](05-Row-Stores-vs-Column-Stores.md).

## Worked examples

All output below is from PostgreSQL 18.7 with the `pageinspect` and `pgstattuple` extensions.

### Example 1: the fan-out model

```python
import math
PAGE, HEADER, SPECIAL = 8192, 24, 16      # PostgreSQL page, page header, btree special space
ENTRY = 8 + 8 + 4                          # index tuple header + bigint key + line pointer
cap = (PAGE - HEADER - SPECIAL) // ENTRY
leaf = int(cap * 0.90)                     # leaf fillfactor 90
inner = int(cap * 0.70)                    # non-leaf fillfactor 70
for n in [10**6, 2*10**6, 10**8, 10**9, 10**10]:
    pages = math.ceil(n / leaf); total_internal = 0; levels = 1
    while pages > 1:
        pages = math.ceil(pages / inner); total_internal += pages; levels += 1
    print(n, math.ceil(n / leaf), total_internal, levels)
```

With 407 entries per page at 100%, 366 per leaf at 90% and 284 per internal page at 70%, it prints one line per size (rows, leaf pages, internal pages, levels), which is the depth table in Core concepts:

```text
1000000 2733 11 3
2000000 5465 21 3
100000000 273225 968 4
1000000000 2732241 9656 4
10000000000 27322405 96548 5
```

Checking it against the real 2,000,000-row primary key:

```sql
SELECT level FROM bt_metap('orders_pkey');
SELECT tree_level, index_size, leaf_pages, internal_pages, avg_leaf_density, leaf_fragmentation
FROM pgstatindex('orders_pkey');
```

| level | tree_level | index_size | leaf_pages | internal_pages | avg_leaf_density | leaf_fragmentation |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 2 | 44941312 | 5465 | 20 | 90.03 | 0 |

The index is 5,486 pages (44,941,312 / 8,192): one metapage, 20 non-leaf pages (`internal_pages` counts the root) and 5,465 leaves.
The leaves match the model exactly; the real tree needs one non-leaf page fewer than the model's 21 because 19 level-1 pages hold about 288 children each, slightly more than the model's 284.
A warm point lookup on this table showed `Buffers: shared hit=4`: three index levels plus one heap page, as the cost formula predicts.

### Example 2: insert order decides density and fragmentation

```sql
CREATE TABLE k_seq (id bigint);    CREATE INDEX k_seq_idx ON k_seq (id);
CREATE TABLE k_rand (id bigint);   CREATE INDEX k_rand_idx ON k_rand (id);
CREATE TABLE k_uuid4 (id uuid);    CREATE INDEX k_uuid4_idx ON k_uuid4 (id);
CREATE TABLE k_uuid7 (id uuid);    CREATE INDEX k_uuid7_idx ON k_uuid7 (id);
INSERT INTO k_seq  SELECT g FROM generate_series(1, 1000000) g;
SELECT setseed(0.42);
INSERT INTO k_rand SELECT g FROM generate_series(1, 1000000) g ORDER BY random();
INSERT INTO k_uuid4 SELECT gen_random_uuid() FROM generate_series(1, 1000000);
INSERT INTO k_uuid7 SELECT uuidv7() FROM generate_series(1, 1000000);
-- then pgstatindex() on each index
```

| Insert order | Leaf pages | Leaf density % | Leaf fragmentation % | Index size |
| :--- | ---: | ---: | ---: | :--- |
| bigint sequential | 2733 | 90 | 0 | 21 MB |
| bigint random | 3752 | 66 | 49.87 | 29 MB |
| uuid v4 (random) | 4912 | 70 | 49.88 | 39 MB |
| uuid v7 (time-ordered) | 3832 | 90 | 0 | 30 MB |

The same one million `bigint` values produce an index 37% larger when inserted in random order, with leaves two-thirds full and half of them out of physical order.
UUID v4 behaves like random `bigint` with twice the key width; UUID v7 (`uuidv7()` is new in PostgreSQL 18) embeds a timestamp prefix, so it appends like a sequence and keeps 90% density.
The sequential index matches the model's 2,733 leaves exactly.
`REINDEX INDEX k_rand_idx` rebuilt the random index to 2,733 leaf pages, 90% density and 0 fragmentation, because an index build sorts first.

### Example 3: fill factor absorbs mid-range inserts

Two identical indexes over the even numbers 2 to 2,000,000, built with different fill factors, then 100,000 random odd numbers inserted into both:

```sql
CREATE INDEX ff100_idx ON ff100 (id) WITH (fillfactor = 100);
CREATE INDEX ff70_idx  ON ff70  (id) WITH (fillfactor = 70);
INSERT INTO ff100 SELECT id FROM odd;   -- 100,000 random odd ids
INSERT INTO ff70  SELECT id FROM odd;
```

| Index | Leaf pages before | Leaf pages after | Pages added | Density after % |
| :--- | ---: | ---: | ---: | ---: |
| fillfactor 70 | 3522 | 3522 | 0 | 77 |
| fillfactor 100 | 2464 | 4927 | 2463 | 55 |

With no free space, a 10% insert into the middle split nearly every leaf once, doubling the index and dropping density to 55%.
With 30% reserved, the same inserts fit without a single split.
The fill-factor-70 index started 43% larger, which is the price: more memory to cache it and more pages for every range scan until the reserved space is used.

### Example 4: physical order versus index order

A copy of the 2,000,000-row `orders` table with an index on `amount`, a pseudo-random column, and parallelism disabled to keep plans simple:

```sql
SELECT attname, round(correlation::numeric, 3) AS correlation
FROM pg_stats WHERE tablename = 'orders_c' AND attname IN ('order_id', 'amount');
-- amount 0.006, order_id 1.000

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT sum(customer_id) FROM orders_c WHERE order_id BETWEEN 500001 AND 504000;

EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT sum(customer_id) FROM orders_c WHERE amount BETWEEN 100.00 AND 101.99;

CLUSTER orders_c USING orders_c_amount_idx;
VACUUM ANALYZE orders_c;
-- rerun the amount query
```

| Query | Correlation | Plan | Rows | Buffers |
| :--- | ---: | :--- | ---: | ---: |
| `order_id` range | 1.000 | Index Scan on primary key | 4000 | 51 |
| `amount` range | 0.006 | Bitmap Heap Scan, `Heap Blocks: exact=3872` | 4000 | 3886 |
| `amount` range after `CLUSTER` | 1.000 | Index Scan on `amount` index | 4000 | 48 |

Both predicates return 4,000 rows and both use an index, yet one touches 76 times more pages.
The `order_id` rows sit together because the table was loaded in `order_id` order; the `amount` rows are scattered across 3,872 of the table's 16,667 heap pages.
After `CLUSTER` rewrote the table in `amount` order, the correlation flipped (the `order_id` correlation dropped to 0.005) and the same query cost 48 pages.
A table has one physical order, so choose it for the range predicate that matters most; in a warehouse that choice is called clustering or sort keys, see [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md).

## Pitfalls

- Using UUID v4 or hash values as the primary key of an InnoDB table or a heavily inserted PostgreSQL index; every insert hits a random leaf, splitting pages and defeating caching; prefer identity keys or UUID v7.
- Lowering fill factor on append-only indexes, which only makes them bigger.
- Leaving fill factor at 100 on an index that receives scattered inserts, then wondering why the index doubled after a modest backfill.
- Loading a large table with all secondary indexes in place instead of building them after the load.
- Expecting `CLUSTER` to be maintained; PostgreSQL rewrites the table once and new rows go wherever free space is.
- Reading index depth as the main cost of a range scan; the heap pages touched dominate, and they depend on correlation.
- Running `REINDEX` without `CONCURRENTLY` on a production table, which blocks writes for the rebuild.
- Assuming deletes shrink an index; PostgreSQL only reclaims pages that become completely empty, so a large purge leaves sparse pages until a rebuild.

## Interview questions

> [!question]- dbi-btree-depth | Why does a B+tree on a billion rows need only about four levels?
> Each page holds hundreds of separator keys, so fan-out is in the hundreds and height grows as log base fan-out of N.
> With about 366 keys per leaf and 284 children per internal page, a billion `bigint` keys need four levels.

> [!question]- dbi-btree-point-cost | Estimate the physical reads for a primary-key point lookup on a 1-billion-row PostgreSQL table.
> About two: the internal levels total roughly 75 MiB and stay cached, so only the leaf and the heap page are likely misses.
> Logically it is four index pages plus one heap page.

> [!question]- dbi-btree-split | What happens on a page split and why is it expensive?
> The full page is divided in two, a new page is allocated and a separator is inserted into the parent, possibly cascading upward.
> It writes and logs at least three pages, leaves two half-full pages and usually places the new page out of physical order.

> [!question]- dbi-btree-random-keys | Why do random keys such as UUID v4 make B-tree indexes larger and slower than sequential keys?
> Each insert lands in a random leaf, so splits happen everywhere and leaves settle around 66 to 70% full instead of the fill factor.
> The working set is the whole index rather than the rightmost edge, so inserts miss the cache.

> [!question]- dbi-btree-fillfactor | When does lowering an index's fill factor help, and what does it cost?
> It helps when later inserts or updates land in the middle of the key range, because reserved space absorbs them without splits.
> It costs a larger index that needs more cache and more pages per range scan, and it is useless for append-only keys.

> [!question]- dbi-btree-clustered-vs-heap | Compare a secondary-index lookup in InnoDB with one in PostgreSQL.
> InnoDB secondary entries store the primary key, so a lookup descends the secondary tree and then the clustered primary-key tree.
> PostgreSQL entries store a physical tuple id, so a lookup descends one tree and reads one heap page.

> [!question]- dbi-btree-correlation | Two index range scans each return 4,000 rows, but one reads 51 pages and the other 3,886. What explains it?
> Physical correlation between index order and table order.
> When the table is stored in key order, matching rows share heap pages; when it is not, nearly every row is on a different page.

> [!question]- dbi-btree-bulk-load | Why is it faster to build secondary indexes after a bulk load than to load into an indexed table?
> An index build sorts all keys once and writes packed pages sequentially at the fill factor.
> Loading into existing indexes performs a descent and possibly a split per row per index, with random I/O.

> [!question]- dbi-btree-uuid7 | Why does UUID v7 behave like a sequence in a B-tree index?
> Its leading bits are a millisecond timestamp, so new values sort after existing ones and land on the rightmost leaf.
> The engine's rightmost-split rule then packs pages to the fill factor without fragmentation.

## Further reading

- Douglas Comer, "The Ubiquitous B-Tree", ACM Computing Surveys 11(2), 1979 - the classic survey.
- Goetz Graefe, "Modern B-Tree Techniques", Foundations and Trends in Databases 3(4), 2011 - splits, bulk loading, compression and concurrency in real engines.
- Alex Petrov, Database Internals (O'Reilly, 2019), chapters 2 to 4 - B-tree basics, file formats and implementation details.
- PostgreSQL documentation, [B-Tree Indexes](https://www.postgresql.org/docs/18/btree.html) and [pgstattuple](https://www.postgresql.org/docs/18/pgstattuple.html) - deduplication, bottom-up deletion and index statistics.
- [Indexing Strategies](../02-SQL/13-Indexing-Strategies.md) - choosing and designing indexes.

## Related in the library

- [MySQL and InnoDB](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/MySQL-and-InnoDB.md) - clustered B+tree storage, buffer pool and fan-out math for InnoDB.
- [RDBMS vs NoSQL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/RDBMS-vs-NoSQL.md) - B+tree versus LSM-tree comparison in a system-design framing.
- [PostgreSQL Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/PostgreSQL-Architecture.md) - heap tuples, HOT updates and vacuum.
