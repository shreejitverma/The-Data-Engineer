---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [computer-systems-for-data-engineers]
est_hours: 4
aliases: [Sketches, Probabilistic data structures, External sort, Hash partitioning]
sources: [Flajolet Fusy Gandouet Meunier - HyperLogLog the analysis of a near-optimal cardinality estimation algorithm AofA 2007, Heule Nunkesser Hall - HyperLogLog in Practice EDBT 2013, Cormode Muthukrishnan - An Improved Data Stream Summary the Count-Min Sketch J. Algorithms 55(1) 2005, Bloom - Space/Time Trade-offs in Hash Coding with Allowable Errors CACM 13(7) 1970, Kirsch Mitzenmacher - Less Hashing Same Performance ESA 2006, Vitter - Random Sampling with a Reservoir ACM TOMS 11(1) 1985, Karger et al. - Consistent Hashing and Random Trees STOC 1997, Graefe - Query Evaluation Techniques for Large Databases ACM Computing Surveys 25(2) 1993, DuckDB 2.0 documentation - Aggregate Functions https://duckdb.org/docs/2.0/sql/functions/aggregates.html, Apache Spark documentation - SQL aggregate functions https://spark.apache.org/docs/latest/api/sql/agg-functions/, Dunning Ertl - Computing Extremely Accurate Quantiles Using t-Digests arXiv 1902.04023 2019, Examples executed with Python 3 via uv and DuckDB v2.0.1]
---

# Algorithms and Data Structures for Data Engineering

## TL;DR

- Data engines are built from a handful of algorithms: hash tables for joins and aggregations, sorting and external merge sort for data larger than memory, and hash partitioning to spread work across nodes.
- External merge sort needs only a few passes in practice: with 1 MiB read buffers, 1 TiB sorts in two passes over the data with 16 GiB of memory and three with 1 GiB, so memory buys passes, not feasibility.
- Hash partitioning balances distinct keys, not rows: one hot key still lands on one partition, which is why skew needs salting or special handling.
- Heaps give top-k in $O(n \log k)$ time and $O(k)$ memory, reservoir sampling gives a uniform sample of a stream of unknown length, and two-pointer merges process sorted inputs in one linear pass.
- Sketches trade exactness for tiny, mergeable state: Bloom filters answer "definitely not present", HyperLogLog counts distinct values with standard error $1.04/\sqrt{m}$, and Count-Min Sketch bounds frequency overcounts by $\varepsilon N$ with probability $1-\delta$.
- Consistent hashing moves about $1/(n+1)$ of the keys when a node joins, versus almost all of them for `hash mod n`.

## Learning objectives

- Explain hash tables, sorting, external merge sort and hash partitioning as used by data engines.
- Use heaps for top-k, reservoir sampling for uniform samples and two-pointer merges for sorted inputs.
- Explain Bloom filters, HyperLogLog and Count-Min Sketch with their error bounds.
- Explain consistent hashing and why it limits data movement during rebalancing.

## Core concepts

This note is about where algorithms show up inside data systems and how to reason about their cost at scale.
Textbook data structures and interview drills belong to The-Distinguished-Engineer and The-Quant-Prep, linked at the end.

### Hash tables: joins, aggregations and deduplication

A hash table maps a key to a bucket in expected $O(1)$ time, and it is the workhorse of analytical execution.
A hash join builds a table on the smaller input (the build side) and streams the larger input (the probe side) through it.
A hash aggregation keeps one entry per group and updates it per row, so its memory is proportional to the number of distinct groups, not rows.
`COUNT(DISTINCT x)` and `SELECT DISTINCT` are hash aggregations whose state grows with cardinality, which is why they are the queries that spill or run out of memory first.

When the table does not fit in memory, engines partition both inputs by a hash of the key into spill files and process one partition pair at a time (the grace hash join, surveyed by Graefe in 1993).
The partitioning step is the same hash partitioning that distributes data across a cluster, which is why the two ideas share a section below.
Query-engine details live in [Query Processing and Optimizers](../03-Database-Internals/04-Query-Processing-and-Optimizers.md) and [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md).

### Sorting and external merge sort

Comparison sorting costs $O(n \log n)$; what matters at data scale is how many times the data crosses the disk.
External merge sort runs in two phases: create sorted runs of memory size, then merge runs $k$ at a time with a heap; the general algorithm and its Unix implementation are covered in the TDE note linked below.
The data-engineering question is how many passes a sort takes.
With data size $D$, memory $M$ and a read buffer of size $b$ per input run, pass 0 produces $\lceil D/M \rceil$ runs, the merge fan-in is $M/b - 1$, and the number of merge passes is

$$\left\lceil \log_{M/b - 1} \left\lceil \frac{D}{M} \right\rceil \right\rceil$$

Every pass reads and writes the whole dataset, so the cost is roughly $2D$ bytes of I/O per pass.
Because the logarithm's base is large, two or three passes cover almost any realistic case; Example 2 computes them.
The same structure appears inside engines: Spark's sort-based shuffle writes each map task's output sorted by target partition and spills sorted runs when memory fills, and sort-merge joins, window functions and `ORDER BY` in DuckDB and Spark fall back to external sorting when data exceeds memory.

### Hash partitioning

To spread rows across $n$ workers, compute $\text{hash}(key) \bmod n$.
Equal keys always land on the same worker, which is exactly what joins, aggregations and windows need, and a good hash spreads distinct keys evenly.

```mermaid
flowchart LR
    S[Input split 1] --> H1[hash key mod n]
    T[Input split 2] --> H2[hash key mod n]
    H1 --> P0[Partition 0]
    H1 --> P1[Partition 1]
    H1 --> P2[Partition 2]
    H2 --> P0
    H2 --> P1
    H2 --> P2
    P0 --> R0[Reducer 0: join or aggregate]
    P1 --> R1[Reducer 1]
    P2 --> R2[Reducer 2]
```

Two properties drive every design decision:

- Hashing balances keys, not rows.
  If one key holds 30% of the rows, one partition holds at least 30% of the rows, whatever the hash.
  The fixes are salting the hot key into sub-keys (then recombining), broadcasting the small side of a join, or handling hot keys separately; see Example 1 and the [Spark shuffle note](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md).
- The hash must be stable and identical everywhere the partitioning is relied on.
  Python's built-in `hash()` for strings is randomized per process, so it must never decide which file or worker a key goes to; use a fixed hash such as xxHash, Murmur3 or BLAKE2.

Range partitioning, which splits on sorted key boundaries, is the alternative when output must be globally ordered; it needs sampled boundaries and suffers when the samples miss a hot range.
File-level layout choices (Hive-style partitions, bucketing, clustering) build on these ideas and live in [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md).

### Heaps, reservoirs and two-pointer merges

These three patterns process a stream in one pass with bounded memory.

**Top-k with a min-heap.**
Keep a min-heap of the best $k$ items seen; a new item replaces the root only if it beats it.
That is $O(n \log k)$ time and $O(k)$ memory, versus $O(n \log n)$ time and $O(n)$ memory for sort-then-limit, and partial heaps from many workers merge into a global top-k.
Engines apply the same idea to `ORDER BY ... LIMIT k` as a top-N operator.

**Reservoir sampling.**
To keep a uniform sample of $k$ items from a stream whose length is unknown, keep the first $k$ items, then replace a random slot with item $i$ (0-based) with probability $k/(i+1)$.
By induction every item seen so far is in the reservoir with probability $k/n$ after $n$ items, so the sample is uniform without knowing $n$ in advance (Algorithm R, analyzed by Vitter in 1985).
DuckDB's `reservoir_quantile` and `USING SAMPLE ... (reservoir)` rely on it.

**Two-pointer merges.**
Two inputs sorted on the same key can be combined in one linear pass by advancing whichever side has the smaller key.
This is the merge phase of merge sort, the sort-merge join, and the classic way to diff two full snapshots into inserts, updates and deletes when no change log exists (Example 4).

### Sketches: approximate answers from tiny state

Exact distinct counts and frequencies need memory proportional to cardinality.
A sketch keeps a small summary with a controlled error (a provable bound for all but t-digest), and the sketches below are mergeable: two sketches built on separate partitions combine into the sketch of the union, so they fit distributed aggregation and pre-aggregated rollups.

| Sketch | Answers | Error | Size | Merge |
| :--- | :--- | :--- | :--- | :--- |
| Bloom filter | Is $x$ in the set? | No false negatives; false-positive rate $\approx (1 - e^{-kn/m})^k$ | $m$ bits; about 9.6 bits per key for 1% | bitwise OR |
| HyperLogLog | How many distinct values? | Standard error $\approx 1.04/\sqrt{m}$ | $m$ small registers | register-wise max |
| Count-Min Sketch | How often did $x$ occur? | Never undercounts; overcount $\le \varepsilon N$ with probability $\ge 1-\delta$ | $\lceil e/\varepsilon \rceil \times \lceil \ln(1/\delta) \rceil$ counters | cell-wise sum |
| t-digest | What is the $q$-quantile? | No worst-case bound; most accurate near the tails, where error shrinks with $q(1-q)$ | a few hundred centroids, set by a compression parameter | merge centroids |

**Bloom filters** (Bloom 1970) set $k$ hash-chosen bits per inserted key in an $m$-bit array and answer "possibly present" only if all $k$ bits are set.
For $n$ keys the false-positive rate is minimized at $k = (m/n)\ln 2$, and a target rate $p$ needs $m/n = -\ln p / (\ln 2)^2$ bits per key: 4.8 for 10%, 9.6 for 1%, 14.4 for 0.1%.
A billion keys at 1% therefore needs about 1.2 GB.
Data systems use them to skip work: LSM-tree stores check them before reading an SSTable, Parquet files can carry per-column Bloom filters for point lookups, and distributed engines push filters built from a join's build side to the probe side to drop non-matching rows before the shuffle.

**HyperLogLog** (Flajolet, Fusy, Gandouet and Meunier 2007) hashes each value, uses the first $p$ bits to pick one of $m = 2^p$ registers, and stores in that register the maximum position of the first 1-bit in the rest of the hash.
Long runs of leading zeros are rare, so their maximum estimates the logarithm of the cardinality, and a harmonic mean across registers reduces variance to a standard error of about $1.04/\sqrt{m}$.
With $m = 16384$ and 6-bit registers the state is 12 KiB and the standard error is 0.81%, independent of whether there are a thousand or a billion distinct values.
HyperLogLog++ (Heule, Nunkesser and Hall 2013) adds a 64-bit hash, bias correction and a sparse representation for small cardinalities.
DuckDB's `approx_count_distinct` uses HyperLogLog, and Spark's uses HyperLogLog++ with a default maximum relative standard deviation of 0.05.
Storing HLL sketches per day lets you compute distinct users for any date range by merging, which is impossible with stored distinct counts.

**t-digest** (Dunning and Ertl 2019) answers quantile queries by clustering values into weighted centroids that are kept small near the extremes and allowed to grow in the middle of the distribution.
That shape spends accuracy where latency and size percentiles need it: p99 and p999 are far more accurate than p50 relative to how much the value can move.
It has no worst-case guarantee, so when a provable rank error matters use a KLL sketch instead.
DuckDB's `approx_quantile` is built on it; on the integers 0 to 999,999 cast to `DOUBLE` it returns 989999.51 for p99 against an exact 989999.01, and 499999.5 for p50, from a bounded set of centroids instead of a million stored values.
On the uncast `BIGINT` column the result keeps the input type, so the same query returns 990000 and 500000.
Like HyperLogLog, per-partition digests merge, which is why time-series stores keep a digest per bucket rather than a precomputed p99 that cannot be combined.

**Count-Min Sketch** (Cormode and Muthukrishnan 2005) keeps $d$ rows of $w$ counters, each row with its own hash; an insert increments one counter per row and a query returns the minimum across rows.
Collisions only add, so the estimate never undercounts, and with $w = \lceil e/\varepsilon \rceil$ and $d = \lceil \ln(1/\delta) \rceil$ the overcount is at most $\varepsilon N$ with probability at least $1-\delta$, where $N$ is the total count.
The bound is absolute, not relative, so heavy hitters are estimated well and rare items poorly, which suits "top talkers", hot-key detection and rate limiting.

### Consistent hashing and rebalancing

With `hash mod n`, changing $n$ reassigns almost every key; consistent hashing places nodes and keys on a ring and assigns each key to the next node clockwise, so a new node takes keys only from its neighbours (Karger et al. 1997).
The full algorithm, virtual nodes and ring implementations are covered in The-Distinguished-Engineer notes linked below.

The data-engineering angle is the cost of moving data.
Adding the 11th node to 10 should move only $1/11 \approx 9.1\%$ of the keys; `mod n` moves $1 - 1/11 \approx 90.9\%$, because a key stays put only when $h \bmod 10 = h \bmod 11$ (Example 6).
For a 100 TB store that is the difference between moving 9 TB and 91 TB across the network.
The expected movement is $1/(n+1)$ even with one ring position per node, but the arcs are then uneven, so both the load and the fraction actually moved vary widely around that expectation.
Virtual nodes (many ring positions per physical node) shrink that variance, which keeps load balanced and movement close to the expected minimum.
Cassandra and DynamoDB-style stores use token rings this way.
Kafka does not: a record's partition is a hash of its key modulo the partition count, so adding partitions to a topic changes the partition of existing keys and breaks per-key ordering across the change, which is why topics are created with enough partitions up front.

## Worked examples

All scripts are plain Python 3 run with `uv run python`, seeded or deterministic; each was run twice with identical output.

### Example 1: hash partitioning and a hot key

100,000 distinct keys hashed with BLAKE2 into 8 partitions, then a stream where one key holds 30,000 of 100,000 rows, then the hot key salted into 8 and 64 sub-keys.

```python
def part(key: str, n: int) -> int:
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest(), "big") % n
```

```text
uniform : [12460, 12538, 12328, 12642, 12434, 12506, 12472, 12620] max/mean = 1.011
hot key : [8733, 8720, 8554, 8857, 8799, 8788, 38681, 8868] max/mean = 3.094
salted  : [12484, 12470, 12304, 12607, 8799, 12538, 8680, 20118] max/mean = 1.609
salted64: [12481, 16218, 10430, 10733, 12081, 12539, 11024, 14494] max/mean = 1.297
```

Distinct keys balance to within about 1%, but the hot key makes one partition 3.1 times the mean, and that task finishes last.
Salting helps, but the salted sub-keys are themselves hashed, so 8 salts across 8 partitions collide (three landed on partition 7 and partitions 4 and 6 got none) and 64 salts still leave a 1.3x straggler.
Salting with many more sub-keys than partitions, or assigning salts to partitions round-robin, gets closer to even; for joins, the small side must be replicated once per salt.

### Example 2: external merge sort and its pass count

`extsort.py` sorts one million 9-digit records with memory for 100,000, then computes pass counts for 1 TiB with 1 MiB read buffers.

```text
runs after pass 0: 10
records out: 1000000 sorted: True
1 TiB, memory    64 MiB, 1 MiB buffers: runs=16384 fan-in=   63 merge passes=3 total reads of the data=4
1 TiB, memory  1024 MiB, 1 MiB buffers: runs= 1024 fan-in= 1023 merge passes=2 total reads of the data=3
1 TiB, memory 16384 MiB, 1 MiB buffers: runs=   64 fan-in=16383 merge passes=1 total reads of the data=2
```

The core of the merge phase is one line, `heapq.merge(*files)`, a k-way merge over a heap of the current head of each run.
With 1 GiB of memory, 1024 runs exceed the fan-in of 1023 by one, so a second merge pass is needed; 16 GiB sorts 1 TiB with a single merge pass.
Large buffers matter as much as memory: they make each run read sequential, which is why fan-in is limited by buffer size rather than raised to thousands of tiny reads.

### Example 3: top-k and reservoir sampling

Top 5 of one million random scores with a 5-element min-heap:

```text
[(999999, 'page-903823'), (999998, 'page-874019'), (999998, 'page-529788'), (999997, 'page-945884'), (999997, 'page-756598')]
same as full sort: True
```

Reservoir sampling of $k = 3$ from a stream of 10 items, repeated 100,000 times with a seeded RNG, measures each item's inclusion frequency:

```text
expected inclusion probability: 0.3
{0: 0.298, 1: 0.3, 2: 0.3, 3: 0.3, 4: 0.299, 5: 0.3, 6: 0.301, 7: 0.3, 8: 0.3, 9: 0.302}
```

Early and late items are equally likely to survive, which is the property that makes the sample unbiased; "keep the first $k$" or "keep the last $k$" would bias toward one end of a time-ordered stream.

### Example 4: diffing two snapshots with two pointers

When a source offers only full extracts, a sorted merge turns two snapshots into a change set in $O(n + m)$ time:

```python
yesterday = [(1, "alice"), (2, "bob"), (4, "dan"), (5, "eve")]
today     = [(1, "alice"), (2, "bobby"), (3, "carol"), (5, "eve")]
```

```text
('update', (2, 'bobby'))
('insert', (3, 'carol'))
('delete', (4, 'dan'))
```

The inputs can be far larger than memory as long as both are sorted by key, because the algorithm holds one row from each side.
In SQL the same result is a `FULL OUTER JOIN` on the key; this is the fallback when [change data capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md) is not available.

### Example 5: Bloom filter and HyperLogLog error, measured

A Bloom filter with Kirsch-Mitzenmacher double hashing, 100,000 keys inserted and 200,000 absent keys probed:

```text
bits/key= 8 k= 6 memory=  97.7 KiB  measured FPR=2.1550%  formula=2.1577%
bits/key=10 k= 7 memory= 122.1 KiB  measured FPR=0.8085%  formula=0.8194%
bits/key=16 k=11 memory= 195.3 KiB  measured FPR=0.0435%  formula=0.0459%
```

Every inserted key was found (no false negatives), and the measured rate matches the formula.

A HyperLogLog over one million distinct keys, repeated with 40 different hash seeds (`hll_trials.py`, numpy):

```text
p=10 m= 1024  40 seeds: RMS error=2.947%  worst=8.164%  1.04/sqrt(m)=3.250%
p=12 m= 4096  40 seeds: RMS error=1.550%  worst=4.085%  1.04/sqrt(m)=1.625%
p=14 m=16384  40 seeds: RMS error=0.765%  worst=2.016%  1.04/sqrt(m)=0.812%
```

The observed RMS error tracks $1.04/\sqrt{m}$, and the worst of 40 runs is about 2.5 standard errors, so quote HLL results with an error band, not as exact.
DuckDB v2.0.1 on ten million distinct integers (identical on two runs):

```sql
SELECT count(DISTINCT i) AS exact,
       approx_count_distinct(i) AS approx,
       round(100.0 * (approx_count_distinct(i) - count(DISTINCT i)) / count(DISTINCT i), 2) AS error_pct
FROM range(10000000) t(i);
```

| exact | approx | error_pct |
| ---: | ---: | ---: |
| 10000000 | 9895083 | -1.05 |

### Example 6: Count-Min Sketch and consistent hashing

A Count-Min Sketch with $\varepsilon = 0.001$ and $\delta = 0.01$ over one million Zipf-distributed events on 50,000 keys:

```text
width=2719 depth=5 counters=13595  bound eps*N=1000
     k0: exact= 88097 estimate= 88253 over=156
     k1: exact= 43888 estimate= 44200 over=312
    k99: exact=   875 estimate=   925 over=50
  k4999: exact=    18 estimate=   103 over=85
 k49999: exact=     1 estimate=   108 over=107
keys seen: 47429  min over: 7  max over: 464  share within bound: 1.0000
```

$\lceil e / 0.001 \rceil = 2719$ and $\lceil \ln 100 \rceil = 5$, so 13,595 counters summarize 47,429 keys, and every estimate is within the 1000 bound.
The heavy hitter `k0` is off by 0.2%, while `k49999` with one true occurrence is estimated at 108: absolute error is fine for heavy hitters and useless for the tail.

Growing from 10 to 11 nodes with 200,000 keys:

```text
mod-N         : moved 90.9% of keys
ring,   1 vnodes: moved 15.2% of keys (ideal 1/11 = 9.1%), max/mean load = 3.40
ring, 100 vnodes: moved 9.0% of keys (ideal 1/11 = 9.1%), max/mean load = 1.17
```

With 100 virtual nodes per node, the ring moves close to the expected 1/11 and keeps the most loaded node within 17% of the mean.
With one position per node the expectation is the same, but uneven arcs made this run move 15.2% and left one node with 3.4 times the mean load.

## Pitfalls

- Using Python's randomized `hash()` or any process-local hash to route keys to files, partitions or workers.
- Expecting hash partitioning to fix skew caused by a single hot key.
- Running `COUNT(DISTINCT ...)` over billions of high-cardinality values when an approximate answer with a 1% error band would do.
- Storing daily distinct counts and summing them for a weekly number; store mergeable sketches instead.
- Reporting an HLL or Count-Min result without its error bound, or using Count-Min for rare-item frequencies.
- Sizing a Bloom filter for today's key count, then inserting ten times as many keys and watching the false-positive rate approach 1.
- Sampling a time-ordered stream by keeping the first $k$ rows instead of a reservoir.
- Adding partitions to a keyed Kafka topic and assuming each key keeps its partition.

## Interview questions

> [!question]- found-algo-hash-agg-memory | What determines the memory of a hash aggregation, and why does COUNT(DISTINCT) spill first?
> Memory grows with the number of distinct groups, not rows.
> `COUNT(DISTINCT)` on a high-cardinality column keeps one entry per distinct value, so its state is as large as the data's cardinality.

> [!question]- found-algo-ext-sort-passes | How many passes does an external sort of 1 TiB take with 1 GiB of memory and 1 MiB buffers?
> Three reads of the data: pass 0 creates 1024 runs, and with a fan-in of 1023 the merge needs two passes.
> With 16 GiB of memory there are 64 runs and a single merge pass suffices.

> [!question]- found-algo-skew | Hash partitioning spreads keys evenly. Why do you still get one slow task?
> It balances distinct keys, not rows, so a key holding 30% of the rows puts at least 30% on one partition.
> Fix it by salting the hot key, broadcasting the small join side, or handling hot keys separately.

> [!question]- found-algo-stable-hash | Why must partition routing never use Python's built-in hash() on strings?
> String hashing is randomized per process, so the same key maps to different partitions in different workers or runs.
> Use a fixed hash such as xxHash, Murmur3 or BLAKE2.

> [!question]- found-algo-topk | How do you compute the top 100 items from a billion-row stream with bounded memory?
> Keep a min-heap of 100 and replace the root when a larger item arrives.
> That is $O(n \log k)$ time and $O(k)$ memory, and per-worker heaps merge into the global top 100.

> [!question]- found-algo-reservoir | How do you sample k rows uniformly from a stream of unknown length?
> Keep the first k, then replace a random slot with item i (0-based) with probability k/(i+1).
> By induction each of the n items seen is retained with probability k/n.

> [!question]- found-algo-bloom-size | How many bits per key does a Bloom filter need for a 1% false-positive rate, and what can it never do?
> About 9.6 bits per key with 7 hash functions.
> It never returns a false negative, so a "no" lets you skip work safely, but it cannot delete or enumerate keys.

> [!question]- found-algo-hll | What is the error and memory of HyperLogLog, and why is it useful for daily active user rollups?
> Standard error is about $1.04/\sqrt{m}$, so 16,384 registers in 12 KiB give 0.81% at any cardinality.
> Sketches merge by register-wise max, so stored daily sketches combine into the sketch of the union for any date range.

> [!question]- found-algo-cms | What guarantee does a Count-Min Sketch give and where does it fail?
> It never undercounts, and overcounts by at most $\varepsilon N$ with probability $1-\delta$.
> The bound is absolute, so heavy hitters are accurate while rare items can be overestimated many times over.

> [!question]- found-algo-consistent-hash | Adding an 11th node to 10, how much data moves with mod-N hashing versus consistent hashing?
> Mod-N moves about 90.9% of keys, consistent hashing about 1/11 or 9.1%.
> Virtual nodes do not change that expected fraction; they reduce its variance, so the actual movement stays near 1/11 and load stays balanced.

> [!question]- found-algo-snapshot-diff | A source only provides daily full extracts. How do you derive inserts, updates and deletes efficiently?
> Sort both snapshots by primary key and merge them with two pointers, or run a FULL OUTER JOIN on the key.
> The merge is linear and holds one row per side, so it scales beyond memory.

## Further reading

- Philippe Flajolet, Eric Fusy, Olivier Gandouet and Frederic Meunier, "HyperLogLog: the analysis of a near-optimal cardinality estimation algorithm", AofA 2007.
- Stefan Heule, Marc Nunkesser and Alexander Hall, "HyperLogLog in Practice: Algorithmic Engineering of a State of The Art Cardinality Estimation Algorithm", EDBT 2013.
- Graham Cormode and S. Muthukrishnan, "An Improved Data Stream Summary: The Count-Min Sketch and its Applications", Journal of Algorithms 55(1), 2005.
- Jeffrey Vitter, "Random Sampling with a Reservoir", ACM TOMS 11(1), 1985.
- Goetz Graefe, "Query Evaluation Techniques for Large Databases", ACM Computing Surveys 25(2), 1993 - sorting, hashing and partitioning inside query engines.
- DuckDB, [Aggregate Functions](https://duckdb.org/docs/2.0/sql/functions/aggregates.html) - `approx_count_distinct`, `reservoir_quantile` and `approx_top_k`.
- [Computer Systems for Data Engineers](03-Computer-Systems-for-Data-Engineers.md) - why passes over disk dominate sort and shuffle cost.

## Related in the library

- [External Merge Sort](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/08-Coreutils-and-the-Userland/External-Merge-Sort.md) - the algorithm in depth and how GNU sort implements it.
- [Consistent Hashing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Consistent-Hashing.md) - the ring, virtual nodes and their analysis.
- [Consistent Hash Ring](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/02-Distributed-Systems-Internals/Consistent-Hash-Ring.md) - a ring implementation with code.
- [Probabilistic Structures](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Probabilistic-Structures.md) - a short system-design overview of Bloom filters, Count-Min and HyperLogLog.
- [Data Structures and Algorithms for Quant Interviews](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/05-Data-Structures-and-Algorithms-for-Quant-Interviews.md) - applied in finance: heaps for top-k and feed merging, hashing, sliding windows and streaming statistics.
