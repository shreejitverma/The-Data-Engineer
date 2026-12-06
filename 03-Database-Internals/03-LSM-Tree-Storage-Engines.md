---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [b-tree-storage-engines]
est_hours: 2.5
aliases: [LSM tree, Log-structured merge tree, SSTable, Compaction, Write amplification]
sources: [O'Neil et al. - The Log-Structured Merge-Tree (Acta Informatica 1996), Dayan Athanassoulis and Idreos - Monkey Optimal Navigable Key-Value Store (SIGMOD 2017), Dayan and Idreos - Dostoevsky Better Space-Time Trade-Offs for LSM-Tree Based Key-Value Stores (SIGMOD 2018), Petrov - Database Internals ch. 7, RocksDB wiki - Leveled Compaction https://github.com/facebook/rocksdb/wiki/Leveled-Compaction, RocksDB source - include/rocksdb/options.h and advanced_options.h (main branch), Apache Cassandra 5.0 documentation - Compaction overview https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/overview.html, Bloom - Space/Time Trade-offs in Hash Coding with Allowable Errors (CACM 1970), Examples executed with Python 3 and RocksDB via rocksdict 0.3.29]
---

# LSM-Tree Storage Engines

## TL;DR

- An LSM tree buffers writes in memory (memtable, protected by a write-ahead log), flushes them as immutable sorted files (SSTables), and merges those files in the background (compaction); every write is sequential, so ingest is fast on any storage.
- The price is paid later and elsewhere: compaction rewrites data many times (write amplification), reads may consult several files (read amplification), and obsolete versions occupy disk until merged (space amplification).
- Leveled compaction keeps one sorted run per level and minimizes read and space amplification at the cost of high write amplification; size-tiered (universal) compaction merges similar-sized runs and minimizes write amplification at the cost of reads and space.
- Bloom filters make point lookups cheap by skipping files that cannot contain a key: about 10 bits per key gives roughly a 1% false-positive rate.
- Deletes are tombstones that must outlive every older copy of the key; tombstone-heavy patterns (queues, TTL churn, wide range deletes) make reads slow until compaction removes them.
- Data engineers meet LSM trees as Cassandra, HBase, Bigtable and ScyllaDB sources, as RocksDB state stores in Kafka Streams and Flink, and inside CockroachDB, TiKV and ClickHouse-like engines; choosing compaction for TTL and bulk-load workloads is the most common practical decision.

## Learning objectives

- Explain memtables, write-ahead logs, SSTables and compaction.
- Compare size-tiered and leveled compaction and choose one for a workload.
- Quantify read, write and space amplification and compare them with B-trees.
- Explain how Bloom filters and tombstones behave in LSM engines.

## Core concepts

### The problem LSM trees solve

A B-tree updates pages in place, so each random insert costs a random page read and write, and page splits add more (see [B-Tree Storage Engines](02-B-Tree-Storage-Engines.md)).
When the working set no longer fits in memory, a B-tree's write throughput is bounded by random I/O.
O'Neil et al. proposed the log-structured merge tree in 1996 to turn random writes into sequential ones: accumulate writes in memory, write them out sorted, and merge sorted files in bulk.
Sequential writes are faster on disks and kinder to SSDs, and immutable files make compression, replication and snapshots simple.

### The write and read paths

The memtable, WAL, SSTable and compaction mechanics are covered with code in TDE's [LSM Tree](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/03-Database-Internals/LSM-Tree.md) and, for Cassandra specifically, in [Apache Cassandra](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Apache-Cassandra.md); the short version:

```mermaid
flowchart TD
    W[Write key, value] --> WAL[Append to write-ahead log]
    W --> MT[Insert into memtable: sorted, in memory]
    MT -->|full| IMM[Immutable memtable]
    IMM -->|flush| L0[L0 SSTables: sorted, may overlap]
    L0 -->|compaction| L1[L1: one sorted run, non-overlapping files]
    L1 -->|compaction| L2[L2: about 10x larger]
    L2 -->|compaction| LN[Last level: most of the data]
    R[Read key] --> MT
    R --> IMM
    R --> BF{Bloom filter per file: may contain key?}
    BF -->|no| SKIP[Skip file]
    BF -->|maybe| IDX[Index block, then data block]
```

- **Write**: append to the WAL for durability, insert into the memtable, acknowledge; when the memtable fills (64 MiB by default in RocksDB, `write_buffer_size`), it becomes immutable and is flushed as an SSTable.
- **Read**: check the memtable, then SSTables from newest to oldest; the first version found wins.
  Each SSTable carries a sparse index and usually a Bloom filter, so most files are skipped without I/O.
- **Compaction**: merge-sorts SSTables, keeps the newest version of each key, drops versions shadowed by newer ones and drops tombstones once they are safe to drop.

### Amplification: the three costs

Every storage engine trades among three ratios, and the LSM design makes the trade explicit:

- **Write amplification (WA)**: bytes written to storage per byte written by the application.
- **Read amplification (RA)**: number of files or pages consulted per lookup.
- **Space amplification (SA)**: bytes on disk per byte of live data.

No engine minimizes all three; compaction strategy chooses which to sacrifice.

#### Leveled compaction

Levels grow by a fixed fanout $T$ (RocksDB's `max_bytes_for_level_multiplier` defaults to 10), and each level below L0 is one sorted run split into non-overlapping files.
When a level exceeds its target size, one file is merged into the overlapping files of the next level, which are about $T$ times as many bytes.
So each byte is rewritten roughly $T$ times per level it passes through:

$$WA_{\text{leveled}} \approx 1 + T \cdot L \quad (\text{worst case; often about half that in practice})$$

$$RA_{\text{leveled}} \le |L_0| + L \quad \text{runs per point lookup without Bloom filters}$$

$$SA_{\text{leveled}} \le 1 + \frac{1}{T-1}$$

The space bound follows because all levels above the last sum to at most $1/(T-1)$ of the last level; with $T = 10$ that is 1.111, which matches RocksDB's statement that with dynamic level sizing (the default since RocksDB 8.4) about 90% of data sits in the last level.

#### Size-tiered (universal) compaction

Runs of similar size are merged into one larger run when enough of them accumulate, so each byte is rewritten once per tier:

$$WA_{\text{tiered}} \approx 1 + L, \qquad RA_{\text{tiered}} \le (T-1) \cdot L, \qquad SA_{\text{tiered}} \text{ up to } 2 \text{ during a full merge}$$

Tiered compaction writes far less but leaves more overlapping runs for reads to check, keeps more obsolete versions, and needs free space for a merge of the largest runs.
Cassandra's SizeTieredCompactionStrategy and RocksDB's universal compaction are tiered; Cassandra's LeveledCompactionStrategy and RocksDB's default style are leveled.

| Property | Leveled | Size-tiered |
| :--- | :--- | :--- |
| Write amplification | High (roughly $T$ per level) | Low (roughly 1 per tier) |
| Point-read amplification | Low: one run per level | High: several runs per tier |
| Space amplification | About 1.1 at $T = 10$ | Up to 2 during a full merge, more with frequent overwrites |
| Best for | Read-heavy, update-heavy, space-sensitive | Write-heavy, append-mostly, read-light |
| Examples | RocksDB default, Cassandra LCS | RocksDB universal, Cassandra STCS (Cassandra's default) |

Cassandra 5.0 also ships the Unified Compaction Strategy (UCS), which its documentation recommends for new workloads because it spans the range between tiered and leveled with one parameterized policy, and TimeWindowCompactionStrategy (TWCS) for TTL'd, mostly immutable time series.
Research systems formalize the same continuum: Dostoevsky (2018) showed that lazy leveling, tiering at upper levels and leveling at the last, gets most of both worlds.

### Comparing with B-trees

| Dimension | B-tree | LSM tree (leveled) |
| :--- | :--- | :--- |
| Write pattern | Random in-place page writes | Sequential appends and merges |
| Write amplification | One page (8 to 16 KiB) per small row change, plus WAL | Rewritten across levels, but in large sequential batches |
| Point read | One descent, $\log_f N$ pages | Memtable plus one probe per level, mostly avoided by Bloom filters |
| Range scan | Walk sorted leaves | Merge iterators across levels |
| Space | Fragmentation leaves pages 50 to 90% full | About 1.1x with leveled; more with tiered |
| Deletes | Remove in place | Tombstones until compaction |
| Background work | Vacuum or purge, page splits | Compaction, which competes with foreground I/O |
| Predictability | Steady | Stalls if compaction falls behind writes |

The B-tree's write cost is per row in random I/O; the LSM tree's is per byte in sequential I/O, multiplied by compaction.
That is why LSM trees dominate ingest-heavy stores and B-trees dominate read-heavy transactional ones, and why the two converge in practice (B-tree engines batch writes in the WAL and buffer pool; LSM engines cache filters and index blocks to make reads B-tree-like).

### Bloom filters

A Bloom filter answers "definitely not present" or "maybe present" in constant time using $m$ bits and $k$ hash functions for $n$ keys.
With the optimal $k = \frac{m}{n} \ln 2$, the false-positive rate is

$$p = \left(1 - e^{-kn/m}\right)^k \approx 0.6185^{m/n}$$

| Bits per key | Hash functions k | False-positive rate |
| ---: | ---: | ---: |
| 5 | 3 | 9.185% |
| 8 | 6 | 2.158% |
| 10 | 7 | 0.819% |
| 12 | 8 | 0.314% |
| 16 | 11 | 0.046% |
| 20 | 14 | 0.007% |

At 10 bits per key, a point lookup for a missing key in a tree with seven runs to check does about $7 \times 0.00819 = 0.057$ wasted data-block reads, instead of seven.
The cost is memory: 10 bits per key is about 1.16 GiB of filters per billion keys, which must stay cached to be useful.
Bloom filters help only point lookups; range scans must still merge every overlapping run, which is what prefix Bloom filters and range filters try to address.
Monkey (2017) showed that giving deeper, larger levels fewer bits per key and shallow levels more minimizes total lookup cost for a fixed memory budget.

### Tombstones

An LSM tree cannot delete in place, so a delete writes a tombstone, a marker that shadows older versions of the key in lower levels.
A tombstone can be dropped only when compaction reaches the bottom level containing the key, and in a replicated store only after every replica has seen it; Cassandra keeps tombstones for `gc_grace_seconds` (default 864,000 seconds, ten days) so a replica that missed the delete cannot resurrect the data during repair.
Expired tombstones are removed only by compaction, not when the grace period ends.

Consequences data engineers hit:

- **Queue and churn patterns**: tables used as queues (insert, process, delete) accumulate tombstones at the head of every partition, so reads scan thousands of tombstones to find live rows; Cassandra warns and eventually fails such reads.
- **TTL data**: every expiring cell becomes a tombstone; with time-window compaction, whole SSTables expire together and are dropped without reading.
- **Bulk deletes**: deleting a large key range row by row writes one tombstone per row; range tombstones (`DeleteRange` in RocksDB, partition and range deletes in Cassandra) write one marker for the range.
- **Extraction**: a full-table scan of a tombstone-heavy table reads through all of them; CDC consumers must propagate deletes as tombstone events downstream, see [NoSQL Databases for Data Engineers](07-NoSQL-Databases-for-Data-Engineers.md).

### Choosing compaction for data-engineering workloads

| Workload | Choice | Reason |
| :--- | :--- | :--- |
| Append-only events with TTL (metrics, logs, IoT) | Time-window compaction (Cassandra TWCS) or FIFO-style compaction | Files never need merging across windows; expiry drops whole files |
| Bulk loads of historical data | Write sorted SSTables offline and ingest them directly (RocksDB `IngestExternalFile`, Cassandra bulk loading) | Skips memtables, WAL and most compaction |
| Read-heavy lookups with frequent updates (feature store, user profiles) | Leveled | Low read and space amplification |
| Write-heavy, rarely read (audit trails, raw ingest buffers) | Size-tiered or universal | Lowest write amplification |
| Stream-processing state (Kafka Streams, Flink with the RocksDB backend) | Leveled defaults, tuned memtable and block cache | Point lookups per event dominate; checkpoints copy immutable SSTables incrementally |
| Mixed or unknown, Cassandra 5.0 | UCS | One tunable strategy spanning tiered to leveled |

Kafka Streams uses RocksDB for its persistent state stores by default, and Flink's RocksDB state backend is the usual choice once state outgrows the JVM heap; see [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md).
Immutable SSTables are what make incremental checkpoints with the RocksDB backend cheap: only files created since the last checkpoint are uploaded.

## Worked examples

### Example 1: a compaction simulator

A small Python model inserts 2,000,000 unique random keys with a 10,000-key memtable and fanout 10, once with leveled compaction (four L0 runs trigger a merge into L1, then one file at a time is merged into the overlapping files of the next level) and once with size-tiered compaction (ten runs of a tier merge into one run of the next tier).
It counts keys written to SSTables, excluding the WAL:

```python
"""Count bytes rewritten by leveled and size-tiered compaction for the same insert stream.

Model: unique random integer keys (no overwrites, so data only grows), a memtable of
MEM keys flushed as one sorted run, fanout T. Leveled: L0 holds up to L0_TRIGGER flushed
runs; levels 1.. are each one sorted run split into files of FILE keys with capacity
MEM*L0_TRIGGER*T^(i-1); compaction picks one file round-robin and merges it with the
overlapping files of the next level (RocksDB-style partial compaction).
Tiered: each tier collects T runs, then merges them into one run in the next tier.
"""
import bisect, random

N, MEM, T, L0_TRIGGER = 2_000_000, 10_000, 10, 4
FILE = MEM
random.seed(7)
keys = random.sample(range(10**9), N)

def leveled():
    written = 0                 # keys written to SSTables (flushes + compactions)
    l0 = []                     # list of sorted runs
    levels = []                 # each level: sorted list of files (each a sorted list)
    cursor = []                 # round-robin compaction pointer per level
    cap = lambda i: MEM * L0_TRIGGER * T ** i      # capacity of levels[i] (L1 is i=0)
    def ensure(i):
        while len(levels) <= i:
            levels.append([]); cursor.append(0)
    def split(run):
        return [run[j:j + FILE] for j in range(0, len(run), FILE)]
    def merge_into(i, run):
        nonlocal written
        ensure(i)
        files = levels[i]
        lo, hi = run[0], run[-1]
        a = 0
        while a < len(files) and files[a][-1] < lo: a += 1
        b = a
        while b < len(files) and files[b][0] <= hi: b += 1
        merged = sorted(run + [k for f in files[a:b] for k in f])
        written += len(merged)
        levels[i] = files[:a] + split(merged) + files[b:]
    def size(i): return sum(len(f) for f in levels[i])
    def compact_down(i):
        while size(i) > cap(i):
            files = levels[i]
            c = cursor[i] % len(files)
            f = files.pop(c)
            cursor[i] = c
            merge_into(i + 1, f)
    for s in range(0, N, MEM):
        run = sorted(keys[s:s + MEM]); written += len(run); l0.append(run)
        if len(l0) >= L0_TRIGGER:
            merge_into(0, sorted(k for r in l0 for k in r)); l0 = []
            i = 0
            while i < len(levels):
                compact_down(i); i += 1
    live = sum(len(r) for r in l0) + sum(size(i) for i in range(len(levels)))
    return written / N, len(levels), live

def tiered():
    written = 0
    tiers = [[]]
    for s in range(0, N, MEM):
        run = sorted(keys[s:s + MEM]); written += len(run); tiers[0].append(run)
        i = 0
        while len(tiers[i]) >= T:
            merged = sorted(k for r in tiers[i] for k in r); written += len(merged)
            tiers[i] = []
            if len(tiers) == i + 1: tiers.append([])
            tiers[i + 1].append(merged); i += 1
    runs = sum(len(t) for t in tiers)
    return written / N, len(tiers), runs

wa_l, nlev, live = leveled()
wa_t, ntiers, runs = tiered()
print(f"keys={N:,} memtable={MEM:,} fanout={T}")
print(f"leveled: write amplification {wa_l:.1f} (SSTable writes only, excluding WAL), levels below L0 = {nlev}, live keys {live:,}")
print(f"tiered : write amplification {wa_t:.1f} (SSTable writes only, excluding WAL), tiers = {ntiers}, sorted runs at end = {runs}")
```

```text
keys=2,000,000 memtable=10,000 fanout=10
leveled: write amplification 29.0 (SSTable writes only, excluding WAL), levels below L0 = 3, live keys 2,000,000
tiered : write amplification 3.0 (SSTable writes only, excluding WAL), tiers = 3, sorted runs at end = 2
```

The tiered result is exactly the formula: each key is written once by the flush and once per tier it is merged into.
The leveled result is far higher than $1 + T \cdot L / 2$ because unique random keys spread every file across the whole key range of the next level, the worst case for partial compaction, and the tree is still growing so each level is repeatedly rewritten.
Point lookups pay the opposite price: at the end, leveled has at most 4 L0 runs plus 3 levels to probe, while tiered may have up to 9 runs per tier.

### Example 2: real RocksDB, leveled versus universal

`rdb.py` writes 10,000,000 random 5-byte keys with random 100-byte values (incompressible) into RocksDB through the `rocksdict` 0.3.29 Python binding, with a 4 MiB memtable, a 16 MiB L1 target and 4 MiB target files, flushes, waits up to two minutes for background compaction to drain, then reads RocksDB's own `rocksdb.stats`:

```python
opt = Options()
opt.create_if_missing(True)
opt.set_write_buffer_size(4 << 20)
opt.set_max_bytes_for_level_base(16 << 20)
opt.set_target_file_size_base(4 << 20)
if style == "universal":
    opt.set_compaction_style(DBCompactionStyle.universal())
db = Rdict(path, opt)
for i in range(N):
    db[random.getrandbits(40).to_bytes(5, "big")] = random.randbytes(100)
```

| Metric from `rocksdb.stats` | Leveled (default style) | Universal (tiered) |
| :--- | ---: | ---: |
| Flushed from memtables | 1.090 GB | 1.090 GB |
| Written by compaction | 9.62 GB | 8.65 GB |
| Read by compaction | 8.54 GB | 7.56 GB |
| Reported write amplification (Sum row) | 8.8 | 7.9 |
| Compactions run | 879 | 553 |
| SSTable files at the end | 304 | 277 |
| Total SSTable size | 1107.3 MB | 1107.8 MB |
| Compaction still pending at report time | no | yes |

Both trees hold the same 1.08 GB of data, and RocksDB rewrote it about eight to nine times in both styles.
Universal compaction saved about 10% of compaction writes and a third of the compaction jobs here, far less than the simple model's "once per tier", because at 1 GB the tree has only a few levels and universal compaction also runs size-amplification merges that rewrite most of the data (its bottom level took 6 compactions averaging 7 seconds each, against 275 short ones in leveled), and it still had a merge pending when the report was taken.
The lesson is the one every LSM operator learns: amplification depends on data size, key distribution, update ratio and the engine's heuristics as much as on the textbook strategy, so measure your own workload with the engine's statistics before switching compaction styles.
These numbers come from one run on one laptop and are not a benchmark.

## Pitfalls

- Assuming LSM writes are free; sustained ingest above the compaction rate causes write stalls, and the bill arrives as background I/O.
- Using leveled compaction for write-heavy, rarely read data, and paying ten times the necessary write I/O.
- Using size-tiered compaction on update-heavy tables and running out of disk during a large merge.
- Modeling queues or frequently deleted rows in Cassandra and drowning reads in tombstones.
- Lowering `gc_grace_seconds` below the repair interval, which lets deleted data reappear.
- Mixing TTLs or out-of-order timestamps in a time-window compacted table, which keeps old windows alive.
- Starving Bloom filters and index blocks of cache memory, which turns every point lookup into several disk reads.
- Loading historical backfills through the normal write path instead of ingesting pre-sorted files.

## Interview questions

> [!question]- dbi-lsm-why | What problem does an LSM tree solve compared with a B-tree?
> It turns random in-place writes into sequential appends and bulk merges, so ingest is fast even when data does not fit in memory.
> It pays for that with compaction work, multi-file reads and temporary space.

> [!question]- dbi-lsm-amplification | Define write, read and space amplification.
> Write amplification is bytes written to storage per byte written by the application.
> Read amplification is files or pages consulted per lookup.
> Space amplification is bytes on disk per byte of live data.

> [!question]- dbi-lsm-leveled-vs-tiered | Compare leveled and size-tiered compaction.
> Leveled keeps one sorted run per level, so reads and space are cheap, but each byte is rewritten about fanout times per level.
> Tiered merges similar-sized runs, so each byte is rewritten about once per tier, but reads check more runs and space can double during merges.

> [!question]- dbi-lsm-space-bound | Why is leveled space amplification about 1.11 with fanout 10?
> Each level is ten times the previous, so all upper levels together are at most one-ninth of the last level.
> Even if all of that is obsolete data, disk use is at most 1 + 1/9 of live data.

> [!question]- dbi-lsm-bloom | How many bits per key give a 1% Bloom filter false-positive rate, and what does that buy?
> About 10 bits per key with 7 hash functions gives roughly 0.8%.
> A point lookup for a missing key then skips nearly every SSTable without reading data blocks.

> [!question]- dbi-lsm-bloom-limits | Why do Bloom filters not help range scans?
> They answer membership of an exact key, not whether any key in a range exists.
> Range scans must merge every overlapping run, unless the engine uses prefix or range filters.

> [!question]- dbi-lsm-tombstone | Why can a tombstone not be dropped as soon as compaction sees it?
> Older versions of the key may still exist in lower levels or on replicas that missed the delete.
> It must survive until compaction reaches the bottom and, in Cassandra, until `gc_grace_seconds` has passed.

> [!question]- dbi-lsm-ttl-compaction | Which compaction suits TTL'd time-series data in Cassandra and why?
> TimeWindowCompactionStrategy, because each SSTable covers one time window and expires as a whole.
> Expired files are dropped without merging or reading tombstones.

> [!question]- dbi-lsm-bulk-load | How do you bulk-load a large historical dataset into an LSM store efficiently?
> Build sorted SSTables offline and ingest them directly, for example with RocksDB external file ingestion or Cassandra bulk loading.
> This skips the memtable, the WAL and most compaction.

## Further reading

- Patrick O'Neil et al., "The Log-Structured Merge-Tree (LSM-Tree)", Acta Informatica 33(4), 1996.
- Niv Dayan, Manos Athanassoulis and Stratos Idreos, "Monkey: Optimal Navigable Key-Value Store", SIGMOD 2017 - Bloom filter allocation across levels.
- Niv Dayan and Stratos Idreos, "Dostoevsky: Better Space-Time Trade-Offs for LSM-Tree Based Key-Value Stores via Adaptive Removal of Superfluous Merging", SIGMOD 2018 - lazy leveling.
- Alex Petrov, Database Internals (O'Reilly, 2019), chapter 7 - log-structured storage.
- RocksDB wiki, [Leveled Compaction](https://github.com/facebook/rocksdb/wiki/Leveled-Compaction) and the tuning guide.
- Apache Cassandra documentation, [Compaction overview](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/overview.html).

## Related in the library

- [LSM Tree](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/08-Distinguished-Engineering/03-Database-Internals/LSM-Tree.md) - memtable, SSTable and compaction mechanics with code.
- [Apache Cassandra](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Apache-Cassandra.md) - commit log, write path, STCS and LCS, tombstone lifecycle.
- [Cloud Bigtable LSM Storage and Tablet Serving](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_11_Cloud_Bigtable_LSM_Storage_and_Tablet_Serving.md) - LSM storage in a managed service.
- [Google Bigtable](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_08_Google_Bigtable.md) - the paper that popularized SSTables.
- [CockroachDB Distributed SQL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/CockroachDB-Distributed-SQL.md) - Pebble, an LSM engine under a distributed SQL database.
- [RDBMS vs NoSQL](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/RDBMS-vs-NoSQL.md) - B+tree versus LSM in system design.
- [Storage and Compute (The-Quant-Prep)](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/14-Storage-and-Compute.md) - applied in finance: write-optimized stores and compaction write amplification.
