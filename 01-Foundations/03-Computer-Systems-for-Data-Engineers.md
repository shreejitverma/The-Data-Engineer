---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 3
aliases: [Mechanical sympathy for data, Memory hierarchy for data engineers]
sources: [Hennessy and Patterson - Computer Architecture A Quantitative Approach 6th ed. ch. 2, Boncz Zukowski Nes - MonetDB/X100 Hyper-Pipelining Query Execution CIDR 2005, Crotty Leis Pavlo - Are You Sure You Want to Use MMAP in Your DBMS CIDR 2022, DuckDB documentation - Vectors https://duckdb.org/docs/current/internals/vector, PostgreSQL documentation - data_sync_retry https://www.postgresql.org/docs/current/runtime-config-error-handling.html, PostgreSQL documentation - shared_buffers https://www.postgresql.org/docs/current/runtime-config-resource.html, Apache Kafka 4.4 documentation - Design and broker configs https://kafka.apache.org/44/design/design/, Apple fsync(2) man page https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fsync.2.html, Examples executed on DuckDB v2.0.1 and numpy 2.5.5 on Apple Silicon macOS]
---

# Computer Systems for Data Engineers

## TL;DR

- Every data engine is a machine for moving bytes through a hierarchy (registers, CPU caches, DRAM, local SSD, network, object storage), and each tier down is slower by one to three orders of magnitude.
- Sequential access wins on every tier because hardware fetches in blocks (64-byte cache lines, 4 to 16 KiB pages, megabyte object ranges) and prefetches ahead; random access pays the full latency per block for a few useful bytes.
- Estimate any batch job as bytes moved divided by the bandwidth of the slowest tier they cross, then cut the bytes with column pruning, partition pruning and compression before buying bandwidth.
- The OS page cache sits between engines and disks: `write` returns once bytes are in memory, and only `fsync` makes them durable, at a cost of milliseconds per call, so durable systems batch commits.
- Columnar engines are fast because a column is a dense array: it fills cache lines with useful values, compresses well and lets the CPU apply one instruction to many values (SIMD) over vectors of about a thousand rows.

## Learning objectives

- Explain the memory hierarchy and why sequential access beats random access on every tier.
- Use latency and bandwidth numbers to estimate the cost of scanning, sorting and shuffling data.
- Describe the OS page cache, fsync and memory-mapped files and their effect on databases and engines.
- Explain CPU caches, SIMD vectorization and why columnar engines exploit them.

## Core concepts

This note is the data-engineering angle on hardware.
The general mechanics (virtual memory and page faults, fsync semantics, storage media, cache coherence) are covered in depth in The-Distinguished-Engineer and linked in Related in the library; here they are applied to scans, shuffles, file formats and engine design.

### The hierarchy, seen from a query

```mermaid
flowchart TB
    R[Registers and SIMD lanes] --> L1[L1 and L2 cache, per core]
    L1 --> L3[Shared last-level cache]
    L3 --> D[DRAM]
    D --> PC[OS page cache, also DRAM]
    PC --> SSD[Local NVMe SSD]
    SSD --> NET[Network to other nodes]
    NET --> OBJ[Object storage such as S3 or GCS]
```

A query that reads Parquet from object storage touches every tier: bytes arrive over the network, may land in the page cache or an engine buffer, are decompressed into DRAM, and are finally pulled through the caches into registers.
Two numbers describe each tier.
Latency is the time to get the first byte of a request; bandwidth is the rate at which bytes flow once the request is going.
For a request of size $s$ on a tier with latency $L$ and bandwidth $B$:

$$t(s) = L + \frac{s}{B}$$

When $s$ is small, latency dominates and the effective bandwidth $s / t$ collapses.
That single formula explains why databases read 8 KiB pages instead of rows, why Parquet row groups are tens to hundreds of megabytes, why object-store readers issue multi-megabyte range requests, and why a million tiny files are slow on every engine.
Order-of-magnitude values for each tier live in [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md); memorize the ratios, not the digits, because they shift with hardware generations.

### Why sequential beats random everywhere

Hardware never moves single bytes.
The CPU moves 64-byte cache lines, the OS moves 4 KiB (or 16 KiB on Apple Silicon) pages, SSDs read whole flash pages, and object stores serve byte ranges with a per-request overhead.
Sequential access uses every byte of each block and lets prefetchers (hardware prefetch in the CPU, readahead in the kernel, parallel range reads in the client) overlap the next fetch with current work.
Random access wastes most of each block and serializes on latency.
The ratio grows as you go down the hierarchy: modest in DRAM, larger on SSD, dramatic on spinning disk and per-request object storage.
Data-engineering consequences:

- Sort or cluster data on the column you filter by, so the rows you need sit together and min/max statistics can skip the rest.
- Prefer scans plus hash joins to index lookups once a query touches more than a small fraction of a table.
- Batch small writes into large ones (Kafka producer batching, micro-batched loads, compaction of [small files](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md)).

### Estimating scans, sorts and shuffles

A batch job is bounded by the slowest resource it saturates.
The method is the same at every scale:

1. Count the bytes each stage must move, after pruning and compression.
2. Divide by the bandwidth of the tier each stage crosses, per node, then by the number of nodes that can work in parallel.
3. Take the maximum across resources (disk, network, CPU decode) for each stage and sum the stages.

Scans are bounded by read bandwidth; column and partition pruning shrink the bytes before any hardware is bought.
Sorts that exceed memory become [external merge sorts](07-Algorithms-and-Data-Structures-for-Data-Engineering.md), which read and write the data once per pass.
Shuffles are the expensive case: every byte is written to local disk by the map side, sent across the network, and read again by the reduce side, so a shuffle costs at least two disk passes and one network pass over the shuffled data.
The [Spark shuffle note](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md) covers the mechanics; the arithmetic is in Example 1 below, and the general estimation method in [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md).

### The page cache and what it means for engines

On Linux and macOS, file reads and writes go through the page cache, a kernel-managed pool of DRAM pages that mirrors file contents.
A `read` of a cached page is a memory copy; a `write` copies bytes into a dirty page and returns immediately, and the kernel writes it back later.
This gives every engine a free read cache and write buffering, at the cost of control.
Engines choose differently:

| System | Relationship with the page cache | Why |
| :--- | :--- | :--- |
| PostgreSQL | Own buffer pool (`shared_buffers`) on top of the page cache | Its docs suggest 25% of RAM as a starting value and say more than 40% is unlikely to help, because PostgreSQL also relies on the OS cache. |
| Kafka | Relies on the page cache for both reads and writes | Its design docs say data is "transferred into the kernel's pagecache" without necessarily flushing, and consumers reading the tail are served from memory. |
| DuckDB, Spark | Manage their own memory for operators; read files through the OS or object-store clients | Query operators need predictable memory and spill control the kernel cannot provide. |
| LMDB, early MongoDB | Memory-mapped files | Simplicity; Crotty, Leis and Pavlo (CIDR 2022) argue this trades away control over eviction, write-back ordering and I/O errors. |

Two consequences matter in practice.
First, benchmark numbers on a warm cache measure DRAM, not disk; drop or bypass the cache, or use a file larger than RAM, before believing them.
Second, the page cache competes with the engine for the same RAM, so giving a JVM or buffer pool "all the memory" can make I/O slower.

### fsync: the price of durability

`write` returning success means the kernel has the bytes, not the disk.
`fsync` forces the file's dirty pages and metadata to storage and blocks until the device acknowledges.
That costs a device round trip per call, so durable systems amortize it: databases use group commit (one `fsync` for many transactions' WAL records), and Kafka by default never forces a flush (`log.flush.interval.messages` defaults to $2^{63}-1$ in Kafka 4.4) and relies on replication to other brokers for durability instead.
Three subtleties catch pipeline authors:

- On macOS, `fsync` moves data to the drive but the drive may keep it in its volatile cache; Apple's man page directs databases to `fcntl(F_FULLFSYNC)` to force it to permanent storage.
- After a failed write-back, the kernel may have dropped the dirty pages, so retrying `fsync` can report success while data is lost; since the 2018 "fsyncgate" discussion, PostgreSQL's `data_sync_retry` defaults to `off`, which crashes the server and recovers from WAL instead of retrying.
- A file is durable only when its directory entry is too, so the safe publish pattern is write to a temporary name, `fsync` the file, `rename` it into place, then `fsync` the directory; object stores give the equivalent with atomic single-object PUTs.

### CPU caches, vectorization and SIMD

Inside one server the bottleneck usually moves from disk to memory bandwidth and CPU work per value.
A tuple-at-a-time engine (the classic Volcano iterator model) calls a virtual `next()` per row per operator, so the CPU spends more time on function calls, branches and type dispatch than on arithmetic.
Vectorized engines, introduced by MonetDB/X100 (Boncz, Zukowski and Nes, CIDR 2005), pass batches of values between operators.
DuckDB's batch is a vector of 2048 values by default (`STANDARD_VECTOR_SIZE`), small enough to stay in the L1 and L2 caches between operators and large enough to amortize interpretation overhead.
Tight loops over a dense array let the compiler emit SIMD instructions that process several values per instruction: 128-bit NEON registers on Arm hold two 64-bit or four 32-bit values, and 256-bit AVX2 and 512-bit AVX-512 registers on x86 hold proportionally more.

Columnar layout is what makes this work.
A column is one contiguous array of one type, so a scan of `amount` reads only amounts, every cache line is full of useful values, the access pattern is perfectly sequential for the prefetcher, and adjacent values compress with dictionary, run-length and bit-packing encodings.
A row layout interleaves all columns, so summing one field drags every other field through the cache.
The trade-offs between row and column stores for whole systems belong to [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md), and the in-memory format that lets engines share these arrays without copying belongs to [Apache Arrow](../05-Storage-and-File-Formats/05-Apache-Arrow-and-In-Memory-Columnar-Data.md).

### Memory-mapped files

`mmap` maps a file into the process address space, so reading memory triggers page faults that the kernel fills from the page cache.
It avoids a copy and makes random access look like array access, which is why Arrow IPC files and some read-mostly stores use it for zero-copy reads.
For a writable database it hands eviction and write-back timing to the kernel, which is why most engines that started with it moved to their own buffer manager.
For pipeline code the rule is simple: memory-mapping a read-only columnar file is fine and often fast; memory-mapping a file you also mutate for durability is a design decision that needs the CIDR 2022 paper first.

## Worked examples

### Example 1: estimate a scan and a shuffle

All inputs are stated assumptions; change them to your hardware.
The script is `estimate.py` (plain Python, deterministic).

```python
GB = 1e9
table, cols, days = 2000 * GB, 50, 365      # 2 TB table, 50 equal columns, daily partitions
bw = 2 * GB                                  # assumed sequential read per node, bytes/s
projected = table * 4 / cols                 # query reads 4 columns
pruned = projected * 7 / days                # and the last 7 days
page, latency = 8192, 100e-6                 # random 8 KiB read at 100 us, queue depth 1
data, nodes = 10_000 * GB, 100               # 10 TB shuffle on 100 nodes
nic, disk = 25e9 / 8, 2 * GB                 # 25 Gbit/s NIC, 2 GB/s local disk
```

Output:

```text
row store, full scan               2000.0 GB    1000.0 s at 2 GB/s
columnar, 4 of 50 columns           160.0 GB      80.0 s at 2 GB/s
columnar + 7 of 365 partitions        3.1 GB       1.5 s at 2 GB/s
random 8 KiB reads of 2 TB at QD1: 2.441e+08 reads, 6.8 h, effective 82 MB/s
shuffle per node: 100 GB held, 99 GB sent and 99 GB received
  network time (full duplex, no contention):   31.7 s
  disk time (write map output + read it back):  100.0 s
  aggregate bytes crossing the network: 9,900 GB
```

Pruning, not hardware, delivered the 650x speedup from 1000 s to 1.5 s.
Reading the same 2 TB as random 8 KiB pages one at a time takes 6.8 hours because each read pays the full 100 microsecond latency for 8 KiB, an effective 82 MB/s; real engines raise queue depth and request size precisely to escape this.
In the shuffle, the disk passes (100 s) cost three times the network transfer (31.7 s) under these assumptions, which is why shuffle tuning starts with reducing bytes (filter and project before the shuffle, pre-aggregate with map-side combine) and why fast local NVMe matters for Spark workers.
With 100 nodes, $99/100$ of each node's data leaves it: hash repartitioning moves nearly everything.

### Example 2: sequential versus random access in memory

`access.py` sums the same 50 million `int64` values (400 MB, far larger than any cache) twice, once gathered in order and once through a random permutation.
Measured on this Mac (Apple Silicon, numpy 2.5.5), two runs:

| Measurement | Run 1 | Run 2 |
| :--- | ---: | ---: |
| Gather in order | 0.333 s | 0.940 s |
| Gather at random | 4.313 s | 5.299 s |
| Random / sequential | 12.9x | 5.6x |

The two loops execute the same instructions over the same bytes; only the order differs.
The absolute times vary with machine load (other jobs were running), so treat them as illustrative; the direction and order of magnitude are the lesson.
Random gathers defeat the prefetcher and miss the cache and TLB on almost every access.

### Example 3: one field from rows versus one column

The same script stores 10 million records of eight `float64` fields (64 bytes per row, one cache line) and sums one field, first from the row layout and then from a contiguous copy of that column.

| Measurement | Run 1 | Run 2 |
| :--- | ---: | ---: |
| Sum one field, row layout | 97.1 ms | 124.0 ms |
| Sum one field, column layout | 1.6 ms | 1.7 ms |
| Speedup | 62x | 72x |
| Filter and sum 2M values, Python loop | 327.8 ms | 559.0 ms |
| Filter and sum 2M values, vectorized numpy | 25.8 ms | 15.2 ms |

The row layout pulls a full 64-byte line for every 8 useful bytes, an 8x bandwidth waste, and the strided loop also prevents the contiguous SIMD reduction the column layout gets.
The per-row Python loop stands in for tuple-at-a-time interpretation; the vectorized version runs a compiled loop per batch.
Both are measurements on one laptop and illustrate mechanisms, not engine benchmarks.

### Example 4: what a columnar file lets a query skip

`prune.sql` writes 2 million rows with four business columns and eight 32-character hash columns to Parquet with ZSTD, then reads the per-column sizes from the footer (DuckDB v2.0.1, identical output on two runs).

```sql
COPY (
  SELECT i AS order_id, i % 1000 AS customer_id,
         (i * 7919) % 100000 / 100.0 AS amount,
         DATE '2026-01-01' + INTERVAL (i % 365) DAY AS order_date,
         md5(i::VARCHAR) AS c04, md5((i + 1)::VARCHAR) AS c05, md5((i + 2)::VARCHAR) AS c06,
         md5((i + 3)::VARCHAR) AS c07, md5((i + 4)::VARCHAR) AS c08, md5((i + 5)::VARCHAR) AS c09,
         md5((i + 6)::VARCHAR) AS c10, md5((i + 7)::VARCHAR) AS c11
  FROM range(2000000) t(i)
) TO 'orders.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000);

SELECT path_in_schema AS column_name,
       round(sum(total_compressed_size) / 1e6, 2) AS compressed_mb
FROM parquet_metadata('orders.parquet')
GROUP BY path_in_schema
ORDER BY min(column_id);
```

| column_name | compressed_mb |
| :--- | ---: |
| order_id | 2.07 |
| customer_id | 0.01 |
| amount | 0.84 |
| order_date | 0.01 |
| c04 | 36.77 |
| c05 | 36.77 |
| c06 | 36.77 |
| c07 | 36.77 |
| c08 | 36.77 |
| c09 | 36.77 |
| c10 | 36.77 |
| c11 | 36.77 |

A query on `customer_id`, `amount` and `order_date` needs 0.87 MB of the 297.11 MB file, 0.3% of the bytes:

| mb_needed_for_query | mb_in_file | pct_read |
| ---: | ---: | ---: |
| 0.87 | 297.11 | 0.3 |

`customer_id` and `order_date` have 1000 and 365 distinct values, so dictionary encoding stores them in about 10 KB each, while the 32-character hex hashes compress only to roughly their 16 bytes of entropy per value.
Column width and cardinality, not column count, decide scan cost; one wide free-text column can dominate a table.
File format details are in [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md).

### Example 5: the cost of durability

`fsync_cost.py` appends 2000 records of 201 bytes three ways on this Mac's internal SSD.

| Mode | Run 1 | Run 2 |
| :--- | ---: | ---: |
| Buffered writes, one `fsync` at the end | 45.9 ms | 4.1 ms |
| `fsync` after every record | 139.1 ms | 72.1 ms |
| `F_FULLFSYNC` after every record | 10354.4 ms | 10851.1 ms |

Forcing each record to permanent storage costs about 5 ms per record here, capping a naive durable writer at about 190 records per second, while batching makes durability nearly free per record.
macOS `fsync` alone is fast because it does not force the drive cache; that is exactly the gap Apple's man page warns about.
Group commit, Kafka producer batching and micro-batched loads are all this example at scale: amortize one expensive flush over many records.

## Pitfalls

- Benchmarking a scan twice and reporting the second, page-cache-warm run as disk throughput.
- Estimating a job from the raw table size instead of the bytes left after column pruning, partition pruning and compression.
- Forgetting that a shuffle writes and reads the data on local disk as well as sending it over the network.
- Treating a successful `write` or `close` as durable, or publishing output files without the write-temp, fsync, rename pattern.
- Retrying a failed `fsync` and assuming the data is safe.
- Sizing a JVM heap or buffer pool to nearly all RAM, leaving no page cache for the files the engine reads.
- Writing per-row Python loops over data that a vectorized library or SQL engine could process in batches.
- Storing wide, rarely read columns (raw JSON payloads, blobs) next to hot narrow ones and wondering why every scan is slow; split them or store them in a separate table.

## Interview questions

> [!question]- found-syscomp-sequential | Why is sequential access faster than random access on every storage tier?
> Every tier moves fixed-size blocks and prefetches ahead along sequential patterns.
> Sequential access uses every byte of each block and overlaps fetches with work.
> Random access pays full latency per block for a few useful bytes, and the penalty grows down the hierarchy.

> [!question]- found-syscomp-latency-bandwidth | A storage tier has latency L and bandwidth B. How long does a read of s bytes take, and what does that imply for request size?
> About $L + s/B$.
> Small requests are dominated by latency, so effective bandwidth collapses.
> Engines therefore read pages, row groups and multi-megabyte ranges, never single rows.

> [!question]- found-syscomp-scan-estimate | How do you estimate how long a scan of a 2 TB table will take?
> Compute the bytes actually read after column pruning, partition pruning and compression, then divide by per-node read bandwidth times parallelism.
> Reading 4 of 50 columns and 7 of 365 daily partitions cuts 2 TB to about 3 GB, so pruning matters more than hardware.

> [!question]- found-syscomp-shuffle-cost | Why is a shuffle more expensive than a scan of the same data?
> Each shuffled byte is written to local disk by the map side, sent over the network, and read back by the reduce side.
> With N nodes, a fraction (N-1)/N of each node's data crosses the network.
> So reduce bytes before the shuffle with filters, projections and map-side aggregation.

> [!question]- found-syscomp-page-cache | What does it mean that write() returned successfully?
> The kernel has copied the bytes into the page cache, nothing more.
> They reach storage when the kernel writes them back or when the application calls fsync and it succeeds.

> [!question]- found-syscomp-group-commit | Why do durable systems batch commits instead of calling fsync per record?
> Each fsync waits for a device round trip, measured at about 5 ms per forced flush on a laptop SSD.
> One flush for many records amortizes that cost, which is group commit in databases and batching in Kafka producers.

> [!question]- found-syscomp-kafka-durability | Kafka does not fsync each message by default. Where does its durability come from?
> Replication: a write acknowledged with `acks=all` is in the page cache of every in-sync replica.
> That set can shrink to the leader alone under the default `min.insync.replicas=1`, so set it to 2 with replication factor 3.
> Then losing the write requires at least two brokers to fail before write-back, which is far less likely than one disk losing a buffered write.

> [!question]- found-syscomp-fsync-retry | Why is retrying a failed fsync dangerous?
> After a write-back failure the kernel may have dropped the dirty pages, so a retried fsync can succeed with the data gone.
> PostgreSQL therefore defaults `data_sync_retry` to off and crashes to recover from WAL.

> [!question]- found-syscomp-columnar-simd | Why do columnar engines run aggregations so much faster than row stores on one machine?
> A column is a dense array of one type, so cache lines hold only useful values, prefetching works, compression is effective and SIMD instructions process several values at once.
> Vectorized execution passes batches of about a thousand values between operators to amortize interpretation overhead.

> [!question]- found-syscomp-mmap | When is mmap a reasonable choice in a data system and when is it not?
> It is reasonable for read-only files such as Arrow IPC, where zero-copy random reads help.
> It is risky for a mutable database, because the kernel controls eviction and write-back order and I/O errors surface as signals, as Crotty, Leis and Pavlo argue.

## Further reading

- Andrew Crotty, Viktor Leis and Andrew Pavlo, [Are You Sure You Want to Use MMAP in Your Database Management System?](https://db.cs.cmu.edu/mmap-cidr2022/), CIDR 2022.
- Peter Boncz, Marcin Zukowski and Niels Nes, "MonetDB/X100: Hyper-Pipelining Query Execution", CIDR 2005 - the origin of vectorized execution.
- DuckDB documentation, [Vectors](https://duckdb.org/docs/current/internals/vector) - the in-memory batch format and vector size.
- Apache Kafka documentation, [Design: Persistence](https://kafka.apache.org/44/design/design/) - building a log on the page cache.
- Hennessy and Patterson, Computer Architecture: A Quantitative Approach, 6th edition, chapter 2 - the memory hierarchy.
- [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md) and [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) - the numbers and the method for estimates.

## Related in the library

- [Virtual Memory, mmap and the Process Address Space](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/00-Program-Execution/Virtual-Memory-Mmap-and-Process-Address-Space.md) - page tables, page faults and mmap mechanics.
- [Atomic Rename and fsync](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/10-Files-Filesystems-and-Permissions/Atomic-Rename-and-fsync.md) - fsync semantics and the atomic publish pattern in depth.
- [Storage Media and Block Storage Foundations](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_00_Foundations_Under_the_Cloud/Chapter_05_Storage_Media_and_Block_Storage_Foundations.md) - HDD, SSD and NVMe latency and cloud block storage.
- [I/O Management](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/Operating-Systems/GIOS/Part-3-Resource-Management/P3L5-IO-Management.md) - page cache, zero-copy, io_uring and NVMe from the OS side.
- [Caches, Coherence and Consistency](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/Computer-Science-Canon/Caches-Coherence-and-Consistency.md) - CPU cache organization and coherence protocols.
- [CPU Cache Hierarchy and Line Alignment](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/14-Low-Latency-Systems/04%20-%20Hardware%20Mechanical%20Sympathy/CPU%20Cache%20Hierarchy%20and%20Line%20Alignment.md) - cache lines, alignment and false sharing.
- [Hardware Performance Counters, Top-Down and Roofline](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/04-Measurement-Methodology/Hardware-Performance-Counters-Top-Down-TMA-and-Roofline.md) - measuring whether code is memory- or compute-bound.
- [Low-Latency Engineering](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/03-Low-Latency-Engineering.md) - applied in finance: memory hierarchy, TLB, huge pages and branch prediction with measured latencies.
