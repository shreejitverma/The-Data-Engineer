---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [computer-systems-for-data-engineers]
est_hours: 0.5
aliases: [Numbers every data engineer should know, Latency numbers]
sources: [AWS documentation - Best practices design patterns for optimizing Amazon S3 performance https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html, AWS documentation - Performance design patterns for Amazon S3 https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html, AWS documentation - Amazon EC2 instance network bandwidth https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-instance-network-bandwidth.html, AWS - Regions and Availability Zones https://aws.amazon.com/about-aws/global-infrastructure/regions_az/, AWS documentation - Amazon EBS General Purpose SSD volumes https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html, Seagate Exos X24 data sheet https://www.seagate.com/content/dam/seagate/en_em/content-fragments/products/datasheets/exos-x24/exos-x24-DS2080-2307US-en_EM.pdf, PCI Express 4.0 and 5.0 signaling rates (16 and 32 GT/s with 128b/130b encoding), Measurements on an Apple M3 Pro laptop with DuckDB v2.0.1 and C microbenchmarks on 2026-12-06]
---

# Latency and Throughput Numbers

## TL;DR

- Estimation needs ratios more than digits: a cache hit is about 100 times faster than a DRAM load, a local SSD read is about 1,000 times slower than DRAM, an object-store request costs tens to hundreds of milliseconds, and a cross-region round trip costs tens of milliseconds by physics alone.
- Every number on this page is labelled sourced (with a dated primary source), computed (with the arithmetic shown) or measured (with the machine and method); nothing is folklore.
- Object storage scales by parallelism, not by single requests: S3 supports at least 3,500 writes and 11,000 reads per second per partitioned prefix, and a single EC2 instance can reach up to 100 Gb/s to S3 (AWS documentation, checked 2026-12-06).
- A single network flow between EC2 instances is limited to 5 Gbps outside a cluster placement group, so one TCP stream moves 1 TB in about 27 minutes; parallel streams are how big transfers go fast.
- Columnar engines decode on the order of hundreds of MB per CPU-second, so scans are usually limited by cores and bytes read, while shuffles are limited by network and disk.
- Per-core rates for group-by queries and file-size calibration are in [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md), which this page complements rather than repeats.

## How to use these numbers

Use them to find the bottleneck and the order of magnitude, then measure your own system before committing to a design.
CPU-level and API-level numbers are covered in The Distinguished Engineer's numbers notes, linked at the end; this page keeps the storage, network, object-store and engine numbers that data pipelines depend on.
Hardware background, and why each tier is as fast as it is, lives in [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md).

| Label | Meaning |
| :--- | :--- |
| Sourced | Taken from the primary source named in the row, checked on 2026-12-06. |
| Computed | Derived from stated inputs; the arithmetic is shown so you can redo it with your own inputs. |
| Measured | Run on an Apple M3 Pro laptop (12 cores, 36 GB memory, macOS) on 2026-12-06; the method is described. |

The measurements were taken while the machine was heavily loaded by other work (load average between 100 and 250), so they use per-thread or per-process CPU time where possible, which excludes time spent descheduled; treat them as conservative.

## Memory hierarchy

| Access | Value | Label |
| :--- | ---: | :--- |
| Dependent load, 16 KiB working set (L1 data cache) | 1.4 to 1.5 ns | Measured |
| Dependent load, 256 KiB working set (L2) | 8.8 to 8.9 ns | Measured |
| Dependent load, 8 MiB working set | 123 to 127 ns | Measured |
| Dependent load, 64 MiB working set (DRAM) | 135 to 145 ns | Measured |
| Dependent load, 1 GiB working set (DRAM plus TLB misses) | 274 to 611 ns, unstable under load | Measured |

Method: a C program chases a randomly permuted pointer chain with one load per 128-byte line, 50 million loads per size, timed with per-thread CPU time, compiled with `clang -O2`, two runs (the range covers both).
The lesson for data engineering is the ratio: random access into a structure larger than the caches is roughly 100 times slower than access that stays in L1, which is why columnar, vectorized engines that stream through memory sequentially beat row-at-a-time hash lookups.

## Storage devices

| Device or limit | Value | Label |
| :--- | ---: | :--- |
| PCIe 4.0 x4 link (typical NVMe SSD) | $16 \times 4 \times 128/130 / 8 = 7.88$ GB/s per direction | Computed from the 16 GT/s rate and 128b/130b encoding |
| PCIe 5.0 x4 link | $32 \times 4 \times 128/130 / 8 = 15.75$ GB/s per direction | Computed from the 32 GT/s rate |
| Laptop SSD, sequential read, 1 MiB requests, one at a time, page cache bypassed | 1.19 to 1.87 GB/s | Measured |
| Laptop SSD, random 4 KiB read, one at a time, page cache bypassed | p50 91 to 110 us, p99 0.87 to 2.7 ms | Measured |
| Amazon EBS gp3 baseline | 3,000 IOPS and 125 MiB/s | Sourced (EBS documentation) |
| Amazon EBS gp3 maximum per volume | 80,000 IOPS and 2,000 MiB/s | Sourced (EBS documentation) |
| Enterprise HDD sustained transfer (Seagate Exos X24, outer tracks) | 285 MB/s | Sourced (Seagate data sheet) |
| 7,200 rpm HDD average rotational latency | $60 / 7{,}200 / 2 = 4.17$ ms | Computed |

The SSD measurements used `pread` with `F_NOCACHE` on a 4 GiB file and a single outstanding request, so they reflect latency-bound access; NVMe drives reach far higher throughput with many requests in flight, up to the PCIe link limits above.
The HDD rows show why spinning disks suit only sequential, large-block workloads: one random read costs milliseconds, while the drive streams hundreds of MB per second sequentially.

## Network

| Path | Value | Label |
| :--- | ---: | :--- |
| Speed of light in single-mode fiber | about 204,000 km/s, or 4.9 us per km | Computed with an assumed group index of 1.468 |
| Single flow between EC2 instances outside a cluster placement group | 5 Gbps | Sourced (EC2 network bandwidth documentation) |
| Single flow inside a cluster placement group | up to 10 Gbps | Sourced (same) |
| Single flow with ENA Express within an Availability Zone | up to 25 Gbps | Sourced (same) |
| Instance bandwidth example: m5.8xlarge (32 vCPUs) and m5.16xlarge (64 vCPUs) | 10 and 20 Gbps | Sourced (same) |
| Traffic through an internet gateway from instances with fewer than 32 vCPUs | limited to 5 Gbps | Sourced (same) |
| Distance between Availability Zones in an AWS Region | within 100 km of each other | Sourced (AWS Regions and Availability Zones page) |
| Cross-AZ round trip, physical lower bound at 100 km | $2 \times 100 / 204{,}218 = 0.98$ ms | Computed; real paths add switching and routing |
| Northern Virginia to Dublin round trip, lower bound over the 5,462 km great circle | 53.5 ms | Computed; fiber routes are longer than great circles |
| Northern Virginia to Oregon round trip, lower bound over 3,503 km | 34.3 ms | Computed |
| Northern Virginia to Frankfurt round trip, lower bound over 6,549 km | 64.1 ms | Computed |

AWS does not publish a numeric cross-AZ latency; measure it with your own instances when a design depends on it, and use the physical bound only as a floor.
Cross-region and cross-AZ data transfer is also billed per GB, which often matters more than latency; see [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).

## Object storage (Amazon S3)

| Property | Value | Label |
| :--- | ---: | :--- |
| Write requests (PUT, COPY, POST, DELETE) per partitioned prefix | at least 3,500 per second | Sourced (S3 performance guidelines) |
| Read requests (GET, HEAD) per partitioned prefix | at least 11,000 per second | Sourced (same) |
| Small-object latency and first-byte latency for larger objects | roughly 100 to 200 ms | Sourced (same) |
| Median latency for requests under 512 KB | often tens of milliseconds | Sourced (S3 performance design patterns) |
| Single-instance transfer rate between EC2 and S3 | up to 100 Gb/s | Sourced (S3 performance guidelines) |
| Response while S3 scales a prefix to a new request rate | temporary HTTP 503 Slow Down | Sourced (same) |

Prefixes scale gradually, so a sudden burst to a new prefix can see 503 responses until S3 partitions it; spread keys across prefixes and retry with backoff, as [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) explains.
The per-request latency is why table formats and engines read large row groups with parallel ranged GETs, and why millions of small files are slow regardless of bandwidth; see [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).

## Engine rates

| Operation | Value | Label |
| :--- | ---: | :--- |
| DuckDB `SUM` of a `DOUBLE` column from Zstd-compressed Parquet, 100 million rows | 57 to 59 million rows per CPU-second, about 460 MB of decoded data or 195 MB of compressed data per CPU-second | Measured |
| DuckDB hash join of 100 million probe rows against a 1-million-row build side, plus a 7-group aggregate | about 27.5 million probe rows per CPU-second | Measured |
| Spark shuffle of 1 TB across 20 nodes with 10 Gbps (1.25 GB/s) each | each node sends $10^{12} / 20 \times 19/20 = 47.5$ GB, at least 38 s at line rate | Computed lower bound |

Method for the DuckDB rows: DuckDB v2.0.1 with 12 threads read a 546 MB Parquet file of 100 million generated rows (the `amount` column is 338 MB compressed and 800 MB uncompressed), and each query ran two or three times; rates use the CLI timer's user CPU time, because wall-clock time was distorted by the machine's load.
The shuffle row is a floor: real shuffles also write and read local disk, serialize rows and suffer skew, and are typically several times slower than line rate; [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md) explains the mechanics.

## Worked estimates

**Moving 1 TB.**
One flow at 5 Gbps takes $8 \times 10^{12} / (5 \times 10^9) = 1{,}600$ s, about 27 minutes.
At the 100 Gb/s single-instance limit to S3 it takes $8 \times 10^{12} / 10^{11} = 80$ s, but only with many parallel requests.
A gp3 volume at its 125 MiB/s baseline needs $10^{12} / (125 \times 2^{20}) = 7{,}629$ s, about 2.1 hours, and at its 2,000 MiB/s maximum about 8 minutes.
One HDD at 285 MB/s needs about $10^{12} / (285 \times 10^6) = 3{,}509$ s, just under an hour.

**Request rate for a hot table.**
A query engine that issues 100,000 GET requests per second against one table needs the keys spread over at least $\lceil 100{,}000 / 11{,}000 \rceil = 10$ partitioned prefixes, plus headroom while S3 scales.
Fewer, larger files (hundreds of MB, read with ranged GETs) cut the request rate itself, which is usually the better fix.

**Scan time on a cluster.**
Using the measured 195 MB of compressed Parquet per CPU-second, scanning 10 TB of compressed data needs $10^{13} / (195 \times 10^6) = 51{,}282$ CPU-seconds; on 64 cores that is about 801 s, roughly 13 minutes, if storage can deliver $64 \times 195 = 12{,}480$ MB/s, about 100 Gb/s.
The second number is the real constraint for many clusters: at 25 Gbps of aggregate network, the same scan takes $10^{13} \times 8 / (25 \times 10^9) = 3{,}200$ s, so the job is network-bound, not CPU-bound, which is why partition pruning and column projection matter more than more cores.

## Related in the library

- [The-Distinguished-Engineer: Latency Numbers Every Trading Engineer Knows](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/14-Low-Latency-Systems/04%20-%20Hardware%20Mechanical%20Sympathy/Latency%20Numbers%20Every%20Trading%20Engineer%20Knows.md) - CPU, cache, memory, PCIe and fiber latency budgets in detail.
- [The-Distinguished-Engineer: Cloud and AI numbers every Staff engineer must know](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_14_Staff_Plus_Interview_Arena/Chapter_06_Cloud_AI_Numbers_Every_Staff_Engineer_Must_Know.md) - cloud service limits and AI infrastructure numbers.
- [The-Distinguished-Engineer: Numbers every API engineer should know](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/27-Reference/Numbers-Every-API-Engineer-Should-Know-Latencies-Limits-and-Throughput.md) - API latencies, limits and throughput.
- [The-Quant-Prep: Low-Latency Engineering](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/03-Low-Latency-Engineering.md) - measured cache, branch and false-sharing costs, applied in finance.
