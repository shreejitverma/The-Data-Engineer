---
type: concept
track: [pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [computer-systems-for-data-engineers]
est_hours: 2.5
aliases: [S3 data lake, Object store, S3A committers]
sources: [Amazon S3 User Guide - Best practices design patterns - optimizing Amazon S3 performance https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html, Amazon S3 User Guide - conditional writes https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html, AWS What's New - Amazon S3 now supports conditional writes 2024-08-20 https://aws.amazon.com/about-aws/whats-new/2024/08/amazon-s3-conditional-writes, AWS What's New - Amazon S3 adds new functionality for conditional writes 2024-11-25 https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes, AWS Price List API for AmazonS3 us-east-1 (publication 2026-11-29) https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json, Apache Hadoop S3A committers documentation https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/committers.html, Apache Spark documentation - Integration with Cloud Infrastructures https://spark.apache.org/docs/latest/cloud-integration.html, Armbrust et al. - Delta Lake - High-Performance ACID Table Storage over Cloud Object Stores - PVLDB 13(12) 2020]
---

# Object Storage for Data Lakes

## TL;DR

- An object store is a flat key-value namespace of immutable objects behind an HTTP API: no directories, no in-place updates, no atomic rename, and every operation is a billed request with tens of milliseconds of latency.
- Lake cost and latency are dominated by request count, not bytes: listing prefixes (1,000 keys per `LIST` page), opening many small files (several `GET`s each) and emulating rename (copy then delete, O(data)).
- S3 sustains at least 3,500 writes and 11,000 reads per second per partitioned prefix and scales gradually, returning `503 Slow Down` while it does; spread hot keys across prefixes.
- Classic Hadoop commit protocols rename task output into place, which is slow and unsafe on S3; use the S3A magic or staging committers, or better, a table format whose commit never renames.
- Since August 2024 S3 supports conditional writes (`If-None-Match`, then `If-Match` in November 2024), the put-if-absent and compare-and-swap primitives that log-based table formats need.
- Table formats replace "list the directory" with "read a manifest", which removes listing from planning and makes commits atomic.

## Learning objectives

- Explain why listing, renaming and small requests dominate data-lake cost and latency on object stores.
- Design bucket and prefix layouts for lakes, and explain commit protocols such as the S3A committers.
- Estimate request and storage cost for a lake workload.
- Explain why table formats replace directory listing with metadata.

## Core concepts

### What the sibling covers, and what this note adds

S3's internals (strong read-after-write consistency since December 2020, storage classes, multipart upload, lifecycle, encryption, presigned URLs, ShardStore) are covered in The-Distinguished-Engineer's [Amazon S3 and Object Storage](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Amazon-S3-and-Object-Storage.md) and [S3 Deep Dive](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_08_S3_Deep_Dive_Consistency_and_ShardStore.md).
This note covers what those mechanics cost a data lake: listing, renaming, commit protocols, layout and the bill.

### From HDFS to object storage

Hadoop-era lakes ran on HDFS, a real file system: a NameNode held the namespace in memory, so listing a directory and renaming it were cheap metadata operations, and MapReduce and Spark built their commit protocols on atomic directory rename.
Cloud lakes moved to object stores because storage and compute could then scale and be billed separately, durability came built in (S3 is designed for eleven nines), and there was no NameNode to run.
The price was semantic: the namespace is a flat key space, "directories" are just key prefixes, and the operations the Hadoop stack assumed cheap became expensive or unsafe.

| Operation | HDFS | Amazon S3 |
| :--- | :--- | :--- |
| List a directory | one NameNode RPC, in-memory | `ListObjectsV2`, 1,000 keys per page, one billed request per page |
| Rename a file | metadata update, atomic | not supported; client copies the object then deletes the original, O(object size) |
| Rename a directory | atomic | copy and delete every object, not atomic; a crash leaves a mix |
| Append to a file | supported | not supported; objects are written whole (or by multipart upload) |
| Create only if absent | supported by create semantics | conditional `PutObject` with `If-None-Match: *` since 2024-08-20 |
| Small file cost | NameNode memory per file (about 150 bytes per object is the usual rule of thumb) | request count, request latency and per-request price |

Azure Data Lake Storage Gen2 with a hierarchical namespace gives O(1) atomic directory rename, Google Cloud Storage renames per object; the Spark documentation classifies S3 directory rename as unsafe and O(data), GCS as mixed and O(files), and ABFS as safe and O(1).

### Where lake time and money go

A query engine reading Parquet from S3 makes, per file, roughly one request for the footer and one ranged `GET` per column chunk it needs (engines coalesce nearby ranges), after one or more `LIST` calls to find the files.
AWS states small-object latencies of roughly 100 to 200 ms, so request count, not bandwidth, bounds small-file workloads: a single EC2 instance can reach up to 100 Gb/s on large sequential reads, but a million small requests cost the same latency whether each returns 1 KB or 1 MB.
Three consequences follow:

- **Listing is planning time.**
  A Hive table with 10,000 partitions needs at least 10,000 `LIST` calls before a full scan can start.
- **Small files multiply requests.**
  Writing a day of data as 92,160 files instead of 1,024 makes every query issue 90 times more `GET`s (Example 1).
- **Rename-based commits copy data.**
  Moving a 1 TB job output from `_temporary/` into place on S3 copies 1 TB inside S3 and deletes the originals, during which readers see a partial result.

### Request rates and key layout

AWS documents at least 3,500 `PUT`/`COPY`/`POST`/`DELETE` and 11,000 `GET`/`HEAD` requests per second per partitioned prefix (S3 User Guide, current as of December 2026), with automatic but gradual scaling: a sudden burst on a cold prefix gets `503 Slow Down` until S3 splits the partition.
A prefix is any leading substring of the key, and `/` is not special, so "folders" do not by themselves add throughput.
Layout rules that follow:

- Put high-rate writers on different leading characters, for example a short hash prefix, when one table receives thousands of writes per second.
- Retry `503` with exponential backoff and jitter; the S3A connector and AWS SDKs do this, but custom code often does not.
- Keep date partitions for pruning, but do not expect `dt=2026-12-06/` alone to spread load; the hot prefix is today's partition.
- Separate buckets (or at least top-level prefixes) by data zone and lifecycle (raw, curated, scratch), so lifecycle rules, replication and access policies apply cleanly.

### Commit protocols: why rename-based commits fail on S3

```mermaid
sequenceDiagram
    participant T as Task
    participant S as S3
    participant D as Driver
    Note over T,D: Classic FileOutputCommitter (v1)
    T->>S: write part files under _temporary/attempt/
    T->>S: task commit = rename to _temporary/job/ (copy + delete)
    D->>S: job commit = rename every file to destination (copy + delete)
    D->>S: write empty _SUCCESS
    Note over T,D: S3A magic committer
    T->>S: start multipart uploads to final keys, do not complete
    T->>S: task commit = save pending-upload manifest
    D->>S: job commit = complete all multipart uploads
    D->>S: write JSON _SUCCESS naming the committer
```

The Hadoop `FileOutputCommitter` assumes an atomic, O(1) rename; on S3 each rename is a copy plus delete, so commit time grows with data volume and a failure midway leaves the destination half-populated.
Algorithm v2 renames task output directly into the destination, which is faster but exposes partial output to readers and cannot recover a failed job cleanly.

The S3A committers (Hadoop 3.1 and later) avoid rename by using S3 multipart upload as a two-phase commit: data is uploaded to its final key but the upload is not completed, so nothing is visible until the job commits.

| Committer (`fs.s3a.committer.name`) | How it works | When to use |
| :--- | :--- | :--- |
| `file` (default) | classic rename-based committer | never for S3 output |
| `directory` (staging) | tasks write to local disk, upload as incomplete multipart uploads at task commit, job commit completes them | enough local disk, whole-directory outputs |
| `partitioned` (staging, Spark) | like `directory`, but conflict handling only for partitions being written | updating some partitions of a partitioned tree |
| `magic` | writes to `__magic/` paths are redirected to pending uploads of the final keys; job commit completes them | no local-disk staging; large outputs; enabled in S3A by default since Hadoop 3.3.1 |

Spark uses them through the `spark-hadoop-cloud` module with `spark.sql.sources.commitProtocolClass = org.apache.spark.internal.io.cloud.PathOutputCommitProtocol` (Example 3).
A non-empty JSON `_SUCCESS` file naming the committer is how you verify which committer actually ran; a zero-byte `_SUCCESS` means the classic committer did.
Even the S3A committers only make one job's output appear together; they do not give readers snapshot isolation across jobs, do not handle concurrent writers to the same table, and still leave readers listing prefixes.

### Conditional writes and what they unlock

Since 2024-08-20 S3 accepts `If-None-Match: *` on `PutObject` and `CompleteMultipartUpload`, failing with `412 Precondition Failed` when the key exists; since 2024-11-25 it accepts `If-Match: <etag>` for compare-and-swap on an object, and bucket policies can require conditional writes; `CopyObject` gained both in October 2025.
Concurrent conditional writes to one key are decided by the first to finish, and a racing delete can return `409 Conflict`.
These are exactly the primitives a log-structured table needs: Delta creates `_delta_log/<version>.json` only if absent, and a catalog-less Iceberg or Hudi lock can be a conditional write to a lock object (Hudi's storage-based lock provider uses this).
Before 2024, Delta on S3 needed DynamoDB for mutual exclusion; [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md) covers what the Delta documentation still requires today.

### Why table formats replace listing with metadata

```mermaid
flowchart LR
    subgraph Hive[Directory table]
      Q1[Query] --> L[LIST every partition prefix, 1,000 keys per page]
      L --> F1[Open every listed file footer]
    end
    subgraph OTF[Table format]
      Q2[Query] --> C[Catalog: current metadata pointer]
      C --> M[Manifest list and manifests: file paths, partition values, column min and max]
      M --> F2[Open only files whose stats match]
    end
```

A table format writes, at commit time, the list of files and their statistics; readers then make a handful of `GET`s for metadata instead of thousands of `LIST`s, never see uncommitted files, and skip files by statistics before opening them.
Commits become a single conditional write or catalog compare-and-swap rather than a rename storm.
[Open Table Formats](09-Open-Table-Formats.md) develops this; [Small Files and Compaction](08-Small-Files-and-Compaction.md) covers keeping the file count sane.

## Worked examples

### Example 1: what small files cost on S3

A table lands 0.5 TB of compressed Parquet per day, keeps 365 days, and serves 200 queries per day that each scan 7 days of hourly partitions, opening each file with about 3 requests (footer plus two column-chunk range reads).
Prices are the us-east-1 S3 Standard list prices from the AWS Price List API, publication date 2026-11-29: storage $0.023 per GB-month for the first 50 TB, $0.022 for the next 450 TB; `PUT`, `COPY`, `POST` and `LIST` $0.005 per 1,000; `GET` $0.0004 per 1,000.
The model, run with `python3 cost_model.py` (standard library only):

```python
"""S3 Standard cost model for one event table, us-east-1 list prices from the AWS Price List API
(publication 2026-11-29): storage $0.023/GB-mo first 50 TB, $0.022 next 450 TB, $0.021 beyond;
PUT/COPY/POST/LIST $0.005 per 1,000; GET $0.0004 per 1,000."""
import math

GB_PER_TB = 1024
def storage_month(tb):
    gb = tb * GB_PER_TB
    tiers = [(50 * GB_PER_TB, 0.023), (450 * GB_PER_TB, 0.022), (math.inf, 0.021)]
    cost, left = 0.0, gb
    for size, price in tiers:
        take = min(left, size); cost += take * price; left -= take
        if left <= 0: break
    return cost

PUT, LIST, GET = 0.005 / 1000, 0.005 / 1000, 0.0004 / 1000
daily_tb = 0.5            # compressed Parquet landed per day
retention_days = 365
queries_per_day = 200     # each scans the last 7 days of one column set
days_scanned = 7
gets_per_file = 3         # footer read plus about two column-chunk range reads

def scenario(name, files_per_day):
    file_mb = daily_tb * 1024 * 1024 / files_per_day
    files_scanned = files_per_day * days_scanned
    hourly_partitions = days_scanned * 24
    lists_per_query = hourly_partitions * math.ceil(files_per_day / 24 / 1000)  # 1,000 keys per LIST page
    month = 30
    put_cost = files_per_day * month * PUT
    get_cost = queries_per_day * files_scanned * gets_per_file * month * GET
    list_cost = queries_per_day * lists_per_query * month * LIST
    print(f"{name}: {files_per_day:>7} files/day of {file_mb:8.1f} MB | per query: {files_scanned:>7} files, "
          f"{files_scanned*gets_per_file:>8} GETs, {lists_per_query:>4} LISTs | monthly $: PUT {put_cost:8.2f} GET {get_cost:9.2f} LIST {list_cost:7.2f}")
    return put_cost + get_cost + list_cost

stored_tb = daily_tb * retention_days
print(f"stored: {stored_tb} TB -> storage ${storage_month(stored_tb):,.0f} per month")
a = scenario("1-minute micro-batches, 64 tasks", 1440 * 64)
b = scenario("hourly compaction to 512 MB      ", round(daily_tb * 1024 * 1024 / 512))
print(f"request cost ratio small/compacted: {a / b:,.0f}x; requests as share of total bill: small {a/(a+storage_month(stored_tb)):.1%}, compacted {b/(b+storage_month(stored_tb)):.2%}")
```

Output:

```text
stored: 182.5 TB -> storage $4,163 per month
1-minute micro-batches, 64 tasks:   92160 files/day of      5.7 MB | per query:  645120 files,  1935360 GETs,  672 LISTs | monthly $: PUT    13.82 GET   4644.86 LIST   20.16
hourly compaction to 512 MB      :    1024 files/day of    512.0 MB | per query:    7168 files,    21504 GETs,  168 LISTs | monthly $: PUT     0.15 GET     51.61 LIST    5.04
request cost ratio small/compacted: 82x; requests as share of total bill: small 52.9%, compacted 1.35%
```

With one-minute micro-batches from 64 tasks, requests cost more than storing 182.5 TB; compacting to 512 MB files cuts request cost 82-fold.
Latency is worse than cost: 1,935,360 `GET`s at the 100 ms low end of AWS's small-object latency, even with 1,000 requests in flight, is $1{,}935{,}360 \times 0.1 / 1000 \approx 194$ seconds of pure request latency per query.
A table format removes the 168 to 672 `LIST`s per query as well, replacing them with a few metadata reads.

### Example 2: listing math for a Hive layout

A table partitioned by `dt` and `hour` over two years has $730 \times 24 = 17{,}520$ partitions.
A full scan needs at least 17,520 `LIST` calls, more where a partition holds over 1,000 files.
At $0.005 per 1,000 that is only $0.09 per full scan, so the problem is time, not money: issued 100 at a time at 100 ms each, listing alone takes $17{,}520 / 100 \times 0.1 \approx 18$ seconds before the first byte of data is read.
Adding a third partition column such as `country` with 200 values multiplies both numbers by up to 200, which is the over-partitioning trap covered in [Partitioning Bucketing and Clustering](07-Partitioning-Bucketing-and-Clustering.md).

### Example 3: enabling the magic committer in Spark (illustrative, not run)

Spark 4.x with the `spark-hadoop-cloud` module on the classpath and Hadoop 3.3.1 or later; configuration keys from the Hadoop S3A committer and Spark cloud-integration documentation.

```properties
spark.hadoop.fs.s3a.committer.name                 magic
spark.sql.sources.commitProtocolClass              org.apache.spark.internal.io.cloud.PathOutputCommitProtocol
spark.sql.parquet.output.committer.class           org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter
```

After a job, read `s3a://bucket/path/_SUCCESS`: a JSON document whose `committer` field says `magic` confirms the committer ran; a zero-byte file means Spark fell back to the rename-based committer.
Add a lifecycle rule with `AbortIncompleteMultipartUpload` so uploads from failed jobs do not accumulate as invisible billed storage.

### Example 4: a lake bucket layout

```text
s3://acme-lake-raw/          landing zone, immutable, lifecycle to colder storage after 90 days
  source=orders_db/table=orders/ingest_date=2026-12-06/part-....json.gz
s3://acme-lake-curated/      table-format tables, one catalog of record
  warehouse/sales.db/orders/data/...      (Iceberg data files)
  warehouse/sales.db/orders/metadata/...  (Iceberg metadata, never edited by hand)
s3://acme-lake-scratch/      job temp and query results, lifecycle delete after 7 days
```

Separate buckets give separate lifecycle, replication, encryption keys and access policies per zone; inside a table-format table the layout under `data/` is the format's business, and readers should never list it.

## Pitfalls

- Using the default rename-based committer for Spark output to S3, which is slow, exposes partial output and can lose data on failure.
- Treating prefixes as directories and expecting `rename` or `mv` of a "folder" to be cheap or atomic.
- Reading a table by globbing its directory while writers are active, which sees uncommitted and duplicate files.
- Letting streaming jobs write a file per task per micro-batch, so request cost and planning time exceed storage cost (Example 1).
- Ignoring `503 Slow Down` on bursty writes to a single hot prefix instead of retrying with backoff and spreading keys.
- Forgetting incomplete multipart uploads, which are billed but invisible to `LIST`.
- Pricing a lake by GB-month alone and leaving request and cross-region transfer costs out of the estimate.

## Interview questions

> [!question]- stor-objstore-rename | Why is rename a problem on S3, and how do modern writers avoid it?
> S3 has no rename; a client copies then deletes each object, which is O(data) and not atomic across objects.
> S3A committers use uncompleted multipart uploads completed at job commit, and table formats commit by writing metadata instead of moving data.

> [!question]- stor-objstore-small-files-cost | Why can request costs exceed storage costs in an S3 lake?
> Each query pays per `LIST` page and per `GET`, and small files multiply the number of requests per byte read.
> Thousands of files per partition across hundreds of queries a day can cost more per month than storing the data.

> [!question]- stor-objstore-prefix-rate | A Spark job writing to one S3 prefix starts getting 503 Slow Down. What is happening and what do you do?
> The prefix exceeded its current request-rate partition (at least 3,500 writes per second per partitioned prefix) and S3 is still scaling.
> Retry with exponential backoff and jitter, spread writes across more prefixes, and reduce the number of objects written.

> [!question]- stor-objstore-magic-committer | How does the S3A magic committer make job output appear atomically without rename?
> Tasks start multipart uploads directly to the final keys but do not complete them, recording pending uploads instead.
> The job commit completes all uploads, so objects become visible only at job commit, and an aborted job's uploads are aborted.

> [!question]- stor-objstore-success-file | How can you tell which committer actually wrote a Spark output on S3?
> Read the `_SUCCESS` file.
> The S3A committers write a JSON document with a `committer` field, while the classic committer writes a zero-byte file.

> [!question]- stor-objstore-conditional-writes | What did S3 conditional writes change for table formats?
> They added put-if-absent (`If-None-Match`) and compare-and-swap on ETag (`If-Match`), so a writer can create the next log entry or lock object only if nobody else has.
> Before them, log-based formats on S3 needed an external lock such as DynamoDB for multiple writers.

> [!question]- stor-objstore-listing-vs-manifest | Why do table formats replace directory listing with manifests?
> Listing costs one request per 1,000 keys per prefix, grows with partitions and files, and sees uncommitted files.
> Manifests written at commit time give the exact committed file list plus statistics for skipping in a few metadata reads.

> [!question]- stor-objstore-hdfs-vs-s3 | Name three HDFS assumptions that break on S3.
> Atomic O(1) directory rename, cheap directory listing and append to existing files.
> Commit protocols, partition discovery and log-style writers built on them need redesign on object stores.

## Further reading

- Amazon S3 User Guide: [optimizing performance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html) and [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).
- Apache Hadoop, [S3A committers](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/committers.html), and Apache Spark, [Integration with Cloud Infrastructures](https://spark.apache.org/docs/latest/cloud-integration.html).
- Michael Armbrust et al., "Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores", PVLDB 13(12), 2020 - sections on the problems of object stores.
- [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) for the platform-wide view, and [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md) for reference figures.

## Related in the library

- [Amazon S3 and Object Storage](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Amazon-S3-and-Object-Storage.md) - S3 consistency, prefix rate limits, multipart upload, storage classes, lifecycle and presigned URLs.
- [S3 Deep Dive: Consistency and ShardStore](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_08_S3_Deep_Dive_Consistency_and_ShardStore.md) - strong consistency, conditional writes, throttling, storage classes and encryption.
- [Amazon S3 ShardStore and Formal Methods](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_05_Amazon_S3_ShardStore_Formal_Methods.md) - how S3's storage node software is verified.
- [Cloud Storage and the Colossus File System](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_09_Cloud_Storage_and_Colossus_Filesystem.md) - the Google Cloud equivalent.
- [Hadoop and HDFS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Hadoop-and-HDFS.md) - HDFS architecture and the NameNode.
- [Storage Media and Block Storage Foundations](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_00_Foundations_Under_the_Cloud/Chapter_05_Storage_Media_and_Block_Storage_Foundations.md) and [GFS and Colossus](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_09_GFS_and_Colossus.md) - block storage media and distributed file systems.
- [Distributed File Systems](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/01-CS-Foundations/Operating-Systems/GIOS/Part-4-Distributed-Systems/P4L2-Distributed-File-Systems.md) - DFS models and consistency.
