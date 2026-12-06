---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [ingestion-patterns]
est_hours: 1.5
aliases: [File ingestion, Drop zone, SFTP ingestion, Manifest files]
sources: [Amazon S3 User Guide - Event Notifications https://docs.aws.amazon.com/AmazonS3/latest/userguide/EventNotifications.html, DuckDB documentation - CSV import https://duckdb.org/docs/stable/data/csv/overview, Reis and Housley - Fundamentals of Data Engineering ch. 7, Examples executed with Python 3.12 and DuckDB 2.0.1]
---

# File Based Ingestion

## TL;DR

- File feeds fail in ways APIs do not: a file read while still being written, a resend under a new name, a silently truncated transfer, or a schema that drifts without warning.
- Never infer completeness from a file's existence; gate processing on an explicit completion signal, ideally a manifest written last that lists each file with its row count and checksum.
- Track processed files in a ledger keyed by content hash, not by file name, so resends and replays are idempotent and every load is attributable to a file.
- Validate the whole file (checksum, schema, row count) before publishing any of it, load each file in one transaction, and move failures to a quarantine area with the reason.
- Object storage notifications are at-least-once and can lag; treat them as hints that trigger a listing and a ledger check, never as the source of truth.

## Learning objectives

- Design file drop zones with manifests, checksums and atomic renames.
- Handle SFTP deliveries, object storage events and partial files.
- Validate schemas and quarantine bad files without blocking good ones.
- Track processed files idempotently.

## Core concepts

### Why files are still everywhere

Banks, retailers, ad platforms, government agencies and most B2B partners exchange data as files: CSV over SFTP, Parquet in a shared bucket, nightly exports from a SaaS tool.
Files are simple to produce and decouple the two sides completely, which is exactly why they are hard to consume reliably: the producer gives you no transaction, no schema contract and no acknowledgement channel unless you design one.
The filesystem-level primitives (atomic rename and `fsync`, checksum tools, inotify and fswatch, presigned uploads) are owned by The-Distinguished-Engineer and linked below.
This note is about the ingestion protocol built on top of them.

### The drop zone layout

```mermaid
flowchart LR
    P[Producer] -->|upload as .part, rename| I[incoming/]
    P -->|write manifest last| I
    I --> V{Ingestor: manifest present, checksum ok, schema ok, counts ok?}
    V -->|yes| L[(Load in one transaction + ledger row)]
    L --> A[archive/ingest_date=...]
    V -->|no| Q[quarantine/ with reason]
    V -->|already in ledger| A
```

- `incoming/` is the only place producers write.
- `archive/` holds every successfully processed file, partitioned by ingestion date, immutable; it is the raw layer for file sources.
- `quarantine/` holds files that failed validation, with a sidecar describing why, until a human or an automated fix releases them.
- The ledger, a small table, records every file you loaded.

Separate credentials enforce the layout: producers can write only to `incoming/`, the ingestor can read `incoming/` and write the other two.

### Knowing a file is complete

A file that exists is not necessarily a file that is finished.
An SFTP upload is visible byte by byte while it is transferred; a producer's export job may still be appending.
Polling for "size stopped changing for N seconds" is a heuristic that fails on slow or stalled transfers.
Reliable completion signals, from best to worst:

1. **A manifest written last.**
   The producer uploads all data files, then writes a manifest listing each file with its byte size, row count and checksum (SHA-256 is the usual choice).
   The manifest is both the completion signal and the integrity check.
2. **Upload to a temporary name, then rename.**
   The producer writes `orders.csv.part` and renames it to `orders.csv` when done.
   On a POSIX filesystem or most SFTP servers rename within a directory is atomic, so the final name appears only for complete files.
3. **A marker file**, such as `_SUCCESS` written after a batch, which signals completion of a directory but carries no integrity information.

On object storage the picture differs: an object becomes visible only when its PUT or multipart upload completes, so partial objects are not a risk, but a multi-file batch is still incomplete until its last object lands, which is why a manifest or marker is still needed per batch.

### Integrity and validation, in order

Validate cheaply first and fail the whole file, not individual rows, when the file itself is suspect:

| Check | Catches | Failure action |
| :--- | :--- | :--- |
| Checksum matches manifest | Truncated or corrupted transfer, wrong file | Quarantine the file; request a resend |
| Already in the ledger (by content hash) | Resend, replay, duplicate notification | Archive without loading |
| Header and column types match the expected schema | Producer schema change, wrong file in the wrong feed | Quarantine; alert the feed owner |
| Row count matches manifest | Producer bug, partial export | Quarantine |
| Row-level rules (nulls, ranges, referential checks) | Bad records inside a valid file | Load valid rows and send bad rows to a quarantine table, or fail the file, by agreement with the producer |

The last row is a policy decision.
Financial feeds usually require all-or-nothing, because a partially loaded statement is worse than a late one.
Behavioral feeds usually tolerate a small reject rate with an alert threshold.
[Validation Frameworks](../13-Data-Quality-and-Observability/03-Validation-Frameworks.md) covers the rule engines; [Workflow Design Patterns](../10-Orchestration/08-Workflow-Design-Patterns.md) covers wiring quarantine into orchestration.

### Idempotent tracking with a ledger

The ledger is a table with one row per loaded file: content hash (unique), original file name, size, row count, load time, run id and target partition.
Keying on the content hash rather than the name matters because producers resend the same content under new names ("orders_20260301_resend.csv") and occasionally send different content under an old name.
Each file is loaded in a single transaction that also writes its ledger row, so either both happen or neither does; a crash mid-load leaves the file unprocessed rather than half-loaded.
For very large files that cannot be loaded in one transaction, load into a staging table keyed by file hash and swap or merge it in one step.

### Triggering: polling versus events

**Polling** lists `incoming/` on a schedule and processes anything with a manifest and no ledger row.
It is simple, self-healing (a missed run is caught by the next) and bounded in latency by the interval.

**Object storage events** push a notification per new object to a queue or function.
Amazon S3 documents its event notifications as delivered at least once, typically within seconds but sometimes a minute or longer, so a consumer can see duplicates and must tolerate delay.
Use the event as a trigger to check that object against the ledger, and keep a periodic listing as a safety net for any notification that never arrives.

**SFTP** offers neither events nor atomic multi-file commits.
Pull files from the partner's server (or have them push to yours), verify, and only then delete or move them on the remote side, so a failed transfer can be retried.
Many teams run a small transfer service that mirrors SFTP into object storage and lets the rest of the pipeline treat every feed as a bucket.

### Formats

Prefer self-describing, typed formats (Parquet, Avro) for new feeds; see [Row-Oriented Formats CSV, JSON and Avro](../05-Storage-and-File-Formats/02-Row-Oriented-Formats-CSV-JSON-and-Avro.md) for the trade-offs.
When CSV is unavoidable, agree in writing on delimiter, quoting, escape character, encoding, header presence, null representation, decimal separator and date format, and read with an explicit schema instead of type inference: inference on a sample decides a column is an integer until row 2 million contains `N/A`.

## Worked examples

### Example 1: a manifest-gated drop zone with quarantine and a hash ledger

The script below (Python 3.12 with DuckDB 2.0.1) simulates a partner delivering four files: a good one, one with a bad value, one whose manifest checksum is wrong, and one still uploading with no manifest yet.
The ingestor loads each file in one transaction with its ledger row, quarantines failures, and then sees the first file resent under a new name.

```python
def ingest_once() -> None:
    for mf in sorted((ROOT / "incoming").glob("*.manifest.json")):
        m = json.loads(mf.read_text())
        data = ROOT / "incoming" / m["file"]
        digest = sha256(data)
        if digest != m["sha256"]:
            verdict = "quarantine: checksum mismatch"
        elif con.execute("SELECT 1 FROM ingested_files WHERE sha256 = ?", [digest]).fetchone():
            verdict = "skip: already ingested"
        else:
            try:
                con.execute("BEGIN")
                n = con.execute(
                    """INSERT INTO orders SELECT order_id, amount, order_date, ? FROM read_csv(?, header = true,
                       columns = {'order_id': 'INT', 'amount': 'DECIMAL(10,2)', 'order_date': 'DATE'})""",
                    [m["file"], str(data)],
                ).fetchone()[0]
                if n != m["rows"]:
                    raise ValueError(f"row count {n} != manifest {m['rows']}")
                con.execute("INSERT INTO ingested_files VALUES (?, ?, ?, now())", [m["file"], digest, n])
                con.execute("COMMIT")
                verdict = f"loaded {n} rows"
            except Exception as exc:  # schema or count violation: roll back the whole file
                con.execute("ROLLBACK")
                verdict = f"quarantine: {type(exc).__name__}"
        dest = "archive" if verdict.startswith(("loaded", "skip")) else "quarantine"
        shutil.move(str(data), ROOT / dest / data.name)
        shutil.move(str(mf), ROOT / dest / mf.name)
        print(f"{m['file']}: {verdict}")
```

The producer side writes each data file under a `.part` name, renames it, and writes the manifest last; the ledger table has the SHA-256 as its primary key.
Output of the two ingestion passes:

```text
orders_20260301.csv: loaded 2 rows
orders_20260302.csv: quarantine: ConversionException
orders_20260303.csv: quarantine: checksum mismatch
orders_20260301_resend.csv: skip: already ingested
orders rows: 2
quarantine: ['orders_20260302.csv', 'orders_20260303.csv']
waiting in incoming: ['orders_20260304.csv']
```

Four behaviors are visible.
The file with `abc` in a decimal column failed the typed read and rolled back entirely, so none of its rows reached `orders`.
The checksum mismatch was caught before any parsing.
The file without a manifest was left alone because it might still be uploading.
The resend had the same content hash as an already loaded file, so it was archived without loading, which is what makes replays and duplicate notifications safe.

### Example 2: choosing a trigger for a partner feed

A partner uploads 30 to 40 files to an S3 prefix between 01:00 and 03:00 and writes `_manifest.json` when done; the business needs the data by 06:00.
An event per object would fire 40 processing attempts on incomplete batches.
The better design triggers on the manifest object only (a suffix filter on the notification, or an orchestrator sensor on the manifest key), verifies every file listed in it, and runs a 05:00 listing check that alerts if no manifest arrived.
Latency is minutes after the manifest lands, duplicate notifications are absorbed by the ledger, and a missing delivery is detected an hour before the deadline instead of at 06:00.

## Pitfalls

- Processing a file because it appeared, before the producer finished writing it.
- Deduplicating by file name, so a resend under a new name loads twice and a different file under an old name is skipped.
- Loading row by row with commits along the way, so a failure leaves half a file in the target.
- Relying on object storage notifications as the only trigger, with no listing to catch lost or delayed events.
- Inferring CSV types from a sample, then failing or mis-typing deep into a large file.
- Quarantining files without a reason and an owner, so the quarantine area becomes a graveyard.
- Deleting source files from the partner's SFTP before verifying the local copy.
- One shared credential for producers and the ingestor, letting a producer overwrite archived files.

## Interview questions

> [!question]- ingest-files-completion | How should an ingestor know that a partner's file is complete?
> From an explicit signal written after the data, ideally a manifest listing each file with size, row count and checksum.
> Upload-then-rename and marker files are weaker alternatives; "size stopped changing" is a heuristic that fails on slow transfers.

> [!question]- ingest-files-ledger-key | Why key the processed-file ledger on a content hash instead of the file name?
> Producers resend identical content under new names and sometimes reuse names for new content.
> A content hash makes resends idempotent and never skips genuinely new data.

> [!question]- ingest-files-transaction | Why load each file in a single transaction together with its ledger row?
> Either the file's rows and its ledger entry both commit, or neither does.
> A crash or validation failure then leaves the file unprocessed instead of half-loaded and marked done.

> [!question]- ingest-files-s3-events | Can you rely on S3 event notifications alone to trigger file ingestion?
> No.
> They are documented as at-least-once and can take a minute or longer, so duplicates and delays happen.
> Treat events as hints, check the ledger, and keep a periodic listing as a safety net.

> [!question]- ingest-files-quarantine-policy | When should a file with a few bad rows be rejected entirely rather than partially loaded?
> When partial data is worse than late data, as in financial statements or reconciled feeds.
> Behavioral feeds can load valid rows, quarantine bad ones and alert above a reject-rate threshold, by agreement with the producer.

> [!question]- ingest-files-validation-order | In what order should a file be validated, and why?
> Checksum, then ledger lookup, then schema, then row count, then row-level rules.
> Cheap whole-file checks reject corrupt or duplicate files before any expensive parsing or partial loading.

> [!question]- ingest-files-csv-schema | Why read production CSV feeds with an explicit schema?
> Type inference samples the file and can choose a type that fails or silently coerces values deep in the file.
> An explicit schema fails fast on the first violation and documents the contract.

## Further reading

- Amazon S3 User Guide, [Event Notifications](https://docs.aws.amazon.com/AmazonS3/latest/userguide/EventNotifications.html) - delivery semantics and destinations.
- DuckDB documentation, [CSV import](https://duckdb.org/docs/stable/data/csv/overview) - explicit column types and reader options used in the example.
- [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md) - consistency and listing behavior of the storage the drop zone lives on.
- [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) - control totals and proving a feed was loaded completely.

## Related in the library

- [The-Distinguished-Engineer: Atomic Rename and fsync](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/10-Files-Filesystems-and-Permissions/Atomic-Rename-and-fsync.md) - why rename is the commit point for files and what durability needs.
- [The-Distinguished-Engineer: Checksums and Integrity](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/08-Coreutils-and-the-Userland/Checksums-and-Integrity.md) - hash functions and verification tooling.
- [The-Distinguished-Engineer: inotify and fswatch](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/10-Files-Filesystems-and-Permissions/inotify-and-fswatch.md) - filesystem change notification and its gaps.
- [The-Distinguished-Engineer: Presigned Object Storage URLs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/06-Bulk-Long-Running-and-Error-Contracts/Presigned-Object-Storage-URLs-and-Direct-to-Storage-Uploads.md) - letting producers upload directly to the drop zone.
- [The-Data-Scientist: Reading and Writing Data Files](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/01-Reading-and-Writing-Data-Files.md) - reading CSV, Excel and Parquet from pandas.
