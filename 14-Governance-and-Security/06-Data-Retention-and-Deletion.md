---
type: concept
track: [platform, pipelines, analytics]
tier: core
status: solid
prereqs: [privacy-regulations-for-data-engineers]
est_hours: 1.5
aliases: [Data retention, Retention policy, Right to erasure implementation, Crypto-shredding, VACUUM, expire_snapshots, Legal hold]
sources: [Delta Lake documentation - Table utility commands (VACUUM and log retention) https://docs.delta.io/latest/delta-utility.html, Delta Lake documentation - Deletion vectors https://docs.delta.io/latest/delta-deletion-vectors.html, Apache Iceberg documentation 1.12.0 - Maintenance https://iceberg.apache.org/docs/latest/maintenance/, Apache Iceberg documentation 1.12.0 - Configuration (history.expire properties) https://iceberg.apache.org/docs/latest/configuration/, Snowflake documentation - Time Travel https://docs.snowflake.com/en/user-guide/data-time-travel, Snowflake documentation - Fail-safe https://docs.snowflake.com/en/user-guide/data-failsafe, GDPR Articles 5(1)(e) and 17 https://gdpr-info.eu/, Examples executed on DuckDB v2.0.1 and Python cryptography 51.0.1]
---

# Data Retention and Deletion

> [!IMPORTANT]
> This note is engineering guidance, not legal advice.
> Retention periods and deletion obligations come from law, contracts and policy; your legal and compliance teams set them, and engineers implement and prove them.

## TL;DR

- Retention is set per data class, not per table: each class (raw clickstream, support tickets, invoices, security logs) has a retention period, an action at expiry and a recorded rationale, and every table is tagged with its class.
- In table formats a `DELETE` hides rows but does not remove bytes: it writes delete files or deletion vectors, old snapshots keep the original files for time travel, and the data is physically gone only after files are rewritten and old snapshots and files are expired.
- Every copy counts: snapshots and time travel (Delta `VACUUM` keeps 7 days of removed files by default, Iceberg expires snapshots older than 5 days by default, Snowflake adds a non-configurable 7-day Fail-safe after Time Travel), backups, replicas, extracts, caches and downstream tools.
- For copies you cannot rewrite, such as immutable backups, crypto-shredding encrypts each subject's data with its own key, so destroying the key makes every copy unreadable at once.
- Prove deletion with a deletion log (request, table, action, count, time), verification queries that search every system for every identifier, and the maximum time until the last physical copy is purged.

## Learning objectives

- Design retention policies per data class and enforce them with scheduled jobs.
- Delete data in immutable and append-only storage, including table formats and object storage.
- Handle backups, snapshots and time travel during deletion.
- Prove that deletion happened, and state when the last copy disappears.

## Core concepts

### Two pressures: keep it, delete it

Data platforms are pulled in opposite directions.
Storage limitation (GDPR Art. 5(1)(e)) and erasure requests (Art. 17) push to delete personal data as soon as it is no longer needed.
Legal obligations push to keep some records for years, sometimes in write-once storage: tax records, financial transaction records, and in securities, broker-dealer records that regulators require to be preserved immutably (see the Quant-Prep note linked at the end).
Legal holds suspend deletion for data relevant to litigation.
A retention design has to express both: delete by default at the end of a class's period, retain where an obligation or hold says so, and record why.

### Retention policies per data class

| Data class | Example retention | Action at expiry | Rationale recorded |
| :--- | :--- | :--- | :--- |
| Raw clickstream | 30 days | delete raw rows, keep aggregates | storage limitation; aggregates answer the business questions |
| Support tickets | 2 years after closure | delete | complaint handling window |
| Invoices | 10 years | retain, then delete | tax record keeping obligation |
| Security logs | 1 year | delete | incident investigation window |
| Derived aggregates without personal data | indefinite | none | not personal data, if groups are large enough |

The periods above are illustrative; real ones come from counsel.
The engineering rules:

- **Classify tables, not just columns**, and inherit classes along lineage so derived tables get the strictest class of their inputs unless explicitly aggregated or anonymized.
- **Measure age from a business date** (event date, closure date), not from load time, or reloads restart the clock.
- **Delete by partition when possible**: tables partitioned by the retention date column let the job drop whole partitions instead of rewriting files.
- **Run enforcement as a scheduled, logged job** with a dry-run plan, a deletion log and alerts when it fails; a retention policy that depends on someone remembering is not a policy.
- **Holds override everything**: the job checks a legal-hold registry before deleting.

### Why deleting from a lake is hard

Object storage and table formats are built on immutable files.
A row delete therefore goes through several stages before the bytes are gone:

```mermaid
stateDiagram-v2
    [*] --> Live: row in data file F1, referenced by current snapshot
    Live --> LogicallyDeleted: DELETE writes a delete file or deletion vector, F1 untouched
    LogicallyDeleted --> Rewritten: compaction or purge rewrites F1 into F2 without the row
    Rewritten --> Unreferenced: snapshots that reference F1 are expired
    Unreferenced --> Purged: VACUUM or file cleanup removes F1 from storage
    Purged --> [*]
    LogicallyDeleted --> LogicallyDeleted: time travel to an old snapshot still returns the row
```

- **Copy-on-write** tables rewrite affected files at delete time, so the row is out of the current files immediately, but old files remain for time travel.
- **Merge-on-read** tables write delete files (Iceberg position or equality deletes, and deletion vectors in format v3) or Delta deletion vectors; readers apply them, and the original file still holds the row until a rewrite.
  Delta's documentation says soft-deleted data may still exist in old files until `REORG TABLE ... APPLY (PURGE)` rewrites them and `VACUUM` removes the old files.
- **Time travel and snapshot retention** keep old files reachable on purpose:
  - Delta `VACUUM` removes files no longer referenced and older than the retention threshold, 7 days by default, and a safety check blocks shorter thresholds unless disabled; transaction log entries are kept 30 days by default (`delta.logRetentionDuration`).
  - Iceberg `expire_snapshots` removes snapshots older than `history.expire.max-snapshot-age-ms` (default 432,000,000 ms, 5 days) while keeping at least `history.expire.min-snapshots-to-keep` (default 1), and deletes data files no longer referenced; orphan-file cleanup defaults to files older than 3 days; branch and tag references are kept forever by default (`history.expire.max-ref-age-ms`), so a forgotten tag pins old data indefinitely.
  - Snowflake Time Travel retains changed data for 1 day by default and up to 90 days for permanent objects on Enterprise Edition, after which permanent-table data moves into a 7-day Fail-safe that only Snowflake Support can recover from; the account-level `MIN_DATA_RETENTION_TIME_IN_DAYS` can force a floor above an object's own setting.

The deletion SLA you can promise is therefore the sum: time to execute the logical delete, plus the time until the next rewrite, plus the snapshot or Time Travel retention, plus file-cleanup lag, plus any Fail-safe or backup retention.
Table-format mechanics are covered in [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) and [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md).

### Backups, replicas and everything else

Rewriting a table does not touch:

- backups and snapshots of storage volumes or buckets, often immutable by design;
- cross-region replicas and disaster-recovery copies;
- zero-copy clones and development copies;
- extracts in BI tools, notebooks, CSV downloads and caches;
- downstream processors and SaaS tools that received data by reverse ETL;
- logs and dead-letter queues that captured payloads.

Two strategies handle them.
**Expire by retention**: keep backups only as long as the deletion SLA allows, and document that erased data disappears from backups when they age out, while ensuring restores re-apply pending deletions before the restored data is used.
**Crypto-shredding**: encrypt each subject's personal fields with a per-subject data key held in a key service, store only ciphertext everywhere, and erase by destroying the key; every copy, including immutable backups, becomes unreadable at once.
Crypto-shredding costs a key lookup per subject on read, key management at scale (millions of keys), and design discipline: anything derived in clear text (aggregates, search indexes, ML features) escapes it.
Key hierarchies and envelope encryption are covered by The-Distinguished-Engineer notes linked from the section README.

### Proving deletion

An auditor or a data subject asks "how do you know it is gone?"
The evidence has four parts:

1. **A deletion log**: request or policy id, system, table, action (delete, redact, retain under hold), row count and timestamp, but never the deleted values.
2. **Verification queries** run after execution that search every registered system for every identifier of the subject and return zero rows.
3. **Physical purge evidence**: the time the expiring snapshots and file cleanup ran after the delete, from table history and maintenance job logs.
4. **The stated bound**: the documented maximum time until the last copy (backups, Fail-safe) is gone.

[Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) uses the same audit-table discipline for loads; deletion is its mirror image.

## Worked examples

### Example 1: a retention enforcement plan

Retention policy per class, tables tagged with their class and the column that measures age, and the job's plan for 2026-12-06 (DuckDB v2.0.1):

```sql
CREATE TABLE retention_policy AS SELECT * FROM (VALUES
  ('raw_clickstream', 30,   'delete',    'storage limitation; aggregates kept instead'),
  ('support_tickets', 730,  'delete',    'two years after closure'),
  ('invoices',        3650, 'retain',    'tax record keeping obligation, then delete'),
  ('security_logs',   365,  'delete',    'incident investigation window')
) t(data_class, retain_days, action_after, rationale);
CREATE TABLE web_events AS
SELECT i AS event_id, DATE '2026-12-06' - CAST(i % 60 AS INTEGER) AS event_date FROM range(1, 601) t(i);
CREATE TABLE tickets AS
SELECT i AS ticket_id, DATE '2026-12-06' - CAST(i * 37 % 1200 AS INTEGER) AS closed_on FROM range(1, 201) t(i);
CREATE TABLE table_classes AS SELECT * FROM (VALUES
  ('web_events', 'raw_clickstream', 'event_date'), ('tickets', 'support_tickets', 'closed_on')
) t(table_name, data_class, age_column);

SELECT tc.table_name, rp.data_class, rp.retain_days,
       DATE '2026-12-06' - rp.retain_days AS cutoff,
       CASE tc.table_name
         WHEN 'web_events' THEN (SELECT COUNT(*) FROM web_events WHERE event_date < DATE '2026-12-06' - rp.retain_days)
         WHEN 'tickets'    THEN (SELECT COUNT(*) FROM tickets    WHERE closed_on  < DATE '2026-12-06' - rp.retain_days)
       END AS rows_due,
       CASE tc.table_name
         WHEN 'web_events' THEN (SELECT COUNT(*) FROM web_events)
         WHEN 'tickets'    THEN (SELECT COUNT(*) FROM tickets)
       END AS rows_total
FROM table_classes tc JOIN retention_policy rp USING (data_class)
ORDER BY tc.table_name;
```

| table_name | data_class | retain_days | cutoff | rows_due | rows_total |
| :--- | :--- | ---: | :--- | ---: | ---: |
| tickets | support_tickets | 730 | 2024-12-06 | 76 | 200 |
| web_events | raw_clickstream | 30 | 2026-11-06 | 290 | 600 |

The plan is reviewed (or auto-approved below a threshold) before the delete runs, and its counts go into the deletion log.
A real job generates the per-table `SELECT` from `table_classes` instead of hard-coding a `CASE`, checks the legal-hold registry, and alerts if `rows_due` jumps unexpectedly, which usually means a misclassified table or a broken age column.
For `web_events`, partitioning by `event_date` would turn this into dropping 29 daily partitions instead of rewriting files.

### Example 2: a lake delete that leaves the bytes behind

This simulation uses Parquet files as the immutable data files of a merge-on-read table, and a position-delete list as the delete file (DuckDB v2.0.1):

```sql
COPY (SELECT * FROM (VALUES (1, 'alice@example.com', 'view'), (2, 'bob@example.com', 'cart'),
                            (3, 'alice@example.com', 'buy')) t(event_id, email, action))
  TO 'lake/data-0001.parquet' (FORMAT parquet);
COPY (SELECT * FROM (VALUES (4, 'carol@example.com', 'view'), (5, 'alice@example.com', 'view')) t(event_id, email, action))
  TO 'lake/data-0002.parquet' (FORMAT parquet);

CREATE TABLE position_deletes AS
SELECT filename AS file_path, file_row_number AS pos
FROM read_parquet('lake/data-*.parquet', filename = true, file_row_number = true)
WHERE email = 'alice@example.com';
SELECT * FROM position_deletes ORDER BY file_path, pos;
```

| file_path | pos |
| :--- | ---: |
| lake/data-0001.parquet | 0 |
| lake/data-0001.parquet | 2 |
| lake/data-0002.parquet | 1 |

```sql
SELECT COUNT(*) AS rows_visible_to_queries,
       COUNT(*) FILTER (WHERE email = 'alice@example.com') AS alice_visible
FROM read_parquet('lake/data-*.parquet', filename = true, file_row_number = true) d
ANTI JOIN position_deletes p ON d.filename = p.file_path AND d.file_row_number = p.pos;

SELECT COUNT(*) FILTER (WHERE email = 'alice@example.com') AS alice_rows_still_in_files
FROM read_parquet('lake/data-*.parquet');
```

| rows_visible_to_queries | alice_visible |
| ---: | ---: |
| 2 | 0 |

| alice_rows_still_in_files |
| ---: |
| 3 |

Every query that applies the deletes sees no trace of Alice, and every byte of her data is still in storage, readable by anyone who reads the files directly or time-travels to an earlier snapshot.
Compaction writes the live rows to a new file:

```sql
COPY (SELECT d.event_id, d.email, d.action
      FROM read_parquet('lake/data-*.parquet', filename = true, file_row_number = true) d
      ANTI JOIN position_deletes p ON d.filename = p.file_path AND d.file_row_number = p.pos
      ORDER BY event_id)
  TO 'lake/data-0003.parquet' (FORMAT parquet);
```

| file | rows | alice_rows |
| :--- | ---: | ---: |
| data-0003.parquet (new snapshot) | 2 | 0 |
| data-0001 and data-0002 (old snapshot, kept for time travel) | 5 | 3 |

Only after the old snapshot is expired and `data-0001.parquet` and `data-0002.parquet` are removed does a scan of storage return zero rows for Alice, which the run confirmed.
In Delta the corresponding steps are `DELETE`, `REORG TABLE ... APPLY (PURGE)` and `VACUUM`; in Iceberg, `DELETE`, a data-file rewrite and `expire_snapshots` followed by orphan-file cleanup.

### Example 3: crypto-shredding across an immutable backup

Each subject's fields are encrypted with AES-256-GCM under a per-subject key, with the subject id as associated data (Python, `cryptography` 51.0.1):

```python
import json
import os
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.exceptions import InvalidTag

key_store = {}  # in production: a KMS or HSM-backed key service, never stored with the data


def key_for(subject_id: str) -> bytes:
    if subject_id not in key_store:
        key_store[subject_id] = AESGCM.generate_key(bit_length=256)
    return key_store[subject_id]


def encrypt(subject_id: str, plaintext: str) -> dict:
    nonce = os.urandom(12)
    ct = AESGCM(key_for(subject_id)).encrypt(nonce, plaintext.encode(), subject_id.encode())
    return {"subject_id": subject_id, "nonce": nonce.hex(), "ct": ct.hex()}


def decrypt(record: dict) -> str:
    key = key_store.get(record["subject_id"])
    if key is None:
        return "<shredded: key destroyed>"
    try:
        pt = AESGCM(key).decrypt(bytes.fromhex(record["nonce"]), bytes.fromhex(record["ct"]),
                                 record["subject_id"].encode())
        return pt.decode()
    except InvalidTag:
        return "<integrity failure>"


rows = [("u1", "alice@example.com"), ("u2", "bob@example.com"), ("u1", "+49 30 1234567")]
table = [encrypt(s, v) for s, v in rows]
backup = json.loads(json.dumps(table))        # an immutable copy taken before the erasure request

del key_store["u1"]                           # erasure request for subject u1: destroy one key

print("live table :", [decrypt(r) for r in table])
print("old backup :", [decrypt(r) for r in backup])
print("keys left  :", sorted(key_store))
```

```text
live table : ['<shredded: key destroyed>', 'bob@example.com', '<shredded: key destroyed>']
old backup : ['<shredded: key destroyed>', 'bob@example.com', '<shredded: key destroyed>']
keys left  : ['u2']
```

Destroying one key erased both of u1's values in the live table and in the backup taken earlier, without rewriting either, while u2 is unaffected.
The guarantee is only as strong as the key service: the key must never be copied into the data, logs or a backup of the key store that outlives the erasure, and any clear-text derivative (a search index, an aggregate small enough to identify u1) must be handled separately.

## Pitfalls

- Treating `DELETE` in a lakehouse table as erasure, while old files, snapshots and deletion-vector-masked rows still hold the data.
- Shortening Delta or Iceberg retention to zero to "delete faster", which breaks concurrent readers and time travel; plan the deletion SLA around sane retention instead.
- Forgetting branches and tags, which by default pin old snapshots forever in Iceberg.
- Measuring retention age from load time, so every backfill resets the clock.
- Restoring a backup without re-applying deletions recorded since the backup was taken.
- Logging erased values in the deletion log, tickets or job output.
- Crypto-shredding with keys stored next to the data, or with clear-text derived copies.
- Retention enforcement as a manual task with no log, no plan and no alert on failure.
- Ignoring legal holds, which turns compliance with one obligation into a breach of another.

## Interview questions

> [!question]- gov-retention-per-class | Why define retention per data class rather than per table?
> Classes carry the legal and business rationale once, and every table tagged with a class inherits it.
> New tables are covered the moment they are classified, and derived tables inherit the strictest class through lineage.
> Per-table policies drift and are never complete.

> [!question]- gov-retention-lake-delete | Why does a DELETE on an Iceberg or Delta table not erase the data?
> It writes delete files or deletion vectors, or rewrites files into a new snapshot, while old data files stay referenced by earlier snapshots for time travel.
> The bytes disappear only after rewrite, snapshot expiry and file cleanup.
> The deletion SLA must include those retention periods.

> [!question]- gov-retention-delta-steps | What are the steps to physically remove deleted rows from a Delta table that uses deletion vectors?
> Run the `DELETE`, then `REORG TABLE ... APPLY (PURGE)` to rewrite files without the soft-deleted rows, then `VACUUM` after the retention threshold to remove the old files.
> VACUUM keeps removed files for 7 days by default.
> Only then are the bytes gone from the table's storage.

> [!question]- gov-retention-snowflake | How long can deleted data remain recoverable in Snowflake?
> For the Time Travel retention, 1 day by default and up to 90 days for permanent objects on Enterprise Edition.
> Then a further 7 days of Fail-safe for permanent tables, recoverable only by Snowflake Support.
> Transient and temporary tables avoid Fail-safe, which matters for erasure-heavy staging data.

> [!question]- gov-retention-crypto-shred | What is crypto-shredding, and what are its limits?
> Encrypt each subject's data with a per-subject key and erase by destroying the key, which makes every copy, including immutable backups, unreadable.
> Its limits are key management at scale, read-time key lookups, and clear-text derivatives such as indexes and small aggregates that escape it.
> It complements rather than replaces deleting live data.

> [!question]- gov-retention-prove | How do you prove that a deletion happened?
> Keep a deletion log with request, system, table, action, count and time but no values, and run verification queries for every identifier across every system.
> Record when snapshot expiry and file cleanup ran.
> State the maximum time until the last backup or Fail-safe copy is gone.

> [!question]- gov-retention-backups | How do you handle erasure requests for data in immutable backups?
> Either keep backups only as long as the erasure SLA allows and re-apply pending deletions on any restore, or crypto-shred so the backup's copy is unreadable.
> Document which approach applies to each backup set.
> Never restore without replaying the deletion log.

> [!question]- gov-retention-holds | How should retention enforcement interact with legal holds and record-keeping obligations?
> Holds and obligations override deletion: the job checks a hold registry and retains or redacts with a recorded justification.
> When the hold is lifted, normal retention resumes.
> Both decisions appear in the deletion log.

## Further reading

- Delta Lake, [table utility commands](https://docs.delta.io/latest/delta-utility.html) and [deletion vectors](https://docs.delta.io/latest/delta-deletion-vectors.html).
- Apache Iceberg, [maintenance](https://iceberg.apache.org/docs/latest/maintenance/) and [configuration](https://iceberg.apache.org/docs/latest/configuration/).
- Snowflake, [Time Travel](https://docs.snowflake.com/en/user-guide/data-time-travel) and [Fail-safe](https://docs.snowflake.com/en/user-guide/data-failsafe).
- [Privacy Regulations for Data Engineers](05-Privacy-Regulations-for-Data-Engineers.md) - the erasure obligations this note implements.
- [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) - the rewrite step that physical deletion depends on.

## Related in the library

- [The-Quant-Prep: Storage and Compute](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/14-Storage-and-Compute.md) - applied in finance: retention and immutability requirements for broker-dealer records, the opposite pressure to deletion.
