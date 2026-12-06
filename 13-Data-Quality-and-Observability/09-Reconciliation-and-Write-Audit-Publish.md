---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-testing-strategies]
est_hours: 2
aliases: [Reconciliation, Control totals, WAP, Write-audit-publish, Audit table]
sources: [Apache Iceberg documentation 1.12.0 - Branching and Tagging (audit branch) https://iceberg.apache.org/docs/latest/branching/, DuckDB documentation - Utility functions (hash) https://duckdb.org/docs/stable/sql/functions/utility, DuckDB documentation - Aggregate functions (bit_xor) https://duckdb.org/docs/stable/sql/functions/aggregates, Kimball and Caserta - The Data Warehouse ETL Toolkit ch. 4 (cleaning and conforming and audit dimensions), Examples executed on DuckDB v2.0.1 and Python duckdb 2.0.1]
---

# Reconciliation and Write-Audit-Publish

## TL;DR

- Reconciliation proves that a target holds exactly what the source holds: compare control totals (row counts, distinct keys, sums), then fingerprints, then row-level differences to localize every break.
- Row counts alone are weak evidence: one lost row plus one duplicated row reconcile perfectly on count, which is why distinct-key counts and sums of money belong in every control total.
- Order-independent checksums compare whole tables cheaply, but choose the combiner carefully: `bit_xor` of row hashes cancels pairs of duplicates, while a sum of hashes does not.
- Write-audit-publish (WAP) writes new data somewhere consumers cannot see, audits it with blocking checks, and publishes it with one atomic step, so a failed audit leaves consumers on the last good version.
- "Nothing lost, nothing duplicated" is an accounting identity: every source key is in the target exactly once, or in a rejects table with a reason, and an audit log records the counts at every stage so the books can be shown to balance.

## Learning objectives

- Reconcile row counts, sums and checksums between source and target, and localize breaks.
- Implement write-audit-publish with staging tables and views, and explain the branch-based equivalent in table formats.
- Use control totals and audit tables to make every run accountable.
- Prove that a pipeline lost or duplicated nothing.

## Core concepts

### Why reconcile at all

Every hop in a pipeline can lose or invent data: an API page skipped during extraction, a retry that writes a batch twice, a type cast that truncates, a join that drops unmatched rows, a timezone shift that moves rows into the wrong partition.
Most of these produce no error.
Checks on the target alone (uniqueness, not null) cannot tell you that 2,300 orders never arrived; only a comparison with what the source says it sent can.
Reconciliation is the consistency dimension from [Data Quality Dimensions](01-Data-Quality-Dimensions.md) applied across systems, and finance has done it for centuries: a ledger is not closed until it balances against the bank statement, and every break is explained.

### Levels of reconciliation

| Level | What is compared | Cost | Catches | Misses |
| :--- | :--- | :--- | :--- | :--- |
| Control totals | row count, distinct keys, sum of amounts, min and max dates, per partition | one aggregate per side | lost, duplicated and most changed rows in aggregate | offsetting errors within a total |
| Fingerprints | an order-independent hash aggregate of all rows | one scan per side | any row-level change, cheaply | where the difference is |
| Row-level diff | full outer join on the key, or `EXCEPT ALL` both ways | a join of both sides | exactly which rows differ and how | nothing, but it is expensive at scale |

Run them as a funnel: control totals per partition on every load, fingerprints when totals match but you need certainty, and a row-level diff only on the partitions whose totals failed.
That keeps the expensive step proportional to the problem.

Practical rules for control totals:

- Compute them on the source side as close to the source as possible, ideally by the source system itself, and ship them with the data as a manifest (expected rows, sum of amounts, extraction time).
- Include at least one count of distinct business keys and one sum of a numeric column that matters, in exact `DECIMAL` arithmetic; floating-point sums can differ by rounding between engines and generate false breaks.
- Reconcile per partition (day, hour, source file), not per table, so a break points at where to look.
- Agree in advance on what reconciles: rows filtered by a documented rule (cancelled orders, test accounts) appear in the books as exclusions, not as unexplained differences.

### Order-independent fingerprints

A fingerprint summarizes a table in one value regardless of row order, so two systems can compare without moving data.
The usual construction hashes each row and combines the hashes with a commutative operation:

- **Sum of hashes** (in a wide integer to avoid overflow) changes whenever a row is added, removed, duplicated or modified, except with negligible collision probability.
- **XOR of hashes** is popular because it fits in 64 bits, but $h \oplus h = 0$, so any row present an even number of extra times vanishes; a duplicated pair is invisible.
- Hash functions differ between engines and sometimes between versions, so fingerprints compare only when both sides compute the same hash over the same canonical encoding (types, NULL handling, decimal scale, string normalization).
  Comparing a Postgres source with a warehouse target means hashing a canonical string representation on both sides, or comparing control totals instead.

### Write-audit-publish

Blocking checks are only useful if consumers cannot see data before it passes them, which [Data Testing Strategies](02-Data-Testing-Strategies.md) calls an atomic publish.
WAP is the pattern that provides it:

```mermaid
flowchart LR
    S[Source extract plus manifest] --> W[WRITE: staged version, invisible to consumers]
    W --> A{AUDIT: control totals, keys, contracts, reconciliation}
    A -- all pass --> P[PUBLISH: one atomic switch]
    A -- any fail --> B[Block: keep last good version, alert owner, keep staged data for diagnosis]
    P --> C[Consumers read the new version]
    B --> C2[Consumers keep reading the previous version]
```

Implementations differ in what "invisible" and "atomic switch" mean:

| Platform | Write to | Publish by |
| :--- | :--- | :--- |
| Any SQL warehouse | a staging table or a versioned table (`orders_r42`) | renaming or swapping tables in one transaction, or repointing a view |
| Apache Iceberg | an audit branch, with `write.wap.enabled` set on the table and `spark.wap.branch` set in the Spark session | `CALL <catalog>.system.fast_forward('<table>', 'main', '<branch>')` |
| Catalog-level versioning (Nessie, lakeFS) | a branch of the whole catalog or repository | merging the branch, which publishes many tables atomically |
| Snowflake | a zero-copy clone or staging table | `ALTER TABLE ... SWAP WITH ...` |

The Iceberg sequence, from the Iceberg 1.12.0 documentation, is shown below as illustrative Spark SQL; it was not run here:

```sql
ALTER TABLE db.orders SET TBLPROPERTIES ('write.wap.enabled' = 'true');
ALTER TABLE db.orders CREATE BRANCH `audit-r42` RETAIN 7 DAYS;
SET spark.wap.branch = audit-r42;
INSERT INTO db.orders SELECT * FROM staged_extract;   -- lands on the branch, main is untouched
-- audit queries read the branch, for example SELECT ... FROM db.orders VERSION AS OF 'audit-r42'
CALL catalog_name.system.fast_forward('db.orders', 'main', 'audit-r42');
```

Branch mechanics, retention and catalog-level branching are owned by [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) and [Environments and Data Versioning](../15-DataOps-and-Infrastructure/06-Environments-and-Data-Versioning.md).
The trade-off is the same everywhere: WAP adds latency (the audit runs before anyone sees the data) and storage (two versions coexist until publish), in exchange for never exposing a failed batch.
For multi-table products, publish all tables together (catalog branch or a single view-repoint transaction), or consumers can see a new fact table with old dimensions.

### Audit tables and proving completeness

An audit table records, for every run and stage, what came in and what went out: run id, stage, row count, distinct keys, sums, rejected counts and outcome.
It turns "the pipeline ran" into "the pipeline accounted for every record", and it is the evidence an auditor or an incident review asks for.
Kimball's ETL toolkit calls the per-row version of this an audit dimension, linking each fact row to the run that loaded it.

The proof that nothing was lost or duplicated is an identity over keys:

$$\text{source keys} = \text{target keys} + \text{rejected keys} + \text{documented exclusions}$$

together with three conditions: no source key is unaccounted for, no target key is absent from the source, and no target key appears more than once.
Counts alone can balance while keys do not, so the check is on key sets, not on totals.
For data that arrives over time, the identity holds per closed window, and late-arriving data reopens a window (see [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md)); for exactly-once guarantees in streaming, see [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md).

## Worked examples

Examples 1 to 4 run in the `duckdb` CLI (v2.0.1) on a 3,000-order source and a warehouse copy with three planted defects: order 1201 lost, order 2002 duplicated, and order 2500's amount changed by one cent.

```sql
CREATE TABLE source_orders AS
SELECT i AS order_id,
       DATE '2026-04-01' + CAST(i % 3 AS INTEGER) AS order_date,
       CAST(10 + (i * 37) % 900 / 10.0 AS DECIMAL(12, 2)) AS amount,
       CASE i % 4 WHEN 0 THEN 'USD' WHEN 1 THEN 'EUR' WHEN 2 THEN 'GBP' ELSE 'USD' END AS currency
FROM range(1, 3001) t(i);
CREATE TABLE target_orders AS
SELECT * FROM source_orders WHERE order_id <> 1201
UNION ALL SELECT * FROM source_orders WHERE order_id = 2002;
UPDATE target_orders SET amount = amount + 0.01 WHERE order_id = 2500;
```

### Example 1: control totals per partition

```sql
WITH s AS (
  SELECT order_date, COUNT(*) AS n, COUNT(DISTINCT order_id) AS keys, SUM(amount) AS total
  FROM source_orders GROUP BY order_date),
t AS (
  SELECT order_date, COUNT(*) AS n, COUNT(DISTINCT order_id) AS keys, SUM(amount) AS total
  FROM target_orders GROUP BY order_date)
SELECT order_date, s.n AS src_rows, t.n AS tgt_rows, s.keys AS src_keys, t.keys AS tgt_keys,
       s.total AS src_amount, t.total AS tgt_amount, t.total - s.total AS amount_diff,
       (s.n = t.n AND s.keys = t.keys AND s.total = t.total) AS reconciled
FROM s FULL OUTER JOIN t USING (order_date)
ORDER BY order_date;
```

| order_date | src_rows | tgt_rows | src_keys | tgt_keys | src_amount | tgt_amount | amount_diff | reconciled |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| 2026-04-01 | 1000 | 1000 | 1000 | 1000 | 54850.00 | 54850.00 | 0.00 | true |
| 2026-04-02 | 1000 | 1000 | 1000 | 999 | 54740.00 | 54733.71 | -6.29 | false |
| 2026-04-03 | 1000 | 1000 | 1000 | 1000 | 54930.00 | 54930.00 | 0.00 | true |

All three defects fell in the 2026-04-02 partition, and its row count still matches: one lost row and one duplicated row cancel.
The distinct-key count (999) and the amount (off by $-43.70 + 37.40 + 0.01 = -6.29$) expose it.
A row-count-only reconciliation would have passed this load.

### Example 2: fingerprints and the XOR trap

```sql
SELECT 'source' AS side, COUNT(*) AS n, SUM(hash(order_id, order_date, amount, currency)) AS sum_hash,
       bit_xor(hash(order_id, order_date, amount, currency)) AS xor_hash
FROM source_orders
UNION ALL
SELECT 'target', COUNT(*), SUM(hash(order_id, order_date, amount, currency)),
       bit_xor(hash(order_id, order_date, amount, currency))
FROM target_orders
ORDER BY side;
```

| side | n | sum_hash | xor_hash |
| :--- | ---: | ---: | ---: |
| source | 3000 | 27651991663976271843999 | 7826802044495928001 |
| target | 3000 | 27651848303716704250692 | 7787605045561024126 |

Both fingerprints differ while the row counts are equal, so the tables are known to differ without any row-level comparison.
The XOR combiner has a blind spot, shown by adding two extra copies of order 7 to an otherwise identical table:

| side | n | xor_matches_source | sum_matches_source |
| :--- | ---: | :--- | :--- |
| source | 3000 | true | true |
| source plus two copies of order 7 | 3002 | true | false |

The two extra copies XOR to zero and the XOR fingerprint still matches the source; the sum of hashes does not.
DuckDB's `hash` is engine-specific, so this technique compares two DuckDB tables, not DuckDB with another database.

### Example 3: localizing every break

```sql
WITH s AS (SELECT order_id, amount, currency, COUNT(*) AS copies FROM source_orders GROUP BY ALL),
     t AS (SELECT order_id, amount, currency, COUNT(*) AS copies FROM target_orders GROUP BY ALL)
SELECT COALESCE(s.order_id, t.order_id) AS order_id,
       CASE WHEN t.order_id IS NULL THEN 'missing in target'
            WHEN s.order_id IS NULL THEN 'unexpected in target'
            WHEN s.amount <> t.amount OR s.currency <> t.currency THEN 'value mismatch'
            WHEN s.copies <> t.copies THEN 'duplicated in target'
       END AS break_type,
       s.amount AS src_amount, t.amount AS tgt_amount, s.copies AS src_copies, t.copies AS tgt_copies
FROM s FULL OUTER JOIN t ON s.order_id = t.order_id
WHERE t.order_id IS NULL OR s.order_id IS NULL
   OR s.amount <> t.amount OR s.currency <> t.currency OR s.copies <> t.copies
ORDER BY order_id;
```

| order_id | break_type | src_amount | tgt_amount | src_copies | tgt_copies |
| ---: | :--- | ---: | ---: | ---: | ---: |
| 1201 | missing in target | 43.70 | NULL | 1 | NULL |
| 2002 | duplicated in target | 37.40 | 37.40 | 1 | 2 |
| 2500 | value mismatch | 80.00 | 80.01 | 1 | 1 |

Every break is named and typed, which is the standard a finance reconciliation is held to: the job is not done until each break has an explanation.
Collapsing duplicates into a `copies` column before the join keeps the comparison one row per key; joining raw rows would multiply matches and hide the duplicate.
In production, run this only for partitions whose control totals failed.

### Example 4: the key accounting identity

The loader reports that it rejected order 1201 because of an invalid currency, so the missing row is explained; the books still do not balance:

```sql
CREATE TABLE rejects AS SELECT order_id, 'currency not in ISO 4217 list' AS reason FROM source_orders WHERE order_id = 1201;
WITH src AS (SELECT DISTINCT order_id FROM source_orders),
     tgt AS (SELECT order_id, COUNT(*) AS copies FROM target_orders GROUP BY order_id),
     rej AS (SELECT DISTINCT order_id FROM rejects),
     books AS (
       SELECT (SELECT COUNT(*) FROM src) AS source_keys,
              (SELECT COUNT(*) FROM tgt) AS target_keys,
              (SELECT COUNT(*) FROM rej) AS rejected_keys,
              (SELECT COUNT(*) FROM src WHERE order_id NOT IN (SELECT order_id FROM tgt)
                                          AND order_id NOT IN (SELECT order_id FROM rej)) AS unaccounted_keys,
              (SELECT COUNT(*) FROM tgt WHERE order_id NOT IN (SELECT order_id FROM src)) AS invented_keys,
              (SELECT COUNT(*) FROM tgt WHERE copies > 1) AS duplicated_keys)
SELECT *,
       source_keys = target_keys + rejected_keys
         AND unaccounted_keys = 0 AND invented_keys = 0 AND duplicated_keys = 0 AS books_balance
FROM books;
```

| source_keys | target_keys | rejected_keys | unaccounted_keys | invented_keys | duplicated_keys | books_balance |
| ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| 3000 | 2999 | 1 | 0 | 0 | 1 | false |

The identity $3000 = 2999 + 1$ holds and nothing is unaccounted for, but one key is duplicated, so the run cannot be certified.
Key accounting proves presence and uniqueness; it says nothing about values, which is why the amount mismatch on order 2500 still needs the value reconciliation of Examples 1 and 3.

### Example 5: write-audit-publish with an audit log

This Python script (`uv run --with duckdb python wap.py`, duckdb 2.0.1) publishes through a view that consumers read, builds each run as a new versioned table, audits it against the source manifest, and repoints the view only if every audit passes:

```python
import duckdb

con = duckdb.connect()
con.execute("""
CREATE TABLE orders_r1 AS SELECT i AS order_id, CAST(10 + i AS DECIMAL(12, 2)) AS amount FROM range(1, 101) t(i);
CREATE VIEW orders AS SELECT * FROM orders_r1;           -- consumers only ever read this view
CREATE TABLE audit_log(run_id VARCHAR, stage VARCHAR, row_count BIGINT, key_count BIGINT,
                       amount_total DECIMAL(18, 2), outcome VARCHAR);
""")

AUDITS = {
    "row count matches manifest": "SELECT COUNT(*) = {rows} FROM {t}",
    "amount total matches manifest": "SELECT SUM(amount) = {total} FROM {t}",
    "order_id unique": "SELECT COUNT(*) = COUNT(DISTINCT order_id) FROM {t}",
    "no published order disappeared":
        "SELECT COUNT(*) = 0 FROM (SELECT order_id FROM orders EXCEPT SELECT order_id FROM {t})",
}


def log(run_id, stage, table, outcome):
    con.execute(f"""INSERT INTO audit_log SELECT ?, ?, COUNT(*), COUNT(DISTINCT order_id), SUM(amount), ?
                    FROM {table}""", [run_id, stage, outcome])


def run(run_id, extract_sql, manifest):
    staged = f"orders_{run_id}"
    con.execute(f"CREATE TABLE {staged} AS {extract_sql}")           # WRITE: invisible to consumers
    failed = [name for name, q in AUDITS.items()                      # AUDIT: staged data only
              if not con.execute(q.format(t=staged, **manifest)).fetchone()[0]]
    if failed:
        log(run_id, "staged", staged, "blocked: " + "; ".join(failed))
        return
    con.execute("BEGIN TRANSACTION")                                   # PUBLISH: one atomic repoint
    con.execute(f"CREATE OR REPLACE VIEW orders AS SELECT * FROM {staged}")
    log(run_id, "published", "orders", "ok")
    con.execute("COMMIT")


# r2: 20 new orders; source manifest says 120 rows totalling 8460.00
run("r2", "SELECT i AS order_id, CAST(10 + i AS DECIMAL(12, 2)) AS amount FROM range(1, 121) t(i)",
    {"rows": 120, "total": 8460})
# r3: the extract drops orders 1-5 and duplicates order 130; the manifest says 130 rows totalling 9815.00
run("r3", """SELECT i AS order_id, CAST(10 + i AS DECIMAL(12, 2)) AS amount FROM range(6, 131) t(i)
             UNION ALL SELECT 130, 140.00 UNION ALL SELECT 130, 140.00 UNION ALL SELECT 130, 140.00
             UNION ALL SELECT 130, 140.00 UNION ALL SELECT 130, 140.00""",
    {"rows": 130, "total": 9815})

for row in con.execute("SELECT * FROM audit_log ORDER BY run_id").fetchall():
    print(*row, sep=" | ")
print("consumers see:", con.execute("SELECT COUNT(*), SUM(amount) FROM orders").fetchone())
```

Output (identical on two runs):

```text
r2 | published | 120 | 120 | 8460.00 | ok
r3 | staged | 130 | 125 | 10450.00 | blocked: amount total matches manifest; order_id unique; no published order disappeared
consumers see: (120, Decimal('8460.00'))
```

Run r3 is the dangerous case: its row count matches the manifest exactly (125 real rows plus 5 duplicates of order 130), so a count-only audit would have published it.
The amount total, the uniqueness check and the "nothing disappeared" check all fail, the view is never repointed, and consumers keep reading run r2.
The blocked table `orders_r3` stays in place for diagnosis, and the audit log records both runs, which is the evidence trail an incident review needs.
In a warehouse with table formats, the same flow uses a branch and a fast-forward instead of versioned tables and a view.

## Pitfalls

- Reconciling on row counts only, which passes whenever losses and duplicates offset.
- Summing money in floating point, so engines disagree in the last digit and every reconciliation "fails" until people stop looking.
- Computing the source-side control totals in the target system from the loaded data, which proves nothing about the source.
- Using XOR as a table fingerprint and missing duplicated pairs.
- Comparing hash fingerprints across engines whose hash functions or type encodings differ.
- Running a full row-level diff on every load instead of only on partitions whose totals failed.
- Auditing the published table after publication, which is monitoring, not WAP.
- Publishing multi-table products one table at a time, so consumers see mixed versions.
- Treating documented exclusions (filters, rejects) as unexplained differences, or worse, unexplained differences as exclusions.

## Interview questions

> [!question]- dq-wap-count-only | Row counts match between source and target. Why is that not proof the load is correct?
> A lost row and a duplicated row cancel on count, and changed values do not affect count at all.
> Add distinct-key counts and sums of important numeric columns, per partition.
> Key-level accounting proves presence and uniqueness.

> [!question]- dq-wap-funnel | How do you reconcile a billion-row table without diffing every row every day?
> Compare control totals per partition on every load, then fingerprints if needed.
> Run a row-level diff only on partitions whose totals fail.
> Cost stays proportional to the problem.

> [!question]- dq-wap-xor | Why is XOR a poor combiner for an order-independent table checksum?
> XOR of a value with itself is zero, so any row added an even number of extra times vanishes from the fingerprint.
> A sum of hashes in a wide integer changes on duplicates.
> Count alongside the fingerprint as well.

> [!question]- dq-wap-what | What is write-audit-publish, and what problem does it solve?
> Write new data where consumers cannot see it, audit it with blocking checks, and publish with one atomic switch.
> It guarantees a failed batch is never visible, so consumers stay on the last good version.
> The cost is extra latency before publication and storage for two versions.

> [!question]- dq-wap-iceberg | How does Apache Iceberg implement WAP?
> Enable `write.wap.enabled` on the table, create a branch, and set `spark.wap.branch` so writes land on it while `main` is untouched.
> Audit the branch, then publish by fast-forwarding `main` to the branch with the `fast_forward` procedure.
> Consumers reading `main` never see the unaudited snapshot.

> [!question]- dq-wap-multi-table | Why does publishing a multi-table data product need special care?
> Publishing tables one at a time lets consumers see a new fact table joined to old dimensions.
> Publish atomically across tables with a catalog-level branch merge or one transaction that repoints all views.
> Otherwise the product is inconsistent between steps.

> [!question]- dq-wap-prove | How do you prove a pipeline lost and duplicated nothing?
> Show that source keys equal target keys plus rejected keys plus documented exclusions, with no unaccounted source keys, no invented target keys and no duplicated target keys.
> Record the counts per stage in an audit table for every run.
> Reconcile values separately, since key accounting does not check them.

> [!question]- dq-wap-manifest | Why should control totals come from the source rather than be computed after loading?
> Totals computed from loaded data only prove the target agrees with itself.
> A manifest from the source, with expected rows and sums, is independent evidence of what was sent.
> It also catches truncated files that parse cleanly.

## Further reading

- Apache Iceberg, [Branching and Tagging](https://iceberg.apache.org/docs/latest/branching/) - the audit-branch WAP workflow.
- DuckDB, [utility functions](https://duckdb.org/docs/stable/sql/functions/utility) (`hash`) and [aggregate functions](https://duckdb.org/docs/stable/sql/functions/aggregates) (`bit_xor`).
- Ralph Kimball and Joe Caserta, The Data Warehouse ETL Toolkit (Wiley, 2004), chapter 4 - audit dimensions and error event tables.
- [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md) and [Environments and Data Versioning](../15-DataOps-and-Infrastructure/06-Environments-and-Data-Versioning.md) - branches, tags and catalog-level versioning.
- [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) - reconciling large historical loads.

## Related in the library

- [The-Quant-Prep: Regulatory Reporting Pipeline](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/12-Regulatory-Reporting-Pipeline.md) - applied in finance: reconciliation that explains every break and pre-submission ratio checks.
- [The-Quant-Prep: Front-to-Back Architecture](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/01-Front-to-Back-Architecture.md) - applied in finance: front-office and back-office reconciliation.
- [The-Quant-Prep: PnL Platform](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/09-PnL-Platform.md) - applied in finance: valuation breaks between systems.
