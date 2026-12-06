---
type: concept
track: [platform, pipelines]
tier: advanced
status: solid
prereqs: [ci-cd-for-data-pipelines]
est_hours: 2
aliases: [Data environments, Zero-copy clone, Table branching, Git for data, Test data management]
sources: [Snowflake documentation - Cloning considerations https://docs.snowflake.com/en/user-guide/object-clone, Databricks documentation - Clone a table on Databricks https://docs.databricks.com/aws/en/delta/clone, Google Cloud documentation - Introduction to table clones https://cloud.google.com/bigquery/docs/table-clones-intro, Apache Iceberg documentation - Branching and tagging https://iceberg.apache.org/docs/latest/branching/, Apache Iceberg documentation - Spark procedures fast_forward and expire_snapshots https://iceberg.apache.org/docs/latest/spark-procedures/, PyIceberg documentation https://py.iceberg.apache.org, Project Nessie documentation https://projectnessie.org, lakeFS documentation https://docs.lakefs.io, Examples executed with PyIceberg 0.12.0 and DuckDB v2.0.1]
---

# Environments and Data Versioning

## TL;DR

- Data environments are hard because code is cheap to copy and production data is not; the options are reading production in place, cloning it without copying (zero-copy clones), branching it (table or catalog branches), or replacing it with sampled or synthetic data.
- Zero-copy clones (Snowflake `CLONE`, BigQuery table clones, Databricks shallow clones) give a writable copy in seconds that shares storage until it diverges; their costs are divergence storage, dependence on the source's file retention, and inherited sensitivity.
- Branches and tags version data the way git versions code: Iceberg branches and tags work per table, Nessie branches a whole catalog with multi-table commits, and lakeFS branches an object-store repository for any format.
- Tags pin the exact data behind a report or a trained model; branches isolate a backfill or experiment until it is audited and published.
- Test data should be small, deterministic and referentially consistent: sample parent keys by a stable hash and take all their children, and mask or synthesize anything sensitive.

## Learning objectives

- Design development, CI, staging and production environments for data, including isolation and access to production data.
- Use zero-copy clones and table branches, and explain their costs and failure modes.
- Version data with Iceberg branches and tags, Nessie and lakeFS, and choose between them.
- Manage test data with deterministic, referentially consistent sampling and masking.

## Core concepts

### Why environments are the hard part of data CI/CD

Application environments differ mainly in configuration: the same image runs everywhere against different, small databases.
Data pipelines need production-like data to be tested meaningfully, and that data is large, sensitive and constantly changing.
Each environment strategy trades fidelity against cost, speed and risk:

| Strategy | Fidelity | Cost and speed | Main risk |
| :--- | :--- | :--- | :--- |
| Read production, write to an isolated schema (dbt `--defer`) | High for inputs | Cheap; nothing copied | Needs production read access; mixes environments |
| Zero-copy clone of production | High | Seconds; pay for divergence | Sensitive data copied into a less controlled place |
| Table or catalog branch | High | Seconds; pay for new files | Branch sprawl; publishing rules must be enforced |
| Sampled subset | Medium | Cheap and fast | Missing edge cases; broken referential integrity if sampled naively |
| Synthetic data | Low to medium | Cheap; no PII | Does not contain the surprises real data does |
| Full physical copy | High | Slow and expensive | Stale immediately; doubles storage |

Most platforms combine them: synthetic and sampled data for unit and integration tests, deferral or clones for CI builds, clones or branches for staging and backfills.
CI mechanics are in [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md).

### Designing the environments

```mermaid
flowchart TB
    subgraph PROD[Production account or project]
        RAW[(Raw)] --> CUR[(Curated)]
        CUR --> MARTS[(Marts)]
    end
    subgraph STG[Staging]
        SCLONE[(Nightly zero-copy clone of prod)]
    end
    subgraph CI[CI per pull request]
        CISCH[(Ephemeral schema or branch)]
    end
    subgraph DEV[Development]
        DEVSCH[(Per-developer schema)]
    end
    MARTS -.->|read via defer| CISCH
    MARTS -.->|clone| SCLONE
    CUR -.->|masked sample| DEVSCH
    CISCH -->|merge and deploy| PROD
```

The design decisions are:

- **Isolation boundary.**
  Separate cloud accounts or projects per environment give the strongest blast-radius and permission isolation; separate schemas or databases in one account are cheaper and make cloning and deferral easy.
  A common compromise is a separate production account with a staging clone inside it, and development in another account with masked data.
- **Who may read production data from where.**
  Deferral and clones put production data in reach of CI and developers, so decide explicitly whether that includes PII, and apply masking policies that follow the data; see [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md).
- **Ephemerality.**
  CI environments are created per pull request and dropped on merge; developer schemas are dropped after inactivity.
  Anything without an owner and an expiry becomes cost and risk.
- **Configuration, not code, differs.**
  Environment names, schemas, warehouses and credentials are injected; pipeline logic is identical across environments.
  Configuration precedence and runtime secrets are covered in [Configuration Precedence](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/13-Robust-Scripting/Configuration-Precedence.md) and [Pydantic Settings, Environment, Secret Files and Source Priority](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/09-Pydantic-v2-Internals-and-Validation/Pydantic-Settings-Environment-Secret-Files-and-Source-Priority.md).

### Zero-copy clones

A zero-copy clone creates a new table, schema or database whose metadata points at the source's existing data files.
Creating it copies no data, so it takes seconds regardless of size, and the clone is writable: writes create new files that only the clone references.

- **Snowflake** clones databases, schemas and tables with `CREATE ... CLONE`, optionally at a point in time with `AT` or `BEFORE`.
  A clone shares the source's storage when created, and data written to either side afterwards is stored separately.
  Per Snowflake's documentation, child objects in a cloned database or schema inherit their privileges, but the cloned container itself does not, and individual masking and row access policies cannot be cloned on their own (cloning a schema clones the policies in it).
- **BigQuery** table clones are writable copies billed only for data that differs from the base table.
- **Databricks** offers `SHALLOW CLONE` (metadata only, referencing the source's files) and `DEEP CLONE` (copies data).
  Databricks documents that a shallow clone of a Hive-metastore table breaks with `FileNotFoundException` if `VACUUM` on the source deletes files the clone still references.
  A shallow clone is therefore an environment for days, not an archive.

Clones answer "give me production now, writable, cheaply".
They do not track lineage between the clone and the source, cannot be merged back, and silently diverge, so treat them as disposable.
Snowflake specifics are in [Snowflake Deep Dive](../12-Cloud-Data-Platforms/04-Snowflake-Deep-Dive.md) and Databricks in [Databricks Deep Dive](../12-Cloud-Data-Platforms/05-Databricks-Deep-Dive.md).

### Branches and tags: version control for data

Branches add what clones lack: named references with a commit history, and a way to publish changes back.

**Iceberg branches and tags** are named references to snapshots of one table.
A branch is a mutable reference that writes can advance independently of `main`; a tag is an immutable reference to one snapshot, optionally with its own retention.
Typical uses are a tag for the snapshot a quarter-end report or a model was built from, and a branch for an isolated backfill or a write-audit-publish run.
Publishing a branch means moving `main` to the branch's snapshot; Iceberg's Spark `fast_forward` procedure does this only when `main` is an ancestor of the branch head, so concurrent commits to `main` are never silently discarded.
Branches are per table, so a change spanning ten tables is ten independent publishes with no atomicity across them.
Table internals are in [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md); the write-audit-publish pattern itself is owned by [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md).

**Project Nessie** moves branching up to the catalog.
A Nessie branch is a version of the whole catalog, so a job can commit changes to many Iceberg tables on a branch and merge them to `main` in one atomic multi-table commit.
That gives cross-table consistency (facts and dimensions published together) at the cost of running Nessie as the catalog, which constrains engine and catalog choices; see [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md).

**lakeFS** versions an object-store repository below any table format.
Branches are zero-copy metadata operations over objects, commits record the state of every object under the repository, and merges publish a branch to `main`; hooks such as pre-merge run validations that can block a merge.
Because it works at the object level, it covers Parquet directories, images, model files and any table format alike, at the cost of routing every reader and writer through lakeFS's S3-compatible endpoint or API.

| | Iceberg branches and tags | Nessie | lakeFS |
| :--- | :--- | :--- | :--- |
| Scope | One table | All tables in the catalog | Objects under a repository path |
| Formats | Iceberg | Iceberg (catalog-level) | Any files and table formats |
| Multi-table atomic publish | No | Yes | Yes, per repository merge |
| Integration point | Table metadata; no extra service | Catalog service | Object-store gateway or API |
| Best for | Per-table WAP, report and model tags | Consistent multi-table publishes on Iceberg | Mixed data lakes, unstructured data, ML datasets |

### Versioning for reproducibility

Reproducibility asks "what exactly did this report or model read?"
The answer must be a set of immutable references: Iceberg snapshot ids or tags, Delta versions, lakeFS commit ids, plus the code commit.
Record them in the run's metadata and, for anything that must be reproducible later, create a tag whose retention outlives routine snapshot expiry; Iceberg's `expire_snapshots` procedure removes snapshots older than five days by default, and untagged history goes with them.
The ML side of this requirement is in [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md).

### Test data management

Tests and development environments need data that is small, realistic enough, deterministic and safe.

- **Sampling must preserve referential integrity.**
  Sampling each table independently produces orders whose customers are not in the sample, which breaks joins and makes tests fail for the wrong reasons.
  Sample the parent entity, then take all children of sampled parents.
- **Sampling must be stable.**
  A hash of the key decides membership, so the same entities are in the sample every rebuild and an entity in the sample stays there as data grows; `random()` or engine sample clauses reshuffle on every rebuild.
- **Sampling must be safe.**
  A sample of production is still production data; mask or tokenize direct identifiers consistently across tables so joins still work.
- **Edge cases are added on purpose.**
  Samples rarely contain the rare cases that break pipelines, so keep a small, hand-curated set of edge-case records (NULL keys, extreme values, late events, Unicode) and union it into every test dataset.
- **Synthetic data** is useful where sensitivity forbids any production sample, but it reflects the generator's assumptions; it complements samples rather than replacing them.

## Worked examples

### Example 1: Iceberg branches and tags with PyIceberg

The script uses PyIceberg 0.12.0 with a local SQLite catalog and file warehouse (`uv run --no-project --python 3.12 --with "pyiceberg[sql-sqlite,pyarrow]" python iceberg_branches.py`).
It tags the state a report was built from, runs a backfill on a branch, rejects the branch after an audit, redoes it on a new branch, and publishes.

```python
catalog = SqlCatalog("local", uri=f"sqlite:///{wh}/catalog.db", warehouse=f"file://{wh}")
catalog.create_namespace("sales")
schema = pa.schema([("order_id", pa.int64()), ("day", pa.string()), ("amount", pa.float64())])
orders = catalog.create_table("sales.orders", schema=schema)
orders.append(pa.table({"order_id": [1, 2, 3], "day": ["2026-03-01"] * 3, "amount": [10.0, 15.5, 20.0]}, schema=schema))

# tag the state a model was trained or a report was published from
orders.manage_snapshots().create_tag(orders.current_snapshot().snapshot_id, "report-2026-03-01").commit()

# isolate a backfill on a branch: main readers see nothing until it is published
orders.manage_snapshots().create_branch(orders.current_snapshot().snapshot_id, "backfill-0302").commit()
orders.append(pa.table({"order_id": [4, 5], "day": ["2026-03-02"] * 2, "amount": [30.0, -5.0]}, schema=schema),
              branch="backfill-0302")

# audit the branch
branch_rows = orders.scan(snapshot_id=orders.snapshot_by_name("backfill-0302").snapshot_id).to_arrow()
bad = branch_rows.filter(pc.less(branch_rows["amount"], 0))

# fix on a fresh branch, then publish by moving main to the audited snapshot
orders.manage_snapshots().remove_branch("backfill-0302").commit()
orders.manage_snapshots().create_branch(orders.current_snapshot().snapshot_id, "backfill-0302-v2").commit()
orders.append(pa.table({"order_id": [4, 5], "day": ["2026-03-02"] * 2, "amount": [30.0, 5.0]}, schema=schema),
              branch="backfill-0302-v2")
fixed = orders.snapshot_by_name("backfill-0302-v2").snapshot_id
orders.manage_snapshots().set_current_snapshot(snapshot_id=fixed).commit()
```

Output (identical on two runs):

```text
main               rows=3 total=45.5
backfill-0302      rows=5 total=70.5
audit: 1 row(s) with negative amount -> REJECT
main               rows=5 total=80.5
report-2026-03-01  rows=3 total=45.5
main is the audited branch snapshot: True
refs: ['backfill-0302-v2', 'main', 'report-2026-03-01']
```

While the bad backfill sat on its branch, readers of `main` saw the original three rows; the rejected branch was dropped without `main` ever containing the negative amount.
After publishing, `main` is exactly the audited snapshot, with no rewrite of data files: publishing is a metadata change.
The tag still returns the three rows and 45.5 total the report was built from, which is what makes that report reproducible after later writes.
`set_current_snapshot` is safe here only because nothing else committed to `main` between branching and publishing; in Spark, `fast_forward` enforces that condition instead of assuming it.

### Example 2: referentially consistent, stable sampling

Run in the `duckdb` CLI (v2.0.1) on a synthetic production of 10,000 customers and 60,000 orders.

```sql
-- naive: sample each table independently
CREATE TABLE naive_customers AS SELECT * FROM customers USING SAMPLE 10 PERCENT (bernoulli, 42);
CREATE TABLE naive_orders AS SELECT * FROM orders USING SAMPLE 10 PERCENT (bernoulli, 42);

-- referentially consistent: sample the parent key by a stable hash, then take every child of a sampled parent
CREATE TABLE ref_customers AS SELECT * FROM customers WHERE md5_number(customer_id::VARCHAR) % 100 < 10;
CREATE TABLE ref_orders AS SELECT o.* FROM orders o SEMI JOIN ref_customers c USING (customer_id);

SELECT 'naive' AS method,
       (SELECT count(*) FROM naive_customers) AS customers,
       (SELECT count(*) FROM naive_orders) AS orders,
       (SELECT count(*) FROM naive_orders o ANTI JOIN naive_customers c USING (customer_id)) AS orphan_orders
UNION ALL
SELECT 'hash on parent key',
       (SELECT count(*) FROM ref_customers),
       (SELECT count(*) FROM ref_orders),
       (SELECT count(*) FROM ref_orders o ANTI JOIN ref_customers c USING (customer_id))
ORDER BY method;
```

| method | customers | orders | orphan_orders |
| :--- | ---: | ---: | ---: |
| hash on parent key | 991 | 5946 | 0 |
| naive | 1051 | 6054 | 5437 |

Both samples are about 10% of each table, but 5,437 of the naive sample's 6,054 orders (90%) belong to customers who are not in the customer sample, so any join-based test runs on a tenth of the data it appears to have.
Sampling the parent key and following the foreign key produces zero orphans.
With more levels (customers, orders, order lines, payments), keep following foreign keys downward from the sampled root entity.

Hash membership is also stable as production grows:

```sql
CREATE TABLE customers AS SELECT c AS customer_id FROM range(10000) t(c);
CREATE TABLE s1 AS SELECT customer_id FROM customers WHERE md5_number(customer_id::VARCHAR) % 100 < 10;
INSERT INTO customers SELECT c FROM range(10000, 12000) t(c);   -- production grows
CREATE TABLE s2 AS SELECT customer_id FROM customers WHERE md5_number(customer_id::VARCHAR) % 100 < 10;
SELECT (SELECT count(*) FROM s1) AS sample_before,
       (SELECT count(*) FROM s2) AS sample_after,
       (SELECT count(*) FROM s1 SEMI JOIN s2 USING (customer_id)) AS kept_from_before;
```

| sample_before | sample_after | kept_from_before |
| ---: | ---: | ---: |
| 991 | 1200 | 991 |

Every customer sampled before is still sampled after, and new customers join at the same 10% rate (209 of 2,000 here).
Tests and developer environments built from this sample keep referring to the same entities across rebuilds, so a fixture that names customer 1234 keeps working.

### Example 3: clones and branches on warehouse platforms (illustrative)

These statements were not run here; they are the documented forms.

```sql
-- Snowflake: a staging database as a zero-copy clone of production, as of one hour ago
CREATE OR REPLACE DATABASE analytics_staging CLONE analytics AT (OFFSET => -3600);

-- BigQuery: a writable table clone billed only for divergent data
CREATE TABLE sandbox.orders_clone CLONE prod.orders;

-- Databricks Delta: metadata-only copy for a short-lived test environment
CREATE TABLE dev.orders SHALLOW CLONE prod.orders VERSION AS OF 120;

-- Iceberg with Spark: branch, write to it, then publish only if main has not moved
ALTER TABLE prod.sales.orders CREATE BRANCH backfill_0302;
-- writes target the branch with the identifier prod.sales.orders.branch_backfill_0302
CALL prod.system.fast_forward('sales.orders', 'main', 'backfill_0302');
```

The clone statements produce disposable copies that diverge from production from the moment they are created.
The Iceberg sequence keeps one table with two references, and `fast_forward` fails rather than discarding commits if `main` moved in the meantime.

## Pitfalls

- Giving developers unmasked production clones because cloning is easy, so PII spreads into the least controlled environment.
- Keeping shallow clones or branches for weeks while the source's `VACUUM` or snapshot expiry removes the files they reference.
- Letting clones and branches accumulate without owners or expiry, so storage and confusion grow.
- Publishing an Iceberg branch by setting `main` to its snapshot after other writers committed to `main`, which drops their commits.
- Assuming per-table branches give multi-table atomicity; facts and dimensions published separately can be read in an inconsistent state.
- Reproducing a report from an untagged snapshot id that routine expiry has since removed.
- Sampling tables independently, which breaks referential integrity and makes join tests meaningless.
- Using `random()` or engine sampling without a seed for test data, so fixtures change on every rebuild.
- Relying only on samples or synthetic data, which lack the rare cases that break production.
- Letting environment differences creep into pipeline code instead of configuration.

## Interview questions

> [!question]- ops-envs-zero-copy | What does a zero-copy clone actually copy, and what does it cost?
> Only metadata pointing at the source's existing data files, so creation is fast regardless of size.
> You pay for data written after cloning, and some clones depend on the source keeping its files.

> [!question]- ops-envs-shallow-clone-risk | Why can a Databricks shallow clone suddenly fail to read?
> It references the source table's data files, and `VACUUM` on the source can delete files the clone still uses.
> Treat shallow clones as short-lived environments, or use a deep clone.

> [!question]- ops-envs-branch-vs-clone | How does a table branch differ from a clone?
> A branch is a named reference inside the same table with history and a way to publish back to `main`.
> A clone is a separate object that diverges and cannot be merged back.

> [!question]- ops-envs-iceberg-nessie-lakefs | When would you choose Nessie or lakeFS over Iceberg table branches?
> Nessie when several Iceberg tables must be published atomically together; lakeFS when the data spans formats and files such as Parquet, images or models.
> Plain Iceberg branches suffice for single-table isolation and tags.

> [!question]- ops-envs-fast-forward | Why should publishing an Iceberg branch use fast-forward semantics?
> If `main` received commits after the branch was created, pointing `main` at the branch head discards them.
> Fast-forward succeeds only when `main` is an ancestor of the branch head.

> [!question]- ops-envs-tags | How do tags make a report or model reproducible?
> A tag is an immutable named reference to one snapshot, with retention that can outlive routine snapshot expiry.
> Recording the tag and code commit lets anyone read exactly the data used.

> [!question]- ops-envs-sampling-ri | How do you sample related tables for a test environment without creating orphans?
> Sample the root entity by a stable hash of its key, then take all children through the foreign keys.
> Independent per-table sampling leaves most child rows without their parents.

> [!question]- ops-envs-stable-sampling | Why sample by a hash of the key rather than at random?
> Membership is deterministic, so rebuilds produce the same sample and existing members stay as data grows.
> Fixtures and tests can then refer to specific entities reliably.

> [!question]- ops-envs-pii | What is the main governance risk of cheap clones and branches?
> They copy production data, including PII, into environments with weaker access controls.
> Masking and access policies must follow the data into every environment.

## Further reading

- Snowflake documentation, [Cloning considerations](https://docs.snowflake.com/en/user-guide/object-clone).
- Google Cloud documentation, [Introduction to table clones](https://cloud.google.com/bigquery/docs/table-clones-intro).
- Databricks documentation, [Clone a table](https://docs.databricks.com/aws/en/delta/clone).
- Apache Iceberg documentation, [Branching and tagging](https://iceberg.apache.org/docs/latest/branching/) and [Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/).
- [PyIceberg documentation](https://py.iceberg.apache.org).
- [Project Nessie](https://projectnessie.org) and [lakeFS](https://docs.lakefs.io) documentation.
- [Testing Data Pipeline Code](04-Testing-Data-Pipeline-Code.md) - how the test data is used.

## Related in the library

- [ML Production and Monitoring](https://github.com/shreejitverma/The-Quant-Prep/blob/main/10-Machine-Learning-for-Finance/10-ML-Production-and-Monitoring.md) - versioning data, code, configuration and model artifacts for reproducibility, applied in finance.
- [Configuration Precedence](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/13-Robust-Scripting/Configuration-Precedence.md) - layering environment-specific configuration.
- [The-Data-Scientist: Reproducible Data Science Projects](https://github.com/shreejitverma/The-Data-Scientist/blob/main/01-Foundations-and-Workflow/05-Reproducible-Data-Science-Projects.md) - pinning code, data, environment and seeds for a single analysis project.
