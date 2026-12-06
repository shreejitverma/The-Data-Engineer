---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 20
aliases: [Data engineering projects, Portfolio project ladder]
sources: [NYC TLC Trip Record Data https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page, GH Archive https://www.gharchive.org/, Wikimedia EventStreams https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service, Open-Meteo API documentation https://open-meteo.com/en/docs, MovieLens datasets https://grouplens.org/datasets/movielens/, DuckDB TPC-H extension https://duckdb.org/docs/stable/core_extensions/tpch, Debezium tutorial https://debezium.io/documentation/reference/stable/tutorial.html, OpenLineage documentation https://openlineage.io/docs/, Dataset endpoints checked 2026-12-06]
---

# Hands-On Projects

## TL;DR

- Twelve project specs, ordered as a ladder from a local batch pipeline to a streaming and platform capstone, each with a goal, dataset, required features, acceptance criteria and stretch goals.
- Every project is graded on production concerns, not tool count: declared grain, idempotent reruns, tests, data-quality checks, a backfill procedure and an honest README.
- The first five projects run on a laptop with DuckDB, Python and dbt; later rungs add Spark, Kafka, Flink, CDC and infrastructure, still runnable locally with containers.
- Pick by track: analytics engineers prioritize projects 1, 3, 4 and 9; pipeline engineers 1 to 5 and 7; platform engineers 5, 6, 10 and 12; streaming engineers 7, 8 and 12; ML data engineers 1, 4 and 11.
- The est_hours on this note covers planning and reading the specs; the projects themselves take roughly 8 to 30 hours each, listed per project.

## How to use this ladder

Each acceptance criterion is a check that you can demonstrate in a terminal or a test run, so a reviewer, or you a month later, can verify the project in minutes.
Write a README per project that states the grain of every table, the run and test commands, the data issues you found and the trade-offs you made, following [Take Home Assignments and Portfolio Projects](../18-Interview-Prep/09-Take-Home-Assignments-and-Portfolio-Projects.md).
Commit early and keep the project rerunnable from a clean clone; a project that only worked once is not evidence.

```mermaid
flowchart TD
    P1[1 Local batch ELT] --> P2[2 API ingestion]
    P1 --> P3[3 Dimensional model with history]
    P3 --> P4[4 Orchestrated pipeline with quality gates]
    P2 --> P4
    P4 --> P5[5 Lakehouse table formats]
    P5 --> P6[6 Spark at scale]
    P5 --> P7[7 CDC to lakehouse]
    P7 --> P8[8 Streaming aggregation]
    P4 --> P9[9 Data quality and lineage]
    P6 --> P10[10 Platform as code]
    P3 --> P11[11 Feature pipeline for ML]
    P8 --> P12[12 Capstone: event analytics platform]
    P10 --> P12
```

## Project summary

| # | Project | Level | Hours | Core skills |
| ---: | :--- | :--- | ---: | :--- |
| 1 | Local batch ELT on taxi trips | core | 8 | Ingestion, Parquet, SQL modeling, tests |
| 2 | Incremental API ingestion | core | 10 | Pagination, rate limits, retries, watermarks, upserts |
| 3 | Dimensional model with history | core | 12 | Star schema, SCD Type 2, dbt tests |
| 4 | Orchestrated pipeline with quality gates | core | 12 | Airflow, backfills, write-audit-publish |
| 5 | Lakehouse table formats | advanced | 12 | Iceberg or Delta, partitioning, compaction, time travel |
| 6 | Spark at scale | advanced | 16 | Shuffles, skew, tuning with measurements |
| 7 | CDC to lakehouse | advanced | 16 | Debezium, Kafka, MERGE, deletes, schema change |
| 8 | Streaming aggregation with late data | advanced | 20 | Event time, watermarks, exactly-once sink |
| 9 | Data quality, contracts and lineage | advanced | 12 | Contracts, anomaly checks, OpenLineage |
| 10 | Data platform as code | senior | 20 | Terraform or Kubernetes, CI/CD, environments |
| 11 | Point-in-time feature pipeline | senior | 16 | Feature tables, leakage prevention, backfills |
| 12 | Capstone: event analytics platform | senior | 30 | End-to-end design, estimates, cost, operations |

## Project 1: local batch ELT on taxi trips

**Goal.**
Turn monthly public trip files into a clean, tested analytical model on a laptop.

**Dataset.**
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page): monthly Parquet files of yellow and green taxi trips plus a zone lookup.

**Build.**
Download three consecutive months, load them raw, stage them with explicit types and UTC timestamps, and build `fct_trip` (one row per trip) and `daily_zone_summary` (one row per day and pickup zone) with DuckDB SQL or dbt-duckdb.

**Acceptance criteria.**

- One command downloads, loads and builds everything from a clean clone; a second run produces identical outputs.
- Every output table has a declared grain and a uniqueness test on its key.
- Invalid trips (negative fares, drop-off before pick-up, zero distance with non-zero fare) are counted and written to a quarantine table, and the README lists the counts.
- Row counts reconcile: raw rows equal staged rows plus quarantined rows.
- The README answers three business questions with numbers reproducible by one command.

**Stretch.**
Add a fourth month incrementally without rebuilding the first three, and show the run is still idempotent.

Concepts: [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md), [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md), [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md).

## Project 2: incremental API ingestion

**Goal.**
Ingest from an HTTP API incrementally, safely and politely.

**Dataset.**
The [Open-Meteo](https://open-meteo.com/en/docs) forecast and historical weather API for a list of cities, or any paginated public API you can use within its terms.

**Build.**
An extractor that pages through results, respects a rate limit, retries transient errors with backoff and jitter, stores raw responses, and upserts typed records keyed by city and timestamp, tracking a high-water mark per city.

**Acceptance criteria.**

- A rerun for the same window writes no duplicates (verified by a uniqueness test).
- Killing the process mid-run and restarting resumes from the stored watermark without gaps (verified by a completeness query over the window).
- Requests never exceed the configured rate (verified by a unit test with an injected clock).
- Transient failures (simulated 429 and 503 responses) are retried; client errors (400) fail fast with a clear message.
- Raw responses are kept so the typed tables can be rebuilt without calling the API again.

**Stretch.**
Backfill one year of history in parallel chunks while staying under the rate limit.

Concepts: [API Extraction Pipelines](../07-Ingestion-and-Integration/05-API-Extraction-Pipelines.md), [Full and Incremental Loads](../07-Ingestion-and-Integration/02-Full-and-Incremental-Loads.md), [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md).

## Project 3: dimensional model with history

**Goal.**
Model a business process as a star schema with slowly changing dimensions.

**Dataset.**
TPC-H generated by DuckDB's [tpch extension](https://duckdb.org/docs/stable/core_extensions/tpch) (`CALL dbgen(sf = 1)`), plus a script you write that applies daily changes to customer segments and part prices.

**Build.**
dbt models for `fct_order_line`, `dim_customer` (SCD Type 2 via snapshots), `dim_part`, `dim_date`, and two metrics defined once in a semantic layer or a metrics model.

**Acceptance criteria.**

- Each model's grain is documented, and dbt tests cover keys, relationships and accepted values.
- After applying three days of changes, `dim_customer` has exactly one current row per customer and no overlapping validity intervals (both checked by tests).
- Revenue by segment for a past month is unchanged after later segment changes (the point-in-time join works).
- The two metrics return the same numbers from every query path that uses them.
- `dbt build` from a clean database completes and passes all tests.

**Stretch.**
Add a bridge table for a many-to-many relationship and a test that its weights sum to one.

Concepts: [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md), [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md), [dbt Incremental Models and Snapshots](../11-Analytics-Engineering/03-dbt-Incremental-Models-and-Snapshots.md).

## Project 4: orchestrated pipeline with quality gates

**Goal.**
Run Projects 1 and 3 on a schedule with retries, backfills and a publish gate.

**Build.**
An Airflow 3 deployment (local `airflow standalone` or Docker Compose) with a daily DAG that extracts, loads, transforms, runs data tests and publishes only if they pass (write-audit-publish), and an asset-triggered downstream DAG.

**Acceptance criteria.**

- `airflow dags test` runs the DAG end to end for a chosen date.
- A backfill of 30 days with `airflow backfill create` completes, and rerunning any single day produces identical outputs.
- A deliberately corrupted input day fails the audit step, and the published table still shows the previous good data.
- Tasks have retries and timeouts set, and a failure triggers a visible alert (a log, email or chat message).
- No business logic lives in the DAG file; tasks call versioned code.

**Stretch.**
Add a freshness SLO and a dashboard of run durations and data delays.

Concepts: [Airflow DAG Authoring](../10-Orchestration/03-Airflow-DAG-Authoring.md), [Scheduling, Backfills and Dependencies](../10-Orchestration/07-Scheduling-Backfills-and-Dependencies.md), [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md), and the [Airflow Cheat Sheet](07-Airflow-Cheat-Sheet.md).

## Project 5: lakehouse table formats

**Goal.**
Understand open table formats by operating one.

**Dataset.**
The trip data from Project 1, at least twelve months.

**Build.**
Write the trips into an Apache Iceberg or Delta Lake table on local object storage (a MinIO container or the local file system) with a catalog, partitioned by pickup date, using Spark or another engine that supports writes for your chosen format.

**Acceptance criteria.**

- Partition pruning is demonstrated: a query for one day reads only that day's files, shown in the engine's plan or scan metrics.
- A schema change (add a column, then rename one) is applied without rewriting data, and old snapshots still read correctly.
- Time travel returns the table as of a snapshot before an update.
- A deliberately fragmented write (many small files) is compacted, with file counts and query times recorded before and after.
- Snapshot expiry removes unreferenced files, and the README explains what that does to time travel.

**Stretch.**
Read the same table from two different engines and compare results and plans.

Concepts: [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md), [Apache Iceberg Deep Dive](../05-Storage-and-File-Formats/10-Apache-Iceberg-Deep-Dive.md), [Delta Lake Deep Dive](../05-Storage-and-File-Formats/11-Delta-Lake-Deep-Dive.md), [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md).

## Project 6: Spark at scale

**Goal.**
Process a dataset too large for comfortable single-node work and tune it with evidence.

**Dataset.**
[GH Archive](https://www.gharchive.org/) hourly GitHub event files for at least one month, or TPC-H at a scale factor of 100 or more.

**Build.**
A PySpark job that parses, deduplicates and aggregates the data (for example events per repository per day and top repositories per language), then a tuning pass.

**Acceptance criteria.**

- The job runs with `spark-submit` from a clean environment with pinned versions.
- At least one skewed key is identified from task metrics, and a fix (broadcast, AQE skew join or salting) reduces the longest task's time, with before-and-after numbers recorded.
- Output files are sized deliberately (no thousands of tiny files), with counts reported.
- Physical plans before and after tuning are saved and explained in the README.
- Results match a sampled check computed independently with DuckDB.

**Stretch.**
Run the job on a managed service and compare cost per run with the local estimate.

Concepts: [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md), [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md), [Spark Memory and Performance Tuning](../08-Batch-Processing/06-Spark-Memory-and-Performance-Tuning.md), and the [Spark Cheat Sheet](05-Spark-Cheat-Sheet.md).

## Project 7: CDC to lakehouse

**Goal.**
Replicate an operational database into the lakehouse with inserts, updates and deletes.

**Build.**
PostgreSQL with a small schema and a load generator, Debezium (see the [Debezium tutorial](https://debezium.io/documentation/reference/stable/tutorial.html)) publishing changes to Kafka, and a job that applies them with `MERGE` into a lakehouse or DuckDB table, plus an SCD Type 2 history table.

**Acceptance criteria.**

- After the load generator runs, the target matches the source exactly (row counts and a checksum per table).
- Deletes in the source remove or tombstone rows in the target, and the history table records them.
- Replaying the same change events twice leaves the target unchanged.
- A source schema change (adding a column) flows through without manual intervention, or fails loudly with a documented procedure.
- An initial snapshot plus streaming changes produces the same result as a fresh full load.

**Stretch.**
Measure end-to-end lag from source commit to target visibility under load.

Concepts: [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md), [Debezium and Kafka Connect](../07-Ingestion-and-Integration/04-Debezium-and-Kafka-Connect.md), [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md), [Case Study: CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md).

## Project 8: streaming aggregation with late data

**Goal.**
Compute correct event-time aggregates from a live stream.

**Dataset.**
[Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service), a public server-sent-events feed of edits across Wikimedia projects (for example `https://stream.wikimedia.org/v2/stream/recentchange`).

**Build.**
A producer that reads the feed into Kafka keyed by wiki, and a Flink or Spark Structured Streaming job that counts edits per wiki per minute in event time with a watermark, writes results to a sink idempotently, and sends late events to a side output.

**Acceptance criteria.**

- Counts for a closed window match a batch recomputation over the raw events stored in Kafka or the lake.
- Restarting the job from a checkpoint produces no double counts (verified by comparing totals before and after a forced restart).
- Late events beyond the watermark are counted in a side output, not silently dropped.
- Consumer lag and watermark delay are exposed as metrics and stay bounded during a 30-minute run.
- The README states the delivery guarantee end to end and why it holds.

**Stretch.**
Add a session-window aggregation per user and explain its state growth.

Concepts: [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md), [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md), [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md), and the [Kafka Cheat Sheet](06-Kafka-Cheat-Sheet.md).

## Project 9: data quality, contracts and lineage

**Goal.**
Make a pipeline observable and its inputs governed by contracts.

**Build.**
On top of Project 4, define a data contract for one input, validate it in CI and at runtime, add freshness, volume and distribution checks with alerting, and emit lineage events with [OpenLineage](https://openlineage.io/docs/) to a lineage backend.

**Acceptance criteria.**

- A breaking change to the contracted input fails CI before deployment.
- A simulated volume drop of 30% raises an alert within one run.
- The lineage graph shows every table from source to final output, including column-level lineage for at least one model.
- Each alert links to a runbook entry in the repository.
- A data-quality report summarizes test results per run.

**Stretch.**
Add anomaly detection on a business metric and tune it to avoid false alarms over a month of history.

Concepts: [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md), [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md), [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md).

## Project 10: data platform as code

**Goal.**
Provision and deploy a small data platform reproducibly.

**Build.**
Infrastructure as code (Terraform for a cloud account, or Kubernetes manifests or Helm for a local cluster) for object storage, a warehouse or query engine, and the orchestrator; CI that lints, tests and deploys pipeline code to separate development and production environments.

**Acceptance criteria.**

- The platform is created from scratch with one command and destroyed with another.
- A pull request runs unit and data tests against a development environment with isolated data.
- Secrets come from a secret store or environment, never from the repository.
- Promotion to production is an automated pipeline step, and a rollback procedure is documented and tested once.
- Monthly cost is estimated in the README from current published prices, with the date.

**Stretch.**
Add per-team access control with row- or column-level security on one table.

Concepts: [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md), [Kubernetes for Data Engineers](../15-DataOps-and-Infrastructure/03-Kubernetes-for-Data-Engineers.md), [Environments and Data Versioning](../15-DataOps-and-Infrastructure/06-Environments-and-Data-Versioning.md), [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md).

## Project 11: point-in-time feature pipeline

**Goal.**
Build training data for a model without leaking the future.

**Dataset.**
[MovieLens](https://grouplens.org/datasets/movielens/) ratings with timestamps.

**Build.**
Feature tables for users and movies computed as of any timestamp (for example a user's rating count and mean over the trailing 30 days), a point-in-time join that builds a training set from labelled events, and an online lookup path that serves the latest feature values.

**Acceptance criteria.**

- A leakage test proves that no feature value used for a training row was computed from events after that row's timestamp.
- Rebuilding the training set for a past cut-off date reproduces the same rows and values.
- Online and offline feature values agree for a sample of keys at the same timestamp.
- Feature backfills for a new feature run over the full history without touching existing features.
- The README explains the time semantics of every feature.

**Stretch.**
Add a streaming update path for one feature and measure its freshness.

Concepts: [Data Engineering for Machine Learning](../16-ML-and-AI-Data-Engineering/01-Data-Engineering-for-Machine-Learning.md), [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md), [Case Study: Recommendation Feature Pipeline](../17-System-Design/11-Case-Study-Recommendation-Feature-Pipeline.md).

## Project 12: capstone, an event analytics platform

**Goal.**
Design, estimate, build and operate a small but complete analytics platform, as a staff-level portfolio piece.

**Build.**
Event collection from a simulated app (with a load generator producing late, duplicate and malformed events), streaming ingestion to Kafka, a real-time aggregate (Project 8), a lakehouse system of record (Project 5), a modeled analytics layer (Project 3), orchestration and quality gates (Projects 4 and 9), and infrastructure as code (Project 10).

**Acceptance criteria.**

- A design document with requirements, estimates, a data-flow diagram, trade-offs and failure modes, following [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md).
- Real-time and batch numbers for the same day reconcile within a stated tolerance, and the reconciliation runs automatically.
- A 90-day backfill runs while the live path keeps meeting its freshness target.
- A user deletion request removes that user from raw, derived and serving data, verified by a test.
- An operations runbook covers the top five failure modes, and one game day (an injected failure) is documented with its outcome.

**Stretch.**
Present the design in a mock design interview and record what the interviewer challenged.

Concepts: [Case Study: Clickstream Analytics Platform](../17-System-Design/03-Case-Study-Clickstream-Analytics-Platform.md), [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md), [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md).

## Related in the library

- [The-Distinguished-Engineer: Multi-Gigabyte Pipeline project](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/26-Projects/Project-Multi-Gigabyte-Pipeline.md) - a shell-based large-file pipeline project, a good warm-up before Project 1.
- [The-Data-Scientist: Projects and Case Studies](https://github.com/shreejitverma/The-Data-Scientist/blob/main/19-Projects-and-Case-Studies/README.md) - churn, A/B-test and demand-forecasting case studies that can consume the datasets these projects produce.
