# The Data Engineer

A complete curriculum for data engineering, from SQL and data modeling to lakehouse table formats, stream processing, orchestration, data platforms and system design.
It is written as an [Obsidian](https://obsidian.md) vault with learning paths, a curriculum map, live dashboards and spaced-repetition question cards, and every page also reads cleanly on GitHub.

## Start here

- [Home dashboard](00-Start-Here/Home.md) - progress, next topics and quick links (live in Obsidian).
- [How to Use This Vault](00-Start-Here/How-to-Use-This-Vault.md) - setup and the study loop.
- [Learning Paths](00-Start-Here/Learning-Paths.md) - prerequisite-ordered tracks for pipeline, analytics, platform, streaming and ML data engineers.
- [Note Conventions](00-Start-Here/Note-Conventions.md) - how notes are written and verified.

## Curriculum

<!-- de:catalog:start -->
| Section | Notes | Solid | Hours | What it covers |
| :--- | ---: | ---: | ---: | :--- |
| [Foundations](01-Foundations/README.md) | 11 | 11 | 27 | What data engineering is, and the computer-science, systems and distributed-systems ground every later section stands on. |
| [SQL](02-SQL/README.md) | 17 | 17 | 44.5 | SQL from the relational model to the analytical patterns asked in every data-engineering interview, verified on DuckDB. |
| [Database Internals](03-Database-Internals/README.md) | 11 | 11 | 23 | How databases store, index, query and protect data, and how to choose among relational, NoSQL and analytical engines. |
| [Data Modeling](04-Data-Modeling/README.md) | 14 | 14 | 31 | Modeling data for operational systems, warehouses and lakehouses: normalization, Kimball, Data Vault, wide tables and temporal data. |
| [Storage and File Formats](05-Storage-and-File-Formats/README.md) | 14 | 14 | 30.5 | Object storage, columnar formats, compression, partitioning and the open table formats that turn files into tables. |
| [Data Architecture](06-Data-Architecture/README.md) | 13 | 13 | 22 | Warehouses, lakes, lakehouses, mesh, lambda and kappa, and the principles for choosing between them. |
| [Ingestion and Integration](07-Ingestion-and-Integration/README.md) | 11 | 11 | 21 | Getting data in: full and incremental loads, CDC, APIs, files, events, managed connectors, backfills and deduplication. |
| [Batch Processing](08-Batch-Processing/README.md) | 12 | 12 | 27 | Spark internals in depth, plus Hadoop, Trino, DuckDB, Polars and MPP warehouse execution; MapReduce and Spark architecture basics are linked from The-Distinguished-Engineer. |
| [Stream Processing](09-Stream-Processing/README.md) | 13 | 13 | 30.5 | Windows, watermarks, state and exactly-once in practice with Kafka clients, Flink, Spark Structured Streaming and Kafka Streams; Kafka internals and the Dataflow model are linked. |
| [Orchestration](10-Orchestration/README.md) | 8 | 8 | 16.5 | Scheduling and coordinating pipelines with Airflow, Dagster and friends, and the patterns that keep them reliable. |
| [Analytics Engineering](11-Analytics-Engineering/README.md) | 9 | 9 | 17.5 | Transforming warehouse data into trusted models and metrics with dbt, semantic layers and BI. |
| [Cloud Data Platforms](12-Cloud-Data-Platforms/README.md) | 7 | 7 | 18 | The data services of AWS, Google Cloud and Azure, deep dives on Snowflake, Databricks and Redshift, and warehouse cost control; general cloud and BigQuery internals are linked. |
| [Data Quality and Observability](13-Data-Quality-and-Observability/README.md) | 9 | 9 | 17 | Making data trustworthy: quality dimensions, testing, contracts, observability, lineage, SLOs and reconciliation. |
| [Governance and Security](14-Governance-and-Security/README.md) | 7 | 7 | 11.5 | Ownership, catalogs, access control, PII protection, privacy regulation, retention and master data; encryption and audit logging are linked. |
| [DataOps and Infrastructure](15-DataOps-and-Infrastructure/README.md) | 7 | 7 | 14 | Engineering practice for data: DataOps, CI/CD, testing, monitoring, environments and data workloads on Kubernetes; IaC and containers are linked. |
| [ML and AI Data Engineering](16-ML-and-AI-Data-Engineering/README.md) | 4 | 4 | 7.5 | Training data, LLM data pipelines, unstructured data and AI-assisted data work; feature stores, MLOps, vector search and RAG are linked. |
| [Data System Design](17-System-Design/README.md) | 12 | 12 | 26.5 | A framework for data system design interviews and real reviews, with fully worked case studies. |
| [Interview Prep](18-Interview-Prep/README.md) | 9 | 9 | 28 | How data-engineering interviews work and graded practice for every round. |
| [Resources](19-Resources/README.md) | 10 | 10 | 31 | Glossary, cheat sheets, numbers, papers, books and hands-on project specs. |

188 topics, 188 solid, 10 references.
<!-- de:catalog:end -->

## What every topic note contains

- A TL;DR you should be able to say from memory, and explicit learning objectives.
- Core concepts that explain why a mechanism exists and what it costs, with Mermaid diagrams.
- Worked examples whose output comes from actually running them; SQL runs as-is on DuckDB.
- The pitfalls practitioners hit, interview question cards, and primary sources.

## The library

This vault is one of four sibling repositories, and each topic lives in exactly one of them; the others are linked, never copied.

| Repository | Owns |
| :--- | :--- |
| The Data Engineer (this one) | Everything specific to building and running data systems. |
| [The-Distinguished-Engineer](https://github.com/shreejitverma/The-Distinguished-Engineer) | CS foundations, general system design, cloud and Kubernetes, toolchains, security, performance and leadership. |
| [The-Data-Scientist](https://github.com/shreejitverma/The-Data-Scientist) | Data wrangling and analysis in pandas and Polars, statistics, experimentation, machine learning, forecasting and product analytics. |
| [The-Quant-Prep](https://github.com/shreejitverma/The-Quant-Prep) | Quantitative finance and quant development. |

## Using it in Obsidian

```sh
git clone https://github.com/shreejitverma/The-Data-Engineer.git
cd The-Data-Engineer
python3 tools/obsidian/bootstrap.py   # pinned, hash-verified plugins and theme
```

Then open the folder as a vault; details are in [tools/obsidian/README.md](tools/obsidian/README.md).

## Contributing and checks

```sh
python3 tools/vault.py check --strict-siblings   # conventions, links, cards, generated indexes
python3 tools/vault.py index                     # regenerate tables, learning paths and the canvas
python3 -m unittest discover -s tools/tests -t .
uv run ruff check . && uv run ruff format --check .   # ruff pinned in pyproject.toml, same as CI
```

The original DataCamp SQL course exercises live in [90-Archive/DataCamp-SQL](90-Archive/DataCamp-SQL) and serve as drills for the SQL section.

## License

See [LICENSE](LICENSE).
