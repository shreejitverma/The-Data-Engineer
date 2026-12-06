---
type: playbook
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-engineering-interview-guide]
est_hours: 2
aliases: [Data engineering take-home, Portfolio projects for data engineers]
sources: [Reis and Housley - Fundamentals of Data Engineering ch. 2 and ch. 8, Beauchemin - Functional Data Engineering (2018) https://maximebeauchemin.medium.com/functional-data-engineering-a-modern-paradigm-for-batch-data-processing-2327ec32c42a, pytest documentation https://docs.pytest.org/, DuckDB documentation https://duckdb.org/docs/stable/]
---

# Take Home Assignments and Portfolio Projects

## TL;DR

- A take-home is graded less on how much you build than on judgment: a scoped, correct, tested, documented pipeline beats an ambitious one that half works.
- Spend the time in roughly this ratio: 10% clarifying and planning, 50% building the core path, 20% tests and data checks, 20% README and write-up.
- Make the pipeline rerunnable: idempotent loads, deterministic outputs, one command to run, pinned dependencies, and no secrets in the repository.
- The README is the product the reviewer reads first: how to run it, design decisions with trade-offs, data issues found, what you would do with more time.
- Portfolio projects earn credibility the same way: a real dataset, an end-to-end flow, tests and data-quality checks, a backfill story and an honest write-up; [Hands-On Projects](../19-Resources/10-Hands-On-Projects.md) gives a graded ladder of specs.

## Learning objectives

- Approach take-home assignments with explicit scope control and a time budget.
- Build portfolio projects that demonstrate production skills rather than tool tours.
- Document and present a project so a reviewer can run it and follow the decisions.
- Avoid the common take-home mistakes that cost offers.

## Core concepts

### What reviewers grade

The general take-home loop for research roles (data checks, baselines, write-up) is covered in The Quant Prep's take-home note, linked at the end.
Data-engineering take-homes are pipeline-shaped instead: ingest some files or an API, model and transform the data, produce tables or answers, and show that it is correct and repeatable.

| Dimension | What a reviewer checks | Strong signal |
| :--- | :--- | :--- |
| Correctness | Do the outputs answer the questions, including edge cases? | Tests and reconciliations prove the numbers. |
| Data handling | Bad rows, duplicates, nulls, time zones, late records | Issues found are listed in the README with the handling chosen. |
| Design | Layers, grain, keys, idempotency | Raw, staged and final layers with declared grain; reruns produce the same result. |
| Code quality | Structure, naming, typing, small functions | Reads like production code, not a notebook dump. |
| Reproducibility | Can it run on the reviewer's machine? | One documented command, pinned dependencies, sample data included or fetched. |
| Communication | README and the follow-up call | Decisions, trade-offs, limitations and next steps are explicit. |

### Scope control

```mermaid
flowchart LR
    A[Read the prompt twice] --> B[List required outputs]
    B --> C[Ask or state assumptions]
    C --> D[Thin end-to-end slice first]
    D --> E[Tests and data checks]
    E --> F[README and write-up]
    F --> G{Time left?}
    G -- yes --> H[One extension that shows judgment]
    G -- no --> I[Submit and list extensions as next steps]
```

Build a thin slice that goes from input to final output before polishing any stage.
A complete simple pipeline is gradable; a sophisticated ingestion layer with no outputs is not.
When the prompt is ambiguous, email one round of questions if allowed, otherwise write the assumption in the README and move on.
If the prompt suggests a time limit, respect it and say how long you spent; exceeding it heavily signals poor prioritization rather than dedication.

### Technology choices for take-homes

Prefer the smallest stack that answers the prompt.
DuckDB or Polars on local files, plain Python with `pytest`, and SQL models in files are enough for nearly every take-home, run on any laptop and keep the reviewer's setup time near zero; see [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md).
Use Spark, Kafka, Airflow or a cloud warehouse only when the prompt asks for them, and then provide a container or script so the reviewer can run them.
If you would choose a heavier stack in production, say so in the README with the reason, which shows the judgment without the setup cost.

### The repository a reviewer expects

```text
take-home/
  README.md            how to run, decisions, data issues, limitations, next steps
  pyproject.toml       pinned dependencies (or requirements.txt with versions)
  Makefile             make run, make test (or a documented single command)
  data/raw/            input files or a script that downloads them
  src/pipeline/        extract.py, transform.py, load.py, small pure functions
  sql/                 staging and final models, one file per table
  tests/               unit tests for transforms, data tests for outputs
  output/              generated tables or answers (gitignored if large)
```

The layering mirrors a real platform at small scale; [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md) explains raw, cleaned and curated layers, and [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md) the testing split.

### Correctness habits that reviewers notice

- Loads are idempotent: rerunning writes the same output, by overwriting a partition or merging on a key, never by appending blindly; see [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md).
- Every output table has a declared grain and a uniqueness test on its key.
- Row counts are reconciled between stages, and rows dropped as invalid are counted and kept in a quarantine output.
- Time zones are explicit, and timestamps are stored in UTC.
- Randomness, current time and file ordering are controlled, so two runs produce byte-identical results.

## Worked examples

### Example 1: a six-hour plan for a typical prompt

The prompt: "Here are three CSV exports (orders, customers, products) and a JSON file of refunds.
Build a pipeline that produces daily revenue by product category net of refunds, and answer three business questions.
Spend about four to six hours."

| Hours | Work | Output |
| ---: | :--- | :--- |
| 0.0 to 0.5 | Read prompt, profile files (row counts, nulls, duplicate keys, date ranges, currencies) | Notes of data issues |
| 0.5 to 1.0 | Decide grain and layers; write assumptions | `fct_order_line` at order-line grain, `fct_refund`, `daily_category_revenue` |
| 1.0 to 3.0 | Thin slice: load raw, stage with types, build final table, answer the questions | Working `make run` |
| 3.0 to 4.0 | Tests: unit tests for parsing and currency handling; data tests for keys, non-negative amounts and reconciliation of totals | Passing `make test` |
| 4.0 to 5.0 | README: run steps, design, data issues and handling, answers, limitations | Reviewer-ready repository |
| 5.0 to 6.0 | One extension with judgment, for example idempotent incremental loads by date, or a small data-quality report | Clearly labelled extension |

Data issues worth finding and documenting in a prompt like this: duplicate order ids across exports, refunds that reference unknown orders, refunds larger than the original order, timestamps in mixed time zones, and categories that changed during the period (which raises the question of category at order time versus current category, as in [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md)).

### Example 2: a README skeleton

```markdown
# Daily category revenue pipeline

## Run
make run    # builds output/daily_category_revenue.parquet and prints the answers
make test   # unit and data tests

## Design
- Layers: raw (files as received), staging (typed, deduplicated), marts (final tables).
- Grain: fct_order_line is one row per order line; daily_category_revenue is one row per day and category.
- Idempotency: each run rebuilds staging and marts from raw; reruns produce identical outputs.

## Data issues found
| Issue | Rows | Handling |
| --- | --- | --- |
| Duplicate order ids | ... | kept latest by updated_at, others quarantined |
| Refunds for unknown orders | ... | quarantined and reported |

## Answers
1. ...

## Limitations and next steps
- Full rebuild is fine at this size; at scale, switch to incremental by order date with a 3-day reprocessing window.
- Category is taken as of the order date; a current-category view would be a one-line join change.
```

The counts in the issues table come from the actual run; leaving them as placeholders in a submission is a red flag.

### Example 3: preparing for the review call

The follow-up call is usually 30 to 60 minutes: you walk through the solution, then the reviewer changes requirements.
Prepare answers to the predictable extensions:

| Reviewer asks | Prepare |
| :--- | :--- |
| "Data is now 1,000 times larger." | Which step breaks first, and the incremental or distributed version of it. |
| "Run this daily in production." | Orchestration, retries, idempotent reruns, alerts and backfills; see [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md). |
| "Refunds arrive weeks late." | Reprocessing window or restating past days, and how consumers learn about revisions. |
| "How do you know the answer is right?" | The reconciliations and tests, and one manual spot check you did. |
| "What would you do differently?" | One honest weakness and its fix. |

### Example 4: judging a portfolio project

Two candidates show portfolio projects built on the same public taxi trip data.

| Project A | Project B |
| :--- | :--- |
| Kafka, Spark, Airflow, dbt and a dashboard, deployed once, no tests | DuckDB and dbt on monthly files, with Airflow scheduling |
| README lists the tools | README states grain, idempotency, data issues and a backfill procedure |
| No evidence of reruns or data checks | Tests for keys and reconciliation; a documented rerun of three months |
| Screenshot of a dashboard | Numbers in the README that a reviewer can reproduce in one command |

Project B is the stronger signal for most roles, because it shows the production concerns (correctness, reruns, documentation) that interviews probe; Project A shows tool familiarity, which is cheaper to acquire.
A streaming or platform role may still want to see Kafka or Spark, in which case add them to a project with Project B's discipline, as the upper rungs of [Hands-On Projects](../19-Resources/10-Hands-On-Projects.md) require.

## Pitfalls

- Building infrastructure first and running out of time before producing the outputs.
- Choosing a heavy stack the reviewer cannot run without an hour of setup.
- Appending on every run, so reruns duplicate data.
- Silently dropping bad rows instead of counting, quarantining and reporting them.
- Hard-coded absolute paths, unpinned dependencies or credentials committed to the repository.
- A README that explains the tools but not the decisions, data issues and limitations.
- Notebook-only submissions with hidden state and an execution order that only works once.
- Far exceeding the suggested time, or not stating how long you spent.
- Portfolio projects that are tutorials repeated verbatim, with no data issues, tests or decisions of your own.

## Interview questions

> [!question]- int-takehome-time-split | How should you split time on a data-engineering take-home?
> About 10% planning, 50% building a thin end-to-end slice, 20% tests and data checks and 20% documentation.
> A complete simple pipeline is gradable, while a half-built sophisticated one is not.

> [!question]- int-takehome-idempotent | Why must a take-home pipeline be idempotent, and how do you make it so?
> Reviewers rerun it, and production pipelines are rerun after failures, so reruns must not duplicate or change results.
> Rebuild or overwrite partitions or merge on keys instead of appending, and control time and randomness.

> [!question]- int-takehome-readme | What belongs in a take-home README?
> How to run it in one command, the design with grain and layers, data issues found and how they were handled, the answers, and limitations with next steps.
> It is the first and sometimes only thing a reviewer reads.

> [!question]- int-takehome-stack | When should a take-home use Spark, Kafka or a cloud service?
> Only when the prompt asks for it, and then with a container or script that makes it runnable.
> Otherwise use a single-node stack and explain in the README what you would use at scale and why.

> [!question]- int-takehome-portfolio-signal | What makes a portfolio project credible to a data-engineering interviewer?
> Evidence of production concerns: declared grain, tests and reconciliations, idempotent reruns, a backfill procedure and documented data issues.
> A list of tools without those shows familiarity, not engineering.

## Further reading

- Maxime Beauchemin, [Functional Data Engineering: a modern paradigm for batch data processing](https://maximebeauchemin.medium.com/functional-data-engineering-a-modern-paradigm-for-batch-data-processing-2327ec32c42a) (2018) - immutable partitions and idempotent tasks, the habits reviewers look for.
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapter 8 on queries, modeling and transformation.
- [Hands-On Projects](../19-Resources/10-Hands-On-Projects.md) - project specs with acceptance criteria.
- [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md) and [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md) - what to test and how.

## Related in the library

- [The-Quant-Prep: Research Case Studies and Take-Homes](https://github.com/shreejitverma/The-Quant-Prep/blob/main/13-Interview-Playbook/08-Research-Case-Studies-and-Take-Homes.md) - the take-home loop, data checks and write-up skeleton for research take-homes, applied in finance.
- [The-Distinguished-Engineer: Multi-Gigabyte Pipeline project](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/26-Projects/Project-Multi-Gigabyte-Pipeline.md) - a shell-based data pipeline project for practice.
- [The-Data-Scientist: Take-Home Assignments and Presentations](https://github.com/shreejitverma/The-Data-Scientist/blob/main/18-Interview-Playbook/06-Take-Home-Assignments-and-Presentations.md) - data science take-homes and presenting results.
