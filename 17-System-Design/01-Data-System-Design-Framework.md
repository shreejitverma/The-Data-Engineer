---
type: playbook
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [data-architecture-principles]
est_hours: 2
aliases: [Data design review, Data platform design method]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 1 and ch. 10-12, Reis and Housley - Fundamentals of Data Engineering ch. 2-3, Akidau et al. - The Dataflow Model (PVLDB 2015), Google SRE Book - Service Level Objectives https://sre.google/sre-book/service-level-objectives/]
---

# Data System Design Framework

## TL;DR

- A data system design is a contract about data, not about requests: who produces it, who consumes it, how fresh, how complete, how correct, how long it is kept and what it may cost.
- Run every session in five steps: clarify requirements, estimate, draw the data flow end to end, deep-dive the two or three hardest parts, and close with trade-offs and failure modes.
- The non-functional requirements that decide data designs are freshness, completeness under late data, correctness semantics (at-least-once versus exactly-once), reprocessing, retention and deletion, and cost per query or per GB.
- Draw the flow as sources, ingestion, storage, processing and serving, and name the system of record at each hop; most bad designs have two sources of truth or none.
- Every component choice is stated with why, the alternative and the cost, and every design states how it is backfilled, reconciled and observed.

## Learning objectives

- Run a design session: clarify requirements, estimate, design, deep-dive and review trade-offs.
- Capture functional and non-functional requirements for data systems.
- Choose components with explicit trade-offs.
- Communicate designs with diagrams.

## Core concepts

### Why data systems need their own method

The general design-session method (requirements, estimates, high-level design, deep dives) is shared with service design and is covered in The Distinguished Engineer.
What changes for data systems is the object of the contract.
A service promises latency and availability for a request; a pipeline promises that a dataset will exist, be fresh by a time, contain all the events that happened and agree with its source.
Those promises fail silently: a dashboard that is three hours stale or missing 2 percent of rows still renders.
So the method below spends most of its effort on data contracts, correctness under replay, and observability of the data itself.
For the 45-minute interview shape (time boxes, how to handle pivots) see [System Design Interview Playbook](../18-Interview-Prep/07-System-Design-Interview-Playbook.md); this note is the method that playbook runs.

### The five steps

```mermaid
flowchart LR
    R[1. Requirements and data contract] --> E[2. Estimates]
    E --> D[3. End-to-end data flow]
    D --> X[4. Deep dives on the hardest parts]
    X --> T[5. Trade-offs, failure modes, operations]
    T -.->|a number or a requirement changes| R
```

The loop back is deliberate: an estimate that shows 2 million events per second, or a deep dive that shows a join cannot meet the latency target, sends you back to renegotiate a requirement rather than forcing a design that cannot hold.

### Step 1: requirements as a data contract

Functional requirements for data systems are questions about the data and its consumers.

| Question | Why it matters |
| :--- | :--- |
| What are the sources, and who owns each one? | Ownership decides who fixes a broken schema; see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md). |
| What are the consumers: dashboards, ML training, an operational API, finance close, regulators? | Each consumer class has a different latency, correctness and audit need. |
| What is the grain and the key of each output? | Grain mistakes (per order versus per order line) cause double counting downstream. |
| Which questions must the output answer, and how often? | Query shape decides storage layout and engine; see [Choosing a Database](../03-Database-Internals/11-Choosing-a-Database.md). |
| What history is needed: current state, full change history, as-of queries? | Decides between snapshots, SCD tables and bitemporal models. |

Non-functional requirements are where data designs diverge from service designs, so write each one as a number.

| Requirement | Typical phrasing as a number | What it drives |
| :--- | :--- | :--- |
| Freshness | 95 percent of events queryable within 5 minutes | Batch versus streaming; see [Batch vs Streaming Decision Framework](../06-Data-Architecture/12-Batch-vs-Streaming-Decision-Framework.md) |
| Completeness | Daily partition closed at T+2 hours with 99.9 percent of events | Watermarks, late-data handling, when to publish |
| Correctness semantics | Billing counts exactly once; analytics tolerates 0.1 percent duplicates | Idempotent sinks, transactions, dedup keys; see [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |
| Reprocessing | Rebuild any day from raw within 4 hours | Immutable raw zone, deterministic transforms, backfill capacity |
| Retention and deletion | Raw 30 days, curated 7 years, user erasure within 30 days | Partitioning, deletion mechanics; see [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md) |
| Query latency and concurrency | p95 under 2 s for 200 concurrent dashboard users | Serving layer: warehouse, real-time OLAP or key-value store |
| Availability | Ingestion accepts events 99.95 percent of the time; batch may be late | Where buffering happens and what may degrade |
| Cost | Under $X per month or $Y per TB ingested | Storage tiers, compute model, pre-aggregation |
| Governance | PII columns masked for analysts; EU data stays in the EU | Access control, regional deployment |

Write the freshness and completeness targets as SLOs and decide what happens when they are missed; [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md) covers the mechanics.

### Step 2: estimates

Estimate event rate at average and peak, bytes per event at each storage stage, retention and copies, and the per-core rate of the dominant operation.
The point is to find the number that changes the design: whether state fits in memory, whether one Kafka partition is enough, whether a query scans gigabytes or petabytes.
[Back of the Envelope Estimation](02-Back-of-the-Envelope-Estimation.md) has 17 solved problems in this style.

### Step 3: the end-to-end data flow

Draw the flow left to right in five layers, and annotate each arrow with rate, format and delivery guarantee.

```mermaid
flowchart LR
    subgraph Sources
      S1[OLTP databases]
      S2[Event SDKs]
      S3[SaaS APIs and files]
    end
    subgraph Ingestion
      I1[CDC connectors]
      I2[Collectors]
      I3[Batch extractors]
    end
    subgraph Storage
      L[(Log: Kafka)]
      R[(Raw zone: object storage)]
      C[(Curated tables: lakehouse or warehouse)]
    end
    subgraph Processing
      P1[Stream jobs]
      P2[Batch and SQL transforms]
    end
    subgraph Serving
      V1[BI and ad hoc SQL]
      V2[Real-time OLAP]
      V3[Key-value feature or API store]
    end
    S1 --> I1 --> L
    S2 --> I2 --> L
    S3 --> I3 --> R
    L --> P1 --> C
    L --> R
    R --> P2 --> C
    P1 --> V2
    P1 --> V3
    C --> V1
```

Three annotations separate a strong diagram from a box chart.

- **System of record per dataset.**
  Mark which store is authoritative for each dataset and which are derived; every derived store must be rebuildable from its record.
- **Guarantee per arrow.**
  "At-least-once, keyed by `event_id`" or "exactly-once via transactional sink" tells the reviewer where duplicates can appear and where they are removed.
- **Time per arrow.**
  Write the latency budget on the arrows so they sum to the freshness target.

The layer vocabulary and the common reference stacks are in [Data Architecture Principles](../06-Data-Architecture/01-Data-Architecture-Principles.md) and [Modern Data Stack Reference Architectures](../06-Data-Architecture/09-Modern-Data-Stack-Reference-Architectures.md).

### Step 4: deep dives

Pick the two or three parts where the design can actually fail, not the parts you know best.
In data systems these recur:

| Hard part | The question to answer | Home note |
| :--- | :--- | :--- |
| Late and out-of-order data | When is a window final, and what happens to events after that? | [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) |
| Duplicates and replays | Which key makes the sink idempotent? | [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) |
| Exactly-once outputs | Which boundary is transactional, and what is the cost in latency? | [Exactly Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) |
| Upserts at scale | Copy-on-write or merge-on-read, and who compacts? | [Small Files and Compaction](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) |
| Schema change | What happens when a producer renames a field? | [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) |
| Skew | Which key is hot, and how is it split? | [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |
| Backfill | How is history rebuilt without double-writing or overloading sources? | [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) |
| Proving correctness | How do you show the output agrees with the source? | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |

### Step 5: trade-offs, failure modes and operations

Every component choice is a row in a table with four columns: the choice, why it fits these requirements, the strongest alternative, and what the choice costs.
"Flink because it is popular" is not a reason; "Flink because the fraud features need keyed state with event-time timers and sub-second latency, at the cost of a stateful cluster to operate, versus Spark Structured Streaming which would add micro-batch latency" is.
Then list failure modes as source outage, schema break, consumer lag, bad deploy that writes wrong data, region loss and cost runaway, each with detection and mitigation.
Close with operations: how the pipeline is deployed, observed (freshness, volume, schema and distribution monitors; see [Data Observability](../13-Data-Quality-and-Observability/05-Data-Observability.md)), backfilled and owned.

### Communicating the design

- Draw the data flow first and keep it to one screen; add a second diagram only for a sequence (commit protocol, CDC snapshot handover) or a state machine.
- Label arrows with rate, format and guarantee; label stores with their system-of-record status and retention.
- Narrate in the order data moves, then revisit each hop for failure.
- Write numbers next to claims; "fast enough" and "scalable" are not requirements.

## Worked examples

### Example 1: a near-real-time revenue dashboard

The prompt: "Finance and operations want a revenue dashboard that is no more than 15 minutes behind the orders database, and finance needs the daily numbers to match the ledger exactly."

**Step 1, requirements.**
The source is one PostgreSQL orders database owned by the checkout team, about 2 million orders per day.
The consumers are an operations dashboard (freshness matters, a small transient error is acceptable) and finance close (exactness matters, latency of a day is fine).
That is two contracts on one dataset, so say so explicitly: an intraday "provisional" metric and a daily "final" metric reconciled to the ledger.
Grain is the order line; refunds and partial cancellations arrive as later updates to the same order, so the design needs change history, not just inserts.

**Step 2, estimates**, computed with a short script (`framework_example.py`):

```text
orders avg/s 23.1
orders peak/s 92.6
raw GB/day 0.8
3y raw TB 0.88
3y compressed TB at 5x 0.18
freshness budget s 720 of 900
```

Under 100 changes per second at a 4x peak and under 1 TB of raw data over three years means this is a small system.
The estimate rules out a streaming cluster as overkill and makes the warehouse the obvious serving layer.

**Step 3, flow.**
CDC from PostgreSQL with Debezium into Kafka (so the database is not polled), a sink that lands changes in the warehouse every 5 minutes, dbt incremental models that build the order-line fact, and the BI tool on top.
The freshness budget is written on the arrows: 60 s capture lag, 300 s landing interval, 240 s dbt run, 120 s BI cache, 720 s in total against a 900 s target, leaving 180 s of slack.

**Step 4, deep dives.**
The first is change semantics: the fact must apply updates and deletes keyed by order line id, deduplicated to the latest change by log sequence number, which is a `MERGE` (see [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md)).
The second is the finance contract: a nightly job compares the day's revenue by currency with the ledger's control totals and publishes the "final" partition only if they match (write-audit-publish).

**Step 5, trade-offs.**
CDC rather than hourly batch extraction gets freshness and deletes, at the cost of operating Debezium and handling schema changes in the stream.
A warehouse rather than a real-time OLAP engine is chosen because 15 minutes is loose and the data is small; the cost is that sub-minute freshness would later need a different serving path.
Failure modes: replication slot growth on PostgreSQL if the connector stops (alert on slot lag), a schema change upstream (schema registry compatibility checks), and a reconciliation mismatch (block publish, page the owner).

### Example 2: reviewing an existing pipeline with the same steps

The framework is also a review checklist.
Given a nightly Spark job that "sometimes double counts", walk the same steps backwards.
Requirements: what is the grain and key of the output, and is it documented?
Flow: which arrow is at-least-once, and where is the dedup key applied?
Deep dive: the job appends a day partition, and a retried run appends it again, so the sink is not idempotent.
Fix: overwrite the partition atomically (or `MERGE` on a key) so reruns converge, and add a row-count reconciliation against the source for each run.
The review found the bug by asking for the guarantee on each arrow, which is the point of annotating diagrams.

## Pitfalls

- Starting with tools ("Kafka, Spark, Snowflake") before the consumers, freshness and correctness targets are written down.
- Treating one dataset as one contract when its consumers need different freshness and exactness, instead of publishing provisional and final versions.
- Designing the happy path only: no answer for late data, replays, backfills or a source that changes its schema.
- Two systems of record for one fact, for example a stream job and a batch job both writing "the" daily total with different logic.
- Choosing streaming because it is impressive when the freshness target is hours; streaming adds state, operations and cost.
- Diagrams with unlabeled arrows, which hide where duplicates and delays enter.
- Leaving out cost and deletion until after the design is accepted.

## Interview questions

> [!question]- sd-framework-data-vs-service | How does a data system design differ from a service design?
> The contract is about datasets: freshness, completeness, correctness under replay, retention and cost.
> Data failures are silent, since a stale or partial table still answers queries.
> So the design centres on guarantees per hop, reconciliation and data observability, not request latency alone.

> [!question]- sd-framework-nfrs | Which non-functional requirements decide most data designs?
> Freshness, completeness under late data, delivery semantics, reprocessing, retention and deletion, query latency and concurrency, and cost.
> Each should be a number with a percentile or deadline.
> Freshness and semantics usually decide batch versus streaming and how the sinks are written.

> [!question]- sd-framework-two-contracts | Operations want minute-level revenue and finance wants exact daily revenue from the same orders; how do you design it?
> Publish two contracts: a provisional intraday metric and a final daily metric reconciled to the ledger.
> The provisional path optimises freshness and tolerates small transient error.
> The final path waits for completeness, reconciles control totals and publishes only when they match.

> [!question]- sd-framework-arrow-annotations | What should every arrow on a data-flow diagram carry?
> Rate, format and delivery guarantee, plus its share of the latency budget.
> The guarantee shows where duplicates can enter and which key removes them.
> The budgets must sum to the freshness target, which exposes impossible designs early.

> [!question]- sd-framework-system-of-record | Why name a system of record for each dataset?
> So every derived store can be rebuilt from one authoritative source and conflicts have a defined winner.
> Two writers of the same fact with different logic produce numbers that never reconcile.
> Naming it also tells you what must be backed up and what can be recomputed.

> [!question]- sd-framework-choice-justification | What makes a component choice defensible in a design review?
> A requirement it satisfies, the strongest alternative and the cost it imposes.
> For example Flink for keyed event-time state at sub-second latency, versus Spark Structured Streaming with micro-batch latency, at the cost of operating a stateful cluster.
> A choice without an alternative and a cost is a preference, not a decision.

## Further reading

- Martin Kleppmann, *Designing Data-Intensive Applications*, ch. 1 for reliability, scalability and maintainability, and ch. 10 to 12 for batch, streams and the future of data systems.
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering*, ch. 2 and 3 - the lifecycle and the undercurrents that shape design.
- Tyler Akidau et al., "The Dataflow Model", PVLDB 8(12), 2015 - correctness, latency and cost as explicit trade-offs.
- Google, *Site Reliability Engineering*, [Service Level Objectives](https://sre.google/sre-book/service-level-objectives/) - writing freshness and completeness as SLOs.
- [Back of the Envelope Estimation](02-Back-of-the-Envelope-Estimation.md) and the case studies in this section, starting with [Case Study: Clickstream Analytics Platform](03-Case-Study-Clickstream-Analytics-Platform.md).

## Related in the library

- [The Distinguished Engineer: Distinguished Design Path](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Distinguished-Design-Path.md) - the general design-session method and how its concept layers fit together.
- [The Distinguished Engineer: System Design Concept Map](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/System-Design-Concept-Map.md) - the concept map for service design.
- [The Distinguished Engineer: Top 20 System Design Questions](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/top-20-questions.md) - common service-design prompts mapped to concepts.
- [The-Quant-Prep: Systems Design Problem Set](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/18-Systems-Design-Problem-Set.md) - an answer framework applied to risk platforms in finance.
- [The-Quant-Prep: System Design for Trading](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/06-System-Design-for-Trading.md) - requirements-first design applied to trading systems.
