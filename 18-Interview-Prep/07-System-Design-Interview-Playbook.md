---
type: playbook
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-system-design-framework]
est_hours: 2
aliases: [Data system design interview, Data pipeline design round]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 10-12, Akidau Chernyak and Lax - Streaming Systems ch. 1-2, Reis and Housley - Fundamentals of Data Engineering ch. 3, Vault notes 17-System-Design/01-Data-System-Design-Framework and the 17-System-Design case studies]
---

# System Design Interview Playbook

## TL;DR

- A data system design round is 45 to 60 minutes of one prompt ("design the pipeline behind X"), graded on requirements, estimates, a coherent end-to-end flow, depth on the hard parts and honest trade-offs.
- Run the five-step method from [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) inside fixed time boxes: about 8 minutes of requirements, 5 of estimates, 12 of end-to-end design, 15 of deep dives and 5 of wrap-up.
- The senior signal is driving: you propose the agenda, name the two hardest problems before being asked, and renegotiate a requirement when a number shows the design cannot hold.
- Most follow-ups are predictable: late data, exactly-once, backfills, schema change, skew, cost, deletion and "now make it real-time"; prepare a crisp answer for each.
- Practice on the ten case studies in this vault, aloud and timed, then grade yourself against the rubric below.

## Learning objectives

- Structure a 45-minute data system design interview with explicit time boxes.
- Use a checklist of non-functional requirements to drive clarifying questions.
- Handle interviewer follow-ups and pivots without losing the thread of the design.
- Practice with the case studies in this vault and self-assess with a level rubric.

## Core concepts

### What this round is, and what it is not

The general system design interview (services, APIs, caches, load balancers) is owned by The Distinguished Engineer and linked at the end.
A data-engineering design round differs in its object: the product is a dataset or a stream with freshness, completeness and correctness promises, not a request path with latency and availability promises.
Interviewers therefore probe event time, late data, replay, idempotency, backfills, data quality and cost per terabyte far more than caching or API design.
This note covers the interview mechanics: time, signals, follow-ups and practice.
The design method itself, including the requirement questions and the data-flow template, lives in [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) and is not repeated here.

### The 45-minute shape

```mermaid
flowchart LR
    A["0-8 min: requirements and data contract"] --> B["8-13: estimates"]
    B --> C["13-25: end-to-end flow on the board"]
    C --> D["25-40: two or three deep dives"]
    D --> E["40-45: trade-offs, failure modes, questions"]
```

| Phase | Minutes | Output on the board | Common failure |
| :--- | ---: | :--- | :--- |
| Requirements | 0 to 8 | Consumers, freshness target, correctness semantics, retention, scale inputs | Designing before knowing whether the consumer is a dashboard or a billing system. |
| Estimates | 8 to 13 | Events per second at peak, bytes per day, storage per year, the bottleneck | Doing arithmetic for ten minutes, or none at all. |
| End-to-end flow | 13 to 25 | Sources, ingestion, storage, processing, serving, with the system of record named | Drawing boxes without saying what data each holds or how it gets there. |
| Deep dives | 25 to 40 | Two or three of: late data, exactly-once, joins, skew, backfill, schema evolution, serving latency | Spreading thin across ten topics instead of going deep on the hard ones. |
| Wrap-up | 40 to 45 | Trade-offs taken, top failure modes, monitoring, what you would do next | Running out of time before ever saying what can go wrong. |

For a 60-minute round, give the extra time to deep dives; never to requirements.
Write the time boxes in the corner of the board, and say aloud when you move phases, so the interviewer can redirect you early instead of late.

### Signals by level

| Level | What the interviewer is looking for |
| :--- | :--- |
| Mid-level | A correct, complete pipeline from source to consumer; sensible components; asks about freshness and scale; handles one follow-up well. |
| Senior | Drives the agenda; quantifies; picks event time and explains late data; designs idempotent writes and backfills; names failure modes and monitoring unprompted. |
| Staff | Frames the problem as a platform and an organization (ownership, contracts, multi-team consumers); renegotiates requirements with numbers; reasons about cost, migration and evolution over years; identifies the decision that is hardest to reverse. |

General engineering-level expectations are covered in The Distinguished Engineer's evaluation-bar chapter and The Quant Prep's senior expectations note, both linked at the end.

### Clarifying questions as a checklist

The framework note explains why each requirement matters; in the interview, run through it as a short spoken checklist and write the answers down:

| Ask about | Write down |
| :--- | :--- |
| Consumers | Dashboard, ML, operational API, finance or regulators. |
| Freshness | Seconds, minutes, hourly or daily, and for which consumer. |
| Correctness | Approximate allowed, at-least-once with dedup, or exactly-once to the cent. |
| Late and out-of-order data | How late, how often, and whether results may be revised. |
| Scale | Events per second (average and peak), event size, number of entities, growth. |
| History and replay | Retention, backfill windows, reprocessing after a bug. |
| Privacy | Personal data, deletion requests, regional residency. |
| Cost | A budget, or which cost dominates (storage, compute, egress). |

Stop at about eight minutes even if questions remain; state the assumptions you will use and invite correction.

### The follow-up catalog

Interviewers reuse a small set of pressure tests.
Each row names what the follow-up is really testing and where the vault covers the answer.

| Follow-up | What it tests | Where to prepare |
| :--- | :--- | :--- |
| "Events arrive up to a day late." | Event time, watermarks, revisions, reconciliation | [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) |
| "Billing depends on this; no double counting." | Exactly-once end to end, idempotent sinks | [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) |
| "We found a bug; recompute the last 90 days." | Backfill design, idempotent partition overwrite, isolation from live | [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md) |
| "The upstream team renamed a field." | Contracts, schema registry, compatibility | [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) |
| "One customer is 40% of traffic." | Skew in partitions, joins and state | [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |
| "Traffic grows 10x." | Which component breaks first, and why | [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) |
| "A user asks to be deleted." | Deletion across raw, derived and backups | [Data Retention and Deletion](../14-Governance-and-Security/06-Data-Retention-and-Deletion.md) |
| "How do you know the numbers are right?" | Reconciliation, data tests, observability | [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md) |
| "Cut the cost in half." | Storage tiers, file layout, compute right-sizing | [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) |
| "Now make it real-time." | Batch versus streaming trade-off, what changes and what stays | [Batch vs Streaming Decision Framework](../06-Data-Architecture/12-Batch-vs-Streaming-Decision-Framework.md) |

The technique for any follow-up is the same: restate the new constraint, say which part of the current design it breaks, change only that part, and state the new cost.
Redrawing the whole design for every follow-up wastes time and signals that the first design was not understood.

### Practicing with the vault's case studies

| Case study | Main skill it drills | Likely follow-ups |
| :--- | :--- | :--- |
| [Clickstream Analytics Platform](../17-System-Design/03-Case-Study-Clickstream-Analytics-Platform.md) | Event ingestion, sessionization, lakehouse layout | Late mobile events, bot traffic, cost |
| [Real-Time Fraud Detection](../17-System-Design/04-Case-Study-Real-Time-Fraud-Detection.md) | Low-latency stateful streaming and feature freshness | State size, model serving parity, false positives |
| [CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md) | Change data capture, merges, table formats | Schema change, deletes, compaction |
| [Ride-Sharing Data Platform](../17-System-Design/06-Case-Study-Ride-Sharing-Data-Platform.md) | Mixed batch and streaming, geospatial keys | Surge pricing freshness, skew by city |
| [Ad Click Aggregation](../17-System-Design/07-Case-Study-Ad-Click-Aggregation.md) | Exactly-once counting, windows, reconciliation | Billing correctness, late clicks, dedup |
| [IoT Telemetry Platform](../17-System-Design/08-Case-Study-IoT-Telemetry-Platform.md) | High-volume time series, downsampling | Device clock skew, retention tiers |
| [Experimentation Platform](../17-System-Design/09-Case-Study-Experimentation-Platform.md) | Assignment and exposure data, metric computation | Sample ratio mismatch, metric definitions |
| [Warehouse Migration to the Cloud](../17-System-Design/10-Case-Study-Warehouse-Migration-to-the-Cloud.md) | Migration planning and validation | Dual running, reconciliation, cutover risk |
| [Recommendation Feature Pipeline](../17-System-Design/11-Case-Study-Recommendation-Feature-Pipeline.md) | Offline and online features, point-in-time correctness | Training-serving skew, backfilling features |
| [Log Analytics Platform](../17-System-Design/12-Case-Study-Log-Analytics-Platform.md) | Search versus columnar storage, retention cost | Cardinality, hot and cold tiers |

A practice session: set a 45-minute timer, read only the case study's prompt, design aloud on paper or a whiteboard tool, then read the case study and grade yourself with the rubric in the worked examples.
Do each case study twice, a week apart; the second attempt should reach the deep dives by minute 25.

## Worked examples

### Example 1: a time-boxed run of "design ad click aggregation"

The prompt: "Advertisers are billed per click; design the system that counts clicks per ad per minute and serves the counts to a billing job and a dashboard."

**Minutes 0 to 8, requirements.**
Ask who consumes the counts (billing hourly, dashboards within a minute), whether counts may be revised (billing needs final numbers after a cut-off, dashboards accept revisions), how late clicks arrive (say, up to one hour from mobile), and what duplicates look like (client retries with the same click id).
Write the contract: per-minute counts by ad, dashboards fresh within one minute, billing exact and final at the hour plus one hour.

**Minutes 8 to 13, estimates.**
Take the numbers from the interviewer or assume them aloud, for example 10,000 clicks per second on average and 50,000 at peak, 500 bytes per click.
Peak ingest is $50{,}000 \times 500 = 25{,}000{,}000$ bytes per second, 25 MB/s, and daily raw volume is $10{,}000 \times 500 \times 86{,}400 = 432$ GB.
Say the conclusion, not just the numbers: volume is modest, so the hard part is correctness, not throughput.

**Minutes 13 to 25, end-to-end flow.**
Clicks go to a log (Kafka) keyed by ad, a stream processor counts per ad per event-time minute with dedup on click id, results go to an OLAP store for dashboards, and raw clicks land in the lakehouse as the system of record.
A batch job recomputes final hourly counts from raw clicks after the lateness bound for billing, and a reconciliation job compares stream and batch totals.

**Minutes 25 to 40, deep dives.**
Pick the two hardest problems and say why: deduplication and exactly-once counts (billing correctness), then late data and the reconciliation between the fast and final paths.
Go deep enough to name state size, dedup window, watermark delay, idempotent upserts into the OLAP store and what the reconciliation threshold is.

**Minutes 40 to 45, wrap-up.**
State the trade-off taken (two paths, more cost, for a fast dashboard and an exact bill), the top failure modes (stuck watermark, dedup state loss, skewed hot ad) and the alerts for each.
The full design, with estimates and failure modes, is in [Ad Click Aggregation](../17-System-Design/07-Case-Study-Ad-Click-Aggregation.md).

### Example 2: handling a pivot without starting over

At minute 30, the interviewer says: "Product now wants billing to be real-time too, no hourly batch."
A weak answer redraws everything as streaming.
A strong answer follows the follow-up technique:

1. Restate the constraint: billing must be final within minutes, so the batch recomputation path goes away.
2. Name what it breaks: the batch path was the exactness guarantee for late and duplicate clicks.
3. Change only that part: make the streaming path exact on its own, with transactional or idempotent writes keyed by `(ad, minute)`, dedup state sized for the full lateness bound, and billing reading only windows closed by the watermark.
4. State the new cost: dedup state grows with the lateness bound (one hour of click ids), late clicks after the bound now need an adjustment mechanism (credit notes rather than silent revisions), and the reconciliation job stays as an audit rather than the source of truth.

This shows the interviewer that you understood why the original design had two paths.

### Example 3: a self-assessment rubric

Score each line 0 (absent), 1 (partial) or 2 (strong) after a timed practice run.

| Dimension | 2 points looks like |
| :--- | :--- |
| Requirements | Consumers, freshness, correctness and late data written down before any box is drawn. |
| Estimates | Peak rate, bytes per day and the bottleneck stated in under five minutes. |
| Flow | Every hop from source to consumer drawn, with the system of record named. |
| Depth | Two deep dives with numbers (state size, partition count, watermark delay). |
| Correctness | Idempotency, dedup and replay explained for the write path. |
| Operations | Backfill, monitoring and the top three failure modes covered. |
| Trade-offs | Each major choice has a stated alternative and cost. |
| Communication | Time boxes respected, phase changes announced, pivots handled locally. |

A total of 12 or more out of 16 is a strong senior performance; below 8, repeat the same case study before moving on.

## Pitfalls

- Starting with technology names ("Kafka, Spark, Snowflake") before the requirements justify any of them.
- Treating the round as a service design and spending the time on load balancers and caches.
- Skipping estimates, or doing them without stating the conclusion they lead to.
- Choosing processing time because it is simpler, then being unable to answer the late-data follow-up.
- Saying "exactly-once" without explaining the sink side.
- Covering ten topics shallowly instead of two deeply.
- Redrawing the whole design for every follow-up.
- Never mentioning backfills, data quality checks or monitoring.
- Running out of time before the trade-offs and failure modes.

## Interview questions

> [!question]- int-sd-time-boxes | How would you split a 45-minute data system design round?
> About 8 minutes of requirements, 5 of estimates, 12 of end-to-end flow, 15 of deep dives and 5 of trade-offs and failure modes.
> Announce each phase change so the interviewer can redirect you early.

> [!question]- int-sd-differs-from-service-design | What makes a data system design round different from a service design round?
> The product is a dataset or stream with freshness, completeness and correctness promises rather than a request path.
> So the depth goes into event time, late data, idempotency, backfills and data quality instead of caching and APIs.

> [!question]- int-sd-pick-deep-dives | How do you choose what to deep-dive on?
> Pick the two or three parts where the requirements are hardest to meet, usually correctness, late data or scale hot spots, and say why.
> Depth with numbers on two topics beats a tour of ten.

> [!question]- int-sd-pivot-technique | How should you handle a follow-up that changes a requirement mid-design?
> Restate the new constraint, name which part of the design it breaks, change only that part and state the new cost.
> Redrawing everything suggests the original design was not understood.

> [!question]- int-sd-senior-signal | What distinguishes a senior answer from a mid-level one in this round?
> The senior candidate drives the agenda, quantifies, raises late data, idempotency, backfills and failure modes unprompted, and renegotiates requirements with numbers.
> The mid-level candidate produces a correct pipeline and answers the follow-ups asked.

> [!question]- int-sd-estimate-conclusion | Why must every estimate end with a conclusion?
> The interviewer cares what the number decides, such as "volume is modest, so correctness is the hard part" or "state will not fit in memory".
> Numbers without a conclusion use time without moving the design.

## Further reading

- [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) - the method this playbook times and drills.
- [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) - the estimation step in depth.
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), chapters 10 to 12 - batch, streams and the future of data systems.
- Tyler Akidau, Slava Chernyak and Reuven Lax, *Streaming Systems* (O'Reilly, 2018), chapters 1 and 2 - the vocabulary interviewers expect for streaming designs.
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapter 3 - designing good data architecture.
- [Data Engineering Interview Guide](01-Data-Engineering-Interview-Guide.md) - how this round fits into the whole loop.

## Related in the library

- [The-Distinguished-Engineer: Staff+ evaluation bar L5, L6, L7](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_14_Staff_Plus_Interview_Arena/Chapter_08_Staff_Plus_Evaluation_Bar_L5_L6_L7.md) - how design rounds are calibrated by level.
- [The-Distinguished-Engineer: Top 20 system design questions](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/top-20-questions.md) - the general service-design question set.
- [The-Distinguished-Engineer: Distinguished Design Path](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Distinguished-Design-Path.md) - general system design interview structure.
- [The-Distinguished-Engineer: Python backend system design](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/12-System-Design.md) - service-design round preparation.
- [The-Distinguished-Engineer: High fan-out webhook design drill](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/25-Interview-Drills-and-Design-Reviews/System-Design-Drill-High-Fan-Out-Webhook-and-Event-Delivery-Platform.md) - a worked event-delivery design round.
- [The-Quant-Prep: System Design for Trading](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/06-System-Design-for-Trading.md) - market-data distribution and replay designs, applied in finance.
- [The-Quant-Prep: Systems Design Problem Set](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/18-Systems-Design-Problem-Set.md) - design prompts with an answer framework, applied in finance.
- [The-Data-Scientist: ML System Design Interviews](https://github.com/shreejitverma/The-Data-Scientist/blob/main/18-Interview-Playbook/07-ML-System-Design-Interviews.md) - designing the model side of ML systems.
