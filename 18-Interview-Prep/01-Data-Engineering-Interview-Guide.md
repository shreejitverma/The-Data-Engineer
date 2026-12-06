---
type: playbook
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 1.5
aliases: [DE interview guide, Data engineering interview loop]
sources: [Reis and Housley - Fundamentals of Data Engineering ch. 1-2, Kleppmann - Designing Data-Intensive Applications preface and ch. 1, Vault notes 00-Start-Here/Learning-Paths and the 18-Interview-Prep section]
---

# Data Engineering Interview Guide

## TL;DR

- A data-engineering loop usually has five kinds of round: SQL, coding in Python, data modeling, data system design, and behavioral; platform and streaming roles add a distributed-systems or tool deep dive, and some companies add a take-home.
- SQL is the round most candidates fail and the one that is most trainable: drill the dozen recurring patterns until you name them within a minute.
- Data modeling and system design separate levels: mid-level candidates produce a working design, senior candidates drive requirements, quantify and raise late data, idempotency and backfills unprompted.
- Prepare by level and time available: a two-week sprint covers the interview-prep notes and their direct prerequisites (about 27 hours of reading plus mocks), a six-week plan adds the core concepts behind them (about 73 hours), and a twelve-week plan follows a full learning path.
- Most rejections come from a few avoidable mistakes: coding before clarifying, unhandled edge cases, designs without numbers, and behavioral stories without a measurable outcome.

## Learning objectives

- Describe the typical data-engineering interview loop and what each round evaluates.
- Build a preparation plan by level, role and timeline.
- Use this vault efficiently, from the interview notes back to the concepts they draw on.
- Avoid the common mistakes that sink otherwise strong candidates.

## Core concepts

### How a loop is structured

```mermaid
flowchart LR
    A[Recruiter screen] --> B[Technical screen: SQL or coding, 45-60 min]
    B --> C[Onsite or virtual loop: 4-6 rounds]
    C --> D[Debrief and leveling]
    D --> E[Offer and negotiation]
    C --- R1[SQL]
    C --- R2[Python coding]
    C --- R3[Data modeling]
    C --- R4[Data system design]
    C --- R5[Behavioral]
    C --- R6[Role deep dive or take-home review]
```

General loop mechanics, scoring and debriefs are explained in The Quant Prep's note on how interviews work and The Distinguished Engineer's interview command center, both linked at the end.
What is specific to data engineering is the mix of rounds and what each one probes.

| Round | What it evaluates | Typical format | Prepare with |
| :--- | :--- | :--- | :--- |
| SQL | Pattern recognition, edge cases (ties, `NULL`s, gaps), grain discipline | 2 to 4 problems in 45 to 60 minutes | [SQL Interview Problems](02-SQL-Interview-Problems.md) |
| Python coding | Data manipulation with the standard library, memory awareness, tests | 1 or 2 problems on logs, files or streams | [Python Interview Problems for Data Engineers](03-Python-Interview-Problems-for-Data-Engineers.md) |
| Data modeling | Grain, facts and dimensions, history, critique | One business domain, whiteboard schema | [Data Modeling Interview Problems](04-Data-Modeling-Interview-Problems.md) |
| Data system design | Requirements, estimates, end-to-end flow, depth, trade-offs | One prompt, 45 to 60 minutes | [System Design Interview Playbook](07-System-Design-Interview-Playbook.md) |
| Distributed processing | Spark internals, skew, shuffles, tuning | Questions plus a debugging scenario | [Spark and Distributed Processing Interview Questions](05-Spark-and-Distributed-Processing-Interview-Questions.md) |
| Streaming | Kafka, delivery semantics, windows and late data | Questions plus a design fragment | [Streaming and Kafka Interview Questions](06-Streaming-and-Kafka-Interview-Questions.md) |
| Behavioral | Ownership, incidents, stakeholder conflict, impact | 3 to 5 stories in 45 minutes | [Behavioral Interviews for Data Engineers](08-Behavioral-Interviews-for-Data-Engineers.md) |
| Take-home | Scope control, code quality, tests, write-up | 3 to 8 hours, then a review call | [Take Home Assignments and Portfolio Projects](09-Take-Home-Assignments-and-Portfolio-Projects.md) |

### How the mix varies by role

| Role | Rounds that carry the most weight | Vault track |
| :--- | :--- | :--- |
| Analytics engineer | SQL, data modeling, dbt and metrics questions, stakeholder behavioral | `analytics` |
| Data engineer (pipelines) | SQL, Python, modeling, pipeline design, orchestration and idempotency | `pipelines` |
| Data platform engineer | System design, distributed processing, infrastructure and cost, coding | `platform` |
| Streaming engineer | Kafka and stream processing deep dive, design with late data, coding | `streaming` |
| ML and AI data engineer | Feature pipelines and point-in-time correctness, design, Python | `ml` |

[Roles, Teams and the Modern Data Stack](../01-Foundations/02-Roles-Teams-and-the-Modern-Data-Stack.md) explains how these roles divide the work, and [Learning Paths](../00-Start-Here/Learning-Paths.md) lists the notes for each track in study order.

### What changes with level

| Level | Coding and SQL | Modeling and design | Behavioral |
| :--- | :--- | :--- | :--- |
| Junior or new grad | Correct solutions with prompting on edge cases | A reasonable star schema; a simple batch pipeline | Learning, collaboration, small projects |
| Mid-level | Correct, clean, edge cases handled unprompted | Complete designs, sensible components, answers follow-ups | Owning a pipeline end to end, handling an incident |
| Senior | Fast and fluent; discusses complexity and scale | Drives requirements, quantifies, deep-dives correctness and operations | Leading cross-team work, trade-offs under pressure, mentoring |
| Staff | Coding is a bar to clear, not the differentiator | Platform and organizational framing, multi-year evolution, cost | Setting direction, influencing without authority, raising the bar |

Higher levels are not graded on harder SQL; they are graded on judgment in design and behavioral rounds.

### Using this vault to prepare

Work backwards from the interview notes.
Each problem in the 18-Interview-Prep notes links the concept note it draws on, so a missed problem tells you exactly which concept to study.
Then use the question cards: every note ends with cards that the Spaced Repetition plugin can schedule, which turns reading into retention; [How to Use This Vault](../00-Start-Here/How-to-Use-This-Vault.md) explains the setup.
Keep the [Glossary](../19-Resources/01-Glossary.md), the cheat sheets and [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md) open as quick references during practice.

## Worked examples

### Example 1: a two-week sprint (about 27 hours of reading plus mocks)

For a candidate who already works with data and has an interview scheduled.
Hours are the `est_hours` of each note; mocks are extra.

| Days | Focus | Notes | Hours |
| :--- | :--- | :--- | ---: |
| 1 | Plan and loop | This guide | 1.5 |
| 2 to 4 | SQL patterns | [Window Functions](../02-SQL/07-Window-Functions.md), [SQL Interview Problems](02-SQL-Interview-Problems.md), [SQL Cheat Sheet](../19-Resources/04-SQL-Cheat-Sheet.md) | 10.5 |
| 5 to 6 | Python coding | [Python Interview Problems for Data Engineers](03-Python-Interview-Problems-for-Data-Engineers.md) | 5 |
| 7 to 8 | Modeling | [Data Modeling Interview Problems](04-Data-Modeling-Interview-Problems.md) | 4 |
| 9 to 11 | Design | [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md), [System Design Interview Playbook](07-System-Design-Interview-Playbook.md), one case study practiced timed | 4 |
| 12 | Behavioral | [Behavioral Interviews for Data Engineers](08-Behavioral-Interviews-for-Data-Engineers.md), write six stories | 1.5 |
| 13 to 14 | Mocks | Two full mock rounds (SQL and design), then review the missed patterns | - |

The reading total is $1.5 + 10.5 + 5 + 4 + 4 + 1.5 = 26.5$ hours, about two hours a day plus mocks.

### Example 2: a six-week plan for a mid-level to senior move (about 73 hours)

Take the two-week sprint, then add the concepts that senior rounds probe, in this order:

| Week | Add | Hours |
| ---: | :--- | ---: |
| 1 to 2 | The two-week sprint above | 26.5 |
| 3 | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md), [Dimensional Modeling](../04-Data-Modeling/03-Dimensional-Modeling.md), [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) | 10 |
| 4 | [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md), [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md), [Spark interview questions](05-Spark-and-Distributed-Processing-Interview-Questions.md), [Parquet Deep Dive](../05-Storage-and-File-Formats/03-Parquet-Deep-Dive.md), [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md) | 13.5 |
| 5 | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md), [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md), [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md), [Streaming interview questions](06-Streaming-and-Kafka-Interview-Questions.md), [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md) | 11.5 |
| 6 | [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md), three case studies ([Clickstream](../17-System-Design/03-Case-Study-Clickstream-Analytics-Platform.md), [CDC to Lakehouse](../17-System-Design/05-Case-Study-CDC-to-Lakehouse.md), [Ad Click Aggregation](../17-System-Design/07-Case-Study-Ad-Click-Aggregation.md)), [Take-home and portfolio](09-Take-Home-Assignments-and-Portfolio-Projects.md) | 11.5 |

The total is $26.5 + 10 + 13.5 + 11.5 + 11.5 = 73$ hours, about 12 hours a week, plus one mock per week from week 3.

### Example 3: a twelve-week plan for a career switch

Follow the full learning path for the target track in [Learning Paths](../00-Start-Here/Learning-Paths.md) for weeks 1 to 8, build two projects from [Hands-On Projects](../19-Resources/10-Hands-On-Projects.md) in weeks 5 to 10 (one batch, one streaming or CDC), and spend weeks 11 and 12 on the six-week plan's interview notes and weekly mocks.
A switcher's biggest gap is usually not SQL but credibility on production concerns, which the projects address: tests, idempotent loads, backfills and monitoring.

### Example 4: reading a loop debrief

Suppose feedback says: "SQL strong; modeling OK; design lacked depth; behavioral answers were vague about impact."
Translate each line into actions:

- "Design lacked depth" usually means the candidate drew a complete pipeline but never went deep on correctness or scale; practice deep dives with numbers using the rubric in [System Design Interview Playbook](07-System-Design-Interview-Playbook.md).
- "Vague about impact" means stories ended without a measured result; rewrite each story with a metric (hours saved, freshness improved, cost reduced, incidents avoided), as in [Behavioral Interviews for Data Engineers](08-Behavioral-Interviews-for-Data-Engineers.md).
- "Modeling OK" at senior level often means the grain and history policy were not stated explicitly; drill the grain-first habit in [Data Modeling Interview Problems](04-Data-Modeling-Interview-Problems.md).

## Pitfalls

- Writing SQL or code before restating the output grain and asking about ties, `NULL`s and duplicates.
- Preparing only SQL and LeetCode-style algorithms and neglecting modeling and design, which decide the level.
- Naming tools ("we would use Kafka and Spark") without requirements or numbers to justify them.
- Saying "exactly-once" or "real-time" without explaining what makes it true.
- Treating behavioral rounds as small talk; they carry equal weight in the debrief and decide level at senior and above.
- Telling stories with "we" throughout, so the interviewer cannot tell what you did.
- Over-engineering a take-home instead of delivering a scoped, tested, documented solution.
- Not asking the recruiter which rounds the loop contains; the mix varies a lot by company and role.
- Negotiating without data or accepting the first offer by default; see The Quant Prep's negotiation note rather than improvising.

## Interview questions

> [!question]- int-guide-rounds | What rounds does a typical data-engineering loop contain?
> SQL, Python coding, data modeling, data system design and behavioral.
> Platform and streaming roles add a distributed-processing or streaming deep dive, and some companies add a take-home.

> [!question]- int-guide-level-signal | Which rounds decide the level of a data-engineering offer, and why?
> Data modeling, system design and behavioral rounds.
> They test judgment, scope and ownership, while SQL and coding are a bar every level must clear.

> [!question]- int-guide-first-step | What should you do in the first two minutes of any technical round?
> Restate the problem and the expected output, then ask about scale, edge cases and the definition of correct.
> It prevents solving the wrong problem and is itself a graded signal.

> [!question]- int-guide-debrief-depth | Feedback says "design lacked depth"; what does that usually mean and how do you fix it?
> The pipeline was complete but no part was examined in detail with numbers, such as late data, idempotency or state size.
> Practice timed designs that spend 15 minutes on two quantified deep dives.

## Further reading

- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapters 1 and 2 - the lifecycle vocabulary interviewers use.
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017) - the reference for design and distributed-systems rounds.
- [Learning Paths](../00-Start-Here/Learning-Paths.md) - track-by-track study order.
- [Books and Courses](../19-Resources/03-Books-and-Courses.md) - curated reading for each part of the curriculum.

## Related in the library

- [The-Distinguished-Engineer: Interview Command Center](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/16-Interview-Command-Center/00-Dashboard.md) - interview hubs for software, AI, quant and low-latency roles.
- [The-Quant-Prep: How Quant Interviews Work](https://github.com/shreejitverma/The-Quant-Prep/blob/main/13-Interview-Playbook/01-How-Quant-Interviews-Work.md) - loop structure and how rounds are scored, applied in finance.
- [The-Quant-Prep: Resume and Application Strategy](https://github.com/shreejitverma/The-Quant-Prep/blob/main/13-Interview-Playbook/10-Resume-and-Application-Strategy.md) - resume bullets and application strategy.
- [The-Quant-Prep: Offers, Compensation and Negotiation](https://github.com/shreejitverma/The-Quant-Prep/blob/main/13-Interview-Playbook/11-Offers-Compensation-and-Negotiation.md) - offer valuation and negotiation; use it instead of improvising.
- [The-Data-Scientist: Data Science Interview Loop and Preparation Plan](https://github.com/shreejitverma/The-Data-Scientist/blob/main/18-Interview-Playbook/01-Data-Science-Interview-Loop-and-Preparation-Plan.md) - the data scientist loop, for candidates weighing both roles.
