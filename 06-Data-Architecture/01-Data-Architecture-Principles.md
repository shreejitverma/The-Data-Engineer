---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 1.5
aliases: [ADR, Architecture decision record, One-way door, Two-way door]
sources: [Reis and Housley - Fundamentals of Data Engineering ch. 3 (O'Reilly 2022), Nygard - Documenting Architecture Decisions (Cognitect blog 2011-11-15) https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions, Bezos - Amazon 2015 letter to shareholders (Type 1 and Type 2 decisions), AWS Well-Architected Framework - six pillars https://aws.amazon.com/architecture/well-architected/, Examples executed on DuckDB v2.0.1]
---

# Data Architecture Principles

## TL;DR

- Data architecture is the set of decisions that shape how data is produced, moved, stored and served, chosen so the system can keep evolving as data needs change.
- Good data architectures are loosely coupled: teams and components talk through stable interfaces (published tables, contracts, topics) rather than through each other's internals.
- Classify each decision as a one-way door (expensive or impossible to reverse) or a two-way door (cheap to undo); spend design effort on the first kind and move fast on the second.
- Evaluate options on cost, scalability (up and down), security, reliability and operability with explicit weights, and test whether the winner survives a change in the weights.
- Plan for failure with stated recovery objectives: every pipeline should be rerunnable, idempotent and bounded in blast radius.
- Record significant decisions as architecture decision records (ADRs): context, decision, status, consequences, kept forever and superseded rather than edited.

## Learning objectives

- Apply principles such as loose coupling, reversible decisions and planning for failure to concrete data platform choices.
- Distinguish one-way and two-way door decisions and convert one-way doors into two-way doors where possible.
- Evaluate architectures on cost, scalability, security and operability with a weighted, sensitivity-tested decision matrix.
- Write an architecture decision record that a reviewer can challenge and a successor can understand.

## Core concepts

### What data architecture is, and why it needs principles

Every data platform is a pile of decisions: which storage, which engine, which table format, who owns which dataset, how fresh each dataset must be.
Reis and Housley define data architecture as the design of systems that support the evolving data needs of an enterprise, reached through flexible and reversible decisions made by careful evaluation of trade-offs.
The definition has three load-bearing words.
"Evolving" means the requirements you design for today are wrong in two years, so the architecture's job is to make change cheap.
"Reversible" means you prefer decisions you can undo.
"Trade-offs" means there is no best architecture, only one that fits a stated set of priorities.

Principles exist because the same mistakes recur at every company: tight coupling through a shared database, a vendor choice that cannot be undone, a pipeline that cannot be safely rerun, a bill nobody can attribute.
The principles below are heuristics that prevent those mistakes, not laws.

### The nine principles, with what each buys and costs

Reis and Housley list nine principles of good data architecture.
The table maps each to the problem it solves and the price it charges.

| Principle | Problem it solves | Cost it imposes | Data engineering example |
| :--- | :--- | :--- | :--- |
| Choose common components wisely | Every team reinventing storage, orchestration and catalogs | Shared components become bottlenecks if they do not fit edge cases | One object store, one table format and one catalog for all domains |
| Plan for failure | Pipelines that cannot be rerun and outages with no recovery plan | Redundancy, idempotency work and runbooks | Idempotent `MERGE` loads and a tested backfill path |
| Architect for scalability | Platforms that fall over at 10x volume, or that never scale down | Elastic systems are harder to reason about and to budget | Compute that auto-suspends and scales out per workload |
| Architecture is leadership | Decisions made by whoever shouts loudest | Time spent mentoring and writing | An architect who reviews ADRs instead of dictating tools |
| Always be architecting | Designs frozen at launch while requirements drift | Continuous review effort | Quarterly review of which ADRs no longer hold |
| Build loosely coupled systems | One schema change breaking ten downstream jobs | Interface design, versioning and duplication | Consumers read a published view, never the producer's raw tables |
| Make reversible decisions | Lock-in to choices that age badly | Abstraction layers and sometimes lower peak performance | Open file and table formats under a proprietary engine |
| Prioritize security | Breaches through over-privileged service accounts | Friction for engineers and more access management | Least-privilege roles per pipeline and column masking for PII |
| Embrace FinOps | Cloud bills that grow faster than value | Tagging, attribution and cost reviews | Cost per dashboard query or per pipeline run tracked weekly |

### Loose coupling in data systems

In application architecture, coupling usually means services calling each other synchronously.
In data architecture the dominant coupling is through data itself:

- **Schema coupling.**
  A consumer that selects from a producer's operational table breaks whenever the producer renames a column.
- **Temporal coupling.**
  A job that assumes its upstream finished by 03:00 breaks the day the upstream is late.
- **Resource coupling.**
  Dashboards and ELT jobs sharing one compute cluster slow each other down.
- **Organizational coupling.**
  A central team that must approve every change becomes the queue every domain waits in.

The remedy is the same in each case: put a stable, owned interface between the two sides.

```mermaid
flowchart LR
    subgraph Tight[Tightly coupled]
        A1[Orders service DB] --> B1[Finance job reads raw tables]
        A1 --> C1[ML features read raw tables]
        A1 --> D1[Dashboard reads raw tables]
    end
    subgraph Loose[Loosely coupled]
        A2[Orders service DB] --> P[Published orders table with a contract]
        P --> B2[Finance job]
        P --> C2[ML features]
        P --> D2[Dashboard]
    end
```

The published table, an event topic, or a versioned view is the interface; [data contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) make it explicit and testable.
The cost is real: someone must own the interface, version it, and keep the old version alive while consumers migrate.

### One-way and two-way doors

Jeff Bezos's 2015 letter to Amazon shareholders split decisions into Type 1, consequential and irreversible or nearly so (one-way doors), and Type 2, changeable and reversible (two-way doors).
His warning was that large organizations apply the slow, heavy Type 1 process to Type 2 decisions and lose speed for nothing.

The data platform version of the list:

| Usually one-way (or very expensive to reverse) | Usually two-way (cheap to reverse) |
| :--- | :--- |
| Storing data only in a proprietary format you cannot export at scale | Which BI tool reads the gold tables |
| Choosing the partition and primary key layout of a multi-petabyte table | Warehouse size or cluster node type |
| Publishing an event schema that external partners consume | Orchestrator schedule and retry settings |
| Deleting raw data after transformation | Adding a new transformation model |
| Choosing a cloud provider for a regulated dataset with residency rules | A dbt materialization strategy for one model |
| Letting many teams query a table directly instead of through an interface | Trying a second query engine against the same open tables |

Architects earn their keep by turning one-way doors into two-way doors:

- Keep raw data immutable and retained, so any downstream mistake can be recomputed.
- Store data in open formats such as Parquet with an open table format, so the engine can be replaced without migrating the data; see [Open Table Formats](../05-Storage-and-File-Formats/09-Open-Table-Formats.md).
- Put a view or contract in front of every shared table, so the physical layout can change behind it.
- Run a new system in shadow mode next to the old one and compare outputs before cutting over.

Each of these costs something: retention costs storage, open formats can be slower than a vendor's native format, views add indirection, and shadow runs double compute for a while.

### Evaluating an architecture

The AWS Well-Architected Framework names six pillars: operational excellence, security, reliability, performance efficiency, cost optimization and sustainability; [The-Distinguished-Engineer](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_01_Cloud_Architecture_Principles/Chapter_01_Well_Architected_Frameworks.md) covers the pillars and their review process in depth.
For data platforms, the questions behind each dimension are specific:

| Dimension | Data-specific questions |
| :--- | :--- |
| Cost | What is the cost per TB scanned, per pipeline run, per active dashboard user? Does compute scale to zero when idle? Who pays for egress? |
| Scalability | What breaks at 10x data volume, 10x concurrent queries, 10x sources? Can it scale down after a backfill? |
| Security | Can access be granted per column and per row? Is PII masked by default? Are pipeline credentials scoped to one job? |
| Reliability | Can every job be rerun idempotently? What are the recovery point and recovery time objectives per dataset? |
| Operability | How many engineers does it take to run? How fast can an on-call engineer find which upstream broke a table? |
| Reversibility | What does it cost to leave this vendor or format in two years? |

### Planning for failure

Data systems fail differently from request-serving systems: the usual failure is not an outage but wrong, late or missing data that nobody notices for days.
Plan for failure with four questions per dataset:

- **Recovery point objective (RPO).**
  How much data can you afford to lose; for a batch pipeline this is bounded by how long the source retains data you have not yet ingested.
- **Recovery time objective (RTO).**
  How long consumers can wait for a corrected table.
- **Rerun safety.**
  Can the job be rerun for any past interval without duplicating or losing rows; see [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md).
- **Blast radius.**
  If this job writes bad data, which downstream tables, dashboards and models are affected, and can you stop publication before they read it; see [Reconciliation and Write-Audit-Publish](../13-Data-Quality-and-Observability/09-Reconciliation-and-Write-Audit-Publish.md).

### The decision process and the ADR

```mermaid
flowchart LR
    R[State requirements and constraints] --> O[List at least two real options]
    O --> W[Weight criteria and score options]
    W --> S[Test sensitivity of the ranking]
    S --> D{One-way door?}
    D -- yes --> P[Prototype or shadow-run, then decide]
    D -- no --> Q[Decide quickly]
    P --> A[Write the ADR]
    Q --> A
    A --> V[Revisit when the context changes]
```

Michael Nygard proposed the architecture decision record in 2011: a short document per significant decision, stored with the code, with five parts.

- **Title**, a short noun phrase.
- **Context**, the forces at play: technical, political, social and project-specific.
- **Decision**, the response to those forces, stated in full sentences.
- **Status**, proposed, accepted, or later deprecated or superseded.
- **Consequences**, the resulting context after applying the decision, good and bad.

ADRs are numbered sequentially and numbers are never reused; a reversed decision is not edited but marked superseded by a new ADR, so the history of why the platform looks the way it does stays readable.

```mermaid
stateDiagram-v2
    [*] --> Proposed
    Proposed --> Accepted: review agrees
    Proposed --> Rejected: review disagrees
    Accepted --> Deprecated: no longer relevant
    Accepted --> Superseded: replaced by a newer ADR
    Rejected --> [*]
    Deprecated --> [*]
    Superseded --> [*]
```

An ADR differs from an RFC or design document: the design document explores options before a decision, the ADR records the decision and its consequences afterward in one page.

## Worked examples

### Example 1: a weighted decision matrix with a sensitivity test

A 40-person company must choose a platform for analytics plus a growing ML workload.
The team scores three options from 1 to 5 against weighted criteria.
Run in the `duckdb` CLI (v2.0.1):

```sql
CREATE TABLE criteria AS SELECT * FROM (VALUES
  ('cost', 0.30), ('time_to_value', 0.25), ('reversibility', 0.20),
  ('operability', 0.15), ('security', 0.10)) t(criterion, weight);
CREATE TABLE scores AS SELECT * FROM (VALUES
  ('managed_warehouse', 'cost', 3), ('managed_warehouse', 'time_to_value', 5),
  ('managed_warehouse', 'reversibility', 3), ('managed_warehouse', 'operability', 5),
  ('managed_warehouse', 'security', 4),
  ('open_lakehouse', 'cost', 4), ('open_lakehouse', 'time_to_value', 3),
  ('open_lakehouse', 'reversibility', 5), ('open_lakehouse', 'operability', 3),
  ('open_lakehouse', 'security', 4),
  ('self_hosted_hadoop', 'cost', 2), ('self_hosted_hadoop', 'time_to_value', 1),
  ('self_hosted_hadoop', 'reversibility', 2), ('self_hosted_hadoop', 'operability', 1),
  ('self_hosted_hadoop', 'security', 3)) t(option, criterion, score);

SELECT s.option, ROUND(SUM(c.weight * s.score), 2) AS weighted_score
FROM scores s JOIN criteria c USING (criterion)
GROUP BY s.option ORDER BY weighted_score DESC, s.option;
```

| option | weighted_score |
| :--- | ---: |
| managed_warehouse | 3.90 |
| open_lakehouse | 3.80 |
| self_hosted_hadoop | 1.70 |

A 0.10 gap on a 5-point scale is inside the noise of the scores themselves, so the honest conclusion is "the top two are tied" rather than "pick the warehouse".
The useful next step is to ask which weight decides the tie.
The query below moves the reversibility weight and rescales the others proportionally so the weights still sum to 1:

```sql
WITH w AS (SELECT * FROM (VALUES (0.05), (0.20), (0.35)) t(rev_w)),
adj AS (
  SELECT w.rev_w, c.criterion,
         CASE WHEN c.criterion = 'reversibility' THEN w.rev_w
              ELSE c.weight * (1 - w.rev_w) / 0.80 END AS weight
  FROM w CROSS JOIN criteria c)
SELECT a.rev_w AS reversibility_weight,
       ROUND(SUM(a.weight * s.score) FILTER (WHERE s.option = 'managed_warehouse'), 2) AS managed_warehouse,
       ROUND(SUM(a.weight * s.score) FILTER (WHERE s.option = 'open_lakehouse'), 2) AS open_lakehouse
FROM adj a JOIN scores s USING (criterion)
GROUP BY a.rev_w ORDER BY a.rev_w;
```

| reversibility_weight | managed_warehouse | open_lakehouse |
| ---: | ---: | ---: |
| 0.05 | 4.07 | 3.57 |
| 0.20 | 3.9 | 3.8 |
| 0.35 | 3.73 | 4.03 |

The crossover is easy to compute by hand.
With reversibility weight $r$, the other four weights are scaled by $(1-r)/0.8$.
At the original weights the non-reversibility criteria favour the warehouse by $-0.30 + 0.50 + 0.30 + 0 = 0.50$, so after scaling they favour it by $0.625(1-r)$.
Reversibility favours the lakehouse by $2r$, since it scores 5 against 3.
The options tie when $0.625(1-r) = 2r$, that is $r \approx 0.24$.
The decision therefore reduces to one question for leadership: is avoiding lock-in worth more than about a quarter of the total weight?
That is a far better conversation than defending a 3.90 against a 3.80.

### Example 2: an ADR for the decision

```markdown
# ADR 0007: Store curated analytical data as Apache Iceberg tables on object storage

Status: Accepted (2026-11-02). Supersedes ADR 0003.

## Context
- Analytics runs on a managed cloud warehouse; ML training now needs the same
  curated tables from Spark and Python, and exports cost us about 6 hours a day.
- Two engines must read one copy of the data; we expect a third within a year.
- Finance asked that we keep the option to change warehouse vendors.
- The team has two engineers with Spark experience and none with Iceberg.

## Decision
We will write silver and gold tables as Iceberg tables in our object store,
registered in one REST catalog. The warehouse reads them as external Iceberg
tables. Bronze stays as raw files. The warehouse keeps its native tables only
for the BI semantic layer's aggregates.

## Consequences
- Positive: one copy of curated data for SQL, Spark and Python; engine choice
  becomes a two-way door.
- Negative: we now operate compaction and snapshot expiry ourselves; some BI
  queries on external tables were 1.3x slower in our prototype.
- Follow-up: ADR on catalog choice; runbook for compaction; revisit in 2 quarters.
```

The ADR names the forces (exports, a second engine, vendor risk, skills) rather than the conclusion alone, so a successor can tell whether the context still holds.
It records the downside measured in the prototype, which is what reviewers most often omit.
The 1.3x figure here is the hypothetical team's own prototype measurement, which is the kind of evidence an ADR should cite.

### Example 3: auditing a platform for one-way doors

A review of an existing platform finds these facts.
Each finding is paired with the change that makes the door two-way.

| Finding | Why it is a one-way door | Change that makes it reversible |
| :--- | :--- | :--- |
| Raw CDC files are deleted after the nightly merge | A logic bug in the merge cannot be repaired by recomputation | Retain raw change files for the longest plausible bug-detection window, with lifecycle rules to cold storage |
| Twelve dashboards query the production orders table directly | Any schema change breaks unknown consumers | Publish a versioned `orders_v1` view and migrate consumers to it |
| The ML team copies warehouse tables nightly to a separate bucket | Two copies drift and the copy job is a hidden dependency | Expose the same tables in an open table format both engines read |
| One service account with admin rights runs every job | Revoking it stops the whole platform | One least-privilege identity per pipeline |

### Example 4: planning for failure for one pipeline

A daily job loads payments from an operational database that keeps change history for 7 days.
The job runs at 02:00 and the finance dashboard must be correct by 08:00.

- The RTO for the dashboard is 6 hours from the scheduled start.
- The effective RPO is bounded by source retention: if the job is broken for more than 7 days, the missed changes are gone, so the alert must fire well inside that window.
- Rerun safety requires the load to `MERGE` on the payment id rather than `INSERT`, so a rerun of any day is a no-op for rows already loaded.
- Blast radius is limited by writing to a staging table, running reconciliation checks against source row counts and amounts, and only then swapping it into the published table.

## Pitfalls

- Treating every decision as a one-way door, so the platform team becomes slow and every tool trial needs a committee.
- Treating a real one-way door as two-way, for example deleting raw data or publishing an external event schema without review.
- Scoring a decision matrix to two decimal places and treating a 0.1 gap as a decision, instead of testing which weight flips the result.
- Writing ADRs after the fact to justify a decision, with no alternatives and no negative consequences.
- Editing an old ADR when a decision changes, which erases why the original choice was made.
- Calling a system loosely coupled because it uses an event bus, while every consumer depends on the producer's internal field names.
- Optimizing only for scale-up; a platform that cannot scale down after a backfill bleeds money for months.
- Leaving security and cost to "later", when retrofitting least privilege and cost attribution touches every pipeline.

## Interview questions

> [!question]- arch-principles-definition | How would you define data architecture in one sentence, and which word matters most?
> The design of systems that support an organization's evolving data needs, reached through flexible and reversible decisions based on explicit trade-offs.
> "Evolving" matters most, because requirements will change and the architecture's main job is to make change cheap.

> [!question]- arch-principles-one-way-door | Give two one-way-door decisions in a data platform and how to make each reversible.
> Deleting raw data after transformation: retain immutable raw data so any downstream bug can be recomputed.
> Storing curated data only in a proprietary format: keep it in an open table format so the engine can change without a data migration.

> [!question]- arch-principles-coupling | What are the main forms of coupling in a data platform?
> Schema coupling through shared tables, temporal coupling through assumed completion times, resource coupling through shared compute, and organizational coupling through a central approval queue.
> Each is reduced by an owned interface: a contract or published view, an explicit dependency or sensor, separate compute, or domain ownership.

> [!question]- arch-principles-matrix-tie | Your weighted decision matrix gives 3.90 versus 3.80. What do you do next?
> Treat it as a tie and run a sensitivity analysis to find the weight that flips the ranking.
> Then take that single question, for example how much lock-in avoidance is worth, to the stakeholders who own the priority.

> [!question]- arch-principles-adr-sections | What goes in an ADR and what happens when the decision is reversed?
> Title, context, decision, status and consequences, positive and negative.
> A reversed decision is never edited: a new ADR supersedes it and the old one is marked superseded, so the reasoning history survives.

> [!question]- arch-principles-adr-vs-rfc | How does an ADR differ from a design document or RFC?
> A design document explores options and invites feedback before a decision.
> An ADR records one decision, its context and its consequences in about a page, after the decision is made.

> [!question]- arch-principles-plan-failure | What does planning for failure mean for a batch pipeline specifically?
> Stated RTO and RPO per dataset, idempotent reruns for any past interval, alerting well inside the source's retention window, and a publish step gated by checks to limit blast radius.
> Data failures are usually silent wrong data, not outages, so detection matters as much as recovery.

> [!question]- arch-principles-scale-down | Why does "architect for scalability" include scaling down?
> Data workloads are bursty: backfills, month-end reporting and experiments spike and then stop.
> A platform that only scales up keeps paying for peak capacity long after the peak, which is a FinOps failure.

> [!question]- arch-principles-common-components | What is the risk of the "choose common components wisely" principle, and how do you manage it?
> A shared component that does not fit edge cases becomes a bottleneck or forces workarounds.
> Standardize on primitives with open interfaces, such as object storage, an open table format and one catalog, and allow justified exceptions through an ADR.

## Further reading

- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (O'Reilly, 2022), chapter 3 - the definition and the nine principles used here.
- Michael Nygard, [Documenting Architecture Decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions) (2011) - the original ADR proposal.
- Jeff Bezos, Amazon 2015 letter to shareholders - Type 1 and Type 2 decisions.
- [AWS Well-Architected Framework](https://aws.amazon.com/architecture/well-architected/) - the six pillars and the data analytics lens.
- [Data System Design Framework](../17-System-Design/01-Data-System-Design-Framework.md) - how these principles are applied in a design interview.

## Related in the library

- [The-Distinguished-Engineer: Well-Architected Frameworks](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_01_Cloud_Architecture_Principles/Chapter_01_Well_Architected_Frameworks.md) - the Well-Architected pillars and trade-off evaluation across cloud providers.
- [The-Distinguished-Engineer: RFC template](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/09-Engineering-Leadership/01-Technical-Writing/rfc_template.md) - a template for the design document that precedes an ADR.
