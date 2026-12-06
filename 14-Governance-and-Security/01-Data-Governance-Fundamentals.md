---
type: concept
track: [platform, pipelines, analytics]
tier: core
status: solid
prereqs: [data-engineering-lifecycle]
est_hours: 1.5
aliases: [Data governance, Data stewardship, Data ownership, DAMA-DMBOK, DMBOK]
sources: [DAMA International - DAMA-DMBOK Data Management Body of Knowledge 2nd ed. (2017) ch. 1 and ch. 3, DAMA International - DMBOK 2.0 2024 revision notes https://dama.org/dama-dmbok-revision/, Dehghani - Data Mesh (O'Reilly 2022) ch. 5 Federated Computational Governance, Basel Committee on Banking Supervision - BCBS 239 Principles for effective risk data aggregation and risk reporting (2013) https://www.bis.org/publ/bcbs239.htm, Examples executed on DuckDB v2.0.1]
---

# Data Governance Fundamentals

## TL;DR

- Data governance is the system of decision rights and accountability for data: who may define it, change it, access it and is answerable when it is wrong.
- Three roles carry most of it: the owner is accountable (usually a business leader), the steward maintains definitions and quality rules, and the custodian (often the data engineer) operates the storage, pipelines and controls.
- DAMA-DMBOK 2 organizes data management into 11 knowledge areas with governance at the centre of the "DAMA wheel"; it is a vocabulary for scoping work, not a process to implement wholesale.
- Lightweight governance works when it is embedded in the platform: ownership and classification are required metadata, access is default-deny, contracts and checks run in CI, and policy is enforced by code rather than by committee review.
- Measure governance by coverage and outcomes on the assets that matter (share of tier-one assets with an owner, classification, contract and SLO; incidents caused by ungoverned changes; time to get access), not by the number of policies written.

## Learning objectives

- Define data governance, ownership and stewardship, and distinguish them from data management.
- Explain the DAMA-DMBOK knowledge areas and how the rest of this section maps onto them.
- Design a lightweight governance operating model for a growing data platform.
- Measure governance outcomes with metrics that drive action.

## Core concepts

### What governance is, and why engineers should care

DAMA-DMBOK defines data governance as the exercise of authority, control and shared decision-making over the management of data assets.
Data management is the doing (building pipelines, modeling, securing, cleaning); governance is deciding who decides, and checking that the doing follows the decisions.

Without governance, three failures recur:

- **Nobody owns the number.**
  Two dashboards show different "active users", and there is no one with the authority to say which definition is correct.
- **Nobody is accountable for breakage.**
  An upstream team changes a field, and the cost lands on consumers who had no say, the problem [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) addresses.
- **Nobody knows what is sensitive.**
  Customer emails flow into a sandbox that half the company can query, and the first person to notice is a regulator.

Data engineers are the custodians of most of the mechanisms governance relies on: metadata capture, access control, masking, retention jobs, lineage, quality checks.
Governance that is not implemented in those mechanisms is a document; governance that is implemented in them is a property of the platform.

### Roles and decision rights

| Role | Accountable for | Typical person | Example decision |
| :--- | :--- | :--- | :--- |
| Data owner | the asset's fitness for use, access approvals, risk acceptance | head of finance for revenue data | who may see customer-level revenue |
| Data steward (business) | definitions, quality rules, glossary terms | finance analyst | what counts as "net revenue" |
| Data steward (technical) | metadata, lineage, implementation of rules | analytics engineer | how the definition is computed in the model |
| Data custodian | safe storage, operation, backups, technical controls | data and platform engineers | how masking and retention are implemented |
| Producer | the data's correctness at the source and its contract | application team | schema changes and their versioning |
| Consumer | appropriate use within granted purpose | analysts, ML engineers, applications | requesting access for a stated purpose |
| Governance council or CDO | policies, priorities, dispute resolution | cross-functional leads | the classification scheme and risk appetite |

Ownership must be assigned to a person or a team with authority over the business process that creates the data; assigning ownership to the data team by default makes it accountable for definitions it cannot decide.
A RACI matrix per policy (classification, access approval, retention, quality incident) prevents the most common gap, where everyone is consulted and nobody is accountable.

### DAMA-DMBOK knowledge areas

DAMA-DMBOK 2 (2017, with a 2024 maintenance revision that kept the framework, knowledge areas and definitions unchanged) arranges 11 knowledge areas around governance:

```mermaid
flowchart TB
    G((Data Governance))
    G --- A[Data Architecture]
    G --- M[Data Modeling and Design]
    G --- S[Data Storage and Operations]
    G --- SEC[Data Security]
    G --- I[Data Integration and Interoperability]
    G --- D[Document and Content Management]
    G --- R[Reference and Master Data]
    G --- W[Data Warehousing and Business Intelligence]
    G --- MD[Metadata Management]
    G --- Q[Data Quality]
```

The map to this vault is direct, which is the main practical use of DMBOK for an engineer: it tells you which conversation you are in.

| Knowledge area | Where it lives in this vault |
| :--- | :--- |
| Data Architecture | [Data Architecture Principles](../06-Data-Architecture/01-Data-Architecture-Principles.md) |
| Data Modeling and Design | [Data Modeling Fundamentals](../04-Data-Modeling/01-Data-Modeling-Fundamentals.md) |
| Data Security | [Access Control and Row and Column Security](03-Access-Control-and-Row-and-Column-Security.md), [PII, Masking and Anonymization](04-PII-Masking-and-Anonymization.md) |
| Reference and Master Data | [Master and Reference Data Management](07-Master-and-Reference-Data-Management.md) |
| Metadata Management | [Metadata Management and Data Catalogs](02-Metadata-Management-and-Data-Catalogs.md) |
| Data Quality | [Data Quality Dimensions](../13-Data-Quality-and-Observability/01-Data-Quality-Dimensions.md) and the rest of section 13 |

DAMA has also started a DMBOK 3.0 project (launched 2025); until it is published, DMBOK 2 is the reference.

### Operating models

| Model | How decisions are made | Strength | Weakness |
| :--- | :--- | :--- | :--- |
| Centralized | a central data office owns policies and often the data | consistency, clear authority | bottleneck; far from the business context |
| Decentralized | each domain governs itself | speed, local knowledge | inconsistent definitions and controls |
| Federated (hub and spoke) | a central team sets minimum standards and provides tooling; domains own their data within them | balance of consistency and autonomy | needs real standards and real tooling, or it degrades into decentralized |

Data mesh calls its version federated computational governance: global policies are decided jointly and enforced automatically by the platform, while domains own their data products; that model is covered in [Data Mesh](../06-Data-Architecture/07-Data-Mesh.md).

### A lightweight operating model

Heavy governance (committees approving every table) fails in fast-moving organizations because it is slower than the work it governs, so teams route around it.
A model that works for a growing platform has five parts:

1. **Tier the assets.**
   Tier 1 feeds regulatory, financial, customer-facing or executive use; tier 2 is shared across teams; tier 3 is exploratory.
   Controls scale with tier, so the long tail costs almost nothing.
2. **Make ownership and classification required metadata.**
   A table cannot be promoted to a shared or production schema without an owner and a sensitivity classification, enforced in CI or by the deployment tool.
3. **Default-deny access, with self-service requests.**
   Access is granted to roles for a purpose, approved by the owner, and expires; see [Access Control and Row and Column Security](03-Access-Control-and-Row-and-Column-Security.md).
4. **Policies as code.**
   Masking rules keyed on classification tags, retention jobs keyed on data class, contract checks in producer CI; a policy that is not code is a hope.
5. **A small council with a decision log.**
   It meets to resolve disputes (conflicting definitions, risk acceptance) and records decisions where engineers can find them, not to review routine changes.

```mermaid
flowchart LR
    P[Policy decided by council] --> C[Encoded as code: tags, masking, retention, CI checks]
    C --> E[Enforced by the platform on every deploy and query]
    E --> M[Measured: coverage and outcome metrics]
    M --> R[Reviewed by council: gaps and exceptions]
    R --> P
```

### Measuring governance

Count what changes behavior, per tier:

- **Coverage**: share of tier-one assets with an owner, description, classification, contract, SLO and certification.
- **Control effectiveness**: share of classified PII columns that are masked for non-privileged roles; share of grants with an expiry.
- **Outcomes**: incidents caused by ungoverned upstream changes; quality SLO attainment for tier-one products; audit findings.
- **Friction**: median time from access request to grant; time for a new analyst to find the right table.

The friction metrics matter as much as the control metrics: governance that makes data hard to use pushes people into spreadsheets and private copies, which is less governed than before.
In regulated industries the bar is set externally; banks, for example, must meet the BCBS 239 principles for risk data aggregation, which require documented ownership, lineage and reconciliation of risk data.

## Worked examples

### Example 1: governance coverage from catalog metadata

A toy export of catalog metadata, one row per asset (DuckDB v2.0.1):

```sql
CREATE TABLE assets AS SELECT * FROM (VALUES
  ('finance.fct_revenue',        'finance',   1, 'ana',   true,  true,  true,  true,  true),
  ('finance.dim_account',        'finance',   1, 'ana',   true,  true,  false, true,  false),
  ('finance.stg_ledger',         'finance',   3, NULL,    false, true,  false, false, false),
  ('growth.fct_sessions',        'growth',    1, 'raj',   true,  false, true,  true,  true),
  ('growth.dim_user',            'growth',    1, NULL,    true,  false, false, false, false),
  ('growth.tmp_attribution_v2',  'growth',    3, NULL,    false, false, false, false, false),
  ('growth.rpt_funnel',          'growth',    2, 'raj',   true,  true,  false, false, true),
  ('ops.fct_shipments',          'ops',       2, 'lee',   false, true,  false, false, false),
  ('ops.dim_warehouse',          'ops',       2, 'lee',   true,  true,  false, false, false),
  ('ops.raw_scanner_events',     'ops',       3, NULL,    false, false, false, false, false)
) t(asset, domain, tier, owner, has_description, pii_classified, has_contract, has_slo, certified);

SELECT tier,
       COUNT(*)                                                     AS assets,
       ROUND(100.0 * AVG((owner IS NOT NULL)::INT), 0)              AS pct_owned,
       ROUND(100.0 * AVG(has_description::INT), 0)                 AS pct_described,
       ROUND(100.0 * AVG(pii_classified::INT), 0)                   AS pct_classified,
       ROUND(100.0 * AVG(has_contract::INT), 0)                     AS pct_contract,
       ROUND(100.0 * AVG(has_slo::INT), 0)                          AS pct_slo,
       ROUND(100.0 * AVG(certified::INT), 0)                        AS pct_certified
FROM assets
GROUP BY tier
ORDER BY tier;
```

| tier | assets | pct_owned | pct_described | pct_classified | pct_contract | pct_slo | pct_certified |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 75.0 | 100.0 | 50.0 | 50.0 | 75.0 | 50.0 |
| 2 | 3 | 100.0 | 67.0 | 100.0 | 0.0 | 0.0 | 33.0 |
| 3 | 3 | 0.0 | 0.0 | 33.0 | 0.0 | 0.0 | 0.0 |

Reporting by tier changes the story.
A single blended number (6 of 10 assets owned) suggests a middling program; the tier view shows that a tier-one asset is unowned and half of tier one is unclassified, while tier three, where gaps are acceptable, drags the average down.
Tier-two assets have no contracts or SLOs, which is consistent with a policy that requires them only for tier one.

### Example 2: turning metrics into a backlog

Metrics only matter if they produce work items with owners:

```sql
SELECT * FROM (
SELECT asset, tier,
       list_filter([CASE WHEN owner IS NULL THEN 'owner' END,
                    CASE WHEN NOT pii_classified THEN 'classification' END,
                    CASE WHEN NOT has_description THEN 'description' END,
                    CASE WHEN tier = 1 AND NOT has_contract THEN 'contract' END,
                    CASE WHEN tier = 1 AND NOT has_slo THEN 'slo' END], lambda x: x IS NOT NULL) AS missing
FROM assets
WHERE tier <= 2)
WHERE len(missing) > 0
ORDER BY tier, len(missing) DESC, asset;
```

| asset | tier | missing |
| :--- | ---: | :--- |
| growth.dim_user | 1 | [owner, classification, contract, slo] |
| finance.dim_account | 1 | [contract] |
| growth.fct_sessions | 1 | [classification] |
| ops.fct_shipments | 2 | [description] |

`growth.dim_user` is the priority: a tier-one user dimension with no owner and no PII classification is both a quality and a privacy risk.
Running this query in CI against the catalog export, and failing promotion of new tier-one assets that would appear in it, is what "policy as code" means in practice.
(DuckDB 2.0 uses the `lambda x: ...` syntax; the older `x -> ...` arrow is rejected by default.)

### Example 3: a RACI for four recurring decisions

A reasoned operating-model artifact for a mid-size company:

| Decision | Owner | Steward | Custodian (data eng) | Council |
| :--- | :--- | :--- | :--- | :--- |
| Classify a new column as PII | A | R | C (implements tag-driven masking) | I |
| Grant a team access to customer-level data | A | C | R (provisions role, sets expiry) | I |
| Change the definition of "active user" | A | R | C (implements and backfills) | C if cross-domain |
| Set retention for event data | C | C | R (implements deletion job) | A |

R is responsible, A accountable, C consulted, I informed.
Exactly one A per row is the rule that matters.

## Pitfalls

- Making the data team the owner of every dataset, so it is accountable for definitions it has no authority to decide.
- Starting with a long policy document and a review board, which is slower than the work it governs and gets bypassed.
- Applying tier-one controls to every exploratory table, which turns governance into friction and pushes data into private copies.
- Writing policies that are not enforced in code, so compliance depends on memory.
- Measuring governance by artifacts produced (policies, glossary terms) instead of coverage of critical assets and outcomes.
- Treating DMBOK as a checklist to implement in full rather than a map of areas to prioritize.
- Ignoring friction metrics, so access requests take weeks and people share credentials or extracts instead.

## Interview questions

> [!question]- gov-fundamentals-definition | What is data governance, and how does it differ from data management?
> Governance is the system of decision rights and accountability over data: who decides definitions, access, quality rules and risk.
> Data management is the execution: pipelines, models, security controls and storage.
> Governance checks that management follows the decisions.

> [!question]- gov-fundamentals-roles | Distinguish data owner, data steward and data custodian.
> The owner is accountable for the asset and approves access and risk, usually a business leader.
> The steward maintains definitions, quality rules and metadata.
> The custodian operates storage, pipelines and technical controls, usually data and platform engineers.

> [!question]- gov-fundamentals-owner-choice | Why should a business leader, not the data team, own a dataset like revenue?
> Ownership requires authority over the process that creates the data and over its definitions.
> The data team can implement and operate, but cannot decide what net revenue means or accept business risk.
> Assigning it the role makes it accountable without authority.

> [!question]- gov-fundamentals-dmbok | What is the DAMA-DMBOK wheel, and how is it useful to an engineer?
> It arranges 11 data management knowledge areas, such as architecture, modeling, security, metadata, master data and quality, around governance at the centre.
> For an engineer it is a map that names which discipline a problem belongs to and who should be involved.
> It is not a process to implement wholesale.

> [!question]- gov-fundamentals-operating-model | Compare centralized, decentralized and federated governance.
> Centralized gives consistency but becomes a bottleneck far from business context.
> Decentralized is fast but produces inconsistent definitions and controls.
> Federated sets minimum global standards with shared tooling and lets domains own their data within them.

> [!question]- gov-fundamentals-lightweight | How do you make governance lightweight in a fast-moving company?
> Tier assets so controls scale with criticality, require ownership and classification as metadata, default-deny access with self-service requests, and encode policies as code in CI and the platform.
> Keep a small council for disputes with a decision log.
> Measure friction as well as coverage.

> [!question]- gov-fundamentals-metrics | Which metrics show a governance program is working?
> Coverage of tier-one assets with owner, classification, contract and SLO; effectiveness such as share of PII columns masked.
> Outcomes such as incidents from ungoverned changes and audit findings.
> Friction such as time to grant access, because heavy governance drives people to ungoverned copies.

> [!question]- gov-fundamentals-tiering | Why tier data assets for governance?
> Controls cost effort and friction, and most tables are exploratory or short-lived.
> Tiering concentrates contracts, SLOs, certification and review on the assets with regulatory, financial or customer impact.
> The long tail gets only cheap automatic controls such as classification.

## Further reading

- DAMA International, DAMA-DMBOK: Data Management Body of Knowledge, 2nd edition (2017), chapters 1 and 3; see the [2024 revision notes](https://dama.org/dama-dmbok-revision/).
- Zhamak Dehghani, Data Mesh (O'Reilly, 2022), chapter 5 - federated computational governance.
- Basel Committee on Banking Supervision, [BCBS 239: Principles for effective risk data aggregation and risk reporting](https://www.bis.org/publ/bcbs239.htm) (2013).
- [Metadata Management and Data Catalogs](02-Metadata-Management-and-Data-Catalogs.md) - where ownership and classification are recorded.
- [Privacy Regulations for Data Engineers](05-Privacy-Regulations-for-Data-Engineers.md) - the external obligations governance must meet.

## Related in the library

- [The-Quant-Prep: Regulatory Reporting Pipeline](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/12-Regulatory-Reporting-Pipeline.md) - applied in finance: BCBS 239 risk-data aggregation and supervisory expectations.
