---
type: concept
track: [platform, pipelines, analytics]
tier: core
status: solid
prereqs: [pii-masking-and-anonymization]
est_hours: 1.5
aliases: [GDPR, CCPA, CPRA, HIPAA, DSAR, Data subject requests, Data residency, Records of processing]
sources: [Regulation (EU) 2016/679 (GDPR) Articles 5 6 9 12 15 17 20 25 30 32 33 35 44-49 and 83 https://gdpr-info.eu/, Commission Implementing Decision (EU) 2023/1795 on the EU-US Data Privacy Framework (10 July 2023), EU General Court Case T-553/23 Latombe v Commission (3 September 2025) and appeal C-703/25 P, California Attorney General - CCPA overview https://oag.ca.gov/privacy/ccpa, California Privacy Protection Agency - CPI adjustments effective 1 January 2025 https://cppa.ca.gov/regulations/cpi_adjustment.html, California Civil Code 1798.140(d) and 1798.155(a), 45 CFR 164.514 HIPAA de-identification and minimum necessary https://www.law.cornell.edu/cfr/text/45/164.514, 45 CFR 164.404 HIPAA breach notification to individuals, Examples executed on DuckDB v2.0.1]
---

# Privacy Regulations for Data Engineers

> [!IMPORTANT]
> This note is engineering guidance, not legal advice.
> It summarizes obligations as they affect pipeline and platform design, as of December 2026; laws, regulations and their interpretation change, and whether and how they apply to your organization is for your privacy and legal teams to decide.

## TL;DR

- GDPR, CCPA as amended by CPRA, and HIPAA differ in scope, but they turn into the same engineering capabilities: know what personal data you hold and where (inventory and lineage), why you hold it (purpose and legal basis), how long (retention), who may see it (access control), and be able to find, export, correct and delete one person's data on request.
- GDPR gives data subjects rights of access (Art. 15), rectification (Art. 16), erasure (Art. 17) and portability (Art. 20), answered without undue delay and within one month, extendable by two further months (Art. 12(3)); CCPA requires responses to know, delete and correct requests within 45 calendar days, extendable once by 45 days.
- Deletion is the hard requirement: a request must reach every copy, including derived tables, lakes with immutable files, backups and downstream processors, and the deletion must be provable.
- Data residency and transfers are infrastructure decisions: storage, processing, replicas, logs and support access all count, and transfers out of the EU need a Chapter V basis such as an adequacy decision (the EU-US Data Privacy Framework since July 2023) or standard contractual clauses.
- Records of processing (GDPR Art. 30) are metadata: purposes, data categories, recipients, transfers and retention per processing activity, best kept in the catalog next to the assets they describe.

## Learning objectives

- Summarize the GDPR, CCPA and HIPAA obligations that shape pipelines and platforms.
- Implement data subject access and deletion requests across warehouses and lakes.
- Handle data residency and cross-border transfers in platform design.
- Document processing for compliance using metadata the platform already has.

## Core concepts

### Why engineers need to know this

Privacy law is written in terms of purposes, rights and safeguards, but each obligation lands on a system someone built.
"Erase the data without undue delay" is a distributed deletion problem across dozens of tables, files and backups.
"Data protection by design and by default" (GDPR Art. 25) is an architecture review criterion.
"Notify the supervisory authority within 72 hours" (Art. 33) assumes you can tell, quickly, which personal data a breached bucket held.
Engineers who understand the obligations design systems where compliance is a query; engineers who do not create systems where it is a project.

### GDPR in engineering terms

GDPR applies to processing of personal data of people in the EU by organizations established in the EU, and to organizations outside the EU that offer goods or services to, or monitor, people in the EU.
The articles that most often shape data platforms:

| Article | Obligation | Engineering consequence |
| :--- | :--- | :--- |
| 5 | Principles: lawfulness, purpose limitation, data minimisation, accuracy, storage limitation, integrity and confidentiality, accountability | collect only needed columns; retention per data class; quality checks; access control and encryption; evidence of all of it |
| 6 and 9 | A lawful basis for every processing; special categories (health, biometrics, religion and others) prohibited unless an Art. 9(2) condition applies | purpose and basis recorded per dataset; special-category data isolated with stricter controls |
| 12(3) | Respond to rights requests without undue delay and within one month, extendable by two months with notice | a request workflow with tracking and deadlines |
| 15 and 20 | Access to one's data; portability in a structured, commonly used, machine-readable format | find all of a person's data across systems; export it as JSON or CSV |
| 16 | Rectification | correct values everywhere, including derived tables |
| 17 | Erasure without undue delay when a ground applies, with exceptions such as legal obligations and legal claims | deletion that propagates to every copy, with documented exceptions |
| 25 | Data protection by design and by default | pseudonymize early, minimise by default, restrict access by default |
| 28 | Processors act under contract on the controller's instructions | vendors and SaaS tools in the pipeline need contracts and deletion paths |
| 30 | Records of processing activities | metadata per processing activity, including retention and transfers |
| 32 | Security appropriate to risk, including pseudonymisation and encryption | encryption, access control, testing |
| 33 | Notify a personal data breach to the authority without undue delay and, where feasible, within 72 hours, unless unlikely to risk people's rights; processors notify controllers without undue delay | know what data each store holds; logs to scope a breach quickly |
| 35 | Data protection impact assessment for high-risk processing | design review artifacts for new data uses such as profiling |
| 44 to 49 | Transfers to third countries only with adequacy, appropriate safeguards (such as standard contractual clauses) or specific derogations | region pinning, transfer inventories |
| 83 | Fines up to 20 million euros or 4 percent of worldwide annual turnover, whichever is higher, for the most serious infringements | the reason the business cares |

Article 17's exceptions matter for design: erasure does not apply where processing is necessary for compliance with a legal obligation, for legal claims, and in a few other cases.
Invoices kept for tax law are the classic example, which is why erasure pipelines need a "redact or retain with justification" path, not just "delete".
Pseudonymized data remains personal data, as [PII, Masking and Anonymization](04-PII-Masking-and-Anonymization.md) explains, so it is in scope of every right above.

### CCPA as amended by CPRA

The California Consumer Privacy Act, substantially amended by the California Privacy Rights Act, applies to for-profit businesses doing business in California that meet any of three thresholds in Civil Code 1798.140(d): annual gross revenue above a threshold that started at 25 million dollars and is adjusted for inflation in odd-numbered years (26,625,000 dollars from 1 January 2025), buying, selling or sharing the personal information of 100,000 or more consumers or households, or deriving 50 percent or more of annual revenue from selling or sharing personal information.
Consumer rights, as the California Attorney General summarizes them:

- **Know** what personal information is collected, used, shared or sold.
- **Delete** personal information collected from the consumer, with the business also directing service providers to delete, subject to exceptions.
- **Correct** inaccurate personal information.
- **Opt out of sale or sharing**, including through a browser-level global privacy control signal; "sharing" means disclosure for cross-context behavioral advertising.
- **Limit** the use of sensitive personal information to specified purposes.
- **Non-discrimination** for exercising these rights.

Timelines: requests to know, delete and correct are answered within 45 calendar days, extendable by 45 more with notice; opt-out requests are honored as soon as feasibly possible and within 15 business days.
The California Privacy Protection Agency, created by CPRA, enforces alongside the Attorney General; administrative fines are up to 2,663 dollars per violation and up to 7,988 dollars per intentional violation or violation involving consumers the business knows are under 16, as adjusted from 1 January 2025.
The engineering differences from GDPR are mostly the opt-out machinery: a consent and preference store that every downstream activation (ad audiences, reverse ETL to marketing tools) must check before sending data.

### HIPAA

HIPAA's Privacy and Security Rules apply to covered entities (health plans, clearinghouses and most healthcare providers) and their business associates, and govern protected health information (PHI).
Points that shape data platforms:

- **Business associate agreements**: any vendor that handles PHI on a covered entity's behalf, including a cloud warehouse, needs one, and the vendor's service must be in scope of it.
- **Minimum necessary** (45 CFR 164.514(d)): uses and disclosures are limited to what is reasonably necessary for the purpose, which maps directly to column-level security and purpose-specific views.
- **De-identification** (45 CFR 164.514(b)) has two routes.
  Safe Harbor removes 18 categories of identifiers, including geographic units smaller than a state (the first three ZIP digits may stay only if that area has more than 20,000 people), all date elements except year, ages over 89 (which may be grouped as 90 or older), and contact, account, device and biometric identifiers, and requires no actual knowledge that the remainder could identify someone.
  Expert Determination has a qualified expert apply statistical methods, conclude the re-identification risk is very small, and document it.
- **Breach notification** to affected individuals without unreasonable delay and no later than 60 calendar days after discovery (45 CFR 164.404).

### Data subject request pipelines

Rights requests at scale need a pipeline, not a ticket queue:

```mermaid
flowchart LR
    I[Intake: web form, email, global privacy control] --> V[Verify identity]
    V --> R[Resolve identifiers: customer id, emails, device ids, hashed ids]
    R --> REG[Registry of systems holding personal data, from the catalog]
    REG --> F[Fan out tasks per system: export, correct, delete, opt out]
    F --> E[Execute: warehouse, lake, SaaS tools, processors]
    E --> X[Exceptions: legal holds, retention obligations]
    E --> C[Verify: search every system for every identifier]
    C --> RESP[Respond to the person within the deadline]
    C --> LOG[Request log: what was done where, without re-storing the erased data]
```

- **Identity resolution** comes first and is the step most often done badly: the person is known by an account id, several emails, device ids and perhaps hashed identifiers in ad platforms; missing one identifier leaves data behind.
  Entity resolution techniques are in [Master and Reference Data Management](07-Master-and-Reference-Data-Management.md).
- **A registry of systems** that hold personal data, keyed by identifier type, is the fan-out list; the catalog's classification tags and lineage are the natural source.
- **Execution order** matters: delete dependent data that is found through a mapping (events found through device ids) before deleting the mapping itself.
- **Exceptions** are explicit: data under legal hold or a retention obligation is redacted or retained with a recorded justification.
- **The request log** records what was done to which system and how many rows, but not the erased values themselves, or the log becomes the new copy.

How deletion physically happens in immutable lake files, backups and time travel is the subject of [Data Retention and Deletion](06-Data-Retention-and-Deletion.md).

### Data residency and cross-border transfers

Residency requirements come from law (GDPR Chapter V, sector rules, national laws) and from contracts.
In a platform, "where the data is" includes more than the primary table:

- storage location of tables, files, replicas and backups;
- where queries execute, including serverless compute and cross-region federation;
- logs, query histories and caches that contain values;
- monitoring and observability vendors that receive samples;
- support and on-call staff who can access data from other countries.

Under GDPR, transfers to a third country need a basis: an adequacy decision (Art. 45), appropriate safeguards such as standard contractual clauses or binding corporate rules (Art. 46 and 47), or narrow derogations (Art. 49).
For the United States, the Commission's adequacy decision for the EU-US Data Privacy Framework (10 July 2023) covers transfers to US organizations certified under it; the EU General Court dismissed an annulment action against it on 3 September 2025 (Latombe), and an appeal to the Court of Justice is pending, so transfer designs should keep a fallback such as standard contractual clauses.
Engineering patterns: region-pinned datasets per jurisdiction, pseudonymization before data leaves a region, aggregate-only cross-region flows, and policies that block cross-region replication of tagged datasets.

### Records of processing as metadata

GDPR Art. 30(1) requires a controller's records to include the purposes of processing, the categories of data subjects and personal data, the categories of recipients, third-country transfers, the envisaged erasure time limits where possible, and a general description of security measures.
Organizations under 250 employees are exempt only if their processing is occasional, unlikely to create risk, and excludes special categories and criminal data.
Most of those fields are already metadata in a governed platform: classification tags give data categories, lineage and grants give recipients, region tags give transfers, retention policies give erasure limits.
Generating the records from the catalog, instead of maintaining a spreadsheet, keeps them true, and [Data Governance Fundamentals](01-Data-Governance-Fundamentals.md) covers the ownership model that keeps the catalog itself current.

## Worked examples

### Example 1: an access request across five tables

A small platform with customers, devices, web events, support tickets and invoices (DuckDB v2.0.1).
The identity map resolves every identifier the person is known by, once per request:

```sql
CREATE TABLE customers AS SELECT * FROM (VALUES
  (1, 'alice@example.com', 'Alice Ng', 'DE'), (2, 'bob@example.com', 'Bob Li', 'FR'), (3, 'carol@example.com', 'Carol Diaz', 'US')
) t(customer_id, email, full_name, country);
CREATE TABLE devices AS SELECT * FROM (VALUES ('d-91', 1), ('d-92', 1), ('d-77', 2)) t(device_id, customer_id);
CREATE TABLE web_events AS SELECT * FROM (VALUES
  (1001, 'd-91', 'view'), (1002, 'd-92', 'cart'), (1003, 'd-77', 'view'), (1004, 'd-91', 'purchase'), (1005, NULL, 'view')
) t(event_id, device_id, action);
CREATE TABLE support_tickets AS SELECT * FROM (VALUES
  (501, 'alice@example.com', 'Refund please, my phone is +49 30 1234567'), (502, 'carol@example.com', 'Login issue')
) t(ticket_id, requester_email, body);
CREATE TABLE invoices AS SELECT * FROM (VALUES
  (9001, 1, 'Alice Ng', 120.00, DATE '2026-02-01'), (9002, 2, 'Bob Li', 80.00, DATE '2026-03-01')
) t(invoice_id, customer_id, billing_name, amount, issued_on);
CREATE MACRO subject_ids(cid) AS TABLE
  SELECT 'customer_id' AS id_type, CAST(customer_id AS VARCHAR) AS id_value FROM customers WHERE customer_id = cid
  UNION ALL SELECT 'email', email FROM customers WHERE customer_id = cid
  UNION ALL SELECT 'device_id', device_id FROM devices WHERE customer_id = cid;

SELECT * FROM subject_ids(1) ORDER BY id_type, id_value;
```

| id_type | id_value |
| :--- | :--- |
| customer_id | 1 |
| device_id | d-91 |
| device_id | d-92 |
| email | alice@example.com |

```sql
SELECT 'customers' AS tbl, COUNT(*) AS rows FROM customers WHERE customer_id = 1
UNION ALL SELECT 'devices', COUNT(*) FROM devices WHERE customer_id = 1
UNION ALL SELECT 'web_events', COUNT(*) FROM web_events
          WHERE device_id IN (SELECT id_value FROM subject_ids(1) WHERE id_type = 'device_id')
UNION ALL SELECT 'support_tickets', COUNT(*) FROM support_tickets
          WHERE requester_email IN (SELECT id_value FROM subject_ids(1) WHERE id_type = 'email')
UNION ALL SELECT 'invoices', COUNT(*) FROM invoices WHERE customer_id = 1
ORDER BY tbl;
```

| tbl | rows |
| :--- | ---: |
| customers | 1 |
| devices | 2 |
| invoices | 1 |
| support_tickets | 1 |
| web_events | 3 |

The web events carry no customer id at all; they are only reachable through the device mapping, which is exactly the data an access request based on "search by customer id" would miss.
The support ticket body also contains a phone number that appears in no structured column, which is why free text must be classified as sensitive by default.

### Example 2: erasure with a retention exception and verification

```sql
CREATE TABLE deletion_log(request_id VARCHAR, tbl VARCHAR, action VARCHAR, rows BIGINT);
BEGIN TRANSACTION;
CREATE TEMP TABLE ids AS SELECT * FROM subject_ids(1);
INSERT INTO deletion_log SELECT 'dsr-2026-0042', 'web_events', 'delete', COUNT(*) FROM web_events
  WHERE device_id IN (SELECT id_value FROM ids WHERE id_type = 'device_id');
DELETE FROM web_events WHERE device_id IN (SELECT id_value FROM ids WHERE id_type = 'device_id');
INSERT INTO deletion_log SELECT 'dsr-2026-0042', 'support_tickets', 'delete', COUNT(*) FROM support_tickets
  WHERE requester_email IN (SELECT id_value FROM ids WHERE id_type = 'email');
DELETE FROM support_tickets WHERE requester_email IN (SELECT id_value FROM ids WHERE id_type = 'email');
-- invoices are kept under a legal retention obligation: redact the name, keep the record
INSERT INTO deletion_log SELECT 'dsr-2026-0042', 'invoices', 'redact (retention obligation)', COUNT(*) FROM invoices WHERE customer_id = 1;
UPDATE invoices SET billing_name = '[erased]' WHERE customer_id = 1;
INSERT INTO deletion_log SELECT 'dsr-2026-0042', 'devices', 'delete', COUNT(*) FROM devices WHERE customer_id = 1;
DELETE FROM devices WHERE customer_id = 1;
INSERT INTO deletion_log SELECT 'dsr-2026-0042', 'customers', 'delete', COUNT(*) FROM customers WHERE customer_id = 1;
DELETE FROM customers WHERE customer_id = 1;
COMMIT;
SELECT * FROM deletion_log ORDER BY tbl;
```

| request_id | tbl | action | rows |
| :--- | :--- | :--- | ---: |
| dsr-2026-0042 | customers | delete | 1 |
| dsr-2026-0042 | devices | delete | 2 |
| dsr-2026-0042 | invoices | redact (retention obligation) | 1 |
| dsr-2026-0042 | support_tickets | delete | 1 |
| dsr-2026-0042 | web_events | delete | 3 |

The verification searches every table for every identifier the person had, including free-text matches:

```sql
SELECT 'customers' AS tbl, COUNT(*) AS remaining FROM customers WHERE customer_id = 1 OR email = 'alice@example.com'
UNION ALL SELECT 'devices', COUNT(*) FROM devices WHERE customer_id = 1 OR device_id IN ('d-91', 'd-92')
UNION ALL SELECT 'web_events', COUNT(*) FROM web_events WHERE device_id IN ('d-91', 'd-92')
UNION ALL SELECT 'support_tickets', COUNT(*) FROM support_tickets WHERE requester_email = 'alice@example.com' OR body ILIKE '%alice%'
UNION ALL SELECT 'invoices (name)', COUNT(*) FROM invoices WHERE billing_name ILIKE '%alice%'
ORDER BY tbl;
```

| tbl | remaining |
| :--- | ---: |
| customers | 0 |
| devices | 0 |
| invoices (name) | 0 |
| support_tickets | 0 |
| web_events | 0 |

Each output was identical on two runs.
Three design points carry over to real platforms.
The identifiers are captured before anything is deleted, because deleting `devices` first would make the web events unreachable and leave them behind.
The invoice is redacted rather than deleted, with the legal basis recorded in the log, which is the Article 17(3) exception made explicit.
The deletion log stores the request id, table, action and count, never the erased values; the identifiers used for verification live only in the request's working state and expire with it.
In a lakehouse, the `DELETE` statements above only write delete files or deletion vectors; the physical purge of old files, snapshots and backups is what [Data Retention and Deletion](06-Data-Retention-and-Deletion.md) covers.

### Example 3: a residency review of one pipeline

A reasoned review of a pipeline that loads EU customer events into a warehouse in an EU region:

- Primary tables are pinned to an EU region, but the BI tool's extract cache runs in a US region: a transfer that needs a Chapter V basis or a configuration change.
- The observability vendor receives sampled rows for anomaly profiles: personal data leaves the region; configure metadata-only monitoring or confirm the vendor's processing location and contract.
- Backups replicate to a second EU region: fine for residency, but in scope for erasure timelines.
- An offshore on-call team can query production: European regulators generally treat remote access from a third country as a transfer; route on-call access through masked views or EU staff.

## Pitfalls

- Treating compliance as a legal document instead of capabilities the platform must have: inventory, lineage, retention, access control and per-person find, export and delete.
- Resolving a person only by account id, so device, email and hashed identifiers leave data behind.
- Deleting the identity mapping before the data found through it.
- Writing erased values into the deletion log or a ticket, which recreates the data.
- Forgetting processors and SaaS tools that received the data through reverse ETL or exports.
- Ignoring logs, caches, extracts and vendor samples when reasoning about residency.
- Calling pseudonymized datasets out of scope for rights requests.
- Hard-coding thresholds and deadlines from old blog posts; CCPA monetary thresholds are adjusted every odd-numbered year.

## Interview questions

> [!question]- gov-privacy-common-capabilities | What engineering capabilities do GDPR, CCPA and HIPAA have in common?
> A data inventory with classification and lineage, purpose and retention per dataset, access control, and the ability to find, export, correct and delete one person's data.
> Each law adds specifics, such as opt-out of sale under CCPA or minimum necessary under HIPAA.
> Build the capabilities once and map each law onto them.

> [!question]- gov-privacy-deadlines | What are the response deadlines for access and deletion requests under GDPR and CCPA?
> GDPR: without undue delay and within one month, extendable by two further months with notice, under Article 12(3).
> CCPA: 45 calendar days, extendable once by 45 days with notice; opt-outs within 15 business days.
> The pipeline must track each request against its deadline.

> [!question]- gov-privacy-erasure-exceptions | Must you always delete everything when someone invokes the GDPR right to erasure?
> No.
> Article 17(3) excludes processing necessary for a legal obligation, legal claims and some public-interest purposes, such as invoices kept for tax law.
> The pipeline redacts or retains such records with a recorded justification and deletes the rest.

> [!question]- gov-privacy-identity | Why is identity resolution the hardest step of a data subject request?
> A person appears under many identifiers: account ids, several emails, device ids, hashed ids in ad tools and free text.
> Missing one leaves data behind, as event data reachable only through device ids shows.
> Resolve all identifiers first, then fan out using a registry of systems keyed by identifier type.

> [!question]- gov-privacy-residency | Data is stored in an EU region. What else must you check before calling it resident?
> Where queries execute, replicas and backups, logs and caches holding values, vendors receiving samples, and remote access by staff in other countries.
> Each can be a transfer needing a Chapter V basis.
> Pin datasets by region and block cross-region flows for tagged data.

> [!question]- gov-privacy-dpf | What is the legal basis for EU to US transfers in 2026, and why keep a fallback?
> The Commission's adequacy decision for the EU-US Data Privacy Framework of July 2023, for certified US organizations.
> The General Court upheld it in September 2025, but an appeal to the Court of Justice is pending, and the two previous frameworks were invalidated.
> Keep standard contractual clauses ready.

> [!question]- gov-privacy-ropa | How can a data platform produce GDPR records of processing instead of a spreadsheet?
> Article 30 needs purposes, data categories, recipients, transfers, retention and security measures per processing activity.
> Classification tags, lineage, grants, region tags and retention policies already hold most of it.
> Generate the records from the catalog so they stay true.

> [!question]- gov-privacy-hipaa-deid | What are HIPAA's two de-identification routes?
> Safe Harbor removes 18 identifier categories, such as dates except year and geography below state with a 3-digit ZIP exception above 20,000 people, with no actual knowledge of re-identification risk.
> Expert Determination has a qualified expert show and document that re-identification risk is very small.
> Safe Harbor is mechanical; Expert Determination keeps more utility.

## Further reading

- [GDPR full text with recitals](https://gdpr-info.eu/) - Articles 5, 12, 15 to 17, 20, 25, 30, 33, 35 and Chapter V.
- California Attorney General, [CCPA overview](https://oag.ca.gov/privacy/ccpa), and California Privacy Protection Agency, [CPI-adjusted thresholds](https://cppa.ca.gov/regulations/cpi_adjustment.html).
- [45 CFR 164.514](https://www.law.cornell.edu/cfr/text/45/164.514) - HIPAA de-identification and minimum necessary.
- [Data Retention and Deletion](06-Data-Retention-and-Deletion.md) - physical deletion in lakes, backups and time travel.
- [PII, Masking and Anonymization](04-PII-Masking-and-Anonymization.md) - pseudonymization versus anonymization.

## Related in the library

- [The-Data-Scientist: Ethics, Privacy and Responsible Data Science](https://github.com/shreejitverma/The-Data-Scientist/blob/main/01-Foundations-and-Workflow/06-Ethics-Privacy-and-Responsible-Data-Science.md) - purpose limitation, minimization and re-identification risk for analysts.
