---
type: concept
track: [platform, pipelines, analytics]
tier: advanced
status: solid
prereqs: [data-governance-fundamentals]
est_hours: 1.5
aliases: [MDM, Master data management, Golden record, Entity resolution, Record linkage, Survivorship, Reference data, Code sets]
sources: [DAMA-DMBOK 2nd ed. ch. 10 Reference and Master Data, Dreibelbis et al. - Enterprise Master Data Management - An SOA Approach to Managing Core Information (IBM Press 2008), Fellegi and Sunter - A Theory for Record Linkage - Journal of the American Statistical Association 64(328) 1969, Christen - Data Matching (Springer 2012), DuckDB documentation - Text functions (jaro_winkler_similarity) https://duckdb.org/docs/stable/sql/functions/text, ISO 4217 Currency codes https://www.iso.org/iso-4217-currency-codes.html, ISO 3166 Country codes https://www.iso.org/iso-3166-country-codes.html, Examples executed on DuckDB v2.0.1]
---

# Master and Reference Data Management

## TL;DR

- Master data describes the core entities a business transacts with (customers, products, suppliers, locations, employees); reference data is the small, slowly changing set of codes that classify everything else (countries, currencies, units, status codes).
- Master data management (MDM) exists because each operational system keeps its own copy of the same entities, so "how many customers do we have" has as many answers as there are systems.
- The four MDM implementation styles trade intrusiveness for control: registry (an index of matches, sources untouched), consolidation (a golden copy for analytics), coexistence (golden copy synced back to sources) and centralized or transaction hub (the hub is the system of record).
- Entity resolution is standardize, block, compare, decide, cluster: block to avoid comparing every pair, score pairs with explicit rules or a probabilistic model, and take the transitive closure so A matching B and B matching C puts all three together.
- Survivorship builds the golden record field by field (most trusted source, most recent, most frequent), and a crosswalk from source keys to stable master ids is what analytical pipelines actually join on.

## Learning objectives

- Explain master data management styles and when each fits.
- Design entity resolution and golden records with field-level survivorship.
- Manage reference data and code sets, including versioned standards.
- Integrate MDM outputs with analytical pipelines and slowly changing dimensions.

## Core concepts

### Master data, reference data, and why they need management

| | Master data | Reference data | Transactional data |
| :--- | :--- | :--- | :--- |
| Examples | customer, product, supplier, account, location | country, currency, unit of measure, order status, industry code | orders, payments, events |
| Volume | thousands to hundreds of millions | tens to thousands of values | billions |
| Change rate | slow to moderate | rare, often by external standard | constant, append-mostly |
| Main problem | the same entity is recorded differently in many systems | different systems use different codes for the same thing | correctness and volume |

A company's CRM, billing system and web shop each create customers independently.
Jonathan Smith in the CRM is Jon Smith in billing and J. Smith on the web, with different ids, slightly different emails and phone formats.
Without MDM, revenue per customer, churn and marketing reach are wrong in ways that are hard to see, because each system is internally consistent.
Reference data fails the same way at smaller scale: one system writes `UK`, another `GB`, a third `826`, and joins on country silently drop rows.

### MDM implementation styles

DMBOK and the MDM literature describe a spectrum of architectures, usually named as four styles:

```mermaid
flowchart LR
    subgraph Registry
        R1[Sources keep their data] --> RI[Hub stores only match links and ids]
    end
    subgraph Consolidation
        C1[Sources] --> CH[Hub builds golden records for analytics]
    end
    subgraph Coexistence
        X1[Sources] <--> XH[Hub builds golden records and syncs them back]
    end
    subgraph Centralized
        T1[Applications] --> TH[Hub is the system of record: create and update here]
    end
```

| Style | Where the golden record lives | Who writes master data | Intrusiveness | Typical use |
| :--- | :--- | :--- | :--- | :--- |
| Registry | nowhere physically; a cross-reference index plus a federated view | each source | lowest | quick cross-system identity, read-only |
| Consolidation | the hub, downstream of sources | sources; the hub is read-only | low | analytics and reporting, the usual data-platform style |
| Coexistence | the hub, with changes synced back to sources | sources and hub | medium | improving operational quality gradually |
| Centralized (transaction hub) | the hub, as system of record | the hub only; sources consume | highest | greenfield or regulated domains needing one authority |

Data engineering teams almost always start with consolidation: match and merge in the warehouse, publish a golden customer dimension and a crosswalk, change nothing upstream.
Its limit is that source systems stay inconsistent, so the same matching work repeats forever; coexistence and centralized styles fix quality at the source at the cost of changing operational applications and their teams' processes.

### Entity resolution

Entity resolution (record linkage, deduplication) decides which records refer to the same real-world entity.
The pipeline:

```mermaid
flowchart LR
    S[Source records] --> N[Standardize: case, punctuation, phone and address formats]
    N --> B[Block: candidate pairs share a cheap key]
    B --> C[Compare: field similarities per pair]
    C --> D{Decide: rules or probabilistic score}
    D -- match --> G[Graph of matches]
    D -- possible --> H[Human review queue]
    D -- non-match --> X[Discard]
    G --> K[Cluster: connected components]
    K --> SV[Survivorship: golden record per cluster]
    SV --> XW[Crosswalk: source key to master id]
```

- **Standardize** first; most matching quality comes from normalization (lower-casing emails, digits-only phone numbers with a country code, parsed addresses), not from clever similarity functions.
- **Block** to make it tractable: comparing all pairs of $n$ records is $n(n-1)/2$ comparisons, which is 5 trillion for 3.2 million records; comparing only within blocks (same postcode, same email domain, same phonetic name code) cuts that by orders of magnitude.
  The cost is recall: a true match that falls in different blocks is never compared, so production systems use several blocking keys and union the candidates.
- **Compare** fields with appropriate measures: exact match for emails and phone numbers, Jaro-Winkler or edit distance for names, numeric distance for dates.
- **Decide** with deterministic rules (explainable, easy to start with) or a probabilistic model in the Fellegi-Sunter tradition, which weighs agreement on each field by how informative it is and splits pairs into match, possible match and non-match by two thresholds.
  The middle band goes to human review, whose decisions become training data and override rules.
- **Cluster** by transitive closure: if A matches B and B matches C, all three are one entity even when A and C look different.
  Closure also amplifies errors, since one false link merges two large clusters, so production systems cap cluster sizes, flag clusters with conflicting strong identifiers, and allow manual splits.

The DE-side mechanics of keys used in the outputs are covered in [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md).

### Survivorship and golden records

A golden record is assembled per field, because no source is best at everything:

| Field | Typical rule | Reason |
| :--- | :--- | :--- |
| Legal name | most trusted source, then most recent | CRM is curated; web sign-ups are free text |
| Email | most recent, or most recent verified | people change email; recency tracks reality |
| Phone | most frequent non-null | agreement across sources signals correctness |
| Address | most recent from a source with address validation | moves happen; validated addresses are reliable |
| Marketing consent | most restrictive | legal safety beats completeness |

Rules are business decisions owned by the data steward from [Data Governance Fundamentals](01-Data-Governance-Fundamentals.md), and they must be deterministic, with explicit tiebreakers, so the golden record does not flicker between runs.

### Stable master ids

Pipelines need a master id that does not change when matching reruns.
Clusters change: new records join, links are added or removed, two clusters merge, one splits.
Common rules:

- On a **merge**, keep the older master id as the survivor and record the retired id with a pointer to it, so facts keyed on the retired id can be remapped.
- On a **split**, the larger part keeps the id and the smaller part gets a new one.
- Never derive the master id from cluster contents (such as the smallest member key) without persisting it, or a new early record silently renames the cluster.

The crosswalk (source system, source key, master id, valid from, valid to) is versioned like a type 2 slowly changing dimension, so historical facts can be attributed to the entity as it was understood at the time; see [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md).

### Reference data and code sets

Reference data is small but everywhere, and it is often defined externally: ISO 3166 for countries, ISO 4217 for currencies, industry classifications, internal status codes.
Managing it well means:

- **One governed reference table per code set**, with a steward, a source (the external standard and its version) and a change process.
- **Mapping tables per source system** from local values (`UK`, `KN`, `$`) to the standard code; unmapped values are a data quality failure, not a default.
- **Versioning with validity ranges**: standards change, and codes are withdrawn or added; when Croatia adopted the euro on 1 January 2023, the kuna (`HRK`) stopped being a valid currency for new transactions, while historical data must still resolve.
- **Distribution**: reference tables are published to every system and every warehouse layer from one place, or each copy drifts.

### Integrating MDM with analytical pipelines

```mermaid
flowchart LR
    SRC[Operational sources] --> RAW[Raw and staging]
    RAW --> ER[Entity resolution and survivorship]
    ER --> XW[(Crosswalk: source key to master id, SCD2)]
    ER --> GD[(Golden dimension: dim_customer, SCD2)]
    RAW --> F[Facts keyed by source keys]
    F --> J[Join facts to crosswalk on source key and event time]
    XW --> J
    J --> FM[Facts keyed by master id]
    GD --> BI[Marts and BI]
    FM --> BI
    ER -. corrections .-> SRC
```

- Facts keep their source keys and are mapped to master ids through the crosswalk, so a cluster merge remaps history without reloading facts.
- The golden dimension is a type 2 SCD, so a customer's attributes at the time of each order are preserved.
- Match decisions and survivorship results are recomputed incrementally for new and changed records, with full rebuilds reserved for rule changes.
- In coexistence style, corrections flow back to sources through their APIs, which is where data contracts and ownership from [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) matter.

## Worked examples

### Example 1: standardize, block and match

Seven customer records from three systems (DuckDB v2.0.1):

```sql
CREATE TABLE source_records AS SELECT * FROM (VALUES
  ('crm',     'C-17',  'Jonathan Smith', 'jon.smith@acme.com',  '+1 (415) 555-0101', '94107', TIMESTAMP '2025-03-01'),
  ('billing', 'B-902', 'Jon Smith',      'JON.SMITH@ACME.COM',  '415-555-0101',      '94107', TIMESTAMP '2026-06-12'),
  ('web',     'W-55',  'J. Smith',       'jsmith@gmail.com',    '4155550101',        '94107', TIMESTAMP '2026-09-30'),
  ('crm',     'C-18',  'Maria Garcia',   'maria.g@example.org', '+1 212 555 0199',   '10001', TIMESTAMP '2024-11-20'),
  ('web',     'W-56',  'Maria Garcia',   'mgarcia@example.net', NULL,                '10001', TIMESTAMP '2026-10-02'),
  ('billing', 'B-903', 'Mario Garcia',   'mario@example.com',   '+1 305 555 0142',   '33101', TIMESTAMP '2026-01-15'),
  ('web',     'W-57',  'Priya Patel',    'priya@example.com',   '+44 20 7946 0958',  'EC1A',  TIMESTAMP '2026-08-08')
) t(source, source_id, name, email, phone, postcode, updated_at);
CREATE TABLE source_trust AS SELECT * FROM (VALUES ('crm', 1), ('billing', 2), ('web', 3)) t(source, trust_rank);

CREATE TABLE std AS
SELECT source, source_id, name, updated_at, postcode,
       lower(trim(email))                                        AS email_n,
       CASE WHEN length(regexp_replace(phone, '[^0-9]', '', 'g')) = 10          -- national US number
            THEN '1' || regexp_replace(phone, '[^0-9]', '', 'g')
            ELSE regexp_replace(phone, '[^0-9]', '', 'g') END               AS phone_n,
       lower(regexp_replace(name, '[^A-Za-z ]', '', 'g'))         AS name_n,
       source || ':' || source_id                                 AS rid
FROM source_records;

CREATE TABLE pairs AS
SELECT a.rid AS rid_a, b.rid AS rid_b,
       a.email_n = b.email_n                                       AS email_match,
       a.phone_n = b.phone_n                                       AS phone_match,
       ROUND(jaro_winkler_similarity(a.name_n, b.name_n), 3)       AS name_sim,
       (a.email_n = b.email_n) OR (a.phone_n = b.phone_n)
         OR (jaro_winkler_similarity(a.name_n, b.name_n) >= 0.95)  AS is_match
FROM std a JOIN std b ON a.postcode = b.postcode AND a.rid < b.rid;
SELECT * FROM pairs ORDER BY rid_a, rid_b;
```

| rid_a | rid_b | email_match | phone_match | name_sim | is_match |
| :--- | :--- | :--- | :--- | ---: | :--- |
| billing:B-902 | crm:C-17 | true | true | 0.839 | true |
| billing:B-902 | web:W-55 | false | true | 0.933 | true |
| crm:C-17 | web:W-55 | false | true | 0.548 | true |
| crm:C-18 | web:W-56 | false | NULL | 1.0 | true |

Blocking on postcode turned 21 possible pairs into 4 candidates.
Standardization did the heavy lifting: the three Smith phone numbers only match after stripping punctuation and adding the country code, and the CRM and billing emails only match after lower-casing.
The name similarity between "jonathan smith" and "j smith" is only 0.548, so a name-only rule would have missed the web record; the phone number carries it.
The last pair is the risky one: two "Maria Garcia" records in the same postcode with different emails and one missing phone match on name alone, which in a dense postcode with a common name is a plausible false merge and belongs in a human review queue.
Mario Garcia in another postcode is never compared, which is right here but shows how blocking trades recall for cost.

### Example 2: clusters, golden records and the crosswalk

Transitive closure with a recursive CTE propagates each record's smallest reachable id:

```sql
CREATE TABLE edges AS
SELECT rid_a AS src, rid_b AS dst FROM pairs WHERE is_match
UNION SELECT rid_b, rid_a FROM pairs WHERE is_match;
CREATE TABLE clusters AS
WITH RECURSIVE reach(rid, root) AS (
  SELECT rid, rid FROM std
  UNION
  SELECT e.dst, r.root FROM reach r JOIN edges e ON e.src = r.rid
)
SELECT rid, MIN(root) AS cluster_id FROM reach GROUP BY rid;
SELECT cluster_id, list(rid ORDER BY rid) AS members FROM clusters GROUP BY cluster_id ORDER BY cluster_id;
```

| cluster_id | members |
| :--- | :--- |
| billing:B-902 | ['billing:B-902', 'crm:C-17', 'web:W-55'] |
| billing:B-903 | ['billing:B-903'] |
| crm:C-18 | ['crm:C-18', 'web:W-56'] |
| web:W-57 | ['web:W-57'] |

`UNION` (not `UNION ALL`) in the recursive CTE stops the recursion when no new (record, root) pairs appear, so cycles in the match graph terminate.
Field-level survivorship then builds one golden record per cluster:

```sql
CREATE TABLE golden AS
SELECT 'M-' || dense_rank() OVER (ORDER BY c.cluster_id) AS master_id,
       arg_min(s.name, (t.trust_rank, -epoch(s.updated_at)))          AS name,      -- most trusted source, then newest
       arg_max(s.email_n, s.updated_at)                               AS email,     -- most recent
       mode(s.phone_n) FILTER (WHERE s.phone_n IS NOT NULL)            AS phone,     -- most frequent non-null
       COUNT(*)                                                        AS source_records
FROM std s JOIN clusters c USING (rid) JOIN source_trust t USING (source)
GROUP BY c.cluster_id;
SELECT * FROM golden ORDER BY master_id;
```

| master_id | name | email | phone | source_records |
| :--- | :--- | :--- | :--- | ---: |
| M-1 | Jonathan Smith | jsmith@gmail.com | 14155550101 | 3 |
| M-2 | Mario Garcia | mario@example.com | 13055550142 | 1 |
| M-3 | Maria Garcia | mgarcia@example.net | 12125550199 | 2 |
| M-4 | Priya Patel | priya@example.com | 442079460958 | 1 |

The name comes from the CRM (most trusted), while the email comes from the newest record, the web sign-up; if the business prefers a verified work email, the rule changes to "most trusted source", and the result becomes `jon.smith@acme.com`.
That choice is the steward's, which is why survivorship rules are configuration owned by the business rather than code buried in a model.
The crosswalk is what downstream pipelines join on:

```sql
SELECT g.master_id, s.source, s.source_id
FROM std s JOIN clusters c USING (rid)
JOIN (SELECT 'M-' || dense_rank() OVER (ORDER BY cluster_id) AS master_id, cluster_id
      FROM (SELECT DISTINCT cluster_id FROM clusters)) g USING (cluster_id)
ORDER BY g.master_id, s.source, s.source_id;
```

| master_id | source | source_id |
| :--- | :--- | :--- |
| M-1 | billing | B-902 |
| M-1 | crm | C-17 |
| M-1 | web | W-55 |
| M-2 | billing | B-903 |
| M-3 | crm | C-18 |
| M-3 | web | W-56 |
| M-4 | web | W-57 |

These `M-n` ids are derived from cluster order for the example and would change if a new record sorted earlier; a production system persists master ids and applies the merge and split rules above.
All outputs were identical on two runs.

### Example 3: reference data with mappings and validity

```sql
CREATE TABLE ref_currency AS SELECT * FROM (VALUES
  ('EUR', 'Euro',          DATE '1999-01-01', NULL),
  ('HRK', 'Croatian kuna', DATE '1994-05-30', DATE '2023-01-01'),
  ('USD', 'US dollar',     DATE '1900-01-01', NULL)
) t(code, name, valid_from, valid_to);
CREATE TABLE currency_map AS SELECT * FROM (VALUES
  ('pos_eu', 'EURO', 'EUR'), ('pos_eu', 'KN', 'HRK'), ('webshop', 'usd', 'USD'), ('webshop', '$', 'USD')
) t(source, source_value, code);
CREATE TABLE payments AS SELECT * FROM (VALUES
  (1, 'pos_eu',  'KN',   DATE '2022-12-30'),
  (2, 'pos_eu',  'KN',   DATE '2023-01-03'),
  (3, 'pos_eu',  'EURO', DATE '2023-01-03'),
  (4, 'webshop', '$',    DATE '2026-05-01'),
  (5, 'webshop', 'US$',  DATE '2026-05-01')
) t(payment_id, source, currency_raw, paid_on);

SELECT p.payment_id, p.source, p.currency_raw, m.code,
       CASE WHEN m.code IS NULL THEN 'unmapped source value'
            WHEN r.code IS NULL THEN 'code not valid on payment date'
            ELSE 'ok' END AS status
FROM payments p
LEFT JOIN currency_map m ON m.source = p.source AND m.source_value = p.currency_raw
LEFT JOIN ref_currency r ON r.code = m.code AND p.paid_on >= r.valid_from
                        AND (r.valid_to IS NULL OR p.paid_on < r.valid_to)
ORDER BY p.payment_id;
```

| payment_id | source | currency_raw | code | status |
| ---: | :--- | :--- | :--- | :--- |
| 1 | pos_eu | KN | HRK | ok |
| 2 | pos_eu | KN | HRK | code not valid on payment date |
| 3 | pos_eu | EURO | EUR | ok |
| 4 | webshop | $ | USD | ok |
| 5 | webshop | US$ | NULL | unmapped source value |

Payment 2 shows why reference data needs validity ranges: a point-of-sale terminal still sent kuna after the euro changeover, which is valid historical data for payment 1 and a defect for payment 2 (or a business exception, since cash kuna were accepted for a short transition period; the steward decides).
Payment 5 is a new local spelling that the mapping table does not know; it fails loudly instead of defaulting, and the fix is one new mapping row.
The `USD` validity start is a placeholder for "before any data we hold".

## Pitfalls

- Matching before standardizing, then tuning similarity thresholds to compensate for formatting noise.
- A single blocking key, which silently caps recall at whatever that key misses.
- Name-only match rules in dense blocks, producing false merges that transitive closure then spreads.
- No cap or alert on cluster size, so one bad link merges thousands of customers.
- Master ids derived from cluster contents and not persisted, so ids change between runs and break history.
- Survivorship rules without deterministic tiebreakers, so golden records flicker.
- Overwriting golden attributes in place instead of keeping SCD2 history, which rewrites past reports.
- Reference data copied into each system by hand, and unmapped codes defaulted to "other" instead of failing.
- Starting with a centralized MDM hub when the organization cannot change its operational applications.

## Interview questions

> [!question]- gov-mdm-master-vs-reference | What is the difference between master data and reference data?
> Master data describes core business entities such as customers and products, with many records that change moderately.
> Reference data is a small set of codes that classify other data, such as countries and currencies, often defined by external standards and changing rarely.
> Both fail when different systems represent the same thing differently.

> [!question]- gov-mdm-styles | Compare the registry, consolidation, coexistence and centralized MDM styles.
> Registry keeps only cross-references and leaves sources untouched; consolidation builds golden records downstream for analytics.
> Coexistence also syncs golden records back to sources; centralized makes the hub the system of record where master data is created.
> Each step adds control and data quality at the cost of changing operational systems.

> [!question]- gov-mdm-blocking | Why is blocking necessary in entity resolution, and what does it cost?
> Comparing all pairs is quadratic: about 5 trillion pairs for 3.2 million records.
> Blocking compares only records sharing a cheap key, cutting work by orders of magnitude.
> The cost is recall, since true matches in different blocks are never compared, so use several blocking keys.

> [!question]- gov-mdm-transitive | Why does entity resolution need transitive closure, and what is its danger?
> Matches are pairwise, but entities are clusters: if A matches B and B matches C, all three are one entity even if A and C look different.
> Connected components on the match graph produce the clusters.
> One false link merges two clusters, so cap cluster sizes and flag conflicting strong identifiers.

> [!question]- gov-mdm-fellegi-sunter | How does probabilistic record linkage differ from deterministic rules?
> Rules declare a match when specific fields agree, which is explainable but brittle.
> Fellegi-Sunter style models weigh agreement on each field by how informative it is and sum the weights into a score.
> Two thresholds split pairs into match, possible match for human review, and non-match.

> [!question]- gov-mdm-survivorship | How do you build a golden record from conflicting sources?
> Field by field, with rules such as most trusted source for names, most recent for emails, most frequent for phone numbers and most restrictive for consent.
> Rules need deterministic tiebreakers and are owned by the data steward.
> Keep lineage from each golden field to the record it came from.

> [!question]- gov-mdm-stable-ids | How do you keep master ids stable when clusters merge or split?
> Persist master ids and apply rules: on a merge the older id survives and the retired id points to it; on a split the larger part keeps the id.
> Version the crosswalk from source keys to master ids like an SCD2 dimension.
> Never recompute ids from cluster contents on every run.

> [!question]- gov-mdm-reference-versioning | Why should reference data carry validity ranges?
> Standards change: codes are withdrawn or added, such as the Croatian kuna after Croatia adopted the euro in 2023.
> Validity ranges let historical data resolve correctly while flagging new data that uses withdrawn codes.
> Mapping tables per source make unmapped values fail loudly instead of defaulting.

## Further reading

- DAMA International, DAMA-DMBOK, 2nd edition, chapter 10 (Reference and Master Data).
- Allen Dreibelbis et al., Enterprise Master Data Management: An SOA Approach to Managing Core Information (IBM Press, 2008) - MDM architecture styles.
- Ivan Fellegi and Alan Sunter, "A Theory for Record Linkage", Journal of the American Statistical Association 64(328), 1969.
- Peter Christen, Data Matching (Springer, 2012) - blocking, comparison and evaluation of record linkage.
- ISO, [ISO 4217 currency codes](https://www.iso.org/iso-4217-currency-codes.html) and [ISO 3166 country codes](https://www.iso.org/iso-3166-country-codes.html).
- [Slowly Changing Dimensions](../04-Data-Modeling/06-Slowly-Changing-Dimensions.md) and [Keys: Surrogate, Natural and Hash](../04-Data-Modeling/14-Keys-Surrogate-Natural-and-Hash.md) - modeling the crosswalk and golden dimension.

## Related in the library

- [The-Quant-Prep: Market and Reference Data Platform](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/03-Market-and-Reference-Data-Platform.md) - applied in finance: security identifiers, legal entities and golden records with field-level survivorship.
- [The-Data-Scientist: Deduplication and Entity Resolution](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/09-Deduplication-and-Entity-Resolution.md) - fuzzy matching and record linkage for an analysis dataset; this note covers golden records as a platform service.
