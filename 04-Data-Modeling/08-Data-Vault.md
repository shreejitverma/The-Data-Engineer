---
type: concept
track: [analytics, pipelines, ml]
tier: advanced
status: solid
prereqs: [enterprise-data-warehouse-design]
est_hours: 3
aliases: [Data Vault 2.0, Hub, Link, Satellite, PIT table, Raw vault]
sources: [Linstedt and Olschimke - Building a Scalable Data Warehouse with Data Vault 2.0 (Morgan Kaufmann 2015), AutomateDV documentation - Hashing best practices https://automate-dv.readthedocs.io/en/latest/best_practises/hashing/, Hultgren - Modeling the Agile Data Warehouse with Data Vault (2012), Examples executed on DuckDB v2.0.1]
---

# Data Vault

## TL;DR

- Data Vault separates three things that change at different rates: business keys (hubs), relationships between keys (links) and descriptive attributes over time (satellites).
- Every table is insert-only and carries a load timestamp and record source, so the raw vault is a complete, auditable history of what each source said and when, and loads for different tables can run in parallel.
- Hash keys (a hash of the normalised business key) replace sequence-generated surrogates so hubs, links and satellites can be loaded independently without lookups; hash diffs detect satellite changes with one comparison.
- The raw vault is hard to query, so point-in-time (PIT) tables and bridge tables precompute "which satellite row was valid at time t" and "which keys are related", and dimensional marts are built on top.
- Data Vault pays off with many volatile sources, strict audit requirements and many parallel teams; for a few stable sources it is mostly overhead compared with a dimensional model.

## Learning objectives

- Model hubs, links and satellites from source data.
- Generate hash keys and hash diffs, normalise business keys before hashing, and explain collision risk.
- Use point-in-time and bridge tables to query a Data Vault.
- Decide when Data Vault is worth its complexity.

## Core concepts

### The problem Data Vault solves

A dimensional model is designed for consumption: it bakes in business rules (which source wins for a customer's address, how a product hierarchy rolls up) at load time.
When an enterprise integrates dozens of sources that change schema often, those baked-in rules become the bottleneck.
Every new source or rule change means re-engineering conformed dimensions and reloading history, and nobody can prove afterwards what each source originally said.
Dan Linstedt's Data Vault, formalised as Data Vault 2.0 in *Building a Scalable Data Warehouse with Data Vault 2.0* (Linstedt and Olschimke, 2015), splits integration from consumption.
The raw vault stores source data, keyed by business keys, with no business rules applied, and everything downstream (business vault, marts) is derived and rebuildable.
The cost is many more tables and joins, which is why querying it directly is impractical and PIT and bridge structures exist.

### Hubs, links and satellites

```mermaid
erDiagram
    HUB_CUSTOMER ||--o{ LINK_CUSTOMER_ORDER : "customer_hk"
    HUB_ORDER ||--o{ LINK_CUSTOMER_ORDER : "order_hk"
    HUB_CUSTOMER ||--o{ SAT_CUSTOMER_CRM : "customer_hk"
    HUB_ORDER ||--o{ SAT_ORDER_SHOP : "order_hk"
    HUB_CUSTOMER {
        string customer_hk
        string customer_id
        timestamp load_dts
        string record_source
    }
    LINK_CUSTOMER_ORDER {
        string customer_order_hk
        string customer_hk
        string order_hk
        timestamp load_dts
        string record_source
    }
    SAT_CUSTOMER_CRM {
        string customer_hk
        timestamp load_dts
        string hash_diff
        string name
        string city
        string record_source
    }
```

- **Hub.**
  One row per unique business key ever seen, from any source: customer number, order number, VIN.
  It holds the hash key, the business key, the first load timestamp and the source that first delivered it, and nothing descriptive.
  Hubs change only when the business adds a new concept, so they are the stable backbone.
- **Link.**
  One row per unique relationship between hub keys (customer placed order, order contains product), with its own hash key over the combined business keys.
  Links are always many-to-many, which absorbs a source changing a relationship's cardinality without remodeling.
- **Satellite.**
  Descriptive attributes of a hub or link over time, one row per change, keyed by parent hash key and load timestamp.
  Satellites are split by source system and by rate of change, so a new source adds a new satellite instead of altering an existing table.

Common variants extend the three: multi-active satellites (several active rows per key, such as phone numbers), effectivity satellites (when a link relationship started and ended) and same-as links (duplicate business keys resolved by entity resolution).

### Insert-only, parallel loading

Every raw vault table is insert-only: hubs and links insert keys not yet present, satellites insert a row only when the payload changed.
Nothing is updated, so history is complete and any load can be rerun without harm.
Because hash keys are computed from the business key alone, a satellite load does not need to look up a hub-generated surrogate; hubs, links and satellites for a batch can load in any order or in parallel.
Satellite end dates are not stored as updates; they are derived with `LEAD(load_dts)` in a view when needed.

```mermaid
flowchart LR
    S[Staging: hash keys and hash diffs computed once] --> H[Hubs: new business keys]
    S --> L[Links: new relationships]
    S --> T[Satellites: changed payloads only]
    H --> P[PIT and bridge tables]
    L --> P
    T --> P
    P --> M[Business vault and dimensional marts]
```

### Hash keys, hash diffs and collision risk

A hash key is a fixed-width hash (MD5, SHA-1 or SHA-256) of the business key after normalisation.
Normalisation is the part that goes wrong: `'c1 '`, `'C1'` and `'c1'` must produce the same key, so trim, upper-case and a fixed rule for NULLs and empty strings are applied before hashing, and multi-part keys are joined with a delimiter that cannot occur in the data.
AutomateDV, a widely used dbt package for Data Vault, documents exactly these rules: upper-case and trim, `||` as the concatenation delimiter, `^^` as the NULL placeholder, and MD5 by default with SHA-1 and SHA-256 available.

A hash diff is a hash over a satellite's descriptive columns, in a fixed column order and with the same normalisation, so "did anything change" is one comparison against the latest satellite row rather than a column-by-column comparison.

Collisions are the standard objection.
With $n$ keys and a $b$-bit hash, the birthday bound gives a collision probability of about $n^2 / 2^{b+1}$: for MD5 ($b = 128$) and one billion keys that is about $1.5 \times 10^{-21}$, and for one trillion keys about $1.5 \times 10^{-15}$.
The derivation, the comparison with other risks and the case for verification checks are in [Keys: Surrogate, Natural and Hash](14-Keys-Surrogate-Natural-and-Hash.md).
The practical risks of hash keys are elsewhere: inconsistent normalisation that splits one business key into two hub rows, 32-character string join keys that are wider and slower than integers, and unsalted hashes of personal identifiers that can be reversed by brute force.

### PIT and bridge tables

Querying the raw vault for "customer attributes as of each day" means, for every satellite of the customer, finding the latest row at or before that day, then joining them; with five satellites that is five correlated range joins per query.
A **point-in-time table** precomputes it: one row per hub key per snapshot time, with the matching load timestamp of each satellite, so queries become equi-joins.
A **bridge table** precomputes link traversals, such as customer to order to product, storing the hash keys along the path for a set of snapshot times.
Both are derived, disposable structures in the business vault, rebuilt as needed; they are the vault's equivalent of an index.

### When Data Vault is worth it

| Favours Data Vault | Favours loading dimensional models directly |
| :--- | :--- |
| Dozens of sources, often overlapping on the same entities | A handful of stable sources |
| Regulatory need to reproduce what each source said at any time | Audit satisfied by source retention or table-format time travel |
| Frequent source schema changes and acquisitions | Stable schemas |
| Many teams loading in parallel | One small team |
| Business rules that change and must be re-applied to history | Rules that rarely change |

The costs are real: a hub, at least one satellite and usually links for every source entity, a modeling discipline the team must learn, automation (dbt packages or generators) to stay productive, and a second modeling layer (marts) for every consumer.
Many modern stacks get the auditability benefit more cheaply by keeping raw, append-only source history in the lake (see [Modeling in the Lakehouse](10-Modeling-in-the-Lakehouse.md)) and building dimensional marts directly on it.

## Worked examples

All examples run in one `duckdb` CLI (v2.0.1) session, in order.
Two sources feed the vault: a CRM customer extract and a shop order extract that also carries a customer number, with inconsistent casing and whitespace.

```sql
CREATE TABLE stg_crm_customer AS SELECT * FROM (VALUES
  (TIMESTAMP '2026-03-01 02:00', 'c1 ', 'Asha', 'Pune'),
  (TIMESTAMP '2026-03-01 02:00', 'C2',  'Ben',  'Boston'),
  (TIMESTAMP '2026-03-02 02:00', 'C1',  'Asha', 'Mumbai'),
  (TIMESTAMP '2026-03-02 02:00', 'C2',  'Ben',  'Boston'),
  (TIMESTAMP '2026-03-03 02:00', 'C1',  'Asha', 'Mumbai'),
  (TIMESTAMP '2026-03-03 02:00', 'C2',  'Ben',  'Austin')
) t(load_dts, customer_id, name, city);
CREATE TABLE stg_shop_order AS SELECT * FROM (VALUES
  (TIMESTAMP '2026-03-01 02:00', 'O-100', 'C1', 120.00),
  (TIMESTAMP '2026-03-02 02:00', 'O-101', 'C2',  80.00),
  (TIMESTAMP '2026-03-03 02:00', 'O-102', 'c1',  40.00)
) t(load_dts, order_id, customer_id, amount);

CREATE TABLE hub_customer (customer_hk VARCHAR PRIMARY KEY, customer_id VARCHAR, load_dts TIMESTAMP, record_source VARCHAR);
CREATE TABLE hub_order    (order_hk VARCHAR PRIMARY KEY, order_id VARCHAR, load_dts TIMESTAMP, record_source VARCHAR);
CREATE TABLE link_customer_order (customer_order_hk VARCHAR PRIMARY KEY, customer_hk VARCHAR, order_hk VARCHAR,
                                  load_dts TIMESTAMP, record_source VARCHAR);
CREATE TABLE sat_customer_crm (customer_hk VARCHAR, load_dts TIMESTAMP, hash_diff VARCHAR, name VARCHAR, city VARCHAR,
                               record_source VARCHAR, PRIMARY KEY (customer_hk, load_dts));
CREATE TABLE sat_order_shop (order_hk VARCHAR, load_dts TIMESTAMP, hash_diff VARCHAR, amount DECIMAL(10,2),
                             record_source VARCHAR, PRIMARY KEY (order_hk, load_dts));

CREATE MACRO bk(x) AS upper(trim(x));   -- business key normalisation
CREATE MACRO hk(x) AS md5(bk(x));       -- hash key
```

### Example 1: normalise before hashing

```sql
SELECT md5('c1 ') = md5('C1') AS raw_hashes_equal,
       hk('c1 ') = hk('C1') AS normalised_hashes_equal,
       hk('C1') AS customer_hk;
```

| raw_hashes_equal | normalised_hashes_equal | customer_hk |
| :--- | :--- | :--- |
| false | true | 1a2ddc2db4693cfd16d534cde5572cc1 |

Without normalisation, the CRM's `'c1 '` and the shop's `'C1'` would become two hub rows for one customer, a split that no later join can repair without knowing it happened.

### Example 2: insert-only loads for hubs, links and satellites

Each batch runs the statements below after `SET VARIABLE batch = TIMESTAMP '2026-03-01 02:00';` (then `'2026-03-02 02:00'` and `'2026-03-03 02:00'`).
Every statement inserts only what is new, so the order of statements does not matter and a rerun inserts nothing.

```sql
-- hubs: business keys not seen before, from every source that carries them
INSERT INTO hub_customer
SELECT hk(customer_id), bk(customer_id), MIN(load_dts), 'crm.customer'
FROM stg_crm_customer WHERE load_dts = getvariable('batch')
  AND hk(customer_id) NOT IN (SELECT customer_hk FROM hub_customer)
GROUP BY ALL;
INSERT INTO hub_customer
SELECT hk(customer_id), bk(customer_id), MIN(load_dts), 'shop.order'
FROM stg_shop_order WHERE load_dts = getvariable('batch')
  AND hk(customer_id) NOT IN (SELECT customer_hk FROM hub_customer)
GROUP BY ALL;
INSERT INTO hub_order
SELECT hk(order_id), bk(order_id), MIN(load_dts), 'shop.order'
FROM stg_shop_order WHERE load_dts = getvariable('batch')
  AND hk(order_id) NOT IN (SELECT order_hk FROM hub_order)
GROUP BY ALL;

-- link: relationships not seen before; the link hash covers both business keys
INSERT INTO link_customer_order
SELECT md5(concat_ws('||', bk(customer_id), bk(order_id))), hk(customer_id), hk(order_id), MIN(load_dts), 'shop.order'
FROM stg_shop_order WHERE load_dts = getvariable('batch')
  AND md5(concat_ws('||', bk(customer_id), bk(order_id))) NOT IN (SELECT customer_order_hk FROM link_customer_order)
GROUP BY ALL;

-- satellites: insert only when the hash diff differs from the latest row
INSERT INTO sat_customer_crm
SELECT s.hk, s.load_dts, s.hash_diff, s.name, s.city, 'crm.customer'
FROM (SELECT hk(customer_id) AS hk, load_dts, name, city,
             md5(concat_ws('||', coalesce(trim(name), '^^'), coalesce(trim(city), '^^'))) AS hash_diff
      FROM stg_crm_customer WHERE load_dts = getvariable('batch')) s
LEFT JOIN (SELECT customer_hk, hash_diff FROM sat_customer_crm
           QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_hk ORDER BY load_dts DESC) = 1) cur
  ON cur.customer_hk = s.hk
WHERE cur.hash_diff IS DISTINCT FROM s.hash_diff;
INSERT INTO sat_order_shop
SELECT hk(order_id), load_dts, md5(amount::VARCHAR), amount, 'shop.order'
FROM stg_shop_order WHERE load_dts = getvariable('batch')
  AND (hk(order_id), load_dts) NOT IN (SELECT (order_hk, load_dts) FROM sat_order_shop);
```

After three batches and a deliberate rerun of the third:

```sql
SELECT 'hub_customer' AS table_name, COUNT(*) AS rows FROM hub_customer
UNION ALL SELECT 'hub_order', COUNT(*) FROM hub_order
UNION ALL SELECT 'link_customer_order', COUNT(*) FROM link_customer_order
UNION ALL SELECT 'sat_customer_crm', COUNT(*) FROM sat_customer_crm
UNION ALL SELECT 'sat_order_shop', COUNT(*) FROM sat_order_shop
UNION ALL SELECT 'stg_crm_customer', COUNT(*) FROM stg_crm_customer
ORDER BY table_name;
```

| table_name | rows |
| :--- | ---: |
| hub_customer | 2 |
| hub_order | 3 |
| link_customer_order | 3 |
| sat_customer_crm | 4 |
| sat_order_shop | 3 |
| stg_crm_customer | 6 |

Six staged customer rows became four satellite rows: the unchanged day-2 row for C2 and day-3 row for C1 were skipped by the hash diff, and the rerun added nothing.
The two customer spellings landed in one hub row each, and the order with `'c1'` links to the same hub key as the CRM's `'c1 '`.

### Example 3: satellite history with derived end dates

```sql
SELECT h.customer_id, s.load_dts,
       LEAD(s.load_dts, 1, TIMESTAMP '9999-12-31') OVER (PARTITION BY s.customer_hk ORDER BY s.load_dts) AS load_end_dts,
       s.name, s.city, left(s.hash_diff, 8) AS hash_diff_prefix
FROM sat_customer_crm s JOIN hub_customer h USING (customer_hk)
ORDER BY h.customer_id, s.load_dts;
```

| customer_id | load_dts | load_end_dts | name | city | hash_diff_prefix |
| :--- | :--- | :--- | :--- | :--- | :--- |
| C1 | 2026-03-01 02:00:00 | 2026-03-02 02:00:00 | Asha | Pune | 300fcfac |
| C1 | 2026-03-02 02:00:00 | 9999-12-31 00:00:00 | Asha | Mumbai | 560ad07a |
| C2 | 2026-03-01 02:00:00 | 2026-03-03 02:00:00 | Ben | Boston | 1044a027 |
| C2 | 2026-03-03 02:00:00 | 9999-12-31 00:00:00 | Ben | Austin | 3da413e7 |

The satellite is an SCD Type 2 history without updates: end dates are a view, so a late or replayed load cannot leave a stale end date behind.
Note the time axis is load time, what the warehouse knew when, not when the customer actually moved; see [Temporal and Bitemporal Modeling](13-Temporal-and-Bitemporal-Modeling.md).

### Example 4: a point-in-time table and a query through it

```sql
CREATE TABLE pit_customer AS
SELECT h.customer_hk, d.snapshot_dts,
       (SELECT MAX(s.load_dts) FROM sat_customer_crm s
        WHERE s.customer_hk = h.customer_hk AND s.load_dts <= d.snapshot_dts) AS sat_customer_crm_ldts
FROM hub_customer h
CROSS JOIN (SELECT UNNEST([TIMESTAMP '2026-03-01 23:59', TIMESTAMP '2026-03-02 23:59',
                           TIMESTAMP '2026-03-03 23:59']) AS snapshot_dts) d;

SELECT h.customer_id, p.snapshot_dts, p.sat_customer_crm_ldts, s.city
FROM pit_customer p
JOIN hub_customer h USING (customer_hk)
LEFT JOIN sat_customer_crm s ON s.customer_hk = p.customer_hk AND s.load_dts = p.sat_customer_crm_ldts
ORDER BY h.customer_id, p.snapshot_dts;
```

| customer_id | snapshot_dts | sat_customer_crm_ldts | city |
| :--- | :--- | :--- | :--- |
| C1 | 2026-03-01 23:59:00 | 2026-03-01 02:00:00 | Pune |
| C1 | 2026-03-02 23:59:00 | 2026-03-02 02:00:00 | Mumbai |
| C1 | 2026-03-03 23:59:00 | 2026-03-02 02:00:00 | Mumbai |
| C2 | 2026-03-01 23:59:00 | 2026-03-01 02:00:00 | Boston |
| C2 | 2026-03-02 23:59:00 | 2026-03-01 02:00:00 | Boston |
| C2 | 2026-03-03 23:59:00 | 2026-03-03 02:00:00 | Austin |

The PIT row stores which satellite row applies, so every downstream join is an equality on `(customer_hk, load_dts)`.
With several satellites per hub, the PIT gets one load-timestamp column per satellite, and the range logic is paid once at PIT build time.

A mart-style question, order value by customer city as known on 3 March, now runs through the link and the PIT with equi-joins only:

```sql
SELECT p.snapshot_dts::DATE AS as_of, s.city, SUM(o.amount) AS order_amount
FROM link_customer_order l
JOIN sat_order_shop o ON o.order_hk = l.order_hk
JOIN pit_customer p ON p.customer_hk = l.customer_hk AND p.snapshot_dts = TIMESTAMP '2026-03-03 23:59'
LEFT JOIN sat_customer_crm s ON s.customer_hk = p.customer_hk AND s.load_dts = p.sat_customer_crm_ldts
GROUP BY ALL ORDER BY s.city;
```

| as_of | city | order_amount |
| :--- | :--- | ---: |
| 2026-03-03 | Austin | 80.00 |
| 2026-03-03 | Mumbai | 160.00 |

This query is what a dimensional mart materialises; in practice the vault feeds a `dim_customer` and `fact_orders` and analysts never see hubs or links.

## Pitfalls

- Hashing business keys without one shared normalisation rule, which splits one entity into several hub rows.
- Choosing a source system's surrogate (an auto-increment id) as the business key, which collides across sources and changes on migration.
- Applying business rules (deduplication, source precedence, derived values) in the raw vault, which destroys its auditability; those belong in the business vault.
- One giant satellite per hub, so every change to any attribute copies all attributes; split by source and rate of change.
- Querying the raw vault directly from BI tools instead of building PIT tables and marts.
- Hashing personal identifiers without a salt and exposing hash keys, which lets anyone with a list of candidate emails reverse them.
- Adopting Data Vault without automation, so hand-written loaders for hundreds of tables drift apart.
- Assuming Data Vault removes the need for a dimensional layer; it only moves integration earlier.

## Interview questions

> [!question]- model-dv-hub-link-sat | What goes in a hub, a link and a satellite?
> A hub holds unique business keys with load metadata, a link holds unique relationships between hub keys, and a satellite holds descriptive attributes over time for one hub or link.
> Keys, relationships and attributes change at different rates, so separating them localises change.

> [!question]- model-dv-why-hash-keys | Why does Data Vault 2.0 use hash keys instead of sequence surrogates?
> A hash of the business key can be computed in staging without looking up a generated surrogate, so hubs, links and satellites load independently and in parallel.
> The same key is also reproducible across environments and platforms.

> [!question]- model-dv-hash-diff | What is a hash diff used for?
> It is a hash over a satellite's descriptive columns, so change detection is one comparison with the latest satellite row.
> Unchanged rows are skipped, keeping satellites insert-only and free of duplicate versions.

> [!question]- model-dv-normalisation | What is the most common real-world hash key bug?
> Inconsistent normalisation of business keys across sources, such as case or whitespace, which produces different hashes for one entity.
> Upper-case, trim, a NULL placeholder and an unambiguous delimiter must be applied identically everywhere.

> [!question]- model-dv-collision | How worried should you be about MD5 collisions in hub keys?
> Not much: by the birthday bound a billion keys collide with probability about $1.5 \times 10^{-21}$.
> Normalisation errors, PII exposure and join cost are far more likely problems than collisions.

> [!question]- model-dv-pit | What problem does a point-in-time table solve?
> Finding each satellite's row valid at a snapshot time needs a range join per satellite per query.
> The PIT precomputes the matching load timestamp per satellite per key and snapshot, turning queries into equi-joins.

> [!question]- model-dv-links-many-to-many | Why are links always many-to-many?
> Source cardinalities change over time and differ between sources, and a many-to-many link absorbs that without remodeling.
> Effectivity satellites on the link record when each relationship was active.

> [!question]- model-dv-when | When is Data Vault not worth it?
> With a few stable sources, a small team and no strict audit requirement, its extra tables, joins and automation cost more than they save.
> Raw append-only history in the lake plus a dimensional layer usually suffices.

> [!question]- model-dv-insert-only | Why are raw vault tables insert-only, and how do satellites get end dates?
> Insert-only loads preserve full history, are safe to rerun and can run in parallel without coordination.
> End dates are derived in views with `LEAD(load_dts)` over each key's satellite rows.

## Further reading

- Dan Linstedt and Michael Olschimke, *Building a Scalable Data Warehouse with Data Vault 2.0* (Morgan Kaufmann, 2015) - the reference for the method, hashing, PIT and bridge tables.
- Hans Hultgren, *Modeling the Agile Data Warehouse with Data Vault* (2012) - modeling patterns and variants in depth.
- AutomateDV documentation, [Hashing best practices](https://automate-dv.readthedocs.io/en/latest/best_practises/hashing/) - concrete normalisation, delimiter, NULL and salting rules used by a production dbt package.
- [Enterprise Data Warehouse Design](07-Enterprise-Data-Warehouse-Design.md) - where Data Vault sits relative to Inmon and Kimball.
