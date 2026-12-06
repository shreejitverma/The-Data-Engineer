---
type: concept
track: [analytics, pipelines, ml]
tier: core
status: solid
prereqs: [data-modeling-fundamentals]
est_hours: 1.5
aliases: [Surrogate key, Natural key, Business key, Hash key, Durable key, Birthday bound]
sources: [Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 3, RFC 9562 - Universally Unique IDentifiers (May 2024) https://www.rfc-editor.org/rfc/rfc9562, Snowflake documentation - HASH https://docs.snowflake.com/en/sql-reference/functions/hash, BigQuery documentation - Hash functions https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/hash_functions, Linstedt and Olschimke - Building a Scalable Data Warehouse with Data Vault 2.0 (2015), Examples executed on DuckDB v2.0.1 and Python 3]
---

# Keys: Surrogate, Natural and Hash

## TL;DR

- A natural (business) key comes from the source and means something (`order_number`, email, ISIN); a surrogate key is a meaningless value the warehouse assigns; a hash key is a deterministic surrogate computed from the normalised natural key.
- Facts reference dimensions by surrogate keys because natural keys change, get reused, collide across sources and cannot distinguish several historical versions of one member.
- Sequence-style surrogates need a single writer or a lookup; hash keys can be computed anywhere in parallel, at the cost of wider keys and a small collision probability.
- The birthday bound $p \approx 1 - e^{-n^2 / 2^{b+1}}$ makes 128-bit hashes safe at any warehouse scale (about $10^{-21}$ for a billion keys) but 64-bit hashes risky beyond hundreds of millions of keys (about 2.7 percent at a billion).
- Source key changes (re-keying, merges, splits, reuse) are absorbed by a key map from (source system, source key, validity) to a durable warehouse key.

## Learning objectives

- Compare natural, surrogate and hash keys and choose one per table.
- Generate surrogate keys in batch and distributed systems.
- Quantify hash-key collision probability with the birthday bound.
- Handle key changes in source systems with durable keys and key maps.

## Core concepts

### Three kinds of key

| Kind | Example | Strengths | Weaknesses |
| :--- | :--- | :--- | :--- |
| Natural key | `order_number = 'SO-2026-0042'`, customer email | Meaningful, available everywhere, needs no lookup | Changes, gets reused, collides across sources, can be wide or composite, may be personal data |
| Sequence surrogate | `customer_key = 1734` from a sequence or identity column | Small integer, fast joins, insulated from the source, supports versions and special rows | Needs a single writer or a lookup to reuse the same key, differs between environments |
| Hash key | `md5(upper(trim(customer_id)))` | Deterministic, computed in parallel without lookups, identical across environments and reloads | 16 to 32 bytes, slower joins than integers, collision probability, hides meaning |

Ralph Kimball's rule is that every dimension join uses a surrogate key, and the reasons are all about change.
A natural key identifies the real-world entity; a surrogate key identifies a row in the warehouse, which for a Type 2 dimension is one version of the entity.
That distinction is why the same customer can have keys 1, 6 and 9 for three versions while keeping one natural key, as in [Slowly Changing Dimensions](06-Slowly-Changing-Dimensions.md).

Surrogates also let the warehouse represent things the source cannot: an unknown member, a "not applicable" member and inferred members created before the source record arrives (see [Dimension Design Patterns](05-Dimension-Design-Patterns.md)).
Keep the natural key as an ordinary column next to the surrogate; it is how loads find existing rows and how people debug.

### Durable keys

A version surrogate changes with every Type 2 version, so "all facts for this customer across versions" needs another identifier.
The natural key works until the source re-keys; a durable key (also called a supernatural key) is a warehouse-assigned identifier per real-world entity that survives source changes.
Facts can carry both the version key and the durable key, which is SCD Type 7.

### Generating surrogate keys

| Method | How | Fits | Watch out for |
| :--- | :--- | :--- | :--- |
| Sequence or identity column | `nextval('seq')`, `IDENTITY`, `AUTOINCREMENT` | Single database, one writer per table | Gaps are normal; values differ between environments; some MPP engines guarantee uniqueness but not order or density |
| Batch offset | `MAX(key) + ROW_NUMBER()` over new natural keys | Small batch loads with one writer | Not safe under concurrent loads; a rerun after a partial failure can collide |
| Hash of the natural key | `md5`, `sha1`, `sha256` of the normalised key | Parallel loads, multi-platform, Data Vault | Width and join cost; normalisation discipline; collisions at 64 bits |
| Distributed ID generator | Snowflake-style 64-bit IDs, UUIDv7 | Keys minted by services, streaming writers | Clock skew and worker leases; IDs are unique but not deterministic |

The distributed generators are general system-design topics: the sibling notes linked at the end cover Snowflake-style IDs, clock skew and worker leases, and UUIDv4 versus UUIDv7 and ULID index locality.
The warehouse-relevant facts are these.
RFC 9562 (May 2024, obsoleting RFC 4122) defines UUIDv7 with a 48-bit Unix millisecond timestamp followed by version, variant and 74 random bits, so values sort by creation time and append to the end of B-tree indexes and clustered tables, while UUIDv4 has 122 random bits and scatters inserts.
Both are 16 bytes, twice a `BIGINT`, which matters on a billion-row fact table's foreign keys.
And neither is deterministic: reprocessing the same source row mints a new ID, so they suit keys minted once at the source, not keys a pipeline must regenerate identically on every backfill.

### Hash keys and the birthday bound

A hash key maps each normalised natural key to $b$ bits.
For $n$ distinct keys and a well-mixed hash, the probability that at least two keys share a hash is approximately

$$p(n, b) \approx 1 - \exp\left(-\frac{n(n-1)}{2^{b+1}}\right) \approx \frac{n^2}{2^{b+1}} \text{ when small}$$

and the number of keys at which collisions reach probability $p$ is $n \approx \sqrt{2^{b+1} \ln \frac{1}{1-p}}$, roughly $2^{b/2}$.

Computed with the script in Example 3:

| keys n | 32-bit | 64-bit | 128-bit (MD5) | 160-bit (SHA-1) | 256-bit (SHA-256) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1e+06 | 1 | 2.71e-08 | 1.47e-27 | 3.42e-37 | 4.32e-66 |
| 1e+08 | 1 | 0.000271 | 1.47e-23 | 3.42e-33 | 4.32e-62 |
| 1e+09 | 1 | 0.0267 | 1.47e-21 | 3.42e-31 | 4.32e-60 |
| 1e+10 | 1 | 0.933 | 1.47e-19 | 3.42e-29 | 4.32e-58 |
| 1e+12 | 1 | 1 | 1.47e-15 | 3.42e-25 | 4.32e-54 |

| bits | keys for p = 1e-6 | keys for p = 0.01 | keys for p = 0.5 |
| ---: | ---: | ---: | ---: |
| 32 | 92.7 | 9.29e+03 | 7.72e+04 |
| 64 | 6.07e+06 | 6.09e+08 | 5.06e+09 |
| 128 | 2.61e+16 | 2.62e+18 | 2.17e+19 |

The practical conclusions:

- **128 bits or more is safe at any warehouse scale.**
  A trillion MD5 keys collide with probability around $10^{-15}$, far below the rate of undetected hardware and software errors in the pipeline itself.
  MD5's cryptographic weaknesses concern deliberately constructed collisions, which is irrelevant for keys derived from your own data unless an adversary controls the keys.
- **64-bit hashes are not unique keys.**
  Snowflake's `HASH` and BigQuery's `FARM_FINGERPRINT` both return signed 64-bit integers, and Snowflake's documentation says outright not to use `HASH` to create unique keys.
  At a billion keys the collision probability is about 2.7 percent, and at ten billion it is near certain.
  They are fine for bucketing, sampling and change detection where a rare false match is tolerable.
- **Never truncate a hash to save space** without recomputing the bound for the shorter width.
- **Collisions are checkable.**
  A uniqueness test on (hash key, natural key) pairs, or a check that each hash maps to one natural key, turns a silent collision into a failed load.

### Normalisation, delimiters and personal data

Hash keys fail far more often from preprocessing than from collisions:

- **Inconsistent normalisation.**
  `'c1 '`, `'C1'` and `'c1'` hash differently, so all sources must apply the same trim, case and encoding rules, ideally in one shared macro.
- **Ambiguous concatenation.**
  Composite keys concatenated without a delimiter collide by construction: `('AB', 'C')` and `('A', 'BC')` both become `'ABC'`.
  Use a delimiter that cannot occur in the data and a placeholder for NULL, as Example 2 shows.
- **Type drift.**
  Hashing `42` as an integer in one system and `'42'` or `42.0` as text in another produces different keys; cast explicitly to a canonical string first.
- **Reversible personal data.**
  An unsalted hash of an email or phone number can be reversed by hashing a list of candidates, so a hash key built from personal data is still personal data; see [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md).

### When source keys change

Natural keys change in four ways, and each breaks a naive warehouse differently:

| Change | Example | Naive result | Handling |
| :--- | :--- | :--- | :--- |
| Re-keying | CRM migration renames `C-17` to `CUS-0017` | One customer becomes two | Key map with validity from old and new key to one durable key |
| Merge | Duplicate customer records are merged in the source | Two durable keys for one person | Map both source keys to the surviving durable key, keep history of the merge |
| Split | One account is split into two | Facts before the split cannot be attributed | Keep the original durable key for pre-split facts; new keys afterwards |
| Reuse | A closed store's number is assigned to a new store | Old facts appear to belong to the new store | Include validity in the key map, or the source system and an epoch in the natural key |

```mermaid
flowchart LR
    A[crm_v1 C-17 until Feb 2026] --> M[Key map]
    B[crm_v2 CUS-0017 from Feb 2026] --> M
    C[shop asha at example.com] --> M
    M --> D[Durable customer key 1001]
    D --> V[Type 2 versions with surrogate keys]
    V --> F[Facts]
```

The key map is the boundary between source identity and warehouse identity.
Matching rules that decide which source records are the same entity are master data management, covered in [Master and Reference Data Management](../14-Governance-and-Security/07-Master-and-Reference-Data-Management.md); the model's job is to give their output a stable home.

## Worked examples

DuckDB examples run in the `duckdb` CLI (v2.0.1); the probability tables above come from the Python script in Example 3.

### Example 1: assign batch surrogate keys only to new natural keys

```sql
CREATE TABLE dim_product (product_key INTEGER, product_id VARCHAR, product_name VARCHAR);
INSERT INTO dim_product VALUES (-1, 'UNKNOWN', 'Unknown'), (1, 'P1', 'Kettle'), (2, 'P2', 'Toaster');
CREATE TABLE stg_product AS SELECT * FROM (VALUES
  ('P2', 'Toaster'), ('P7', 'Blender'), ('P3', 'Lamp')
) t(product_id, product_name);

INSERT INTO dim_product
SELECT (SELECT MAX(product_key) FROM dim_product) + ROW_NUMBER() OVER (ORDER BY s.product_id),
       s.product_id, s.product_name
FROM stg_product s
WHERE NOT EXISTS (SELECT 1 FROM dim_product d WHERE d.product_id = s.product_id);

SELECT * FROM dim_product ORDER BY product_key;
```

| product_key | product_id | product_name |
| ---: | :--- | :--- |
| -1 | UNKNOWN | Unknown |
| 1 | P1 | Kettle |
| 2 | P2 | Toaster |
| 3 | P3 | Lamp |
| 4 | P7 | Blender |

P2 already existed and kept key 2; the new products got 3 and 4, deterministically ordered by natural key.
This pattern is correct only with one writer per table; two concurrent loads read the same `MAX` and assign duplicate keys, which is why engines provide sequences and identity columns.

### Example 2: delimiters in composite keys

```sql
SELECT md5(concat('AB', 'C')) = md5(concat('A', 'BC')) AS no_delimiter_collides,
       md5(concat_ws('||', 'AB', 'C')) = md5(concat_ws('||', 'A', 'BC')) AS delimiter_collides;
```

| no_delimiter_collides | delimiter_collides |
| :--- | :--- |
| true | false |

The first collision is not probabilistic; it is guaranteed by the input, so no hash width fixes it.

### Example 3: the birthday bound, computed and observed

The probability tables in the core concepts are this script's output, run with `uv run python birthday.py` and formatted as Markdown tables:

```python
import math

def p_collision(n: float, bits: int) -> float:
    # 1 - exp(-n(n-1) / 2^(b+1)), computed with expm1 for precision at tiny values
    return -math.expm1(-n * (n - 1) / 2 ** (bits + 1))

def n_for_p(p: float, bits: int) -> float:
    return math.sqrt(2 * 2 ** bits * math.log(1 / (1 - p)))

for n in [1e6, 1e8, 1e9, 1e10, 1e12]:
    print(n, [f"{p_collision(n, b):.3g}" for b in (32, 64, 128, 160, 256)])
for b in (32, 64, 128):
    print(b, [f"{n_for_p(p, b):.3g}" for p in (1e-6, 0.01, 0.5)])
print(round(1000 * 999 / 2 / 2 ** 16, 2))  # expected colliding pairs, 1000 keys, 16 bits
```

The same script predicts 7.62 colliding pairs among 1,000 keys hashed to 16 bits.
Truncating MD5 to four hex characters (16 bits) in DuckDB tests that prediction:

```sql
WITH keys AS (SELECT 'CUST-' || i AS business_key FROM range(1000) r(i)),
h AS (SELECT business_key, left(md5(business_key), 4) AS hash16 FROM keys)
SELECT COUNT(*) AS keys, COUNT(DISTINCT hash16) AS distinct_16bit_hashes,
       (SELECT COUNT(*) FROM h a JOIN h b ON a.hash16 = b.hash16 AND a.business_key < b.business_key) AS colliding_pairs,
       ROUND(1000 * 999 / 2 / 65536.0, 2) AS expected_pairs
FROM h;
```

| keys | distinct_16bit_hashes | colliding_pairs | expected_pairs |
| ---: | ---: | ---: | ---: |
| 1000 | 993 | 7 | 7.62 |

Seven observed collisions against 7.62 expected: with only 1,000 keys and 65,536 possible values, a collision is all but certain, exactly as the bound says.
The full 128-bit MD5 and DuckDB's 64-bit `hash()` both give 1,000 distinct values on the same keys, which at this $n$ says nothing about their behaviour at a billion.

### Example 4: a key map absorbs a source migration

The CRM migrated from `C-17` style keys to `CUS-0017` on 1 February 2026, and the web shop identifies customers by email.

```sql
CREATE TABLE key_map (source_system VARCHAR, source_key VARCHAR, customer_dk INTEGER, valid_from DATE, valid_to DATE);
INSERT INTO key_map VALUES
  ('crm_v1', 'C-17',     1001, DATE '2020-01-01', DATE '2026-02-01'),
  ('crm_v2', 'CUS-0017', 1001, DATE '2026-02-01', DATE '9999-12-31'),
  ('crm_v1', 'C-18',     1002, DATE '2020-01-01', DATE '2026-02-01'),
  ('crm_v2', 'CUS-0018', 1002, DATE '2026-02-01', DATE '9999-12-31'),
  ('shop',   'asha@example.com', 1001, DATE '2023-05-01', DATE '9999-12-31');
CREATE TABLE raw_orders AS SELECT * FROM (VALUES
  ('crm_v1', 'C-17',     DATE '2026-01-15', 50.00),
  ('crm_v2', 'CUS-0017', DATE '2026-02-20', 70.00),
  ('shop',   'asha@example.com', DATE '2026-03-01', 30.00),
  ('crm_v2', 'CUS-0018', DATE '2026-03-02', 20.00),
  ('crm_v2', 'CUS-0099', DATE '2026-03-03', 10.00)
) t(source_system, source_key, order_date, amount);

SELECT COALESCE(m.customer_dk, -1) AS customer_dk, COUNT(*) AS orders, SUM(o.amount) AS amount,
       STRING_AGG(o.source_key, ', ' ORDER BY o.order_date) AS source_keys
FROM raw_orders o LEFT JOIN key_map m
  ON m.source_system = o.source_system AND m.source_key = o.source_key
 AND o.order_date >= m.valid_from AND o.order_date < m.valid_to
GROUP BY ALL ORDER BY customer_dk;
```

| customer_dk | orders | amount | source_keys |
| ---: | ---: | ---: | :--- |
| -1 | 1 | 10.00 | CUS-0099 |
| 1001 | 3 | 150.00 | C-17, CUS-0017, asha@example.com |
| 1002 | 1 | 20.00 | CUS-0018 |

Three source identities from two systems and two key formats resolve to one durable key, so customer 1001's history is continuous across the migration.
The unmapped `CUS-0099` lands on the unknown key and shows up as a data-quality metric instead of being dropped; when its mapping arrives, it can be inserted as an inferred member.
The validity columns also protect against key reuse: if `C-17` is ever reassigned, orders after the reassignment will not match the old mapping.

## Pitfalls

- Using natural keys as fact foreign keys, so a source re-key or reuse silently splits or merges history.
- Using 64-bit hashes (`HASH`, `FARM_FINGERPRINT`, a truncated MD5) as unique keys for hundreds of millions of rows.
- Concatenating composite keys without a delimiter or without a NULL placeholder.
- Hashing un-normalised keys, so case, whitespace or type differences create duplicate entities.
- Generating keys with `MAX + ROW_NUMBER` under concurrent loads.
- Expecting sequence or identity values to be dense, ordered or equal across environments, and writing tests that depend on them.
- Using random UUIDv4 as the clustering key of a large table, which scatters inserts; prefer time-ordered keys or cluster on a date.
- Treating a hash of personal data as anonymised.
- Regenerating non-deterministic IDs during a backfill, which changes keys that downstream systems already stored.

## Interview questions

> [!question]- model-keys-why-surrogate | Why should facts reference dimensions by surrogate rather than natural keys?
> Natural keys change, get reused and collide across sources, and they cannot distinguish several historical versions of one member.
> Surrogates also allow unknown and inferred rows and keep fact foreign keys small.

> [!question]- model-keys-durable | What is a durable key and when do you need one?
> A warehouse-assigned identifier per real-world entity that survives source re-keying and is shared by all its versions.
> You need it when the natural key can change, or when facts must be grouped across Type 2 versions.

> [!question]- model-keys-birthday | Estimate the collision probability of 64-bit hash keys for one billion rows.
> About $n^2 / 2^{65} = 10^{18} / 3.7 \times 10^{19} \approx 2.7$ percent.
> That is far too high for unique keys, so use 128 bits or more.

> [!question]- model-keys-md5-safe | Is MD5 acceptable for warehouse hash keys despite being cryptographically broken?
> Yes, unless an adversary controls the key values.
> Its weakness is constructed collisions, while accidental collisions at 128 bits are around $10^{-21}$ for a billion keys.

> [!question]- model-keys-hash-vs-sequence | When would you choose hash keys over sequence surrogates?
> When many loads must assign keys in parallel or on different platforms without a lookup, and keys must be reproducible on reload.
> The cost is 16 to 32 byte keys, slower joins and the need for strict normalisation.

> [!question]- model-keys-delimiter | Why must composite hash keys use a delimiter?
> Without one, different key tuples such as ('AB', 'C') and ('A', 'BC') produce the same string and therefore the same hash.
> That collision is deterministic, so no hash width prevents it.

> [!question]- model-keys-uuid7 | Why is UUIDv7 friendlier than UUIDv4 for large tables?
> UUIDv7 starts with a 48-bit millisecond timestamp, so new values sort near each other and append to indexes and clustered files.
> UUIDv4 is random and scatters inserts, though both are 16 bytes and neither is deterministic.

> [!question]- model-keys-rekey | A source system migration renames every customer id. How does the warehouse keep history continuous?
> Map old and new source keys, with validity dates, to the same durable key in a key map, and resolve facts through it.
> Facts and dimensions keyed on warehouse keys are untouched.

> [!question]- model-keys-reuse | How do you protect against a source reusing a retired natural key?
> Give each key-map entry a validity interval, or qualify the natural key with source system and an epoch, so the new entity maps to a new durable key.
> Joining facts on the bare natural key would attach old history to the new entity.

## Further reading

- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd ed. (Wiley, 2013), ch. 3 - surrogate keys and why dimensions should not use natural keys.
- IETF, [RFC 9562: Universally Unique IDentifiers](https://www.rfc-editor.org/rfc/rfc9562) - UUIDv4 and UUIDv7 layouts.
- Snowflake documentation, [HASH](https://docs.snowflake.com/en/sql-reference/functions/hash) - a 64-bit hash with an explicit warning against unique keys.
- BigQuery documentation, [Hash functions](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/hash_functions) - `FARM_FINGERPRINT`, `MD5`, `SHA1` and `SHA256` return types.
- [Data Vault](08-Data-Vault.md) - hash keys in practice.

## Related in the library

- [The-Distinguished-Engineer: Resource identifiers, UUIDv4 vs UUIDv7, ULID and public IDs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/04-REST-and-Resource-Modeling/Resource-Identifiers-UUIDv4-vs-UUIDv7-ULID-and-Public-IDs.md) - ID formats, generation and index locality in depth.
- [The-Distinguished-Engineer: Distributed ID generator](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/04-Distributed-ID-Generator/design.md) - Snowflake-style IDs, clock skew and worker leases.
- [The-Data-Scientist: Deduplication and Entity Resolution](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/09-Deduplication-and-Entity-Resolution.md) - fuzzy matching that decides which source records are the same entity; this note covers the keys and key maps that give the result a stable home.
