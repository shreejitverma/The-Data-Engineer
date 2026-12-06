---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [relational-model-and-sql-basics]
est_hours: 2.5
aliases: [JSON in SQL, Semi-structured data, UNNEST, LATERAL FLATTEN, String functions]
sources: [DuckDB documentation - JSON Processing Functions https://duckdb.org/docs/stable/data/json/json_functions, DuckDB documentation - Text Functions https://duckdb.org/docs/stable/sql/functions/text, DuckDB documentation - Regular Expressions https://duckdb.org/docs/stable/sql/functions/regular_expressions, DuckDB documentation - UNNEST https://duckdb.org/docs/stable/sql/query_syntax/unnest, PostgreSQL documentation - JSON Types https://www.postgresql.org/docs/current/datatype-json.html, PostgreSQL 17 release notes https://www.postgresql.org/docs/17/release-17.html, Snowflake documentation - FLATTEN https://docs.snowflake.com/en/sql-reference/functions/flatten, Snowflake documentation - Considerations for semi-structured data stored in VARIANT https://docs.snowflake.com/en/user-guide/semistructured-considerations, Google Cloud blog - How BigQuery powers semi-structured data storage https://cloud.google.com/blog/products/databases/how-bigquery-powers-semi-structured-data-storage, Examples executed on DuckDB v2.0.1]
---

# Strings, JSON and Semi-Structured Data

## TL;DR

- Raw strings arrive dirty: trim and normalize case before comparing, validate with anchored regular expressions, and remember that "no match" may be `NULL` or an empty string depending on the engine.
- JSON extraction has two flavours: one returns JSON (`->`), one returns text (`->>`); type the result with an explicit cast and decide what a failed cast should do.
- A missing key and a JSON `null` are different facts; text extraction collapses both to SQL `NULL`, so test key existence explicitly when the difference matters.
- Arrays become rows with `UNNEST`, `LATERAL FLATTEN` or `explode`; an inner unnest drops parents with empty arrays, so use the outer form (`LEFT JOIN LATERAL`, `OUTER => TRUE`, `explode_outer`) when every parent must survive.
- Land semi-structured data as-is, then promote the fields queries actually use into typed columns; JSON blobs are flexible to write and expensive and error-prone to read.

## Learning objectives

- Clean and parse strings with `TRIM`, `SPLIT_PART`, `SUBSTRING`, regular expressions and ordered string aggregation.
- Extract and query JSON with path expressions, typed casts and key-existence checks.
- Flatten arrays and nested structs with `UNNEST` and `LATERAL`, keeping or dropping empty parents deliberately.
- Choose between JSON columns, typed columns and nested types for a table, and explain the cost of each.

## Core concepts

### Why this is a data-engineering topic

Analysts mostly meet clean, typed columns; data engineers meet the payloads before they are clean.
Event trackers, webhooks, API responses, CDC envelopes and log lines arrive as strings or JSON, with optional keys, inconsistent types and nested arrays.
The job is to turn them into typed, flat (or deliberately nested) tables without losing rows, inventing values or silently coercing garbage.
Most of the bugs here do not raise errors: a regex that does not match returns an empty string, a key that changed type becomes `NULL` after a lenient cast, and an empty array removes its parent row from a join.

### Strings: the operations that matter

| Task | DuckDB | PostgreSQL | Snowflake | BigQuery | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Trim and case | `trim`, `lower` | same | same | same | normalize before comparing or joining |
| Split on delimiter | `split_part(s, ',', n)`, `string_split` | `split_part`, `string_to_array` | `split_part`, `split` | `SPLIT(s, ',')[OFFSET(n)]` | `split_part` is 1-based, as are DuckDB and PostgreSQL arrays; Snowflake `split(s, ',')[n]` and BigQuery `OFFSET` are 0-based |
| Regex test | `regexp_matches` | `~` | `REGEXP_LIKE` | `REGEXP_CONTAINS` | anchor with `^...$` to validate a whole value |
| Regex extract | `regexp_extract(s, re, group)` | `substring(s from re)`, `regexp_match` | `REGEXP_SUBSTR` | `REGEXP_EXTRACT` | DuckDB returns `''` on no match, PostgreSQL `NULL` |
| Regex replace | `regexp_replace(s, re, r, 'g')` | same with `'g'` | `REGEXP_REPLACE` (all by default) | `REGEXP_REPLACE` (all) | first-only versus global differs by engine |
| Aggregate to string | `string_agg(x, ',' ORDER BY k)` | same | `LISTAGG ... WITHIN GROUP (ORDER BY k)` | `STRING_AGG(x, ',' ORDER BY k)` | without `ORDER BY` the order is arbitrary |
| Case-insensitive match | `ILIKE` | `ILIKE` | `ILIKE` | `LOWER(a) LIKE LOWER(b)` | or a case-insensitive collation |

Four details catch people:

- **Characters are not bytes.**
  `length('café')` is 4 characters but `strlen` is 5 bytes in UTF-8; `VARCHAR(n)` limits and storage costs may be in either unit depending on the engine.
- **`LIKE` wildcards are data too.**
  `_` matches any single character, so searching for `x_1` needs `LIKE 'x\_1' ESCAPE '\'`.
- **Empty string is not `NULL`.**
  Oracle treats `''` as `NULL`; every other mainstream engine does not, so `COALESCE(col, 'n/a')` leaves empty strings untouched; see [NULLs and Three-Valued Logic](02-NULLs-and-Three-Valued-Logic.md).
- **Regex dialects differ.**
  DuckDB uses RE2, PostgreSQL its own POSIX-style engine, Snowflake POSIX extended; lookarounds and backreferences are not portable, and RE2 does not support them at all.

### JSON: text, binary and shredded storage

```mermaid
flowchart LR
    R[Raw JSON text] --> P[Parse on every read: json text columns]
    R --> B[Parse once to binary: PostgreSQL jsonb, Snowflake VARIANT, BigQuery JSON]
    B --> S[Columnar engines store frequently seen paths as hidden typed columns]
    R --> T[Parse once to typed columns or STRUCT and LIST]
    T --> Q[Queries read typed, pruned, compressed columns]
```

Engines store JSON in one of three ways, and the choice decides read cost:

- **Text.**
  PostgreSQL `json` and a `VARCHAR` holding JSON keep the exact input, including whitespace, key order and duplicate keys, and must re-parse it on every access.
- **Binary semi-structured.**
  PostgreSQL `jsonb` stores a decomposed binary form that drops whitespace, does not keep key order, keeps only the last duplicate key and can be indexed with GIN; the PostgreSQL documentation recommends `jsonb` for most applications.
  Snowflake `VARIANT` and BigQuery `JSON` are the warehouse equivalents, and both engines extract commonly occurring paths into columnar storage internally so that hot paths read almost like real columns.
- **Typed nested columns.**
  DuckDB, BigQuery, Spark and Parquet support `STRUCT` and `LIST` (or `ARRAY`) types, which have a schema, compress well and prune per field.

Indexing JSON in an OLTP database is its own design question: a GIN index with `jsonb_path_ops` is smaller and faster for containment (`@>`) than the default `jsonb_ops`, but cannot answer key-existence (`?`) queries.
PostgreSQL 17 added the SQL-standard `JSON_TABLE`, `JSON_VALUE`, `JSON_QUERY` and `JSON_EXISTS`, which makes JSON shredding portable to other standard-following engines.

### Path extraction and typing

Every engine offers two extraction results, and mixing them up is the most common JSON bug:

| Intent | DuckDB and PostgreSQL | Snowflake | BigQuery |
| :--- | :--- | :--- | :--- |
| Get a JSON value (object, array, quoted string) | `payload -> 'path'` | `payload:path` | `JSON_QUERY(payload, '$.path')` |
| Get a scalar as text | `payload ->> 'path'` | `payload:path::STRING` | `JSON_VALUE(payload, '$.path')` |
| Typed scalar | `CAST(payload ->> 'path' AS INT)` | `payload:path::NUMBER` | `INT64(payload.path)` or `CAST(JSON_VALUE(...) AS INT64)` |

DuckDB accepts JSONPath (`'$.user.id'`) and PostgreSQL-style keys after the arrow; PostgreSQL itself uses chained arrows (`payload->'user'->>'id'`) or `#>>` with a path array, and jsonpath through `jsonb_path_query`.

Typing is where policy lives:

- A **strict cast** fails the whole query on one bad value: correct for contracts, fatal for a 10-billion-row backfill.
- A **lenient cast** (`TRY_CAST`, `SAFE_CAST`, `TRY_TO_NUMBER`) turns bad values into `NULL`: survivable, but it hides upstream changes unless you count the `NULL`s.
- The production pattern is a lenient cast plus a data-quality check that compares non-null input to non-null output and alerts on any loss; see [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md).

### Missing keys, JSON null and SQL NULL

Three different situations look the same after `->>`:

| Payload | `->` result | `->>` result | Meaning |
| :--- | :--- | :--- | :--- |
| `{"amount": 5}` | JSON `5` | `'5'` | value present |
| `{"amount": null}` | JSON `null` | SQL `NULL` | producer says "explicitly no value" |
| `{}` | SQL `NULL` | SQL `NULL` | producer did not send the field |

The difference matters for partial updates (CDC envelopes and PATCH-style APIs, where an absent key means "unchanged" and `null` means "clear it") and for schema drift detection, where a key that stops arriving is an incident.
Test existence with `json_exists` (DuckDB), `?` (PostgreSQL jsonb), `JSON_EXISTS` (SQL standard) or `IS_NULL_VALUE` and key checks on Snowflake.

### Flattening arrays

```mermaid
flowchart LR
    E[One event row with items array] --> U{Unnest style}
    U -- inner: CROSS JOIN UNNEST, FLATTEN, explode --> I[One row per item; events with empty or missing arrays vanish]
    U -- outer: LEFT JOIN LATERAL, OUTER => TRUE, explode_outer --> O[One row per item; empty arrays keep one row with NULL item]
```

`UNNEST` turns a list into rows and repeats the parent's columns on each, so the result has one row per element; counting parents afterwards needs `COUNT(DISTINCT parent_id)`, which is the same fan-out problem as a one-to-many join in [Joins Deep Dive](04-Joins-Deep-Dive.md).
`LATERAL` lets the unnested expression reference the current row; Snowflake requires it when one `FLATTEN` reads another's output, and Snowflake's `FLATTEN` omits rows with zero elements unless `OUTER => TRUE`.
Keep the element position (`WITH ORDINALITY`, Snowflake `INDEX`, BigQuery `WITH OFFSET`, Spark `posexplode`) whenever order carries meaning, for example line numbers or funnel steps, because row order after unnesting is otherwise not guaranteed.

### JSON column or typed columns?

| Criterion | Keep as JSON or VARIANT | Promote to typed columns or STRUCT |
| :--- | :--- | :--- |
| Schema stability | changes weekly, many optional keys | stable, contract-owned |
| Query pattern | exploratory, rare reads of a few keys | filtered, joined, aggregated daily |
| Cost | parse or extract on every read; weaker pruning and statistics | parse once on load; full pruning and compression |
| Failure mode | type drift discovered by consumers | type drift caught at load time |
| Governance | hard to mask or document individual keys | column-level masking, lineage and docs |

The usual architecture keeps both: land the raw payload unchanged in a bronze table (so replays and new fields remain possible), then promote the stable, frequently used fields into typed silver columns, leaving the rest in a JSON column for occasional access.
This is the [Medallion Architecture](../06-Data-Architecture/05-Medallion-Architecture.md) applied to schema, and the promotion step is where [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) rules bite.

## Worked examples

All examples run as-is in the `duckdb` CLI (v2.0.1), whose JSON extension is statically linked.

### Example 1: cleaning contact strings

```sql
CREATE TABLE raw_contacts AS SELECT * FROM (VALUES
  (1, '  Ada.Lovelace@Example.COM ', '+44 (20) 7946-0018', 'London, UK'),
  (2, 'ben@example.com',             '020 7946 0019',      'Paris,FR'),
  (3, 'cleo@@example',               NULL,                 'Berlin , DE'),
  (4, 'dev@sub.example.org',         '+1-212-555-0100',    'New York, US')
) AS t(id, email, phone, location);

SELECT id,
       lower(trim(email)) AS email_clean,
       regexp_matches(lower(trim(email)),
                      '^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$') AS email_valid,
       split_part(lower(trim(email)), '@', 2) AS domain,
       regexp_replace(phone, '[^0-9+]', '', 'g') AS phone_digits,
       trim(split_part(location, ',', 1)) AS city,
       trim(split_part(location, ',', 2)) AS country
FROM raw_contacts
ORDER BY id;
```

| id | email_clean | email_valid | domain | phone_digits | city | country |
| ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | ada.lovelace@example.com | true | example.com | +442079460018 | London | UK |
| 2 | ben@example.com | true | example.com | 02079460019 | Paris | FR |
| 3 | cleo@@example | false |  | NULL | Berlin | DE |
| 4 | dev@sub.example.org | true | sub.example.org | +12125550100 | New York | US |

The anchored regex rejects row 3 instead of letting it through as a "valid" address, and `split_part` returns an empty string, not `NULL`, for its empty second part.
Phone digits are only partly normalized: row 2 is a national number without country code, which no regex can fix; that needs reference data (the country) and a library such as libphonenumber in the pipeline.
Trimming each split part handles the inconsistent spacing around the comma.

### Example 2: characters, bytes and escaping

```sql
SELECT length('café')               AS chars,
       strlen('café')               AS bytes,
       'x_1' LIKE 'x\_%' ESCAPE '\' AS escaped_like,
       'xy1' LIKE 'x_%'             AS underscore_is_wildcard,
       'ADA' ILIKE 'ada'            AS ilike;
```

| chars | bytes | escaped_like | underscore_is_wildcard | ilike |
| ---: | ---: | :--- | :--- | :--- |
| 4 | 5 | true | true | true |

`é` takes two bytes in UTF-8, so a byte-limited column or a byte-based `substring` can cut a character in half.
The unescaped `_` matched `y`, which is how a filter for `order_1%` also returns `orderX1`.

### Example 3: regex extraction and ordered aggregation

```sql
SELECT url,
       regexp_extract(url, 'utm_source=([^&]+)', 1) AS utm_source,
       regexp_extract(url, '^https?://([^/]+)', 1)  AS host
FROM (VALUES ('https://shop.example.com/p/42?utm_source=newsletter&utm_medium=email'),
             ('http://example.com/?x=1')) AS v(url)
ORDER BY url;
```

| url | utm_source | host |
| :--- | :--- | :--- |
| http://example.com/?x=1 |  | example.com |
| https://shop.example.com/p/42?utm_source=newsletter&utm_medium=email | newsletter | shop.example.com |

DuckDB returns an empty string when the pattern does not match, so `COUNT(utm_source)` counts both rows; wrap the call in `NULLIF(..., '')` to get `NULL` semantics, which PostgreSQL's `substring(... from ...)` gives natively.
For URLs specifically, a dedicated URL parser is more robust than regex; regex is fine for well-formed, machine-generated strings.

```sql
CREATE TABLE tags AS SELECT * FROM (VALUES
  (1, 'sql', 2), (1, 'duckdb', 1), (2, 'json', 1), (2, 'sql', 2), (2, 'arrays', 3)
) AS t(post_id, tag, pos);

SELECT post_id,
       string_agg(tag, ',' ORDER BY pos) AS tags_ordered,
       list(tag ORDER BY pos)            AS tag_list
FROM tags
GROUP BY post_id
ORDER BY post_id;
```

| post_id | tags_ordered | tag_list |
| ---: | :--- | :--- |
| 1 | duckdb,sql | [duckdb, sql] |
| 2 | json,sql,arrays | [json, sql, arrays] |

The `ORDER BY` inside the aggregate is what makes the output reproducible; without it, two runs over the same data may concatenate in different orders and fail a snapshot diff.
Aggregating into a typed list is usually better than a delimited string, because a delimiter inside a value corrupts the string version.

### Example 4: splitting a string into ordered rows

```sql
SELECT v.id, u.part, u.pos
FROM (VALUES (1, 'a;b;c'), (2, 'd'), (3, '')) AS v(id, s),
     LATERAL unnest(string_split(v.s, ';')) WITH ORDINALITY AS u(part, pos)
ORDER BY v.id, u.pos;
```

| id | part | pos |
| ---: | :--- | ---: |
| 1 | a | 1 |
| 1 | b | 2 |
| 1 | c | 3 |
| 2 | d | 1 |
| 3 |  | 1 |

`WITH ORDINALITY` keeps each element's position, so order survives later joins.
Splitting an empty string yields one empty element, not zero elements, so a downstream count of tags reports 1 for row 3 unless empty parts are filtered.

### Example 5: extracting JSON and the three kinds of missing

```sql
CREATE TABLE events AS SELECT * FROM (VALUES
  (1, '{"user":{"id":42,"country":"DE"},"type":"purchase","amount":"19.90","items":[{"sku":"A1","qty":2},{"sku":"B7","qty":1}]}'),
  (2, '{"user":{"id":7},"type":"view","amount":null,"items":[]}'),
  (3, '{"user":{"id":"42","country":"de"},"type":"purchase","amount":5,"items":[{"sku":"A1","qty":1}]}'),
  (4, '{"type":"purchase","items":[{"sku":"C3"}]}')
) AS t(event_id, payload);

SELECT event_id,
       payload -> '$.user.id'                              AS user_id_json,
       payload ->> '$.user.id'                             AS user_id_text,
       json_type(payload -> '$.user.id')                   AS id_type,
       payload ->> '$.user.country'                        AS country,
       TRY_CAST(payload ->> '$.amount' AS DECIMAL(10, 2))  AS amount
FROM events
ORDER BY event_id;
```

| event_id | user_id_json | user_id_text | id_type | country | amount |
| ---: | :--- | :--- | :--- | :--- | ---: |
| 1 | 42 | 42 | UBIGINT | DE | 19.90 |
| 2 | 7 | 7 | UBIGINT | NULL | NULL |
| 3 | "42" | 42 | VARCHAR | de | 5.00 |
| 4 | NULL | NULL | NULL | NULL | NULL |

Event 3's producer sent the user id as a string; `->` shows the quotes and `json_type` exposes the drift, while `->>` hides it.
The amount arrives as a string in event 1 and a number in event 3, and the explicit cast normalizes both; the country needs `upper` before it is a usable join key.

```sql
SELECT event_id,
       (payload -> '$.amount') IS NULL                    AS arrow_is_sql_null,
       CAST(payload -> '$.amount' AS VARCHAR)             AS arrow_as_text,
       (payload ->> '$.amount') IS NULL                   AS text_is_sql_null,
       json_exists(payload, '$.amount')                   AS key_exists
FROM events
ORDER BY event_id;
```

| event_id | arrow_is_sql_null | arrow_as_text | text_is_sql_null | key_exists |
| ---: | :--- | :--- | :--- | :--- |
| 1 | false | "19.90" | false | true |
| 2 | false | null | true | true |
| 3 | false | 5 | false | true |
| 4 | true | NULL | true | false |

Event 2 sent an explicit JSON `null`, which `->` preserves as the JSON value `null`; event 4 omitted the key, which `->` returns as SQL `NULL`.
Text extraction collapses both into SQL `NULL`, so only `json_exists` or the JSON-typed result can tell "cleared" from "not sent".
Note the parentheses: `payload -> '$.amount' IS NULL` without them binds `IS NULL` to the path string and fails with a binder error.

### Example 6: typing JSON into structs, strictly and leniently

```sql
CREATE TABLE typed AS
SELECT event_id,
       json_transform(payload,
         '{"user":{"id":"BIGINT","country":"VARCHAR"},"type":"VARCHAR",
           "amount":"DECIMAL(10,2)","items":[{"sku":"VARCHAR","qty":"INTEGER"}]}') AS j
FROM events;

SELECT event_id, j.user.id AS uid, j.amount, j.items
FROM typed
ORDER BY event_id;
```

| event_id | uid | amount | items |
| ---: | ---: | ---: | :--- |
| 1 | 42 | 19.90 | [{'sku': A1, 'qty': 2}, {'sku': B7, 'qty': 1}] |
| 2 | 7 | NULL | [] |
| 3 | 42 | 5.00 | [{'sku': A1, 'qty': 1}] |
| 4 | NULL | NULL | [{'sku': C3, 'qty': NULL}] |

`json_transform` converts the whole payload into a `STRUCT` with a `LIST` of `STRUCT`s in one pass, coercing the string `"42"` and `"19.90"` to numbers.
It is lenient: `json_transform('{"id":"abc"}', '{"id":"BIGINT"}')` returns `{'id': NULL}`, while `json_transform_strict` on the same input fails with `Invalid Input Error: Failed to cast value to numerical: "abc"`.
Pick strict for contract-enforced sources and lenient plus a null-count check for best-effort ones.

### Example 7: flattening, inner versus outer

```sql
SELECT t.event_id, u.item.sku AS sku, u.item.qty AS qty
FROM typed t, UNNEST(t.j.items) AS u(item)
ORDER BY t.event_id, sku;
```

| event_id | sku | qty |
| ---: | :--- | ---: |
| 1 | A1 | 2 |
| 1 | B7 | 1 |
| 3 | A1 | 1 |
| 4 | C3 | NULL |

```sql
SELECT t.event_id, t.j.type AS type, u.item.sku AS sku, u.item.qty AS qty
FROM typed t
LEFT JOIN LATERAL (SELECT UNNEST(t.j.items) AS item) AS u ON TRUE
ORDER BY t.event_id, sku;
```

| event_id | type | sku | qty |
| ---: | :--- | :--- | ---: |
| 1 | purchase | A1 | 2 |
| 1 | purchase | B7 | 1 |
| 2 | view | NULL | NULL |
| 3 | purchase | A1 | 1 |
| 4 | purchase | C3 | NULL |

The inner form lost event 2 because its `items` array is empty, so a "count of events by type" computed after flattening undercounts views.
The outer form keeps one row with `NULL` item columns, which is the right shape when the flattened table also serves as the event table.
Event 4's item has no `qty`, which is a data-quality finding to route back to the producer rather than default to 1.

### Example 8: schema inference on newline-delimited JSON

Given a file `events.ndjson`:

```text
{"event_id": 1, "user": {"id": 42, "country": "DE"}, "amount": "19.90", "tags": ["a", "b"]}
{"event_id": 2, "user": {"id": 7}, "amount": null, "tags": []}
{"event_id": 3, "user": {"id": "42", "country": "de"}, "amount": 5, "tags": ["c"]}
```

```sql
SELECT column_name, column_type
FROM (DESCRIBE SELECT * FROM read_json('events.ndjson'));
```

| column_name | column_type |
| :--- | :--- |
| event_id | BIGINT |
| user | STRUCT(id JSON, country VARCHAR) |
| amount | JSON |
| tags | VARCHAR[] |

Inference produced clean types where the sample agreed and fell back to `JSON` for `user.id` and `amount`, whose types varied between records.
Inferred schemas depend on the sample, so a type change in record 10 million can change the schema of tomorrow's load; production loads pass an explicit schema (`columns = {...}` in DuckDB, a schema in Spark `from_json`) and treat inference as an exploration tool.
File-level concerns of JSON as a storage format are in [Row-Oriented Formats: CSV, JSON and Avro](../05-Storage-and-File-Formats/02-Row-Oriented-Formats-CSV-JSON-and-Avro.md).

## Pitfalls

- Comparing or joining on untrimmed, mixed-case strings, then "fixing" the join with `ILIKE` instead of normalizing once at load.
- Validating with unanchored regexes (`regexp_matches(s, '@')`), which accept anything containing the pattern.
- Treating DuckDB's empty-string result from `regexp_extract` or `split_part` as missing data; it is not `NULL` and is counted by `COUNT`.
- Using `string_agg` or `LISTAGG` without `ORDER BY`, so reruns produce different strings and break snapshot tests.
- Extracting JSON with `->` and comparing it to a SQL string, or extracting with `->>` and losing the type and the `null` versus missing distinction.
- Lenient casts with no monitoring, so a producer switching `amount` from number to formatted string silently becomes a column of `NULL`s.
- Inner `UNNEST`, `FLATTEN` or `explode` on arrays that can be empty, which drops parent rows and undercounts.
- Aggregating parent-level measures (order totals) after unnesting child arrays, which multiplies them by the number of children.
- Relying on schema inference for production loads, so a type change in one record changes the table schema.
- Keeping every field in a JSON column forever, so every query re-parses payloads and no column-level pruning, statistics or masking is possible.

## Interview questions

> [!question]- sql-json-arrow-operators | What is the difference between `->` and `->>` on a JSON column?
> `->` returns a JSON value, so strings keep their quotes and objects stay objects.
> `->>` returns the value as text, which you then cast to the type you need.

> [!question]- sql-json-null-vs-missing | How do you distinguish a missing JSON key from a key with a JSON null value?
> `->` returns the JSON value `null` for an explicit null and SQL `NULL` for a missing key, while `->>` returns SQL `NULL` for both.
> Test key existence with `json_exists`, the jsonb `?` operator or `JSON_EXISTS`.
> It matters for partial updates, where absent means unchanged and null means clear.

> [!question]- sql-json-empty-array-unnest | Why does the event count drop after you flatten an items array, and how do you fix it?
> An inner `UNNEST`, `FLATTEN` or `explode` emits no rows for an empty or missing array, so those parents disappear.
> Use the outer form: `LEFT JOIN LATERAL ... ON TRUE`, `FLATTEN(..., OUTER => TRUE)` or `explode_outer`.

> [!question]- sql-json-fanout | After unnesting order line items, the sum of order_total is far too high. Why?
> Unnesting repeats the parent's columns on every child row, so each order total is counted once per line item.
> Aggregate parent measures before unnesting or from the parent table, and count parents with `COUNT(DISTINCT order_id)`.

> [!question]- sql-json-strict-vs-lenient | When should a JSON-to-typed-column load use a strict cast versus TRY_CAST?
> Strict when the source has a contract and a bad value should stop the load.
> Lenient for best-effort sources, but only with a check comparing non-null inputs to non-null outputs, because otherwise type drift silently becomes `NULL`s.

> [!question]- sql-json-vs-typed | When do you keep a field in a JSON or VARIANT column and when do you promote it to a typed column?
> Keep rarely read, fast-changing or exploratory fields in JSON.
> Promote fields that are filtered, joined or aggregated regularly, because typed columns parse once, prune and compress, and catch drift at load time.
> Keep the raw payload in a bronze layer either way so new fields can be backfilled.

> [!question]- sql-json-jsonb-gin | What is the trade-off between jsonb_ops and jsonb_path_ops GIN indexes in PostgreSQL?
> `jsonb_path_ops` is usually much smaller and faster for containment (`@>`) and jsonpath matches.
> It cannot answer key-existence operators (`?`, `?|`, `?&`), which need the default `jsonb_ops`.

> [!question]- sql-json-string-agg-order | Why should string_agg or LISTAGG always have an ORDER BY in a pipeline?
> Aggregation order is otherwise unspecified and can change between runs or plans.
> Non-deterministic strings break snapshot tests, change hashes and create spurious diffs in incremental loads.

> [!question]- sql-json-schema-inference | Why is JSON schema inference risky for production loads?
> The inferred schema depends on the sampled records, so one record with a different type can change a column's type or turn it into a generic JSON column.
> Pass an explicit schema in production and use inference only for exploration.

> [!question]- sql-json-regex-no-match | A query counts rows with a UTM source using COUNT(regexp_extract(url, ...)) in DuckDB and gets every row. Why?
> DuckDB's `regexp_extract` returns an empty string, not `NULL`, when the pattern does not match, and `COUNT` counts empty strings.
> Wrap it in `NULLIF(..., '')` or test with `regexp_matches` first.

## Further reading

- DuckDB documentation, [JSON Processing Functions](https://duckdb.org/docs/stable/data/json/json_functions), [Text Functions](https://duckdb.org/docs/stable/sql/functions/text) and [UNNEST](https://duckdb.org/docs/stable/sql/query_syntax/unnest).
- PostgreSQL documentation, [JSON Types](https://www.postgresql.org/docs/current/datatype-json.html) - `json` versus `jsonb`, containment and GIN operator classes.
- Snowflake documentation, [FLATTEN](https://docs.snowflake.com/en/sql-reference/functions/flatten) - output columns, `LATERAL` and `OUTER`.
- [SQL Dialects Compared](16-SQL-Dialects-Compared.md) for translating these functions between engines.
- [Unstructured Data Processing](../16-ML-and-AI-Data-Engineering/03-Unstructured-Data-Processing.md) for documents, text and media beyond JSON.
- Practice drills: the archived [Functions for Manipulating Data in SQL Server](../90-Archive/DataCamp-SQL/Functions-for-Manipulating-Data-in-SQL-Server) course, especially `Working With Strings.sql` and `3.Parsing and Manipulating Text.sql` (T-SQL syntax).

## Related in the library

- [The-Data-Scientist: Text Cleaning and Regular Expressions](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/08-Text-Cleaning-and-Regular-Expressions.md) - Unicode normalization and regex cleaning in Python.
