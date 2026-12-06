---
type: concept
track: [analytics, pipelines, ml]
tier: advanced
status: solid
prereqs: [fact-table-types]
est_hours: 2
aliases: [Activity schema, Tracking plan, Event schema design, Event modeling]
sources: [Activity Schema specification v2.0 https://github.com/ActivitySchema/ActivitySchema/blob/main/2.0.md, Kimball and Ross - The Data Warehouse Toolkit 3rd ed. ch. 2 (factless and transaction facts), Kleppmann - Designing Data-Intensive Applications ch. 4 and 11, Examples executed on DuckDB v2.0.1]
---

# Event and Activity Modeling

## TL;DR

- Entities are things with changing state (customer, product); events are immutable records that something happened to entities at a time (signed up, viewed page, completed order).
  Model events as append-only facts that reference entities by stable ids, and model entity state separately.
- A good event schema names the action in a consistent object-action convention, carries a unique event id, the event time, the ids of every entity involved, a schema version and only properties true at that moment.
- A tracking plan is the contract for product analytics events: every event name, its trigger, its properties with types and required flags, and an owner; the warehouse should test incoming events against it.
- The activity schema (v2.0) models all of an entity's behaviour as one narrow stream table (`activity_id`, `ts`, `customer`, `activity`, `feature_json`, and optional columns) and answers questions with temporal relationships such as first ever, last before, first after and aggregate in between.
- Evolve events additively: add optional properties freely, never change a property's meaning or type in place, and give a semantically different event a new name or major version.

## Learning objectives

- Design event schemas and tracking plans.
- Explain the activity schema pattern and query it with temporal relationships.
- Model entities versus events and the relationships between them.
- Version event schemas safely.

## Core concepts

### Entities versus events

| Aspect | Entity | Event |
| :--- | :--- | :--- |
| Represents | A thing with identity and state | Something that happened at a point in time |
| Mutability | State changes over time | Immutable once it happened; corrections are new events |
| Key | Durable entity id | Unique event id |
| Time | Validity intervals or snapshots | One event timestamp (plus received and loaded times) |
| Warehouse shape | Dimension, possibly Type 2 | Transaction or factless fact, or an activity stream |
| Example | Customer with plan and country | Customer upgraded plan |

The two are linked in both directions.
Events reference the entities involved by id, never by copying mutable attributes they do not own.
Entity state can be derived from events (current plan is the plan in the latest plan-change event), which is the idea behind event sourcing, covered in [Event-Driven Architecture and Event Sourcing](../06-Data-Architecture/11-Event-Driven-Architecture-and-Event-Sourcing.md).
Many event-modeling mistakes come from mixing them: an "update customer" event that carries the whole customer record is entity state in event clothing, and analytics on it has to diff consecutive payloads to learn what happened.
Prefer events that name the business action (`plan_upgraded` with `from_plan` and `to_plan`) over generic change events, and capture entity state separately through change data capture.

### Designing an event schema

The transport envelope (CloudEvents attributes, AsyncAPI channel contracts) is a general API topic owned by the sibling notes linked at the end; the analytical payload is the data engineer's concern.

| Field | Why it exists |
| :--- | :--- |
| `event_id` | Unique id assigned at the source, used for deduplication of at-least-once delivery |
| `event_name` | Object-action name from a controlled vocabulary, such as `order_completed` |
| `event_ts` | When it happened, in UTC, from the producing system |
| `received_at`, `loaded_at` | When the pipeline saw it, for lateness and freshness metrics |
| Entity ids | Every entity involved: `user_id`, `anonymous_id`, `order_id`, `product_id` |
| `schema_version` | Which version of this event's contract the payload follows |
| Properties | Facts true at that moment: amount, currency, item count, page path |
| Context | Device, app version, locale, campaign; often a nested object |

Rules of thumb that pay off:

- **One naming convention.**
  Pick object-action in past tense (`order_completed`, `email_opened`) or the reverse, and enforce it; `OrderComplete`, `completed_order` and `checkout_done` for the same action make every analysis a mapping exercise.
- **Ids, not copies.**
  Reference entities by id; copy an attribute only when its value at event time is itself the fact, such as the price paid.
- **Explicit units and currency.**
  `amount` with a `currency` property, never an implicit cents-or-dollars convention.
- **Event time from the source, ordering from a sequence.**
  Client clocks drift, so keep both `event_ts` and server receive time; [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md) covers skew correction.
- **No business logic in names.**
  `high_value_order_completed` bakes a threshold into the schema; emit `order_completed` with the amount and derive segments downstream.

### Tracking plans

A tracking plan is a versioned, reviewed list of every product analytics event with its trigger, properties and owner.
It is to client-side events what a data contract is to a service's tables (see [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md)).

| Event | Trigger | Required properties | Optional properties | Owner |
| :--- | :--- | :--- | :--- | :--- |
| `signed_up` | Account created, after email verification | `channel` (web, app) | `referrer` | Growth |
| `viewed_page` | Page rendered in the browser | `path` | `referrer`, `title` | Web |
| `opened_email` | Email open pixel loaded | `campaign` | `variant` | CRM |
| `completed_order` | Payment captured | `order_id`, `revenue`, `currency` | `coupon` | Checkout |

The modeling decisions in a plan are which actions deserve events, at what grain (one `order_completed` per order, not per item, with items as a nested array), which entity ids each must carry, and which properties are required.
Validating events against the plan at collection time, and the tools that do it, belong to [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md); the warehouse still needs its own conformance test, because collection-time validation is often configured to warn rather than block, and server-side events may bypass it.

### The activity schema

Event data in warehouses tends to sprawl: one table per event type from the collector, each with its own columns, so every behavioural question joins several wide tables with different time columns.
The activity schema, a specification authored by Ahmed Elsamadisi at Narrator, takes the opposite approach: one narrow table per entity holding every activity in a fixed shape.

Activity Schema v2.0 defines the activity stream columns:

| Column | Type | Required | Meaning |
| :--- | :--- | :--- | :--- |
| `activity_id` | string | yes | Unique id of the activity row |
| `ts` | timestamp | yes | When the activity happened, UTC by convention |
| `customer` | string | yes | The entity id (the column is called customer whatever the entity is) |
| `activity` | string | yes | The activity name, such as `completed_order` |
| `anonymous_customer_id` | string | no | Pre-identification id, for identity stitching |
| `feature_json` | JSON | yes | Activity-specific properties |
| `revenue_impact` | float | no | Revenue attributable to the activity |
| `link` | string | no | URL to the source record |

An optional entity table, keyed by `customer`, holds entity attributes.
The spec prefers a single stream table for all activities as the default and allows one table per activity (named `<entity>_stream_<activity_name>`) when that helps a specific warehouse; v2.0 removed the earlier `activity_occurrence` and `activity_repeated_at` columns as implementation-specific.

Questions are then expressed as temporal relationships between a primary activity and others.
The spec lists First Ever, Last Ever, First Before, Last Before, First After, Last After, First In Between, Last In Between and Aggregate In Between, among others; "did customers who signed up place an order within 7 days" is a signup activity joined first-after to `completed_order`.

```mermaid
flowchart LR
    A[signed_up: primary activity] -->|first after| B[completed_order]
    A -->|aggregate in between| C[viewed_page count until first order]
    D[opened_email] -->|last before| B
```

Trade-offs of the pattern:

- **For:** a new activity is a new row type, not a new table or column; every question has the same join shape; the narrow table is cheap to cluster by `activity` and `ts`.
- **Against:** properties live in JSON, so typing and column-level documentation move into views or the tracking plan; aggregate measures need care because `feature_json` values are not typed columns; and the pattern centres on one entity per stream, so multi-entity events (an order involving a customer, a seller and a courier) need a stream per entity or a separate fact.

Activity streams complement rather than replace dimensional facts: a star is better for slicing additive measures by many dimensions, and a stream is better for sequence and funnel questions about one entity.
Sessionization, funnels and retention SQL patterns are in [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md).

### Versioning event schemas safely

Events are a public contract between producers you may not control (mobile apps that users do not update) and consumers you may not know.
Old payloads also never disappear: they stay in bronze forever, so every version ever emitted must remain readable.

| Change | Safe? | How |
| :--- | :--- | :--- |
| Add an optional property | Yes | Consumers ignore unknown fields; readers default missing ones |
| Add a required property | Not for existing producers | Add it as optional, backfill a default, then make it required for a new version |
| Rename a property | No | Add the new name, emit both during a migration window, deprecate the old |
| Change a property's type or unit | No | New property name (`amount_minor_units`) or a new major version |
| Change an event's meaning or trigger | No | New event name, or bump the major `schema_version` and document the boundary date |
| Remove an event | Only after consumers migrate | Deprecate in the tracking plan, monitor usage, then stop emitting |

The generic rules (backward and forward compatibility, tolerant readers, Avro and Protobuf evolution) are covered in [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) and [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md).
The modeling-specific rule is that semantic changes are the dangerous ones: a trigger that moves from "payment captured" to "checkout clicked" passes every schema check and silently doubles conversion rates, so it must change the name or major version.

## Worked examples

All examples run as-is in one `duckdb` CLI (v2.0.1) session.
The stream follows Activity Schema v2.0 for a customer entity.

```sql
CREATE TABLE customer_stream (
  activity_id VARCHAR, ts TIMESTAMP, customer VARCHAR, activity VARCHAR,
  anonymous_customer_id VARCHAR, feature_json JSON, revenue_impact DOUBLE, link VARCHAR);
INSERT INTO customer_stream VALUES
  ('a01', TIMESTAMP '2026-03-01 09:00', NULL, 'viewed_page',     'anon-7', '{"path": "/"}', NULL, NULL),
  ('a02', TIMESTAMP '2026-03-01 09:02', NULL, 'viewed_page',     'anon-7', '{"path": "/kettles"}', NULL, NULL),
  ('a03', TIMESTAMP '2026-03-01 09:05', 'C1', 'signed_up',       'anon-7', '{"channel": "web"}', NULL, NULL),
  ('a04', TIMESTAMP '2026-03-02 08:00', 'C1', 'opened_email',    NULL,     '{"campaign": "spring"}', NULL, NULL),
  ('a05', TIMESTAMP '2026-03-02 08:10', 'C1', 'viewed_page',     NULL,     '{"path": "/kettles/k1"}', NULL, NULL),
  ('a06', TIMESTAMP '2026-03-02 08:20', 'C1', 'completed_order', NULL,     '{"order_id": "O1"}', 60.0, NULL),
  ('a07', TIMESTAMP '2026-03-05 18:00', 'C1', 'opened_email',    NULL,     '{"campaign": "lamps"}', NULL, NULL),
  ('a08', TIMESTAMP '2026-03-06 19:00', 'C1', 'completed_order', NULL,     '{"order_id": "O2"}', 25.0, NULL),
  ('a09', TIMESTAMP '2026-03-01 10:00', 'C2', 'signed_up',       NULL,     '{"channel": "app"}', NULL, NULL),
  ('a10', TIMESTAMP '2026-03-03 12:00', 'C2', 'viewed_page',     NULL,     '{"path": "/rugs"}', NULL, NULL),
  ('a11', TIMESTAMP '2026-03-20 12:00', 'C2', 'completed_order', NULL,     '{"order_id": "O3"}', 120.0, NULL),
  ('a12', TIMESTAMP '2026-03-04 07:00', 'C3', 'signed_up',       NULL,     '{"channel": "web"}', NULL, NULL);
```

### Example 1: identity stitching

Activities before sign-up carry only an anonymous id; the sign-up activity carries both, which lets earlier activities be attributed.

```sql
CREATE VIEW stitched AS
SELECT s.*, COALESCE(s.customer, m.customer) AS resolved_customer
FROM customer_stream s
LEFT JOIN (SELECT DISTINCT anonymous_customer_id, customer FROM customer_stream
           WHERE customer IS NOT NULL AND anonymous_customer_id IS NOT NULL) m
  USING (anonymous_customer_id);

SELECT activity_id, ts, customer, anonymous_customer_id, resolved_customer, activity
FROM stitched WHERE anonymous_customer_id IS NOT NULL ORDER BY ts;
```

| activity_id | ts | customer | anonymous_customer_id | resolved_customer | activity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| a01 | 2026-03-01 09:00:00 | NULL | anon-7 | C1 | viewed_page |
| a02 | 2026-03-01 09:02:00 | NULL | anon-7 | C1 | viewed_page |
| a03 | 2026-03-01 09:05:00 | C1 | anon-7 | C1 | signed_up |

In production one anonymous id can map to several customers (shared devices), so the mapping needs a rule (first or last identification) and is itself a modeled table rather than a `DISTINCT`.

### Example 2: first ever, first after and aggregate in between

For each customer: the first sign-up, the first order after it, whether that happened within 7 days, and how many pages they viewed in between.

```sql
WITH signup AS (
  SELECT resolved_customer AS customer, ts AS signup_ts FROM stitched
  WHERE activity = 'signed_up'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY resolved_customer ORDER BY ts, activity_id) = 1
),
first_order AS (
  SELECT s.customer, MIN(o.ts) AS first_order_ts
  FROM signup s JOIN stitched o ON o.resolved_customer = s.customer
   AND o.activity = 'completed_order' AND o.ts > s.signup_ts
  GROUP BY s.customer
),
views_between AS (
  SELECT s.customer, COUNT(v.activity_id) AS page_views_before_first_order
  FROM signup s LEFT JOIN first_order f USING (customer)
  LEFT JOIN stitched v ON v.resolved_customer = s.customer AND v.activity = 'viewed_page'
   AND v.ts > s.signup_ts AND v.ts < COALESCE(f.first_order_ts, TIMESTAMP '9999-12-31')
  GROUP BY s.customer
)
SELECT s.customer, s.signup_ts, f.first_order_ts,
       COALESCE(f.first_order_ts <= s.signup_ts + INTERVAL 7 DAY, FALSE) AS converted_within_7d,
       v.page_views_before_first_order
FROM signup s LEFT JOIN first_order f USING (customer) JOIN views_between v USING (customer)
ORDER BY s.customer;
```

| customer | signup_ts | first_order_ts | converted_within_7d | page_views_before_first_order |
| :--- | :--- | :--- | :--- | ---: |
| C1 | 2026-03-01 09:05:00 | 2026-03-02 08:20:00 | true | 1 |
| C2 | 2026-03-01 10:00:00 | 2026-03-20 12:00:00 | false | 1 |
| C3 | 2026-03-04 07:00:00 | NULL | false | 0 |

C1's two anonymous page views happened before sign-up, so they are not "in between"; they would count in a "before" relationship instead.
Every relationship is the same shape, a self-join of the stream on `customer` with a time condition, which is why the pattern generalises so well.

### Example 3: last before, for attribution

Which email campaign did the customer last open before each order?

```sql
SELECT o.resolved_customer AS customer, o.feature_json->>'order_id' AS order_id, o.revenue_impact,
       (SELECT e.feature_json->>'campaign' FROM stitched e
        WHERE e.resolved_customer = o.resolved_customer AND e.activity = 'opened_email' AND e.ts < o.ts
        ORDER BY e.ts DESC, e.activity_id DESC LIMIT 1) AS last_email_campaign_before
FROM stitched o WHERE o.activity = 'completed_order'
ORDER BY o.ts;
```

| customer | order_id | revenue_impact | last_email_campaign_before |
| :--- | :--- | ---: | :--- |
| C1 | O1 | 60.0 | spring |
| C1 | O2 | 25.0 | lamps |
| C2 | O3 | 120.0 | NULL |

Each order is credited to the most recent email open before it, a last-touch attribution in one query.
On large streams, write the same relationship as a window over the stream filtered to the two activities, or as an `ASOF JOIN`, so the engine sorts once instead of running a correlated subquery per order.

### Example 4: test events against the tracking plan

Two malformed events arrive: one uses `orderId` instead of `order_id`, the other uses an unplanned name.

```sql
CREATE TABLE tracking_plan AS SELECT * FROM (VALUES
  ('signed_up',       'channel'),
  ('viewed_page',     'path'),
  ('opened_email',    'campaign'),
  ('completed_order', 'order_id')
) t(activity, required_property);
INSERT INTO customer_stream VALUES
  ('a13', TIMESTAMP '2026-03-07 10:00', 'C3', 'completed_order', NULL, '{"orderId": "O4"}', 30.0, NULL),
  ('a14', TIMESTAMP '2026-03-07 10:05', 'C3', 'order_completed', NULL, '{"order_id": "O5"}', 15.0, NULL);

SELECT s.activity_id, s.activity,
       CASE WHEN p.activity IS NULL THEN 'activity not in tracking plan'
            ELSE 'missing required property ' || p.required_property END AS violation
FROM customer_stream s
LEFT JOIN tracking_plan p USING (activity)
WHERE p.activity IS NULL OR json_extract(s.feature_json, '$.' || p.required_property) IS NULL
ORDER BY s.activity_id;
```

| activity_id | activity | violation |
| :--- | :--- | :--- |
| a13 | completed_order | missing required property order_id |
| a14 | order_completed | activity not in tracking plan |

Both would otherwise vanish from every funnel and revenue query without an error.
Run the check on each load, quarantine or flag violating rows, and report violation counts per producer and app version, because most violations come from one release.

## Pitfalls

- Generic "entity updated" events carrying whole records, which hide the business action and force diffing.
- Inconsistent event naming across teams and platforms for the same action.
- Copying mutable entity attributes (plan, country) onto every event instead of referencing the entity.
- Relying only on client timestamps for ordering and sessionization.
- Changing an event's trigger or a property's unit without a new name or major version.
- Treating collection-time validation as sufficient and not testing conformance in the warehouse.
- Leaving everything in untyped JSON forever, so each analyst parses and casts properties differently; expose typed views per activity.
- Stitching anonymous ids with a naive `DISTINCT` when one device maps to several people.
- Forcing multi-entity events into a single-entity activity stream.

## Interview questions

> [!question]- model-event-entity-vs-event | How do entities and events differ in a model?
> Entities have identity and changing state and become dimensions with history.
> Events are immutable records of something happening at a time, reference entities by id, and become append-only facts or activity streams.

> [!question]- model-event-schema-fields | What fields should every analytical event carry?
> A unique event id, a consistent event name, the event timestamp in UTC, receive and load times, the ids of every entity involved, a schema version and properties true at that moment.
> The id enables deduplication and the timestamps enable lateness and ordering analysis.

> [!question]- model-event-tracking-plan | What is a tracking plan and why does the warehouse still need to test against it?
> It is the versioned contract listing each product event, its trigger, required and optional properties and owner.
> Collection-time validation is often non-blocking and server-side events can bypass it, so the warehouse checks conformance on load.

> [!question]- model-event-activity-schema | What is the activity schema?
> A pattern that stores all of an entity's activities in one narrow stream table with `activity_id`, `ts`, `customer`, `activity` and `feature_json`.
> Questions are answered with temporal relationships such as first after or last before between activities.

> [!question]- model-event-activity-tradeoff | When is an activity stream worse than a star schema?
> When questions slice additive measures by many dimensions, or when events involve several entities.
> Properties in JSON also lose column-level typing unless typed views are maintained.

> [!question]- model-event-versioning | Which event schema changes are safe without a new version?
> Adding optional properties.
> Renames, type or unit changes, new required properties and changes of meaning or trigger need a new name, a new major version or a migration window.

> [!question]- model-event-semantic-change | Why is a trigger change more dangerous than a type change?
> It passes every schema validation while changing what the event counts, so metrics shift silently.
> It needs a new event name or major version with a documented boundary.

> [!question]- model-event-identity-stitching | How do you attribute pre-signup activity to a customer?
> Use an activity that carries both the anonymous id and the customer id, such as sign-up, to map earlier anonymous activities to the customer.
> Define a rule for anonymous ids that map to several customers.

## Further reading

- Activity Schema, [specification v2.0](https://github.com/ActivitySchema/ActivitySchema/blob/main/2.0.md) - the stream columns, table layouts and temporal relationships.
- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), ch. 4 (encoding and evolution) and ch. 11 (event streams).
- [Event Collection and Tracking](../07-Ingestion-and-Integration/09-Event-Collection-and-Tracking.md) - client and server collection and validation at the edge.
- [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) - sessionization, funnels and retention on event tables.

## Related in the library

- [The-Distinguished-Engineer: CloudEvents 1.0.2 envelope](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/CloudEvents-1-0-2-Envelope-Structured-vs-Binary-Content-Modes-and-Schema-Registries.md) - event envelopes, content modes and schema registries.
- [The-Distinguished-Engineer: Event-driven APIs and AsyncAPI 3.1.0](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/20-GraphQL-JSON-RPC-and-Event-APIs/Event-Driven-APIs-and-AsyncAPI-3-1-0-Specification.md) - contracts for event channels and messages.
- [The-Distinguished-Engineer: Additive schema evolution and tolerant readers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Additive-Schema-Evolution-and-Tolerant-Reader-Patterns.md) - safe versioning patterns for any contract.
- [The-Quant-Prep: Trade Representation and Lifecycle](https://github.com/shreejitverma/The-Quant-Prep/blob/main/18-Pricing-and-Risk-Systems/02-Trade-Representation-and-Lifecycle.md) - applied in finance: the CDM event model and trade lifecycle events.
- [The-Data-Scientist: Funnels, Cohorts and Retention Analysis](https://github.com/shreejitverma/The-Data-Scientist/blob/main/16-Product-Analytics/02-Funnels-Cohorts-and-Retention-Analysis.md) - the product questions an activity stream answers; this note covers how the events are modeled.
