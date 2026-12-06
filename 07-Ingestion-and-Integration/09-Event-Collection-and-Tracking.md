---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [event-and-activity-modeling]
est_hours: 1.5
aliases: [Clickstream collection, Behavioral data collection, Server-side tracking, Snowplow, Segment, RudderStack]
sources: [Snowplow documentation - Fundamentals https://docs.snowplow.io/docs/fundamentals/, Snowplow documentation - Self-describing JSON schemas https://docs.snowplow.io/docs/api-reference/iglu/common-architecture/self-describing-json-schemas, Segment documentation - Spec https://www.twilio.com/docs/segment/connections/spec, Segment documentation - Spec common fields https://www.twilio.com/docs/segment/connections/spec/common, Segment documentation - Protocols https://www.twilio.com/docs/segment/protocols, Segment documentation - Handling duplicate data https://segment.com/docs/guides/duplicate-data/, RudderStack rudder-server README https://github.com/rudderlabs/rudder-server, WebKit - Tracking Prevention https://webkit.org/tracking-prevention/, Examples executed on DuckDB v2.0.1]
---

# Event Collection and Tracking

## TL;DR

- Behavioral events are pushed by code you do not fully control (browsers, mobile apps, other teams' services), so collection must assume duplicates, wrong clocks, missing events and malformed payloads.
- Client-side collection sees user interactions but loses events to ad blockers, browser privacy limits and closed tabs; server-side collection is complete and trustworthy for business events but blind to pure UI behavior; most mature setups use both.
- Validate events against a schema at the collector, route failures to a dead-letter or quarantine stream instead of dropping them, and version schemas explicitly.
- Every event needs a client-generated unique id for deduplication and three timestamps (device event time, device send time, server receive time) so clock skew can be corrected.
- Snowplow, Segment and RudderStack differ mainly in who hosts the pipeline, how strictly schemas are enforced and where data lands, not in the basic collect, validate, enrich, load flow.

## Learning objectives

- Design client-side and server-side event collection.
- Use schema validation at collection time and connect it to tracking plans.
- Handle bots, duplicates, clock skew and ad blockers.
- Compare Snowplow, Segment and RudderStack approaches.

## Core concepts

### What makes event collection different

Database CDC reads a log the database guarantees.
Event collection receives HTTP requests from millions of devices running several versions of your app, on flaky networks, with clocks set by users, behind privacy tools designed to block you.
Nothing about the input can be assumed.
The design goal is that every event that reaches you is kept, is attributable, and is either valid or quarantined with a reason, and that you can measure how much never reached you.

What to track and how to name it is a modeling question: event schemas, tracking plans and the activity schema are owned by [Event and Activity Modeling](../04-Data-Modeling/11-Event-and-Activity-Modeling.md).
This note owns getting those events from devices and services into the platform.

### The collection pipeline

```mermaid
flowchart LR
    B[Browser and app SDKs] -->|HTTPS batch| C[Collector on a first-party domain]
    S[Backend services] -->|server-side SDK or direct produce| C
    C --> RAW[(Raw stream: Kafka or Kinesis)]
    RAW --> V{Validate against schema registry}
    V -->|valid| E[Enrich: IP to geo, user agent parse, bot flag, skew correction]
    V -->|invalid| BAD[(Failed-events stream with reason)]
    E --> GOOD[(Enriched stream)]
    GOOD --> L[Loaders to warehouse or lake]
    BAD --> L2[Quarantine table for triage and replay]
```

The stages appear, with different names, in every serious stack.
Snowplow's documentation describes exactly this shape: trackers send to a collector, enrich validates each event against its schema and applies enrichments, failed events go to a separate stream rather than being dropped and can be reprocessed, and loaders write to warehouses and lakes.

- **Collector.**
  A stateless HTTP endpoint that accepts batches, stamps the server receive time, and writes the raw payload to a durable log before acknowledging, as [Ingestion Patterns](01-Ingestion-Patterns.md) recommends for every push endpoint.
- **Validation.**
  Each event is checked against the schema for its name and version.
- **Enrichment.**
  Stateless additions: geolocation from IP (then drop or truncate the IP for privacy), parsed user agent, bot classification, corrected timestamp.
- **Loading.**
  Micro-batches into partitioned tables by event date and event name.

### Client-side versus server-side

| Aspect | Client-side (browser, mobile SDK) | Server-side (backend emits the event) |
| :--- | :--- | :--- |
| Sees | Page views, clicks, scrolls, UI state, device context | Orders, payments, sign-ups, state changes the backend commits |
| Completeness | Lossy: ad blockers, privacy limits, closed tabs, offline devices | Complete for what the backend does |
| Trust | Users and bots can forge payloads | Trusted source |
| Clock | Device clock, often wrong | Server clock, disciplined |
| Latency | Batched on device; mobile can be hours or days late | Immediate |
| Change velocity | App release cycles; old app versions live for months | Deployed with the service |

Rules that follow from the table:

- Revenue, orders and anything that must reconcile with finance come from the server or from CDC, never only from a client event.
- Client events describe behavior and attribution, and are reported with known loss.
- When a client event and a server event describe the same thing (a purchase), join them by a shared id the client receives from the server, not by time proximity.

### Ad blockers and browser privacy

Blockers match known tracking domains and script names, so third-party collector endpoints lose a share of events that depends on the audience.
Serving the collector from a first-party subdomain (for example `events.yourcompany.com`) and self-hosting the SDK reduces blocking but does not remove it, and must respect consent: collecting what a user declined is a legal problem, not a technical win, see [Privacy Regulations for Data Engineers](../14-Governance-and-Security/05-Privacy-Regulations-for-Data-Engineers.md).
Browser privacy features also shorten identity lifetimes.
WebKit's documented tracking prevention deletes cookies created in JavaScript, and other script-writeable storage, after 7 days without user interaction with the site, and caps JavaScript cookies on a landing page reached through link decoration at 24 hours.
The data-engineering consequence is that "unique visitors" computed from client cookies overcount returning Safari users, so identity stitching to logged-in ids (see [Event and Activity Modeling](../04-Data-Modeling/11-Event-and-Activity-Modeling.md)) matters more than any cookie-based metric.

### Duplicates

Mobile SDKs retry batches when the acknowledgment is lost, browsers resend on page restore, and collectors write at least once.
So every event carries a client-generated unique id (a UUID created when the event is recorded, not when it is sent), and deduplication keys on it.
Segment, for example, documents a `messageId` on every call and deduplicates on it within a window of at least 24 hours, with additional deduplication in warehouses.
Deduplicating only within a batch or a day misses retries that cross the boundary; [Deduplication and Late Arriving Data](11-Deduplication-and-Late-Arriving-Data.md) covers the windowing and how to measure duplicate rates.

### Clock skew

Device clocks are wrong by seconds to years.
The standard correction uses three timestamps: when the device recorded the event, when the device sent it, and when the server received it.
Assuming network transit is short, the device's clock error is approximately `sent_at - received_at`, so the corrected event time is:

$$t_{\text{event}} \approx t_{\text{received}} - (t_{\text{sent}} - t_{\text{original}})$$

Segment documents exactly this formula for its `timestamp` field (`timestamp = receivedAt - (sentAt - originalTimestamp)`).
The correction preserves the interval between recording and sending, which is real even when the clock is wrong, and anchors it to the trusted server clock.
It cannot correct a clock that changed between recording and sending, and it absorbs network transit time into the event time.
Keep all three raw timestamps; [Time, Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md) covers the general problem.

### Bots and non-human traffic

Bots inflate page views, distort funnels and fire events nobody designed for.
Layered defenses, cheapest first: user-agent rules for self-declared crawlers, IP lists of data centers and known crawlers (the IAB and ABC publish a widely used list under license), behavioral rules (hundreds of events per minute, no scrolling, impossible navigation), and server-side signals such as failed challenges.
Flag rather than delete: keep a `is_bot` column and a reason, filter in modeled tables, and track the bot share over time, because a sudden change is itself an incident.

### Validation at collection time

Schemas belong in a registry the collector can query: name, version, required properties and types.
Snowplow uses self-describing JSON, where each event names its schema by vendor, name, format and SchemaVer version, for example `iglu:com.acme/checkout_started/jsonschema/1-0-0`, resolved against an Iglu schema registry.
Segment Protocols attaches a tracking plan to a source, raises a violation for any event or property that does not match, and can block non-compliant events or send them to a separate quarantine source.
The design choices that matter:

- **Block or warn.**
  Blocking keeps production tables clean but loses data when a schema lags a release; warning keeps data but lets drift in.
  A common compromise blocks in production for events tied to money or compliance and warns elsewhere, with the warehouse conformance tests from [Event and Activity Modeling](../04-Data-Modeling/11-Event-and-Activity-Modeling.md) as the backstop.
- **Never drop silently.**
  Invalid events go to a failed-events stream with the reason, so they can be fixed and replayed after the schema is corrected.
- **Version explicitly.**
  A breaking change is a new schema version, and old app versions keep sending the old one for months.

### Snowplow, Segment and RudderStack

| Aspect | Snowplow | Segment | RudderStack |
| :--- | :--- | :--- | :--- |
| Operating model | Pipeline runs in your cloud account or as a managed service | Fully hosted customer data platform | Hosted service, or self-hosted `rudder-server` |
| Event API | Trackers with self-describing events and entities | Spec calls: identify, track, page, screen, group, alias | Segment-compatible API |
| Schema enforcement | Every event validated against Iglu schemas; failures to a failed-events stream | Protocols tracking plans, block or quarantine violations | Tracking plans |
| Primary destination | Your warehouse or lake | Many SaaS destinations plus warehouses | Warehouse-native, plus SaaS destinations |
| Source code | Open components with commercial licensing for parts | Closed service | `rudder-server` is source-available under the Elastic License 2.0 |

How to choose: Snowplow when data ownership, strict schemas and enrichment in your own infrastructure matter most; Segment when the priority is routing the same events to dozens of marketing and product tools with minimal engineering; RudderStack when you want Segment-compatible instrumentation with the warehouse as the center and the option to self-host.
Check current licensing and pricing before committing, as these have changed for every vendor in this space.

## Worked examples

### Example 1: deduplicate, correct clocks and flag bots

Raw collector rows: device `d2` has a clock two hours fast, device `d3` recorded an event offline at 08:00 and sent it at 18:30 (and the batch was retried), and `d4` is a crawler.

```sql
SELECT message_id, device_id,
       received_at - (sent_at - original_ts) AS corrected_ts,
       original_ts - (received_at - (sent_at - original_ts)) AS device_clock_offset,
       regexp_matches(lower(user_agent), 'bot|crawler|spider') AS is_bot
FROM raw_hits
QUALIFY row_number() OVER (PARTITION BY message_id ORDER BY received_at) = 1
ORDER BY message_id;
```

| message_id | device_id | corrected_ts | device_clock_offset | is_bot |
| :--- | :--- | :--- | :--- | :--- |
| m1 | d1 | 2026-03-01 10:00:01 | -00:00:01 | false |
| m2 | d2 | 2026-03-01 10:05:01 | 01:59:59 | false |
| m3 | d3 | 2026-03-01 08:00:01 | -00:00:01 | false |
| m4 | d4 | 2026-03-01 11:00:00 | 00:00:00 | true |

Ran on DuckDB v2.0.1.
The two-hour skew on `d2` is removed, landing the event at 10:05 server time.
The offline event on `d3` keeps its true time of 08:00 instead of being stamped at 18:30, because the device-side gap between recording and sending is preserved.
The corrected times for `m1` to `m3` are one second later than the true times because the formula folds network transit into the event, which is the documented limitation.
`m4` shows a zero offset only because its `sent_at` equals its `received_at`, so no transit time was folded in.
The retried `m3` appears once, and the crawler is flagged, not deleted.

### Example 2: deciding where an event should come from

A product manager asks for "checkout completed" in the funnel dashboard.
The browser can fire it, but a share of browsers block the collector and some users close the tab before the confirmation page renders, so the client count will be below the orders table.
The correct design emits `order_completed` server-side when the payment is captured (or derives it from the orders CDC stream), and keeps the client event as `checkout_confirmation_viewed` for UX analysis.
The funnel's last step then reconciles with finance, and the gap between the two events becomes a measurable client-loss rate.

### Example 3: sizing the collector

A consumer app peaks at 50,000 events per second, with an average payload of 1.2 KB before compression.
Ingress is $50{,}000 \times 1.2 \approx 60{,}000$ KB/s, about 60 MB/s, or roughly 480 Mbit/s.
At an average of 15,000 events per second over a day, raw volume is $15{,}000 \times 1.2 \times 86{,}400 \approx 1.56 \times 10^{9}$ KB, about 1.5 TB per day uncompressed, before replication in the log.
Those two numbers size the collector fleet, the Kafka partitions and retention, and the raw storage budget; see [Back of the Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) for the method.

## Pitfalls

- Generating the event id at send time, so a retried batch gets new ids and cannot be deduplicated.
- Trusting the device timestamp for event-time partitioning without skew correction.
- Reporting revenue or conversions from client events alone.
- Dropping invalid events at the collector instead of routing them to a failed-events stream.
- Deleting bot traffic, which hides changes in bot share and makes the filter impossible to audit.
- Counting unique visitors from client cookies without accounting for browser storage limits.
- Shipping schema changes in an app release before the registry knows them, so blocking validation drops a whole release's events.
- Working around consent with first-party collection.

## Interview questions

> [!question]- ingest-events-client-server | Which events should be collected server-side rather than client-side, and why?
> Events tied to money, compliance or state the backend commits, such as orders and payments.
> Client collection loses events to blockers, privacy limits and closed tabs, and payloads can be forged.
> Client events are for behavior and attribution, reported with known loss.

> [!question]- ingest-events-skew-formula | How do you correct a device clock that is two hours fast?
> Use the server receive time minus the device-side gap: `received_at - (sent_at - original_timestamp)`.
> The gap between recording and sending is real even on a wrong clock, and the server clock anchors it.

> [!question]- ingest-events-event-id | When must an event's unique id be generated, and why?
> When the event is recorded on the device, before any send attempt.
> Retries then carry the same id, which is the only reliable deduplication key.

> [!question]- ingest-events-invalid | What should a collector do with an event that fails schema validation?
> Route it to a failed-events stream or quarantine with the reason, not drop it.
> After the schema or the producer is fixed, the events can be replayed.

> [!question]- ingest-events-bots | Why flag bot traffic instead of deleting it?
> Flagging keeps the filter auditable, lets you measure bot share over time and detect sudden changes, and allows rules to be corrected retroactively.

> [!question]- ingest-events-vendor-choice | How do Snowplow, Segment and RudderStack differ in approach?
> Snowplow runs a strict-schema pipeline with enrichment, centered on your own warehouse or lake.
> Segment is a hosted platform optimized for routing events to many SaaS tools.
> RudderStack is Segment-API-compatible and warehouse-centric, with a self-hostable source-available server.

> [!question]- ingest-events-block-warn | Should tracking-plan violations be blocked or only warned about?
> Block in production for events tied to money or compliance, warn elsewhere, and back both with warehouse conformance tests.
> Blocking everywhere loses data whenever a schema lags a release; warning everywhere lets drift into production.

## Further reading

- Snowplow documentation, [Fundamentals](https://docs.snowplow.io/docs/fundamentals/) and [Self-describing JSON schemas](https://docs.snowplow.io/docs/api-reference/iglu/common-architecture/self-describing-json-schemas).
- Segment documentation, [Spec](https://www.twilio.com/docs/segment/connections/spec), [common fields and timestamps](https://www.twilio.com/docs/segment/connections/spec/common) and [Protocols](https://www.twilio.com/docs/segment/protocols).
- WebKit, [Tracking Prevention](https://webkit.org/tracking-prevention/) - the browser storage limits that shape client identity.
- [Case Study: Clickstream Analytics Platform](../17-System-Design/03-Case-Study-Clickstream-Analytics-Platform.md) - the end-to-end system built on this collection layer.

## Related in the library

- [The-Data-Scientist: Marketing Analytics: Attribution and Marketing Mix Models](https://github.com/shreejitverma/The-Data-Scientist/blob/main/15-Applied-Domains/08-Marketing-Analytics-Attribution-and-Marketing-Mix-Models.md) - attribution models that consume the touchpoint events collected here.
