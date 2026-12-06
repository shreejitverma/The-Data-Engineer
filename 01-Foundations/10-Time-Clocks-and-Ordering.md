---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: advanced
status: solid
prereqs: [distributed-systems-fundamentals]
est_hours: 2
aliases: [Event time, Processing time, Clock skew, UTC timestamps]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 8 (unreliable clocks) and ch. 11 (reasoning about time), Akidau et al. - The Dataflow Model (PVLDB 2015), Lamport - Time Clocks and the Ordering of Events in a Distributed System (CACM 1978), RFC 3339 Date and Time on the Internet - Timestamps, IANA Time Zone Database https://www.iana.org/time-zones, PostgreSQL documentation - Date/Time Types https://www.postgresql.org/docs/current/datatype-datetime.html, Apache Kafka 4.4 documentation - topic configs https://kafka.apache.org/44/configuration/topic-configs/, Google Public NTP - Leap Smear https://developers.google.com/time/smear, BIPM - Resolution 4 of the 27th CGPM (2022) https://www.bipm.org/en/cgpm-2022/resolution-4, Examples executed on DuckDB v2.0.1]
---

# Time Clocks and Ordering

## TL;DR

- Store instants as UTC (`TIMESTAMPTZ` or an explicit UTC column) and convert to a named IANA time zone such as `America/New_York` only at the edges: when parsing input and when presenting or bucketing for a business that thinks in local days.
- Every event has at least three times: event time (when it happened), ingestion time (when the platform received it) and processing time (when a job handled it); correct analytics groups by event time and uses the others for lateness and debugging.
- Ordering exists only within a scope: a Kafka partition, a database's log, one producer's sequence numbers; across partitions, topics and sources there is no global order unless you reconstruct one from a source sequence such as a log sequence number.
- Device and server clocks drift and jump; a persistent offset between event time and receipt time per device is skew, while a one-off large gap is a late event, and the two need different fixes.
- Wall clocks are for timestamps humans read, monotonic clocks are for measuring durations, and logical clocks (Lamport, vector, hybrid) are for ordering; mixing them up causes negative durations and lost updates.

## Learning objectives

- Store and exchange timestamps safely in UTC with explicit time zones.
- Distinguish event time, ingestion time and processing time in pipeline data.
- Explain why ordering across partitions and sources is not guaranteed and how pipelines cope.
- Detect and correct clock skew in event data.

## Core concepts

### Why time is hard in pipelines

A pipeline collects timestamps from machines it does not control, in zones it may not know, over networks that delay and reorder messages, and then aggregates them into business days defined by people in a specific place.
Each of those steps can shift a row into the wrong hour or day without any error.
Time bugs are therefore silent correctness bugs: the totals still add up, just on the wrong dates.

### Instants, wall-clock times and zones

Two different things are both called "a timestamp":

- An **instant** is a point on the global timeline, such as `2026-07-01T03:40:00Z`; it means the same moment everywhere.
- A **wall-clock time** is what a clock on a wall in some place shows, such as `2026-06-30 23:40` in New York; it identifies an instant only together with a zone, and around daylight saving transitions not even then.

A **time zone** is a named set of historical and future rules (for example `America/New_York`), maintained in the IANA Time Zone Database and updated several times a year as governments change rules.
An **offset** such as `-04:00` is one rule's value at one moment, so storing an offset is not storing a zone: you cannot tell from `-05:00` whether next July will be `-04:00`.

The rules for pipelines follow from that:

- Exchange instants as RFC 3339 strings with an explicit offset or `Z` (`2026-07-01T03:40:00Z`), or as integer epoch values with the unit in the field name (`created_at_ms`).
- Store instants in UTC.
  In PostgreSQL, `timestamptz` converts input to UTC and stores only the instant, not the zone; `timestamp` without time zone stores a wall-clock reading with no zone at all.
  DuckDB, Snowflake and BigQuery have the same split under different names; [Dates, Times and Time Zones in SQL](../02-SQL/09-Dates-Times-and-Time-Zones-in-SQL.md) owns the per-dialect detail.
- When the local wall-clock time matters (a store's opening hours, a user's local hour of activity), store the zone name in its own column next to the UTC instant.
- Convert to a zone only to present data or to bucket it into the business's day, and name that zone explicitly in the query rather than relying on a session or server default.

Daylight saving time creates local times that do not exist (the spring-forward gap) and local times that happen twice (the fall-back overlap), and local days that are 23 or 25 hours long.
Example 1 shows what an engine does with them.

Leap seconds add one more wrinkle: Unix time ignores them, and large providers smear them instead of inserting them, for example Google's public NTP slews clocks linearly over the 24 hours from noon to noon UTC around a leap second.
The 2022 General Conference on Weights and Measures resolved to let UTC drift further from Earth rotation by 2035, which is expected to end leap seconds; until then, two systems that handle a leap second differently can disagree by up to a second.

### Event time, ingestion time and processing time

```mermaid
flowchart LR
    E[Event happens on device] -->|event time| B[Buffered on device or in an SDK]
    B -->|network, retries| K[Broker or API receives it]
    K -->|ingestion time| L[(Raw table or topic)]
    L -->|scheduler or stream job| P[Job processes it]
    P -->|processing time| O[(Aggregates)]
```

| Time | Set by | Good for | Bad for |
| :--- | :--- | :--- | :--- |
| Event time | The producer's clock when the thing happened | Business analytics, windows, ordering within one producer | Trusting blindly: device clocks are wrong, and events arrive late and out of order |
| Ingestion time | The platform's clock on receipt (for Kafka, `LogAppendTime`) | Freshness and lag metrics, incremental loading, detecting skew | Business meaning: a backlog shifts it by hours |
| Processing time | The job's clock when it runs | Operational monitoring | Analytics: reruns and backfills change it |

Kafka records carry one timestamp whose meaning a topic sets with `message.timestamp.type`, `CreateTime` (the producer's clock, the default) or `LogAppendTime` (the broker's clock).
In the Kafka 4.4 documentation, `message.timestamp.after.max.ms` defaults to one hour, so a producer whose clock runs more than an hour ahead has its `CreateTime` records rejected, which makes a skewed producer visible as errors rather than as silent future-dated data.

Keeping all three times is cheap and makes most incidents diagnosable: lag is ingestion time minus event time, backlog is processing time minus ingestion time, and incremental loads should key on ingestion time (which only moves forward on one clock) rather than on event time (which can arrive late).
Ingestion time is stamped before the row commits, so with concurrent loaders a row stamped earlier can become visible after a later one has already been read; re-read an overlap window behind the mark and deduplicate, or key on a commit-ordered sequence such as an LSN or Kafka offset.
Streaming engines formalize the event-time side with windows and watermarks, a watermark being the engine's estimate that no more events older than a given event time will arrive; [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) owns that machinery, and [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) covers batch handling of late rows.

### Ordering: what is guaranteed and what is not

Order is only defined inside a scope that has a single sequencer:

- One Kafka partition is totally ordered by offset, and the idempotent producer preserves send order within it even across retries.
- One database has a single log, so its commit order is total and visible as a log sequence number (LSN in PostgreSQL, binlog position or GTID in MySQL), which CDC tools carry into each change event.
- One producer can stamp its own monotonically increasing sequence number.

Across those scopes nothing is ordered.
Two partitions of the same topic are consumed independently, two topics have no relation at all, and two source systems have unsynchronized clocks.
Timestamps from different machines cannot fix this: clock error between servers is commonly milliseconds and on devices can be hours, so an event-time sort across sources can place an effect before its cause.

Pipelines cope in four ways, from strongest to weakest:

1. **Partition by the entity whose order matters.**
   If all changes to an account share a key, Kafka keeps them in one partition and in order; [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) covers keying.
2. **Order by a source sequence number, not by arrival or timestamp.**
   CDC events carry the source log position, so a consumer can sort, detect gaps and discard stale updates (Example 3).
3. **Make the result order-insensitive.**
   Sums, counts and "latest value by version" upserts give the same answer in any order, so reordering stops mattering.
4. **Buffer and sort by event time with a lateness bound.**
   Watermarks do this in streaming and nightly reprocessing does it in batch; it costs latency and still misorders anything later than the bound.

Logical clocks are the general theory behind this.
A Lamport clock gives a total order consistent with causality, a vector clock detects whether two events are concurrent, and a hybrid logical clock combines a physical timestamp with a logical counter so ordering stays close to wall time; The-Distinguished-Engineer covers them (see Related in the library), and in data platforms they surface mainly inside databases rather than in pipeline code.

### Clock skew and how to detect it

Every computer clock drifts, and NTP or PTP corrects it in steps or by slewing.
Wall-clock time can therefore jump forward or backward, which is why durations must be measured with a monotonic clock (`time.monotonic()` in Python, `System.nanoTime()` in Java), never by subtracting two wall-clock readings.
Phones, IoT devices and browsers are worse: users set clocks by hand, devices boot with a default date, and batteries die.

The signal for skew is the per-source distribution of $\text{lag} = \text{received\_at} - \text{event\_ts}$:

- **Negative lag** is impossible for a correct clock, since nothing is received before it happens, so it proves the source clock is ahead.
- **A large minimum lag**, persistent across all of a source's events, means the clock is behind or the source buffers everything; the data alone cannot tell which.
- **A normal minimum with a few huge maxima** is not skew: the clock is fine and some events were buffered offline and arrived late.

Correction options, in order of preference: fix the source (sync its clock, or send the device's own clock reading at send time so the server can compute the offset per request), shift skewed sources by an estimated offset, or fall back to ingestion time for sources whose event time cannot be trusted.
Whatever you choose, keep the original value in its own column and record the correction, because a correction is an inference, not a fact.

## Worked examples

All examples run in the `duckdb` CLI v2.0.1 with `SET TimeZone = 'UTC';` so the session zone cannot change the output.

### Example 1: daylight saving gaps and overlaps

```sql
SET TimeZone = 'UTC';
SELECT local_wall,
       timezone('America/New_York', local_wall) AS as_utc_instant,
       timezone('America/New_York', timezone('America/New_York', local_wall)) AS back_to_local
FROM (VALUES
  (TIMESTAMP '2026-03-08 01:30:00'),
  (TIMESTAMP '2026-03-08 02:30:00'),   -- does not exist: clocks jump 02:00 -> 03:00
  (TIMESTAMP '2026-03-08 03:30:00'),
  (TIMESTAMP '2026-11-01 00:30:00'),
  (TIMESTAMP '2026-11-01 01:30:00'),   -- happens twice: clocks fall back 02:00 -> 01:00
  (TIMESTAMP '2026-11-01 02:30:00')
) t(local_wall)
ORDER BY local_wall;
```

| local_wall | as_utc_instant | back_to_local |
| :--- | :--- | :--- |
| 2026-03-08 01:30:00 | 2026-03-08 06:30:00+00 | 2026-03-08 01:30:00 |
| 2026-03-08 02:30:00 | 2026-03-08 07:30:00+00 | 2026-03-08 03:30:00 |
| 2026-03-08 03:30:00 | 2026-03-08 07:30:00+00 | 2026-03-08 03:30:00 |
| 2026-11-01 00:30:00 | 2026-11-01 04:30:00+00 | 2026-11-01 00:30:00 |
| 2026-11-01 01:30:00 | 2026-11-01 06:30:00+00 | 2026-11-01 01:30:00 |
| 2026-11-01 02:30:00 | 2026-11-01 07:30:00+00 | 2026-11-01 02:30:00 |

The nonexistent 02:30 on 8 March was silently moved to the same instant as 03:30, so two distinct inputs collapsed into one and the round trip did not return the input.
The ambiguous 01:30 on 1 November resolved to 06:30 UTC, the second (standard-time) occurrence; the first occurrence, 05:30 UTC, is not reachable from the wall-clock value at all.
No error was raised in either case, which is why local wall-clock times are a lossy storage format: convert at the source while the offset is still known.

### Example 2: the business day depends on the zone

```sql
SET TimeZone = 'UTC';
CREATE TABLE orders AS SELECT * FROM (VALUES
  (1, TIMESTAMPTZ '2026-06-30 22:10:00+00', 20.0),
  (2, TIMESTAMPTZ '2026-06-30 23:55:00+00', 35.0),
  (3, TIMESTAMPTZ '2026-07-01 03:40:00+00', 15.0),
  (4, TIMESTAMPTZ '2026-07-01 04:05:00+00', 50.0),
  (5, TIMESTAMPTZ '2026-07-01 18:00:00+00', 10.0)
) t(order_id, ordered_at, amount);
SELECT 'UTC' AS reporting_zone, CAST(ordered_at AS DATE) AS day, count(*) AS orders, sum(amount) AS revenue
FROM orders GROUP BY ALL
UNION ALL
SELECT 'America/New_York', CAST(timezone('America/New_York', ordered_at) AS DATE), count(*), sum(amount)
FROM orders GROUP BY ALL
ORDER BY reporting_zone, day;
```

| reporting_zone | day | orders | revenue |
| :--- | :--- | ---: | ---: |
| America/New_York | 2026-06-30 | 3 | 70.0 |
| America/New_York | 2026-07-01 | 2 | 60.0 |
| UTC | 2026-06-30 | 2 | 55.0 |
| UTC | 2026-07-01 | 3 | 75.0 |

The same five orders give different daily totals, and here the difference crosses a month and a quarter boundary: order 3 is a June order in New York and a July order in UTC.
A finance team closing the books in New York and a dashboard grouping by UTC date will disagree, and neither is wrong; the reporting zone must be part of the metric's definition.

```sql
SELECT timezone('America/New_York', TIMESTAMP '2026-11-02 00:00:00')
     - timezone('America/New_York', TIMESTAMP '2026-11-01 00:00:00') AS nov_1_local_day_length,
       timezone('America/New_York', TIMESTAMP '2026-03-09 00:00:00')
     - timezone('America/New_York', TIMESTAMP '2026-03-08 00:00:00') AS mar_8_local_day_length;
```

| nov_1_local_day_length | mar_8_local_day_length |
| :--- | :--- |
| 1 day 01:00:00 | 23:00:00 |

Per-hour rates computed as daily totals divided by 24 are wrong twice a year in any zone with daylight saving.

### Example 3: cross-topic ordering and source sequence numbers

Deposits and withdrawals for one account arrive on two topics, and the consumer sees them interleaved by arrival.
Each change event carries the source database's log sequence number.

```sql
CREATE TABLE arrivals AS SELECT * FROM (VALUES
  (1, 'deposits',     'A', 101, +100),
  (2, 'withdrawals',  'A', 103, -120),
  (3, 'deposits',     'A', 102,  +50),
  (4, 'withdrawals',  'A', 105,  -20),
  (5, 'deposits',     'A', 106,  +30)
) t(arrival_order, topic, account_id, source_lsn, delta);

SELECT arrival_order, topic, source_lsn, delta,
       sum(delta) OVER (PARTITION BY account_id ORDER BY arrival_order) AS balance_by_arrival,
       sum(delta) OVER (PARTITION BY account_id ORDER BY source_lsn)    AS balance_by_source_order,
       source_lsn - lag(source_lsn) OVER (PARTITION BY account_id ORDER BY source_lsn) AS lsn_step
FROM arrivals
ORDER BY source_lsn;
```

| arrival_order | topic | source_lsn | delta | balance_by_arrival | balance_by_source_order | lsn_step |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | deposits | 101 | 100 | 100 | 100 | NULL |
| 3 | deposits | 102 | 50 | 30 | 150 | 1 |
| 2 | withdrawals | 103 | -120 | -20 | 30 | 1 |
| 4 | withdrawals | 105 | -20 | 10 | 10 | 2 |
| 5 | deposits | 106 | 30 | 40 | 40 | 1 |

In arrival order the balance goes to -20 after the withdrawal, which never happened in the source; in source order it never drops below zero.
Both orders reach the same final balance of 40 because addition is order-insensitive, which is exactly why intermediate states, alerts and "balance at time t" queries are where ordering bugs show up.
The `lsn_step` of 2 exposes a gap at LSN 104: either an event for this account is still in flight, or LSN 104 belonged to a change this consumer does not subscribe to, and only the source can say which.
(Real LSNs are not consecutive per account; the technique is to compare against the source's own sequence, here simplified to consecutive integers.)

### Example 4: detecting and correcting clock skew

Four devices report events with their own clock (`device_ts`); the server stamps `received_at` on a synchronized clock.

```sql
SET TimeZone = 'UTC';
CREATE TABLE events AS SELECT * FROM (VALUES
  ('d1', 1, TIMESTAMP '2026-05-04 10:00:00', TIMESTAMP '2026-05-04 10:00:02'),
  ('d1', 2, TIMESTAMP '2026-05-04 10:01:00', TIMESTAMP '2026-05-04 10:01:01'),
  ('d1', 3, TIMESTAMP '2026-05-04 10:02:00', TIMESTAMP '2026-05-04 10:02:03'),
  ('d2', 1, TIMESTAMP '2026-05-04 11:00:05', TIMESTAMP '2026-05-04 10:00:06'),
  ('d2', 2, TIMESTAMP '2026-05-04 11:01:05', TIMESTAMP '2026-05-04 10:01:07'),
  ('d2', 3, TIMESTAMP '2026-05-04 11:02:05', TIMESTAMP '2026-05-04 10:02:05'),
  ('d3', 1, TIMESTAMP '2026-05-04 09:57:00', TIMESTAMP '2026-05-04 10:00:01'),
  ('d3', 2, TIMESTAMP '2026-05-04 09:58:00', TIMESTAMP '2026-05-04 10:01:02'),
  ('d3', 3, TIMESTAMP '2026-05-04 09:59:00', TIMESTAMP '2026-05-04 10:02:01'),
  ('d4', 1, TIMESTAMP '2026-05-04 08:00:00', TIMESTAMP '2026-05-04 10:00:04'),
  ('d4', 2, TIMESTAMP '2026-05-04 10:01:00', TIMESTAMP '2026-05-04 10:01:03'),
  ('d4', 3, TIMESTAMP '2026-05-04 10:02:00', TIMESTAMP '2026-05-04 10:02:02')
) t(device_id, seq, device_ts, received_at);

CREATE TABLE device_offset AS
SELECT device_id,
       median(epoch(received_at) - epoch(device_ts)) AS median_lag_s,
       min(epoch(received_at) - epoch(device_ts))    AS min_lag_s,
       max(epoch(received_at) - epoch(device_ts))    AS max_lag_s
FROM events GROUP BY device_id;
SELECT *, CASE WHEN min_lag_s < 0 THEN 'clock ahead'
               WHEN min_lag_s > 120 THEN 'clock behind or buffered'
               WHEN max_lag_s > 120 THEN 'ok clock, late events'
               ELSE 'ok' END AS verdict
FROM device_offset ORDER BY device_id;
```

| device_id | median_lag_s | min_lag_s | max_lag_s | verdict |
| :--- | ---: | ---: | ---: | :--- |
| d1 | 2.0 | 1.0 | 3.0 | ok |
| d2 | -3599.0 | -3600.0 | -3598.0 | clock ahead |
| d3 | 181.0 | 181.0 | 182.0 | clock behind or buffered |
| d4 | 3.0 | 2.0 | 7204.0 | ok clock, late events |

Device d2 is an hour ahead: every event "arrived before it happened".
Device d3 is consistently three minutes behind, and from these rows alone it could also be a device that batches uploads every three minutes.
Device d4 has a healthy clock and one event that sat on the device for two hours; that is lateness, and correcting its timestamp would destroy true information.

The correction shifts only the skewed devices, by their minimum lag, so no corrected event lands after its own receipt:

```sql
SELECT e.device_id, e.seq, e.device_ts,
       CASE WHEN o.min_lag_s < 0 OR o.min_lag_s > 120
            THEN e.device_ts + to_seconds(CAST(o.min_lag_s AS BIGINT))
            ELSE e.device_ts END AS corrected_event_ts,
       e.received_at
FROM events e JOIN device_offset o USING (device_id)
WHERE e.device_id IN ('d2', 'd3', 'd4')
ORDER BY e.device_id, e.seq;
```

| device_id | seq | device_ts | corrected_event_ts | received_at |
| :--- | ---: | :--- | :--- | :--- |
| d2 | 1 | 2026-05-04 11:00:05 | 2026-05-04 10:00:05 | 2026-05-04 10:00:06 |
| d2 | 2 | 2026-05-04 11:01:05 | 2026-05-04 10:01:05 | 2026-05-04 10:01:07 |
| d2 | 3 | 2026-05-04 11:02:05 | 2026-05-04 10:02:05 | 2026-05-04 10:02:05 |
| d3 | 1 | 2026-05-04 09:57:00 | 2026-05-04 10:00:01 | 2026-05-04 10:00:01 |
| d3 | 2 | 2026-05-04 09:58:00 | 2026-05-04 10:01:01 | 2026-05-04 10:01:02 |
| d3 | 3 | 2026-05-04 09:59:00 | 2026-05-04 10:02:01 | 2026-05-04 10:02:01 |
| d4 | 1 | 2026-05-04 08:00:00 | 2026-05-04 08:00:00 | 2026-05-04 10:00:04 |
| d4 | 2 | 2026-05-04 10:01:00 | 2026-05-04 10:01:00 | 2026-05-04 10:01:03 |
| d4 | 3 | 2026-05-04 10:02:00 | 2026-05-04 10:02:00 | 2026-05-04 10:02:02 |

The minimum lag over-corrects by the fastest observed network delay, which is small; for d3 it would wrongly shift a buffering device, which is why the original `device_ts` must stay in the table.
In production, compute offsets over a rolling window per device and alert on new skew rather than silently correcting it.
Every script in this section ran twice with identical output.

## Pitfalls

- Storing local wall-clock times without a zone, which makes the fall-back hour ambiguous and the spring-forward hour silently shifted, as Example 1 shows.
- Storing an offset such as `-05:00` and calling it a time zone, so future conversions use the wrong rule.
- Relying on the session, server or cluster default time zone, so the same query returns different days on a laptop and in production.
- Parsing epoch numbers without checking the unit; seconds read as milliseconds land in January 1970 and milliseconds read as seconds land tens of thousands of years in the future.
- Using event time as the incremental-load watermark, which permanently skips late-arriving events; key incremental loads on ingestion time or a source sequence.
- Sorting events from several partitions, topics or sources by timestamp and treating the result as causal order.
- Measuring durations by subtracting wall-clock readings, which produces negative or inflated durations when NTP steps the clock.
- "Correcting" late events as if they were skewed, or overwriting the original device timestamp so the correction cannot be audited.
- Dividing a local daily total by 24 on daylight saving days.

## Interview questions

> [!question]- found-time-utc-storage | Why store instants in UTC and convert to local time only at the edges?
> A UTC instant is unambiguous and independent of time-zone rule changes.
> Local wall-clock values have gaps and overlaps around daylight saving changes and need the zone to mean anything, so they are lossy as a storage format.

> [!question]- found-time-offset-vs-zone | Why is storing -05:00 not the same as storing America/New_York?
> An offset is one rule's value at one moment, while a zone is the full history and future of rules.
> From the offset alone you cannot compute the correct local time on a date when daylight saving applies.

> [!question]- found-time-three-times | Name the three times an event carries and what each is for.
> Event time is when it happened and drives business analytics.
> Ingestion time is when the platform received it and drives freshness metrics and incremental loads.
> Processing time is when a job handled it and is only for operational monitoring.

> [!question]- found-time-incremental-watermark | Why should an incremental batch load not use event time as its high-water mark?
> Late events have event times below the mark already processed, so they are skipped forever.
> Ingestion time only moves forward on one clock, but concurrent loaders can commit a row stamped earlier after a later one was read, so re-read an overlap window behind the mark and deduplicate.
> A commit-ordered sequence such as an LSN or Kafka offset avoids even that gap.

> [!question]- found-time-cross-partition-order | Does Kafka guarantee the order of events for one customer?
> Only if all of that customer's events share a key and therefore a partition.
> Kafka orders messages within a partition; across partitions and topics there is no order, so consumers must use a source sequence number or order-insensitive logic.

> [!question]- found-time-skew-signal | How do you tell clock skew from late events in device data?
> Skew is a persistent per-device offset: negative lag means the clock is ahead, and a large minimum lag means it is behind or batching.
> Late events show a normal minimum lag with a few large maxima, and their timestamps are true and should not be corrected.

> [!question]- found-time-monotonic | Why measure a job's duration with a monotonic clock instead of wall-clock time?
> NTP can step the wall clock forward or backward, so the difference of two wall-clock readings can be negative or inflated.
> A monotonic clock only moves forward at a steady rate, which is what a duration needs.

> [!question]- found-time-business-day | Finance and the dashboard report different June revenue from the same orders. What is the likely cause?
> They bucket days in different time zones, for example New York and UTC, so orders near midnight fall in different days and even different months.
> The reporting zone must be part of the metric definition and named in the query.

> [!question]- found-time-kafka-timestamp | What does a Kafka record's timestamp mean, and what guards against a producer with a bad clock?
> It is the producer's create time by default, or the broker's append time if the topic sets `message.timestamp.type=LogAppendTime`.
> In Kafka 4.4 the broker rejects `CreateTime` records more than `message.timestamp.after.max.ms` (default one hour) ahead of its own clock.

## Further reading

- Martin Kleppmann, *Designing Data-Intensive Applications*, chapter 8 "Unreliable Clocks" and chapter 11 "Reasoning About Time".
- Tyler Akidau et al., "The Dataflow Model", PVLDB 8(12), 2015 - event time versus processing time, windows and triggers.
- Leslie Lamport, "Time, Clocks, and the Ordering of Events in a Distributed System", CACM 21(7), 1978.
- RFC 3339, "Date and Time on the Internet: Timestamps" - the interchange format for instants.
- [IANA Time Zone Database](https://www.iana.org/time-zones) - the source of zone rules every engine ships.
- [Dates, Times and Time Zones in SQL](../02-SQL/09-Dates-Times-and-Time-Zones-in-SQL.md), [Streaming Fundamentals](../09-Stream-Processing/01-Streaming-Fundamentals.md) and [Temporal and Bitemporal Modeling](../04-Data-Modeling/13-Temporal-and-Bitemporal-Modeling.md) - where these ideas are applied.

## Related in the library

- [TDE: Time, Clocks and Ordering](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Time-Clocks-and-Ordering.md) - wall versus monotonic clocks, Lamport, vector and hybrid logical clocks, TrueTime.
- [TDE: Cloud Spanner, TrueTime and External Consistency](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_10_Cloud_Spanner_TrueTime_and_External_Consistency.md) - bounded clock uncertainty and commit wait.
- [TDE: date and Time Zones](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/08-Coreutils-and-the-Userland/date-and-Time-Zones.md) - the tz database and DST from the shell.
- [TDE: Monetary Quantities, Timestamps, Timezones and Locale Contracts](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Monetary-Quantities-Timestamps-Timezones-and-Locale-Contracts.md) - timestamp contracts at API boundaries.
- [TDE: Precision Time Protocol and White Rabbit](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/14-Low-Latency-Systems/07%20-%20Time%20%26%20Measurement/Precision%20Time%20Protocol%20and%20White%20Rabbit.md) - sub-microsecond clock synchronization.
- [TDE: War Story - The 2012 Leap Second Linux Kernel Lockup](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/14-Low-Latency-Systems/05%20-%20OS%20%26%20Kernel%20Tuning/War%20Story%20-%20The%202012%20Leap%20Second%20Linux%20Kernel%20Lockup.md) - what a leap second did to production systems.
- [The-Quant-Prep: System Design for Trading](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/06-System-Design-for-Trading.md) - applied in finance: sequencing, hardware timestamps and deterministic replay.
- [The-Data-Scientist: Dates, Times and Time Zones](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/07-Dates-Times-and-Time-Zones.md) - parsing and converting timestamps in pandas.
