---
type: concept
track: [streaming, platform, pipelines]
tier: core
status: solid
prereqs: [streaming-fundamentals, time-clocks-and-ordering]
est_hours: 2
aliases: [Windowing, Watermarks, Allowed lateness, Late data, Tumbling window, Session window]
sources: [Apache Flink 2.3 documentation - Generating Watermarks https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/, Apache Flink 2.3 documentation - Windows https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/, Apache Flink 2.3 documentation - Configuration (pipeline.auto-watermark-interval) https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/config/, Apache Flink 2.3 documentation - CREATE TABLE and Windowing TVF https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/window-tvf/, Apache Flink source - TimeWindow.java and WindowedStream.java (master), Apache Spark 4.3.0 documentation - Structured Streaming APIs on DataFrames and Datasets https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html, Apache Kafka 4.4 documentation - Kafka Streams DSL https://kafka.apache.org/44/streams/developer-guide/dsl-api/, Akidau Chernyak Lax - Streaming Systems (O'Reilly 2018) ch. 2-4, Simulations executed with uv and numpy (seed 7)]
---

# Windows, Watermarks and Late Data

Windows cut an unbounded stream into finite pieces that can be aggregated; watermarks decide when a piece is finished; lateness policy decides what happens to records that miss the cut.
Watermark theory (how a low watermark is computed across a pipeline, watermark holds, stalls and run-ahead data loss) is owned by the TDE chapter on [MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md).
In one sentence: a watermark at time $W$ is the system's assertion that no more records with event time below $W$ are expected, and anything that arrives below it is late.
This note covers the practitioner's side: choosing the window type, configuring watermarks and lateness in Flink, Spark and Kafka Streams, picking the delay from data, and handling idle and skewed sources.

## TL;DR

- Tumbling windows partition time, hopping windows overlap with a fixed slide, session windows close after a gap of inactivity, and global windows never close on their own; pick by the business question, not by habit.
- Engines name the same window differently: Flink and Spark "sliding" windows are Kafka Streams "hopping" windows, while Kafka Streams `SlidingWindows` are a different, per-record construct.
- A bounded-out-of-orderness watermark trails the maximum event time seen by a fixed delay; choose that delay from the measured out-of-orderness distribution, typically near its p99 to p99.9.
- Allowed lateness keeps window state alive after the first result so late records produce corrected results; records later than that go to a side output (Flink) or are dropped (Spark, Kafka Streams).
- The watermark of an operator is the minimum over its inputs, so one idle or slow partition stalls every window; fix it with idleness detection and watermark alignment.

## Learning objectives

- Choose tumbling, hopping, sliding, session, cumulative and global windows for business questions.
- Configure watermarks, allowed lateness and late-data side outputs in Flink, Spark and Kafka Streams.
- Pick a watermark delay from a measured lateness distribution and state what it costs.
- Handle idle sources and watermark alignment.

## Core concepts

### Window types and when to use each

| Window | Definition | Records per window | Business question it answers | Flink | Spark | Kafka Streams |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Tumbling | Fixed size, no overlap, aligned to the epoch | each record in exactly one | "orders per minute", billing per hour | `TumblingEventTimeWindows`, SQL `TUMBLE` | `window(ts, "1 minute")` | `TimeWindows.ofSizeAndGrace` |
| Hopping | Fixed size, start every slide | each record in size/slide windows | "5-minute moving count, refreshed every minute" | `SlidingEventTimeWindows`, SQL `HOP` | `window(ts, "5 minutes", "1 minute")` | `TimeWindows...advanceBy(...)` |
| Sliding (per record) | A window of fixed size ending at each record | variable | "more than 3 failed logins within 10 minutes of each other" | interval join or `ProcessFunction` | not built in | `SlidingWindows.ofTimeDifferenceAndGrace` |
| Session | Per key, closes after a gap with no records | variable | user sessions, device bursts | `EventTimeSessionWindows.withGap`, SQL `SESSION` | `session_window(ts, "5 minutes")` | `SessionWindows.ofInactivityGapAndGrace` |
| Cumulative | Expanding windows within a fixed period | each record in several | "revenue so far today, updated each minute" | SQL `CUMULATE` | not built in | not built in |
| Global | One window per key, never closes by time | all | count-based or custom-trigger logic | `GlobalWindows.create()` plus a trigger | stateful operator | not a window; use a `KTable` |

Hopping windows multiply work and output: a 1-hour window with a 1-minute slide puts every record into 60 windows.
Engines mitigate this with pane-based pre-aggregation (Flink SQL window TVFs slice time into panes and combine them), but the output volume is inherent.
Cumulative windows exist precisely to replace the common anti-pattern of a 24-hour hopping window with a 1-minute slide, which keeps 1,440 overlapping windows alive.

Session windows are merging windows: each record opens a proto-window `[t, t + gap)`, and overlapping proto-windows merge.
Flink's `TimeWindow.intersects` treats windows that merely touch as overlapping, so a record exactly one gap after the previous one still joins its session.
Because sessions merge, a single late record can bridge two sessions that were already emitted, producing a retraction of two results and one new merged result.

Windows are aligned to the epoch in UTC by default, so a daily tumbling window runs from midnight UTC.
Flink accepts an offset (`TumblingEventTimeWindows.of(Duration.ofDays(1), Duration.ofHours(-8))` in the Flink documentation) and Spark's `window` takes a `startTime` argument, which is how you get local-day windows.

### Triggers, panes and accumulation in one paragraph

A trigger decides when a window emits; each emission is a pane.
The default event-time trigger fires once, when the watermark passes the window end, and then once more for every late record within allowed lateness.
Early triggers (every 10 seconds of processing time, say) give speculative results before the watermark, and accumulation mode decides whether each pane carries the full window value (accumulating) or the change since the previous pane (discarding), with retractions when downstream needs to undo a previous value.
The Beam-centric theory of triggers and accumulation is in the TDE chapter; the practical rule is that any pipeline emitting more than one pane per window needs an idempotent upsert sink keyed by window, as in [Exactly Once Processing](04-Exactly-Once-Processing.md).

### How a bounded-out-of-orderness watermark behaves

```mermaid
sequenceDiagram
    participant Src as Source split
    participant Op as Window operator
    participant Out as Sink
    Src->>Op: record t=16s
    Note over Src: max_ts = 16s, watermark = 16 - 5 = 11s
    Src->>Op: Watermark(11s)
    Op->>Out: fire window [0,10) (end-1ms <= 11s)
    Src->>Op: record t=8s (late, within allowed lateness 3s)
    Op->>Out: late firing [0,10), updated count
    Src->>Op: record t=21s, Watermark(16s)
    Note over Op: 9.999 + 3 <= 16, purge state of [0,10)
    Src->>Op: record t=5s
    Op-->>Out: dropped, or sent to late side output
```

Flink's built-in strategy emits `max_timestamp - delay - 1 ms` periodically, every `pipeline.auto-watermark-interval` (200 ms by default in Flink 2.3).
A window `[start, end)` fires when the watermark reaches `end - 1`, and its state is removed when the watermark passes `end - 1 + allowed lateness`.
Worked example 2 traces these rules record by record.

The watermark is per source split (per Kafka partition with the FLIP-27 `KafkaSource`), and every operator forwards the minimum watermark over all its input channels.
That minimum is what makes watermarks safe, and it is also why one quiet partition freezes the whole job.

### Lateness policy per engine

| Concern | Flink DataStream | Flink SQL | Spark Structured Streaming | Kafka Streams |
| :--- | :--- | :--- | :--- | :--- |
| Progress signal | Watermark from `WatermarkStrategy` | `WATERMARK FOR ts AS ts - INTERVAL '5' SECOND` | `withWatermark("ts", "10 minutes")`, recomputed at each trigger | Stream time: the largest timestamp the task has seen |
| Late but accepted | `allowedLateness(Duration)` (default 0) gives late firings | not in the default window TVF path | anything within the watermark delay | anything within the grace period |
| Too late | `sideOutputLateData(tag)` or dropped | dropped | dropped, with no guarantee either way | dropped (and counted in a dropped-records metric) |
| Emit final only | default trigger | default | append output mode | `suppress(Suppressed.untilWindowCloses(...))` |
| Several inputs | min of input watermarks | min | global watermark = min by default, `spark.sql.streaming.multipleWatermarkPolicy=max` to take the fastest | stream time per task |

Spark's guarantee is one-sided: a 2-hour watermark delay guarantees that data less than 2 hours late is aggregated, while data later than that "may or may not" be aggregated (Spark 4.3 documentation).
Spark also only purges aggregation state when the output mode is append or update, `withWatermark` is on the same column as the aggregation's event time, and it is called before the aggregation; get any of these wrong and state grows forever.
Kafka Streams has no watermarks at all: windows close when stream time passes window end plus grace, so a partition that stops receiving records stops closing windows, and grace must cover the out-of-orderness of the input.

### Choosing the delay

The watermark delay is a latency budget you spend to buy completeness.
The input to the decision is not the end-to-end delay of records but their **out-of-orderness**: how far each record's event time lags the maximum event time seen before it on the same split.
A record is behind a bounded-out-of-orderness watermark of delay $D$ exactly when its out-of-orderness exceeds $D$.

A practical procedure:

1. Log `max_seen - event_time` per record per partition for a representative week, including a deploy and a broker restart.
2. Read the p99, p99.9 and p99.99.
3. Set the watermark delay at the percentile the consumer can tolerate missing, and set allowed lateness (or a batch correction job) to cover the tail beyond it.
4. Alert on the late-record side output rate, because a jump means an upstream changed its batching or a producer clock drifted.

### Idle sources and watermark alignment

```mermaid
flowchart LR
    P0[Partition 0: watermark 10:05] --> M{min}
    P1[Partition 1: watermark 10:04] --> M
    P2[Partition 2: idle since 09:00] --> M
    M --> W[Window operator watermark 09:00: nothing fires]
```

- **Idle partitions.**
  A partition with no traffic (a low-volume tenant, a topic with more partitions than producers use) holds the operator watermark at its last value forever.
  `WatermarkStrategy.withIdleness(Duration.ofMinutes(1))` marks a split idle after a minute without records so it is excluded from the minimum; Flink SQL uses `table.exec.source.idle-timeout` (default 0, which disables it).
  The cost: when the idle partition wakes up with old data, its records may now be late.
- **Skewed sources.**
  The opposite problem: one source is far ahead (a backfill partition, or a fast topic joined to a slow one), so the operator buffers state for every window between the slow and fast watermarks.
  `withWatermarkAlignment("group", maxDrift, updateInterval)` pauses reading from splits whose watermark is more than `maxDrift` ahead of the group's minimum, trading throughput on the fast source for bounded state.
  It works only for FLIP-27 sources and is applied at the source, not later in the pipeline; split-level alignment has existed since Flink 1.17.

## Worked examples

### Example 1: the same events in four window types

Seven events at event times 1, 4, 7, 12, 13, 19 and 31 seconds, with windows `[start, end)`.
The assignment logic mirrors Flink's: epoch-aligned starts and merging sessions that also merge when they touch.

```python
events = [1, 4, 7, 12, 13, 19, 31]

def tumbling(t, size):
    s = t - t % size
    return [(s, s + size)]

def hopping(t, size, slide):
    last = t - t % slide
    return [(s, s + size) for s in range(last - size + slide, last + 1, slide) if s <= t < s + size]

def sessions(ts, gap):
    out, cur = [], None
    for t in sorted(ts):
        if cur and t <= cur[1]:  # Flink TimeWindow.intersects merges windows that touch
            cur = (cur[0], t + gap, cur[2] + [t])
        else:
            if cur: out.append(cur)
            cur = (t, t + gap, [t])
    out.append(cur)
    return out
```

| event time | tumbling 10 | hopping 10 slide 5 |
| ---: | :--- | :--- |
| 1 | [0,10) | [-5,5), [0,10) |
| 4 | [0,10) | [-5,5), [0,10) |
| 7 | [0,10) | [0,10), [5,15) |
| 12 | [10,20) | [5,15), [10,20) |
| 13 | [10,20) | [5,15), [10,20) |
| 19 | [10,20) | [10,20), [15,25) |
| 31 | [30,40) | [25,35), [30,40) |

| session (gap 5) | events |
| :--- | :--- |
| [1,18) | 1, 4, 7, 12, 13 |
| [19,24) | 19 |
| [31,36) | 31 |

Hopping doubles every record (size/slide = 2), and the window `[20,30)` never exists because no event falls in it; windows are created by the first record, not by the clock.
The event at 12 is exactly 5 seconds after 7, so its proto-window touches the previous session and merges; with a strict-overlap rule it would start a new session, which is the kind of boundary detail that makes two engines disagree on session counts.

### Example 2: watermark, allowed lateness and the side output, record by record

A per-key count over 10-second tumbling windows, a 5-second bounded-out-of-orderness watermark and 3 seconds of allowed lateness, applying Flink's rules from the Core concepts section.
The script advances the watermark after every record for readability.
Flink emits it periodically, every 200 ms by default, and judges lateness against the last watermark it emitted, so the emission interval can change which records count as late: with fewer emissions the watermark lags, fewer windows have closed when a straggler arrives, and some records that are late here would still be accepted.

```python
SIZE, DELAY, LATENESS = 10_000, 5_000, 3_000          # ms
arrivals = [2, 6, 4, 11, 9, 16, 8, 14, 7, 21, 5, 13, 27, 12, 31, 18]  # event times (s), arrival order
wm, max_ts, windows, fired = -2**63, -2**63, {}, set()
for sec in arrivals:
    ts = sec * 1000
    start = ts - ts % SIZE
    if start + SIZE - 1 + LATENESS <= wm:
        ...  # every window of the record has expired: late side output
    else:
        windows[start] = windows.get(start, 0) + 1   # late firing if start in fired
    max_ts = max(max_ts, ts)
    wm = max(wm, max_ts - DELAY - 1)
    ...  # fire windows with end - 1 <= wm, purge windows with end - 1 + LATENESS <= wm
```

| # | event t | watermark after | action |
| ---: | ---: | ---: | :--- |
| 1 | 2 | -3.001 | added to [0,10) |
| 2 | 6 | 0.999 | added to [0,10) |
| 3 | 4 | 0.999 | added to [0,10) |
| 4 | 11 | 5.999 | added to [10,20) |
| 5 | 9 | 5.999 | added to [0,10) |
| 6 | 16 | 10.999 | added to [10,20); fire [0,10) count=4 |
| 7 | 8 | 10.999 | late firing [0,10) count=5 |
| 8 | 14 | 10.999 | added to [10,20) |
| 9 | 7 | 10.999 | late firing [0,10) count=6 |
| 10 | 21 | 15.999 | added to [20,30); purge [0,10) state |
| 11 | 5 | 15.999 | dropped to late side output (window [0,10) closed) |
| 12 | 13 | 15.999 | added to [10,20) |
| 13 | 27 | 21.999 | added to [20,30); fire [10,20) count=4 |
| 14 | 12 | 21.999 | late firing [10,20) count=5 |
| 15 | 31 | 25.999 | added to [30,40); purge [10,20) state |
| 16 | 18 | 25.999 | dropped to late side output (window [10,20) closed) |

Window `[0,10)` emits three panes (4, 5, 6) because records 7 and 9 arrive behind the watermark but within lateness.
A sink that appends panes would report 15 orders where there were 6, so late firings require an upsert keyed by window, or a downstream that understands panes.
Records 11 and 16 are too late; without a side output they would vanish without a trace.

### Example 3: picking the delay from measured out-of-orderness

Two hours of events at about 69 per second, with 98% arriving after about a second, 1.9% after about 15 seconds and 0.1% from offline clients with an exponential delay averaging 10 minutes.
The script measures each record's out-of-orderness and the share of records a given delay would leave behind the watermark.

```python
import numpy as np
rng = np.random.default_rng(7)
N = 500_000
event_time = np.sort(rng.uniform(0, 7200, N))
kind = rng.choice(3, size=N, p=[0.98, 0.019, 0.001])
delay = np.where(kind == 0, rng.lognormal(np.log(1.0), 0.6, N),
        np.where(kind == 1, rng.lognormal(np.log(15), 0.8, N), rng.exponential(600, N)))
ts = event_time[np.argsort(event_time + delay, kind="stable")]       # arrival order
prev_max = np.concatenate(([-np.inf], np.maximum.accumulate(ts)[:-1]))
ooo = np.clip(prev_max - ts, 0, None)                                # out-of-orderness
```

| percentile | out-of-orderness (s) |
| :--- | ---: |
| p50 | 0.6 |
| p90 | 1.9 |
| p99 | 15.0 |
| p99.9 | 104.4 |
| p99.99 | 1237.9 |
| max | 3922.9 |

| watermark delay D (s) | records behind watermark (%) | records behind watermark (per hour) |
| ---: | ---: | ---: |
| 1 | 28.087 | 70218 |
| 5 | 2.010 | 5024 |
| 10 | 1.369 | 3422 |
| 30 | 0.448 | 1119 |
| 60 | 0.170 | 426 |
| 120 | 0.092 | 231 |
| 300 | 0.060 | 150 |

Reading the tables as an engineer:

- A 1-second delay looks attractive for latency but leaves 28% of records late, because the body of the distribution (p90 1.9 s) is wider than the delay.
- Going from 5 to 30 seconds cuts late records from 2.0% to 0.45%, about a 4.5-fold improvement for 25 seconds of latency.
- Beyond 60 seconds the curve is flat: the remaining 0.06 to 0.17% is the offline tail, which no reasonable delay catches.
- A sound configuration here is a 30-second watermark, allowed lateness of a few minutes with an upsert sink, and a side output that feeds a daily correction for the offline tail.

### Example 4: the same policy in three engines

The policy from Example 3 expressed in each API (illustrative; not executed here, signatures checked against Flink 2.3, Spark 4.3 and Kafka 4.4 documentation and source):

```java
// Flink 2.x DataStream
WatermarkStrategy<Click> wm = WatermarkStrategy
    .<Click>forBoundedOutOfOrderness(Duration.ofSeconds(30))
    .withTimestampAssigner((click, ts) -> click.eventTimeMillis())
    .withIdleness(Duration.ofMinutes(1))
    .withWatermarkAlignment("clicks", Duration.ofMinutes(2), Duration.ofSeconds(1));

OutputTag<Click> lateTag = new OutputTag<Click>("late-clicks") {};
SingleOutputStreamOperator<PageCount> counts = env
    .fromSource(kafkaSource, wm, "clicks")
    .keyBy(Click::page)
    .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
    .allowedLateness(Duration.ofMinutes(5))
    .sideOutputLateData(lateTag)
    .aggregate(new CountClicks(), new ToPageCount());
DataStream<Click> late = counts.getSideOutput(lateTag);
```

```python
# Spark 4.x Structured Streaming: one delay covers both "wait" and "accept late"
counts = (clicks
    .withWatermark("event_time", "30 seconds")
    .groupBy(window("event_time", "1 minute"), "page")
    .count())
```

```java
// Kafka Streams 4.x: grace replaces the watermark delay; suppress emits one final result
KTable<Windowed<String>, Long> counts = clicks
    .groupByKey()
    .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(30)))
    .count()
    .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()));
```

The engines are not equivalent: Spark has no separate allowed lateness or side output, so the 5-minute correction window either widens the watermark (raising latency for every result) or moves to a batch job, and Kafka Streams has no idleness or alignment because it has no watermark.

## Pitfalls

- Using a 24-hour hopping window with a short slide instead of a cumulative window or a tumbling window plus a running total.
- Choosing the watermark delay from end-to-end delay instead of out-of-orderness, or from a quiet day without deploys and broker restarts.
- Appending every pane to a sink when allowed lateness or early triggers are on, which double-counts.
- Leaving late data to be silently dropped; always route it to a side output or at least count it.
- Running a Flink job on a topic with idle partitions and no `withIdleness`, so windows never fire, and then "fixing" it with processing time.
- Applying `withWatermark` after the aggregation in Spark, or on a different column, which leaves state unbounded.
- Expecting Kafka Streams windows to close on a quiet partition; stream time only advances when records arrive.
- Forgetting that sessions merge, so a late record can turn two emitted sessions into one and downstream must accept retractions.

## Interview questions

> [!question]- stream-win-tumbling-vs-hopping | When is a hopping window the wrong choice for a "running total today" metric?
> When the slide is much smaller than the size, as with a 24-hour window sliding every minute, which keeps 1,440 overlapping windows and emits each record 1,440 times.
> Use a cumulative window (Flink SQL `CUMULATE`) or a daily tumbling window with early firings instead.

> [!question]- stream-win-naming | A colleague says "sliding window" in a Kafka Streams design review. What do you check?
> Which construct they mean.
> In Flink and Spark a sliding window is a fixed-size window that starts every slide, which Kafka Streams calls a hopping window.
> Kafka Streams `SlidingWindows` define a window relative to each record's timestamp, which behaves differently.

> [!question]- stream-win-ooo-vs-delay | What distribution should a watermark delay be chosen from?
> The out-of-orderness distribution: how far each record's event time lags the maximum event time already seen on its split.
> End-to-end delay overstates the need when all records are delayed equally and understates it when one partition lags the others.

> [!question]- stream-win-allowed-lateness-cost | What does allowed lateness cost, and what must the sink do?
> It keeps window state alive after the first result for the lateness period, increasing state size, and it emits extra panes.
> The sink must upsert by window key, or downstream must handle updates, otherwise each pane is double-counted.

> [!question]- stream-win-idle-partition | A Flink job's windows stopped firing although data is flowing on most partitions. What is the likely cause and fix?
> An idle partition is holding the operator watermark at its last value, because an operator's watermark is the minimum over its inputs.
> Add `withIdleness` to the watermark strategy (or `table.exec.source.idle-timeout` in SQL), and accept that records from the partition after it wakes may be late.

> [!question]- stream-win-alignment | What problem does watermark alignment solve and at what cost?
> A source far ahead of the others forces downstream operators to buffer state for every window between the slow and fast watermarks.
> Alignment pauses reading splits that are more than a maximum drift ahead, which bounds state at the cost of throughput on the fast source.

> [!question]- stream-win-spark-guarantee | What exactly does Spark guarantee for a 10-minute watermark?
> Records less than 10 minutes behind the maximum event time seen are aggregated.
> Records later than that may or may not be aggregated; the guarantee is one-sided.

> [!question]- stream-win-kstreams-close | How does a Kafka Streams window decide it is closed?
> When the task's stream time, the largest record timestamp it has seen, passes the window end plus the grace period.
> There is no watermark, so if a partition stops receiving records its windows stop closing.

> [!question]- stream-win-session-late | Why are late records more disruptive for session windows than for tumbling windows?
> Session windows merge, so one late record can bridge two sessions that were already emitted.
> Downstream then has to retract two results and accept one merged session, instead of just updating a single window's value.

## Further reading

- Apache Flink documentation, [Generating Watermarks](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/) and [Windows](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/).
- Apache Flink documentation, [Windowing TVF](https://nightlies.apache.org/flink/flink-docs-stable/docs/sql/reference/queries/window-tvf/) for `TUMBLE`, `HOP`, `CUMULATE` and `SESSION`.
- Apache Spark documentation, [Structured Streaming: handling late data and watermarking](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html).
- Apache Kafka documentation, [Kafka Streams DSL: windowing](https://kafka.apache.org/44/streams/developer-guide/dsl-api/).
- Tyler Akidau, Slava Chernyak and Reuven Lax, *Streaming Systems*, chapters 2 to 4.
- [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) for the batch-side correction path.

## Related in the library

- [MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) - low-watermark computation, watermark holds, stalls, run-ahead data loss and early, on-time and late panes.
- [Cloud Pub/Sub and Dataflow](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_14_Messaging_and_Streaming_Cloud_Pub_Sub_and_Dataflow.md) - windows, triggers and accumulation in Apache Beam terms on Google Cloud Dataflow.
