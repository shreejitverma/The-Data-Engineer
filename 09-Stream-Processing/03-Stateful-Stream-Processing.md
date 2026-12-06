---
type: concept
track: [streaming, platform, pipelines]
tier: advanced
status: solid
prereqs: [windows-watermarks-and-late-data]
est_hours: 2.5
aliases: [Keyed state, State backend, Savepoint, State TTL, Key groups]
sources: [Apache Flink 2.3 documentation - Working with State https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/state/, Apache Flink 2.3 documentation - Working with State V2 https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/state_v2/, Apache Flink 2.3 documentation - State Backends https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/state_backends/, Apache Flink 2.3 documentation - Savepoints https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/savepoints/, Apache Flink 2.3 documentation - State Schema Evolution https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/serialization/schema_evolution/, Apache Flink 2.3 documentation - Configuration https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/config/, Apache Flink source - KeyGroupRangeAssignment.java and MathUtils.java (master), Apache Spark 4.3.0 documentation - Structured Streaming state store and recovery semantics https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html, Carbone et al. - State Management in Apache Flink (VLDB 2017), Simulations executed with uv]
---

# Stateful Stream Processing

Almost every useful streaming computation remembers something: a running count, an open window, the other side of a join, the set of event ids already seen.
That memory is state, and managing it (where it lives, how it survives failure, how it moves when the job rescales, how it is bounded and how its schema evolves) is most of the engineering in a production streaming job.
This note is engine-neutral in concepts and uses Flink as the reference implementation; Flink's checkpoint algorithm itself is in [Apache Flink Deep Dive](08-Apache-Flink-Deep-Dive.md).

## TL;DR

- Keyed state is partitioned by the stream key and is local to the parallel instance that owns the key; operator state belongs to one parallel instance and is used mainly by sources and sinks.
- A state backend decides where working state lives (JVM heap, embedded RocksDB on local disk, or remote object storage with ForSt) and how it is snapshotted; the choice trades access latency against state size and recovery time.
- A checkpoint is the engine's automatic, engine-owned recovery point; a savepoint is a user-owned, portable snapshot for upgrades, rescaling and migrations.
- Flink rescales keyed state in units of key groups, whose count is the max parallelism; it cannot be changed later without losing state compatibility.
- Unbounded keys mean unbounded state: every stateful operator needs a retention story, through windows, timers or TTL.
- State schema evolution works only for serializers that support it (Avro and POJOs in Flink; none for keys), so design state types as carefully as table schemas.

## Learning objectives

- Explain keyed state, operator state and state backends.
- Explain checkpoints, savepoints and state recovery.
- Manage state size with TTL, compaction and explicit expiry.
- Evolve state schemas and topologies safely across job upgrades.

## Core concepts

### Why state must live inside the processor

The naive alternative is to keep state in an external database: read the count for a key, add one, write it back.
It fails on three counts.
Latency: a network round trip per record caps a partition at a few thousand records per second.
Consistency: after a failure the source rewinds and replays records whose effects are already in the database, so counts double unless every update is idempotent.
Coupling: the processor's throughput is now the database's throughput.

Stream processors instead co-locate state with the computation and snapshot it together with source offsets.
Because a record for key `k` always goes to the same parallel instance, that instance can update state without locks, and because snapshot and offsets are consistent, recovery restores both and replays exactly the records after the snapshot.
This is what Carbone et al. call "state as a first-class citizen" in the 2017 VLDB paper on Flink's state management.

### Kinds of state

| Kind | Scope | Typical use | Rescaling behavior |
| :--- | :--- | :--- | :--- |
| Keyed state | One value per key per operator, visible only when processing that key | aggregates, windows, join buffers, dedup sets, per-key timers | redistributed by key group |
| Operator state | One value per parallel instance | Kafka source partition offsets, sink transaction handles | list state is split evenly or broadcast as a union |
| Broadcast state | Same value on every instance | rules or configuration pushed from a low-volume stream | copied to every instance |

Flink's keyed state primitives are `ValueState`, `ListState`, `MapState`, `ReducingState` and `AggregatingState`, created from descriptors that carry a name, a serializer and optionally a TTL.
Flink 2.x adds a "State V2" API with asynchronous state access, which lets an operator keep processing other records while a state read is in flight; the documentation calls asynchronous access essential for backends that spill state to remote file systems.
Kafka Streams expresses the same ideas as state stores (key-value, windowed, session and versioned) backed by changelog topics, covered in [Kafka Streams and ksqlDB](10-Kafka-Streams-and-ksqlDB.md).
Spark Structured Streaming keeps state in a versioned state store per partition, and since Spark 4.0 recommends the `transformWithState` operator for arbitrary stateful logic, covered in [Spark Structured Streaming](09-Spark-Structured-Streaming.md).

Timers are state too.
An event-time timer registered for `window_end` or `last_seen + 30 minutes` is stored per key and checkpointed, and it is how operators expire their own state without scanning.

### State backends

| Backend | Working state lives in | Strengths | Costs | Snapshots |
| :--- | :--- | :--- | :--- | :--- |
| Flink `hashmap` (default `state.backend.type`) | Java objects on the TaskManager heap | fastest access, no serialization per access | state bounded by heap, GC pauses grow with state | full, asynchronous |
| Flink `rocksdb` (`EmbeddedRocksDBStateBackend`) | RocksDB on local disk, serialized bytes | state bounded by local disk, predictable memory | serialization on every access, 2^31-byte limit per key and value | full or incremental (`execution.checkpointing.incremental`, default false) |
| Flink `forst` (`ForStStateBackend`) | LSM files on remote storage (S3, HDFS) with a local cache | state beyond local disk, light checkpoints and fast recovery | remote access latency; experimental in Flink 2.3 and not fully production ready | always incremental; no canonical savepoints |
| Spark HDFS-backed state store (default) | in-memory map per partition, versioned files in the checkpoint location | simple | executor memory pressure with large state | per micro-batch deltas plus snapshots |
| Spark RocksDB state store | RocksDB per partition | large state, less JVM pressure | serialization; changelog checkpointing off by default | snapshots, or changelogs when enabled |
| Kafka Streams RocksDB store | RocksDB per task, replicated to a compacted changelog topic | no external checkpoint storage | restore time proportional to changelog size | continuous changelog writes |

RocksDB is a log-structured merge tree, so its write amplification, compaction and read paths are those described in [LSM-Tree Storage Engines](../03-Database-Internals/03-LSM-Tree-Storage-Engines.md).
The practical rule: start on the heap backend when state fits comfortably in memory and latency matters; move to RocksDB when state exceeds a few gigabytes per TaskManager or GC pauses appear; consider disaggregated state only when local disk or recovery time becomes the constraint and you accept its maturity level.

### Checkpoints, savepoints and recovery

```mermaid
stateDiagram-v2
    [*] --> Running
    Running --> Running: periodic checkpoint (engine-owned, may be incremental)
    Running --> Failed: task or machine failure
    Failed --> Running: restore latest checkpoint, rewind sources to its offsets
    Running --> Stopped: stop-with-savepoint (user-owned)
    Stopped --> Running: start new job version from savepoint (code, parallelism or backend changed)
```

| | Checkpoint | Savepoint |
| :--- | :--- | :--- |
| Purpose | automatic recovery from failure | planned operations: upgrades, rescaling, migration, A/B of job versions |
| Triggered by | the engine on an interval (`execution.checkpointing.interval`) | an operator, by `bin/flink savepoint` or stop-with-savepoint |
| Owned by | Flink, which deletes old ones (`execution.checkpointing.num-retained`, default 1) | the user, who disposes of it |
| Format | backend-native, often incremental | canonical (default, portable across backends) or native (faster, backend-specific) |
| Survives code changes | not guaranteed | designed to, if operator ids are stable and serializers are compatible |

Recovery restores every operator's state from one consistent snapshot and resets every source to the offsets recorded in it.
Records after those offsets are replayed, so internal state is exactly-once, while external effects depend on the sink ([Exactly Once Processing](04-Exactly-Once-Processing.md)).

When starting from a snapshot, Flink's restore mode decides who owns its files.
`NO_CLAIM`, the default, leaves the snapshot under the user's control and forces the first checkpoint to be a full one so the new job does not depend on the old files; `CLAIM` lets the new job take ownership and reuse its files; the older `LEGACY` mode is deprecated.

Savepoints map state to operators by operator id.
If you let Flink generate ids from the topology, inserting a filter changes the ids downstream and the savepoint no longer maps; assign explicit `uid(...)` to every stateful operator from day one.

### Rescaling and key groups

A keyed operator with parallelism 4 owns its keys by some hash, but after restoring with parallelism 6 the hash ranges change.
If state were stored per instance with `hash(key) % parallelism`, every new instance would have to scan every old snapshot and filter out its keys.
Flink avoids this with key groups:

$$
\text{keyGroup} = \text{murmur}(\text{key.hashCode()}) \bmod \text{maxParallelism}, \qquad
\text{subtask} = \left\lfloor \frac{\text{keyGroup} \times \text{parallelism}}{\text{maxParallelism}} \right\rfloor
$$

Snapshots are organised by key group, and each subtask owns a contiguous range of key groups, so a restore reads exactly the ranges it needs.
The number of key groups is the operator's max parallelism, which is also the upper limit for scaling out.
By default Flink derives it as the parallelism times 1.5 rounded up to a power of two, clamped between 128 and 32,768; `pipeline.max-parallelism` sets it explicitly, and the Flink documentation warns that changing it when recovering from an original job leads to state incompatibility.
Set it deliberately (a power of two comfortably above any parallelism you will ever need) before the first production deploy.

Too few key groups make load uneven: with 128 key groups and parallelism 100, some subtasks own two groups and others one, a 2x imbalance.
Too many cost a little metadata per group and per snapshot; the documented upper bound is 32,768.

### Bounding state: windows, timers and TTL

State grows with the number of live keys times the bytes per key.
Windows bound themselves (state is purged when the watermark passes the end plus allowed lateness), but many operators do not: a regular join, a dedup set, a "last value per user" map or a Flink SQL `GROUP BY` without a window keeps every key forever.

Three tools bound it:

- **Explicit expiry with timers.**
  Register a timer at `last_seen + retention` and clear the key when it fires; precise and in event time, at the cost of code.
- **State TTL.**
  Declare a time-to-live on the state descriptor (`StateTtlConfig.newBuilder(Duration.ofHours(1))`); expired values are not returned and are cleaned up on read, incrementally on the heap backend and by a compaction filter on RocksDB.
  In Flink, TTL is processing-time only, so replaying a week of history with a 1-hour TTL behaves differently from live processing, and RocksDB stores 8 extra bytes per value for the timestamp.
- **SQL state retention.**
  Flink SQL's `table.exec.state.ttl` defaults to 0, which never cleans state; set it for any unbounded join or aggregation and accept that a key idle longer than the TTL starts again from empty.

Compaction is the other half: on RocksDB, expired or deleted entries still occupy disk until compaction rewrites the files, so disk usage lags logical state size, and the compaction filter is what actually drops TTL-expired data.

### Evolving state schemas and topologies

Long-running jobs outlive their first schema.
In Flink, state schema evolution is supported for POJO and Avro types; schema evolution of keys is not supported, and Kryo, the generic fallback serializer, cannot evolve at all.
So a state type that silently falls back to Kryo (a class that is not a valid POJO) cannot be changed later without an offline migration.
The State Processor API reads and writes savepoints as batch datasets, which is the escape hatch for migrations Flink cannot do on restore: rekeying, splitting an operator's state, or bootstrapping state from a table.

Spark is stricter: its documentation states that additions, deletions or schema modifications to stateful operations are not allowed between restarts, so changing the grouping keys of a streaming aggregation means a new checkpoint location and a backfill.
Kafka Streams state is rebuilt from changelog topics, so a store format change usually means a new application id or an explicit reset.

## Worked examples

### Example 1: key groups versus hash-mod-parallelism when rescaling

The script ports Flink's `KeyGroupRangeAssignment` and `MathUtils.murmurHash` to Python (keys are Java `Integer`s, whose `hashCode()` is the value) and rescales 100,000 keys with max parallelism 128.
Read amplification is keys read during restore divided by keys kept: a key-group snapshot is indexed by key group, so it is 1 by construction, while a hash-mod snapshot must be scanned in full by every new subtask that needs any of its keys.

```python
MAXP = 128
def key_group(k): return murmur(k) % MAXP                 # murmur ported from Flink MathUtils
def flink_owner(k, p): return key_group(k) * p // MAXP    # KeyGroupRangeAssignment
def naive_owner(k, p): return k % p
```

| rescale | keys moved, key groups (%) | keys moved, hash mod p (%) | restore read amplification, key groups | restore read amplification, hash mod p |
| :--- | ---: | ---: | ---: | ---: |
| 4 -> 6 | 73.8 | 66.7 | 1.0 | 3.0 |
| 4 -> 8 | 87.3 | 50.0 | 1.0 | 2.0 |
| 6 -> 5 | 49.7 | 83.3 | 1.0 | 5.0 |

```text
parallelism 4: subtask 0 owns key groups 0-31, subtask 1 owns key groups 32-63, subtask 2 owns key groups 64-95, subtask 3 owns key groups 96-127
parallelism 6: subtask 0 owns key groups 0-21, subtask 1 owns key groups 22-42, subtask 2 owns key groups 43-63, subtask 3 owns key groups 64-85, subtask 4 owns key groups 86-106, subtask 5 owns key groups 107-127
```

The surprise is the first two columns: key groups do not minimise how many keys change owner (4 to 8 moves 87% of keys, against 50% for modulo).
Their purpose is restore efficiency: each new subtask reads one or two contiguous key-group ranges instead of scanning several full snapshots and discarding most of what it reads.
Minimising key movement is what consistent hashing does for caches; minimising restore I/O is what a stream processor needs, because it reloads state only at deploys and failures.

### Example 2: sizing a deduplication operator with and without TTL

A dedup operator keyed by event id sees 5,000 distinct ids per second.
Each entry is a 16-byte UUID key, a 1-byte flag, the 8-byte TTL timestamp RocksDB adds, and an assumed 30 bytes of per-entry storage overhead, 55 bytes in total.

```python
rate, entry = 5_000, 16 + 1 + 8 + 30
for label, seconds in [("no TTL, after 1 day", 86_400), ("no TTL, after 30 days", 30 * 86_400),
                       ("TTL 1 hour (steady state)", 3_600), ("TTL 24 hours (steady state)", 86_400)]:
    keys = rate * seconds
    print(label, f"{keys:,}", round(keys * entry / 1e9, 1))
```

| retention | live keys | state (GB) |
| :--- | ---: | ---: |
| no TTL, after 1 day | 432,000,000 | 23.8 |
| no TTL, after 30 days | 12,960,000,000 | 712.8 |
| TTL 1 hour (steady state) | 18,000,000 | 1.0 |
| TTL 24 hours (steady state) | 432,000,000 | 23.8 |

Without retention the operator grows by about 24 GB a day until checkpoints time out or disks fill; with a 1-hour TTL it plateaus at about 1 GB.
The TTL is a semantic decision, not a tuning knob: a duplicate that arrives after the TTL is no longer detected, so set it from the producer's maximum retry horizon, and remember that Flink TTL runs on processing time, so a replay of old data does not expire state the way live traffic would.

### Example 3: a safe upgrade of a stateful job

A Flink job counts sessions per user; version 2 adds a `device_type` field to the per-user state and a new filter before the session operator.

1. Confirm the state type is an Avro record or a valid POJO, not a Kryo fallback, and that the new field has a default.
2. Confirm every stateful operator has an explicit `uid`, so the inserted filter does not shift operator ids.
3. Take a stop-with-savepoint of version 1 in canonical format, which also stops the sources cleanly.
4. Start version 2 from the savepoint in `NO_CLAIM` mode, keeping the savepoint for rollback.
5. Compare output counts for the first hour against version 1's last hour; if anything is wrong, stop version 2 and restart version 1 from the same savepoint.

If the change had altered the key (per user to per user and device), restore-time evolution would not help; you would bootstrap the new state with the State Processor API or replay history into a fresh job.

## Pitfalls

- Relying on generated operator ids, then inserting an operator and finding the savepoint no longer restores.
- Leaving max parallelism at its derived default, then needing to scale beyond it and discovering it cannot change without losing state.
- Running an unwindowed Flink SQL join or `GROUP BY` with `table.exec.state.ttl` at its default of 0, so state grows until checkpoints fail.
- Setting TTL shorter than the business retention (dedup TTL shorter than producer retries) and silently letting duplicates through.
- Keeping large state on the heap backend and diagnosing GC pauses as "network issues".
- Storing large lists in RocksDB `ListState`; merge operations can silently exceed the 2^31-byte value limit and fail on the next read.
- Using a state type that falls back to Kryo, which cannot evolve.
- Treating checkpoints as backups; they are deleted by retention and may be incremental chains, so take savepoints before risky changes.
- Changing the grouping keys of a Spark streaming aggregation and reusing the old checkpoint location.

## Interview questions

> [!question]- stream-state-local-vs-external | Why do stream processors keep state locally instead of in an external database?
> Local state avoids a network round trip per record and the external database's throughput limit.
> More importantly, it is snapshotted consistently with source offsets, so recovery restores state and replays exactly the records after the snapshot without double-applying effects.

> [!question]- stream-state-keyed-vs-operator | What is the difference between keyed state and operator state?
> Keyed state is scoped to a key and lives on whichever instance owns that key, so it is redistributed by key when rescaling.
> Operator state belongs to one parallel instance, such as a Kafka source's partition offsets, and is redistributed by splitting or broadcasting a list.

> [!question]- stream-state-heap-vs-rocksdb | When do you move a Flink job from the heap backend to RocksDB?
> When state no longer fits comfortably in heap or GC pauses grow with state size.
> RocksDB bounds state by local disk and enables incremental checkpoints, at the cost of serialization on every access.

> [!question]- stream-state-checkpoint-vs-savepoint | What is the difference between a checkpoint and a savepoint?
> A checkpoint is an engine-owned, automatic recovery point that Flink retains and deletes itself.
> A savepoint is user-triggered and user-owned, in a portable format by default, and is used for upgrades, rescaling and migrations.

> [!question]- stream-state-key-groups | Why does Flink partition keyed state into key groups, and what is the catch?
> Key groups let a rescaled subtask restore exactly the contiguous ranges it now owns instead of scanning every old snapshot.
> Their count is the max parallelism, which caps scale-out and cannot be changed later without breaking state compatibility.

> [!question]- stream-state-ttl-semantics | A dedup job uses a 1-hour processing-time TTL. What happens when you replay a day of history?
> The replay processes a day of events in minutes, so state that would have expired in live processing is still present, and the results differ from live behavior.
> Event-time expiry through timers is needed if replay must reproduce live results exactly.

> [!question]- stream-state-sql-ttl | A Flink SQL job with a regular join runs fine for a week and then checkpoints start timing out. What do you check first?
> Unbounded join state: `table.exec.state.ttl` defaults to 0, which never cleans state.
> Set a TTL that matches how late a matching row can arrive, or switch to an interval or temporal join that bounds state by time.

> [!question]- stream-state-uid | Why should every stateful operator have an explicit uid?
> Savepoints map state to operators by id, and generated ids change when the topology changes.
> Explicit ids keep state restorable when operators are added, removed or reordered.

> [!question]- stream-state-schema-evolution | Which state changes can Flink handle at restore time, and which need an offline migration?
> Adding or removing fields in Avro or POJO state types can be handled at restore.
> Changing the key, changing a Kryo-serialized type or restructuring an operator's state needs the State Processor API or a replay into a fresh job.

## Further reading

- Paris Carbone et al., "State Management in Apache Flink: Consistent Stateful Distributed Stream Processing", PVLDB 10(12), 2017.
- Apache Flink documentation, [Working with State](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/state/) and [State Backends](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/state_backends/).
- Apache Flink documentation, [Savepoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/savepoints/) and [State Schema Evolution](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/serialization/schema_evolution/).
- Apache Flink documentation, [State Processor API](https://nightlies.apache.org/flink/flink-docs-stable/docs/libs/state_processor_api/).
- Apache Spark documentation, [Structured Streaming: state store and recovery semantics after changes](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html).
- Next: [Exactly Once Processing](04-Exactly-Once-Processing.md).

## Related in the library

- [MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) - MillWheel's per-key persistent state in Bigtable and its contrast with Flink's global snapshots.
