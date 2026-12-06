---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [networking-essentials-for-data-engineers]
est_hours: 3
aliases: [Partial failure, Fallacies of distributed computing, CAP for data systems, PACELC]
sources: [Kleppmann - Designing Data-Intensive Applications ch. 5 6 8 and 9, Gilbert and Lynch - Brewer's Conjecture and the Feasibility of Consistent Available Partition-Tolerant Web Services (SIGACT News 2002), Abadi - Consistency Tradeoffs in Modern Distributed Database System Design (IEEE Computer 2012), Dean and Barroso - The Tail at Scale (CACM 2013), Apache Kafka 4.4 documentation - producer and topic configs https://kafka.apache.org/44/configuration/producer-configs/, KIP-679 Producer will enable the strongest delivery guarantee by default (Kafka 3.0), Apache Kafka 4.0.0 release announcement (2025-03-18) https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/, Apache Spark 4.3 configuration documentation https://spark.apache.org/docs/latest/configuration.html, Examples executed with Python 3 via uv]
---

# Distributed Systems Fundamentals

## TL;DR

- Every data pipeline is a distributed system: a source database, a network, an object store, a scheduler and a warehouse can each fail independently while the others keep running.
- Partial failure creates the unknown outcome: after a timeout you cannot tell whether the remote write happened, so retries are mandatory and every write they repeat must be idempotent.
- The fallacies of distributed computing (the network is reliable, latency is zero, bandwidth is infinite, and so on) are the hidden assumptions behind most pipeline incidents.
- CAP says that during a network partition a replicated system must choose consistency or availability; PACELC adds that without a partition it still trades latency against consistency, and data tools expose that choice as configuration (Kafka `acks` and `min.insync.replicas`, Cassandra consistency levels, asynchronous warehouse replicas).
- Replication, partitioning and consensus appear in every data tool you run, so knowing which mechanism a tool uses tells you how it fails.

## Learning objectives

- Explain partial failure and why every pipeline step needs timeouts, retries and idempotency.
- Apply CAP and PACELC to data systems such as Kafka, Cassandra and warehouses.
- Map replication, partitioning and consensus to the data tools that rely on them.
- Recognize the fallacies of distributed computing in pipeline designs.

## Core concepts

### Partial failure and the unknown outcome

On one machine a function call either returns or the process crashes.
Across a network a third outcome appears: the call times out, and the caller cannot know which of three things happened.

```mermaid
sequenceDiagram
    participant J as Pipeline task
    participant W as Warehouse
    J->>W: INSERT batch 17
    Note over J,W: Case 1: request lost, nothing written
    J->>W: INSERT batch 17
    W-->>W: write committed
    Note over J,W: Case 2: write committed, acknowledgement lost
    J->>W: INSERT batch 17
    W-->>W: still running (slow, not dead)
    Note over J,W: Case 3: write in progress, may commit after the timeout
    J-->>J: timeout fires in all three cases
```

All three cases look identical to the task: a timeout.
Retrying fixes case 1 and duplicates the batch in cases 2 and 3.
Not retrying is correct in cases 2 and 3 and loses the batch in case 1.
The only design that is correct in all three is to retry and make the write idempotent, so that applying it twice has the same effect as applying it once; [Delivery Semantics and Idempotency](11-Delivery-Semantics-and-Idempotency.md) owns the techniques.

This is why each pipeline step needs three things together:

- **A timeout**, because without one a hung connection blocks the task forever and the orchestrator never gets to retry.
- **Bounded retries with backoff and jitter**, because transient failures are common and synchronized retries from many tasks amplify an outage.
- **Idempotent effects**, because a retry is only safe if repeating the step cannot change the result.

Retry policy mechanics (exponential backoff, jitter, circuit breakers, retry budgets, deadline propagation) are covered in depth in The-Distinguished-Engineer; see Related in the library.
The data-engineering point is that retries happen at several layers at once (HTTP client, connector, task, orchestrator DAG run), so the effective number of attempts is their product and each layer must assume the step below it may already have retried.

### Slow is the new down: tail latency in fan-out jobs

A distributed batch job is a fan-out: a Spark stage with 2,000 tasks finishes only when its slowest task finishes.
If each task independently has a 1% chance of hitting a slow node, the chance that the stage waits on at least one slow task is $1 - 0.99^N$, which is 63.4% at $N = 100$ and effectively certain at $N = 2000$ (Example 2).
Dean and Barroso called this the tail at scale: rare per-component slowness becomes the common case for the whole job.
Engines respond with speculative execution (launching a backup copy of a straggling task, controlled in Spark by `spark.speculation`, which is off by default as of the Spark 4.3 documentation) and with retries of failed tasks, and both are only safe because task outputs are written idempotently and committed by a single coordinator.

### The fallacies of distributed computing, applied to pipelines

The eight fallacies, collected at Sun Microsystems in the 1990s and usually attributed to L Peter Deutsch and James Gosling, are assumptions every new distributed design makes by accident.
Each one has a characteristic pipeline incident.

| Fallacy | Pipeline incident it causes | Defense |
| :--- | :--- | :--- |
| The network is reliable | A CDC connector loses its connection mid-snapshot and restarts from zero, or silently skips a window | Checkpointed offsets, resumable snapshots, idempotent sinks |
| Latency is zero | A per-row API lookup inside a transformation turns a 10-minute job into a 10-hour job | Batch the calls, cache, or join against a bulk extract |
| Bandwidth is infinite | A cross-region join ships a terabyte table across a WAN link every hour | Move compute to the data, filter and project before transfer |
| The network is secure | Credentials in a connection string are logged; an internal endpoint is reachable from the internet | Private networking, secret managers, TLS everywhere |
| Topology does not change | A database failover changes the primary's address and the pipeline keeps writing to the old replica | Connect through stable endpoints and re-resolve on failure |
| There is one administrator | A SaaS vendor rotates an API version or a rate limit without telling the data team | Contracts, version pinning, alerting on schema and error-rate changes |
| Transport cost is zero | Cross-region or internet egress dominates the cloud bill | Measure egress per pipeline; keep producers, storage and compute co-located |
| The network is homogeneous | Two systems disagree on encodings, time zones or decimal precision | Explicit schemas and encodings at every boundary |

[Networking Essentials for Data Engineers](04-Networking-Essentials-for-Data-Engineers.md) does the bandwidth and egress arithmetic, and [Data Encoding and Serialization](08-Data-Encoding-and-Serialization.md) covers the heterogeneity fallacy.

### CAP and PACELC for data systems

CAP, conjectured by Eric Brewer in 2000 and proved by Gilbert and Lynch in 2002, says that a replicated system facing a network partition must either reject some requests (choosing consistency) or serve possibly stale or divergent data (choosing availability).
PACELC, from Daniel Abadi, adds the case that matters most of the time: when there is no partition, the system still trades latency against consistency, because waiting for replicas to agree takes round trips.
The proofs and the formal definitions belong to The-Distinguished-Engineer's CAP note; the useful skill for a data engineer is reading the CAP and PACELC choice off a tool's configuration.

| System | Partition behavior (PA or PC) | Normal-operation trade-off (EL or EC) | Where you set it |
| :--- | :--- | :--- | :--- |
| Kafka, `acks=all` with `min.insync.replicas=2` on 3 replicas | PC: if fewer than 2 replicas are in sync, producers get an error instead of a write that could be lost | EC: each write waits for all in-sync replicas | Producer `acks`; topic `min.insync.replicas`; `unclean.leader.election.enable=false` |
| Kafka, `acks=1` or unclean leader election enabled | PA: writes continue on one replica or an out-of-sync leader, and acknowledged data can be lost | EL: lower write latency | Same settings, weaker values |
| Cassandra at consistency `ONE` | PA: any reachable replica answers, possibly stale | EL: one replica round trip | Per-query consistency level |
| Cassandra at `QUORUM` for reads and writes | PC for the minority side of a partition, which cannot reach a quorum | EC: waits for a majority | Per-query consistency level |
| Warehouse with an asynchronous cross-region replica | PA for the replica: it serves reads while lagging the primary | EL: the primary never waits for the remote region | Replication refresh schedule |

Abadi classified default Cassandra and Dynamo-style stores as PA/EL and fully consistent systems such as VoltDB as PC/EC; the table shows that the same product can sit in different cells depending on configuration.

Two Kafka facts are version-sensitive and worth stating precisely.
Since Kafka 3.0 (KIP-679) the producer default is `acks=all`, and the Kafka 4.4 documentation lists `enable.idempotence=true` as the default unless conflicting settings disable it.
The topic default `min.insync.replicas` is still 1, so `acks=all` alone waits only for whatever replicas are currently in sync, possibly just the leader; durability against a single broker loss needs `min.insync.replicas=2` with a replication factor of 3.

Quorum systems such as Cassandra make reads see the latest acknowledged write when $R + W > N$, because every read quorum then overlaps every write quorum (Example 3).
Replication and quorum mechanics in general are owned by The-Distinguished-Engineer; see Related in the library.

### Replication, partitioning and consensus inside data tools

These three mechanisms recur in almost every data system, and recognizing them predicts failure behavior.

```mermaid
flowchart TB
    subgraph Replication
      R1[Kafka ISR replicas]
      R2[HDFS block replicas]
      R3[Object storage across zones]
      R4[Warehouse cross-region replicas]
    end
    subgraph Partitioning
      P1[Kafka topic partitions by key hash]
      P2[Spark shuffle partitions]
      P3[Table partitions and clustering]
      P4[Cassandra token ranges]
    end
    subgraph Consensus and coordination
      C1[Kafka KRaft controller quorum]
      C2[ZooKeeper in Hadoop HA and older Kafka]
      C3[etcd under Kubernetes]
      C4[Catalog compare-and-swap for table commits]
    end
```

- **Replication** buys durability and read availability, and costs write latency and replication lag.
  Kafka replicates each partition to an in-sync replica set, HDFS stores each block three times by default, and cloud object storage replicates objects across availability zones.
  The data-engineering consequence is that a replica can be behind, so a pipeline reading from a lagging replica or a secondary region may see old data and must know it.
- **Partitioning** buys parallelism and scale, and costs cross-partition coordination.
  Kafka orders messages only within a partition, Spark shuffles data so rows with the same key meet in one task, and a skewed key sends most of the work to one partition; see [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md) and [Time Clocks and Ordering](10-Time-Clocks-and-Ordering.md).
- **Consensus** lets a group of nodes agree on one value, such as who is the leader or which table version is current, despite failures.
  Kafka 4.0 (March 2025) removed ZooKeeper and runs metadata entirely on its Raft-based KRaft controller quorum, older Kafka deployments and current Hadoop 3.x clusters (HDFS NameNode and YARN ResourceManager high availability) depend on ZooKeeper, and Kubernetes stores cluster state in etcd.
  Open table formats such as Iceberg rely on an atomic compare-and-swap in the catalog to commit a new table version, so two writers racing to commit cannot both succeed; see [Catalogs and Metastores](../05-Storage-and-File-Formats/13-Catalogs-and-Metastores.md).
  Consensus systems choose consistency: a minority partition stops accepting writes, which is why losing a quorum of controllers or of etcd members stalls the whole platform.

Single coordinators are the other pattern to recognize.
A Spark driver, an Airflow scheduler's metadata database and a dbt run are single points that the system restarts rather than replicates, so their failure fails or pauses the job and recovery depends on idempotent re-execution.

## Worked examples

### Example 1: retries without idempotency duplicate data

A client writes 10,000 records through a network where 2% of requests are lost before reaching the server and 2% of acknowledgements are lost after the write was applied.
It retries each timeout up to three times.
One target is append-only (plain `INSERT`); the other upserts on the record's primary key.

```python
import random

def run(seed: int, n: int = 10_000, p_req_lost: float = 0.02, p_ack_lost: float = 0.02, max_attempts: int = 3):
    rng = random.Random(seed)
    append_sink: list[int] = []      # INSERT-only target
    keyed_sink: dict[int, int] = {}  # upsert on primary key
    timeouts = gave_up = 0
    for record_id in range(n):
        for attempt in range(max_attempts):
            r = rng.random()
            if r < p_req_lost:             # request never reached the server
                timeouts += 1
                continue
            append_sink.append(record_id)  # server applied the write
            keyed_sink[record_id] = record_id
            if r < p_req_lost + p_ack_lost:  # write applied, ack lost: client sees a timeout
                timeouts += 1
                continue
            break                          # client saw the ack
        else:
            gave_up += 1
    return dict(records=n, timeouts=timeouts, client_gave_up=gave_up,
                append_rows=len(append_sink), append_duplicates=len(append_sink) - len(set(append_sink)),
                append_missing=n - len(set(append_sink)), keyed_rows=len(keyed_sink), keyed_missing=n - len(keyed_sink))

print(run(seed=42))
```

| metric | value |
| :--- | ---: |
| records | 10000 |
| timeouts | 369 |
| client_gave_up | 0 |
| append_rows | 10185 |
| append_duplicates | 185 |
| append_missing | 0 |
| keyed_rows | 10000 |
| keyed_missing | 0 |

Retries recovered every lost request, so nothing is missing from either target.
The append-only target gained 185 duplicates, close to the expected $10000 \times 0.02 = 200$ lost acknowledgements, each of which triggered a retry of a write that had already succeeded.
The keyed target absorbed the same retries with no effect, which is the whole argument for idempotent sinks.
The run is seeded and produced identical output twice.

### Example 2: fan-out turns rare slowness into the common case

```python
p = 0.01
for n in (1, 10, 100, 200, 2000):
    print(n, (1 - p) ** n, 1 - (1 - p) ** n)

q = 0.05
for k in (1, 2, 3, 5):
    print(k, q ** k, q ** k * 1_000_000)
```

| tasks N | P(no slow task) | P(at least one slow) |
| ---: | ---: | ---: |
| 1 | 0.99 | 1.0% |
| 10 | 0.904 | 9.6% |
| 100 | 0.366 | 63.4% |
| 200 | 0.134 | 86.6% |
| 2000 | 1.86e-09 | 100.0% |

| attempts | P(all fail) | expected failures per 1M calls |
| ---: | ---: | ---: |
| 1 | 5.00e-02 | 50,000.00 |
| 2 | 2.50e-03 | 2,500.00 |
| 3 | 1.25e-04 | 125.00 |
| 5 | 3.13e-07 | 0.31 |

The first table is why a 2,000-task stage almost always has a straggler and why speculative execution exists.
The second shows that three attempts turn a 5% per-call failure rate into 125 failures per million, but only under the assumption that attempts fail independently.
Failures are often correlated (the API is down, the credentials expired, the disk is full), and then every retry fails together; retries cure transient faults, not outages, which is why retry budgets and circuit breakers cap them.

### Example 3: quorum overlap by enumeration

For $N = 3$ replicas, the script enumerates every read set of size $R$ and write set of size $W$ and checks whether they always share a replica.

```python
from itertools import combinations
N = 3
nodes = range(N)
for R in range(1, N + 1):
    for W in range(1, N + 1):
        overlap = all(set(r) & set(w) for r in combinations(nodes, R) for w in combinations(nodes, W))
        print(R, W, R + W > N, overlap)
```

| R | W | R + W > N | every read set overlaps every write set |
| ---: | ---: | :--- | :--- |
| 1 | 1 | False | False |
| 1 | 2 | False | False |
| 1 | 3 | True | True |
| 2 | 1 | False | False |
| 2 | 2 | True | True |
| 2 | 3 | True | True |
| 3 | 1 | True | True |
| 3 | 2 | True | True |
| 3 | 3 | True | True |

Overlap holds exactly when $R + W > N$.
`QUORUM` reads and writes on three replicas ($R = W = 2$) overlap while tolerating one slow or failed replica; `ONE` and `ONE` do not, which is the PA/EL configuration with stale reads possible.

### Example 4: reading a pipeline design for distributed-systems risk

A design proposes: a Python job calls a partner's REST API once per customer, writes each response with `INSERT` into the warehouse, and runs hourly in Airflow with `retries=3`.

Walking it against this note's ideas finds four problems.

1. Per-customer calls assume latency is zero; at 100 ms each, 200,000 customers take $200000 \times 0.1 = 20000$ seconds, about 5.6 hours, which cannot fit in an hourly schedule.
2. `INSERT` plus task-level retries duplicates every batch that committed before a timeout; the write must become a keyed upsert or a partition overwrite.
3. A task retry re-runs the whole job, so with the HTTP client also retrying, a single customer can be fetched many times; the job needs per-customer checkpoints and a rate-limit-aware client.
4. "There is one administrator" is false: the partner can change its API, so the job should validate the response schema and alert on error-rate changes instead of loading whatever arrives.

## Pitfalls

- Treating a timeout as a failure and retrying a non-idempotent write, which is the most common source of duplicate rows in warehouses.
- Having no timeout at all on a database or HTTP client, so a hung connection holds a worker slot until someone kills it by hand.
- Stacking retries at the client, task and DAG levels without realizing the attempts multiply.
- Assuming retries fix outages; correlated failures make every attempt fail, and aggressive retries add load to a struggling dependency.
- Reading `acks=all` as "written to three brokers" when `min.insync.replicas` is still 1.
- Enabling unclean leader election for availability without accepting that it can discard acknowledged messages.
- Reading from a replica or secondary region and treating its data as current.
- Expecting global ordering from a partitioned system such as Kafka, which orders only within a partition.
- Placing a single coordinator (a scheduler database, a driver) without a plan for what happens to in-flight work when it restarts.

## Interview questions

> [!question]- found-distsys-unknown-outcome | A pipeline task times out while writing to a warehouse. What could have happened, and what is the only safe response?
> The request may have been lost, the write may have committed with the acknowledgement lost, or the write may still be running.
> The task cannot tell which, so it must retry and the write must be idempotent so a repeat has no extra effect.

> [!question]- found-distsys-three-ingredients | Why do timeouts, retries and idempotency have to come together?
> Without a timeout a hung call never fails, so nothing retries.
> Without retries transient failures lose data.
> Without idempotency the retries that follow a lost acknowledgement duplicate data.

> [!question]- found-distsys-tail-fanout | Each of 100 parallel tasks has a 1% chance of being slow. How often does the stage wait on a slow task?
> About 63% of the time, since $1 - 0.99^{100} \approx 0.634$.
> Rare per-task slowness becomes the common case in a fan-out, which is why engines use speculative execution.

> [!question]- found-distsys-cap-kafka | How do Kafka settings place a topic on the CAP spectrum?
> `acks=all` with `min.insync.replicas=2` on three replicas and unclean leader election disabled rejects writes when fewer than two replicas are in sync, choosing consistency.
> `acks=1` or enabling unclean leader election keeps accepting writes but can lose acknowledged data, choosing availability.

> [!question]- found-distsys-pacelc | What does PACELC add to CAP, and why does it matter more day to day?
> It says that without a partition a system still trades latency against consistency.
> Partitions are rare, but every write pays the latency of waiting for replicas, so the else branch is the trade-off you live with.

> [!question]- found-distsys-quorum | With three replicas, which read and write quorum sizes guarantee reading the latest acknowledged write?
> Any with $R + W > 3$, such as `QUORUM` reads and writes with $R = W = 2$.
> Then every read set overlaps every write set, so at least one replica in the read has the latest write.

> [!question]- found-distsys-fallacy-latency | A transformation calls an API once per row. Which fallacy does it violate and what is the fix?
> Latency is zero; at 100 ms a call, 200,000 rows take about 5.6 hours.
> Batch the requests, fetch a bulk extract and join it, or cache results.

> [!question]- found-distsys-retry-correlated | Three attempts take a 5% failure rate down to 125 per million. When is that estimate wrong?
> When failures are correlated, such as an outage, expired credentials or a full disk.
> Then all attempts fail together, so retries need a budget or circuit breaker and the job needs alerting rather than more attempts.

> [!question]- found-distsys-consensus-tools | Where does consensus appear in a typical data platform?
> Kafka 4 runs its metadata on the Raft-based KRaft controller quorum, older Kafka and Hadoop 3.x HDFS and YARN high availability use ZooKeeper, and Kubernetes stores state in etcd.
> Table formats such as Iceberg need an atomic compare-and-swap in the catalog so only one concurrent commit wins.

> [!question]- found-distsys-min-isr | Why is acks=all not enough on its own for durability in Kafka?
> `acks=all` waits for the current in-sync replicas, and with the default `min.insync.replicas=1` that set may be just the leader.
> Set `min.insync.replicas=2` with replication factor 3 so an acknowledged write survives the loss of one broker.

## Further reading

- Martin Kleppmann, *Designing Data-Intensive Applications*, chapters 5 (replication), 6 (partitioning), 8 (the trouble with distributed systems) and 9 (consistency and consensus).
- Seth Gilbert and Nancy Lynch, "Brewer's Conjecture and the Feasibility of Consistent, Available, Partition-Tolerant Web Services", SIGACT News, 2002.
- Daniel Abadi, "Consistency Tradeoffs in Modern Distributed Database System Design", IEEE Computer, 2012 - the PACELC paper.
- Jeffrey Dean and Luiz Andre Barroso, "The Tail at Scale", Communications of the ACM, 2013.
- Apache Kafka documentation, [producer configs](https://kafka.apache.org/44/configuration/producer-configs/) and [topic configs](https://kafka.apache.org/44/configuration/topic-configs/) - `acks`, `enable.idempotence`, `min.insync.replicas` and `unclean.leader.election.enable`.
- [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) and [Exactly-Once Processing](../09-Stream-Processing/04-Exactly-Once-Processing.md) - these guarantees applied to streaming.

## Related in the library

- [TDE: CAP Theorem and PACELC](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/CAP-Theorem-and-PACELC.md) - the formal statements, proof sketch and partition labs.
- [TDE: Consensus and Failure Detection](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Consensus-and-Failure-Detection.md) - failure detectors, leases and consensus.
- [TDE: Replication and Quorums](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Replication-and-Quorums.md) - leader, multi-leader and leaderless replication.
- [TDE: Partitioning and Sharding](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Partitioning-and-Sharding.md) - partitioning schemes and rebalancing.
- [TDE: Consistency Models](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Consistency-Models.md) - linearizability through eventual consistency.
- [TDE: Optimistic vs Pessimistic Locking](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Optimistic-vs-Pessimistic-Locking.md) - compare-and-swap and fencing tokens behind table-format commits.
- [TDE: Resilient Communication, Retries, Jitter and Circuit Breakers](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_07_Reliability_and_SRE/Chapter_03_Resilient_Communication_Retries_Jitter_and_Circuit_Breakers.md) - backoff, jitter, retry budgets and circuit breakers in depth.
- [TDE: Timeout Taxonomy and Deadline Propagation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/16-Resilience-Rate-Limiting-and-Idempotency/Timeout-Taxonomy-Connect-Read-Write-Pool-and-Deadline-Propagation.md) - connect, read, write and pool timeouts and how deadlines propagate.
- [TDE: MillWheel and the Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md) - how a streaming system builds exactly-once on these foundations.
