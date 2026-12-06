---
type: concept
track: [streaming, platform, pipelines]
tier: advanced
status: solid
prereqs: [kafka-producers-and-consumers]
est_hours: 2.5
aliases: [Kafka capacity planning, Kafka monitoring, Tiered storage, MirrorMaker 2, Kafka quotas, Kafka disaster recovery]
sources: [Apache Kafka 4.4 documentation - Operations (basic operations rack awareness quotas) https://kafka.apache.org/44/operations/basic-kafka-operations/, Apache Kafka 4.4 documentation - Monitoring https://kafka.apache.org/44/operations/monitoring/, Apache Kafka 4.4 documentation - Tiered Storage https://kafka.apache.org/44/operations/tiered-storage/, Apache Kafka 4.4 documentation - Geo-Replication (MirrorMaker 2) https://kafka.apache.org/44/operations/geo-replication-cross-cluster-data-mirroring/, Apache Kafka 4.4 documentation - Eligible Leader Replicas https://kafka.apache.org/44/operations/eligible-leader-replicas/, Apache Kafka 4.4 documentation - Upgrade notes https://kafka.apache.org/44/getting-started/upgrade/, Apache Kafka 3.9 upgrade notes (tiered storage production ready), Apache Kafka 4.4 documentation - Design (quotas) https://kafka.apache.org/44/design/design/, Apache Kafka source - MirrorCheckpointConfig.java and MirrorSourceConfig.java (trunk), Apache Kafka KIP-405 KIP-392 KIP-966 and KIP-382, Arithmetic executed with uv]
---

# Kafka Operations and Tuning

Running Kafka well is mostly arithmetic and a short list of signals.
How the log, replication, the ISR and KRaft work, plus the classic failure modes (rebalance storms, under-replicated partitions, page-cache pollution by cold readers) and the ISR latency and retention formulas, are in TDE's [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) note; MSK-specific sizing is in TDE's [AWS messaging chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_13_Messaging_and_Streaming_SQS_SNS_EventBridge_and_MSK.md).
This note is the platform engineer's runbook on Kafka 4.x: sizing partitions, brokers and storage from targets, the metrics that matter, tiered storage, quotas, rack awareness, cross-cluster replication with MirrorMaker 2, and disaster recovery.

## TL;DR

- Size partitions from measured per-partition throughput of producers and of the slowest consumer, with headroom, because partitions are hard to add to keyed topics later.
- Size brokers by the tightest of network (replication plus consumer fan-out multiplies ingress), disk (rate x retention x replication factor) and partition count; tiered storage usually turns a disk-bound cluster into a network-bound one.
- Watch under-replicated and under-min-ISR partitions, offline partitions, the active controller count, request handler and network idle ratios, request latency percentiles and per-partition consumer time lag.
- Quotas (byte rate and request percentage, enforced per broker) are what make a shared cluster multi-tenant; rack awareness spreads replicas across failure domains and lets consumers fetch from the nearest replica.
- MirrorMaker 2 replicates topics, configurations and consumer offsets between clusters; disaster recovery needs a written failover procedure, translated offsets and an RPO that accepts asynchronous replication lag.

## Learning objectives

- Size partitions, brokers and storage from throughput and retention targets.
- Monitor under-replicated partitions, lag and request latency, and know what each signal means.
- Use tiered storage, quotas and rack awareness.
- Replicate across clusters with MirrorMaker 2 and plan disaster recovery with explicit RPO and RTO.

## Core concepts

### What constrains a Kafka cluster

```mermaid
flowchart LR
    I[Producer ingress MB/s] --> N[Network: ingress x RF in, ingress x RF-1 + fan-out out]
    I --> D[Disk: ingress x retention x RF]
    R[Retention days] --> D
    F[Consumer groups reading the tail] --> N
    P[Partitions x RF] --> M[Metadata, file handles, recovery time]
    N --> B[Brokers needed = max of the three]
    D --> B
    M --> B
```

Kafka is rarely CPU bound when clients compress (the broker does not recompress when the topic `compression.type` is `producer`, the default).
It is bound by one of three things:

- **Network.**
  Every produced byte is written once by the producer and fetched by `RF - 1` followers, and every consumer group reads it again; a 3-way replicated topic with three consumer groups moves five times its ingress out of the brokers.
- **Disk.**
  Retained bytes are ingress times retention times replication factor; at 200 MB/s that is 17 TB per day before replication.
- **Partition count.**
  Every partition replica is a set of open segment and index files, replication fetch work and metadata; leader elections and broker restarts take longer as replicas per broker grow.
  KRaft (the only mode since Kafka 4.0) removed the ZooKeeper bottleneck on metadata, but per-broker replica counts still drive recovery time, so do not create thousands of partitions "for future scale".

### Partition sizing

The number of partitions sets the maximum consumer parallelism and must cover the throughput target on both sides:

$$
P = \text{headroom} \times \max\left(\frac{T}{t_{\text{produce}}}, \frac{T}{t_{\text{consume}}}\right)
$$

where $T$ is target throughput and $t$ is measured per-partition throughput (with `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh` on the target hardware and the real record size).
The slowest consumer usually dominates: a consumer that writes each record to a database may manage a few MB/s per partition.
Choose headroom for the growth you expect before you would accept repartitioning, because adding partitions remaps keys ([Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md)).

### The signals that matter

| Metric (JMX name abbreviated) | Healthy value (Kafka 4.4 docs) | What a bad value means | First action |
| :--- | :--- | :--- | :--- |
| `ReplicaManager UnderReplicatedPartitions` | 0 | a follower is behind or down: disk, network or GC trouble on some broker | find the common broker among affected partitions |
| `ReplicaManager UnderMinIsrPartitionCount` | 0 | `acks=all` producers to these partitions are failing with `NotEnoughReplicas` | restore the missing brokers; do not lower `min.insync.replicas` |
| `KafkaController OfflinePartitionsCount` | 0 | partitions with no leader: unavailable for reads and writes | outage; recover the replicas holding the data |
| `KafkaController ActiveControllerCount` | exactly one node reports 1 | no controller or split brain in the controller quorum | check KRaft quorum health |
| `ReplicaManager IsrShrinksPerSec` and `IsrExpandsPerSec` | 0 outside broker restarts | flapping followers, often `replica.lag.time.max.ms` (30 s) exceeded under load | look for slow disks and long GC pauses |
| `KafkaRequestHandlerPool RequestHandlerAvgIdlePercent` | above 0.3 | I/O threads saturated | add brokers or `num.io.threads` (default 8); check for small requests |
| `SocketServer NetworkProcessorAvgIdlePercent` | above 0.3 | network threads saturated | add brokers or `num.network.threads` (default 3) |
| `RequestMetrics TotalTimeMs` for Produce, FetchConsumer, FetchFollower | stable p99 | latency, split into queue, local, remote and response-send time | the largest component names the bottleneck |
| Consumer `records-lag-max`, or time lag from an external lag monitor | within the pipeline SLA | consumers cannot keep up | see the catch-up formula in the clients note |

The decomposition of `TotalTimeMs` is the most useful latency tool: high remote time on produce means slow followers (the `acks=all` wait), high local time means slow disk, and high queue time means saturated threads.

### Tiered storage

Tiered storage (KIP-405) keeps recent segments on broker disks and moves closed segments to a remote store such as S3 or HDFS.
It was early access from Kafka 3.6 and became production ready in Kafka 3.9.
It is enabled per broker with `remote.log.storage.system.enable=true` plus a `RemoteStorageManager` plugin (Kafka ships no production implementation, so you deploy one), and per topic with `remote.storage.enable=true`, where `local.retention.ms` or `local.retention.bytes` bound the local tier and `retention.ms` bounds the total.

What it changes:

- Broker disk is sized for hours of data instead of the whole retention period, so clusters size for network rather than storage.
- Long retention becomes cheap enough for Kappa-style replays ([Streaming Fundamentals](01-Streaming-Fundamentals.md)).
- Adding or replacing a broker copies only the local tier, so rebalancing and recovery are faster.
- Reads of old data come from object storage: higher latency for backfills, but no page-cache pollution of the brokers serving the tail.

Limitations in the Kafka 4.4 documentation: no support for compacted topics, tiering must be disabled on every topic before disabling it on the broker, and admin actions need clients from 3.0 onwards.
Kafka 4.3.2 fixed a tiered-storage bug in which size-based retention could delete data still within retention after a leader election (KAFKA-20732), a reminder to run current patch releases.

### Quotas and multi-tenancy

A shared cluster without quotas is one runaway backfill away from an outage.
Kafka has client quotas per user principal, per client id or both:

- `producer_byte_rate` and `consumer_byte_rate` limit bytes per second.
- `request_percentage` limits the share of request-handler and network thread time, where 100 means one thread.
- Controller mutation quotas limit topic and partition creation rates.

Quotas are enforced per broker, not per cluster: a client limited to 10 MB/s can produce 10 MB/s to each broker that leads its partitions.
When a client exceeds its quota the broker computes a delay, returns the response with a throttle time and mutes the channel for that long, so throttled clients slow down instead of failing.

```bash
# Kafka 4.4 documentation example: quota for user1, any client id
bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter \
  --add-config 'producer_byte_rate=1024,consumer_byte_rate=2048,request_percentage=200' \
  --entity-type users --entity-name user1
```

### Rack awareness

- **Replica placement.**
  With `broker.rack` set on every broker, Kafka spreads a partition's replicas over `min(#racks, replication factor)` racks, so losing a rack or availability zone loses at most one replica.
  Give each rack the same number of brokers; the docs note that racks with fewer brokers receive more replicas.
- **Follower fetching (KIP-392).**
  Set the broker's `replica.selector.class` to `org.apache.kafka.common.replica.RackAwareReplicaSelector` and the consumer's `client.rack`, and consumers read from a replica in their own zone instead of the leader, which removes cross-zone data transfer charges in clouds at the cost of slightly older data (followers trail the leader).
- **Rack-aware partitioners and assignors.**
  Producers can prefer same-rack leaders (`partitioner.rack.aware`) and the built-in consumer assignors take `client.rack` into account when brokers declare racks.

### Durability settings that interact

For data you cannot lose: replication factor 3, `min.insync.replicas=2`, `acks=all` (the producer default), and `unclean.leader.election.enable=false` (the default).
That survives one broker failure with writes available and two failures without data loss (writes stop instead).
Kafka 4.0 introduced Eligible Leader Replicas (KIP-966 part 1), enabled by default on new clusters from 4.1: the controller tracks replicas outside the ISR that are still safe to elect, which reduces the cases where the only choices are unavailability or an unclean election.
With ELR enabled, `min.insync.replicas` must be managed at the cluster level, not per broker.

### MirrorMaker 2 and disaster recovery

MirrorMaker 2 (KIP-382) is a set of Kafka Connect source connectors; the original MirrorMaker 1 was removed in Kafka 4.0.

| Connector | Replicates | Notes |
| :--- | :--- | :--- |
| `MirrorSourceConnector` | records, topic configurations and ACLs | remote topics are renamed `source.topic` by the default `DefaultReplicationPolicy`, preventing loops in active-active setups |
| `MirrorCheckpointConnector` | consumer group offsets, translated to target offsets | `emit.checkpoints.enabled` (true, every 60 s); `sync.group.offsets.enabled` (false by default) writes translated offsets into the target's `__consumer_offsets` when the group is not active there |
| `MirrorHeartbeatConnector` | heartbeats | lets you measure replication latency and discover topology |

Offsets differ between clusters because the target topic is a different log, so consumers cannot reuse source offsets after a failover; offset translation (from offset syncs emitted at most every `offset.lag.max` records, 100 by default) is what lets a group resume near where it stopped, with a small window of duplicates.
Exactly-once replication for dedicated MirrorMaker clusters is supported since Kafka 3.5 via `exactly.once.source.support`.

Disaster recovery choices:

| Pattern | Replication | RPO | RTO | Cost |
| :--- | :--- | :--- | :--- | :--- |
| Backups of topics to object storage only | periodic | hours | hours | lowest |
| Active-passive with MirrorMaker 2 | asynchronous | seconds to minutes (replication lag) | minutes, if failover is scripted | a second cluster idling |
| Active-active with MirrorMaker 2 | asynchronous both ways | seconds to minutes | near zero for producers | conflict handling: same key written in two regions |
| Stretched cluster across zones in one region | synchronous (`acks=all` with replicas in each zone) | zero for a zone loss | automatic | cross-zone latency on every write |

A stretched cluster across availability zones covers zone failures with zero RPO; MirrorMaker 2 is for region failures and accepts asynchronous lag.
Whatever the pattern, rehearse it: a failover runbook that has never run is a guess.

## Worked examples

### Example 1: sizing a cluster with and without tiered storage

Assumptions, stated so they can be challenged: 200 MB/s peak compressed ingress, three consumer groups reading the tail, replication factor 3, 7 days of retention, measured 10 MB/s per partition for producers and 20 MB/s for the slowest consumer, 10 Gbit/s NICs kept at most half used, 8 TB of disk per broker filled to at most 70%, and 2x growth headroom.

```python
partitions = ceil(growth * max(ingress / per_partition_produce, ingress / per_partition_consume))
in_total = ingress * rf
out_total = ingress * (rf - 1) + ingress * fanout
brokers_net = ceil(max(in_total, out_total) / (nic * nic_utilisation))
storage_full = ingress * 86_400 / 1e6 * retention_days * rf          # TB
storage_local = ingress * 3600 * local_retention_hours / 1e6 * rf   # TB, tiered
```

```text
partitions = ceil(2 x max(200/10, 200/20)) = 40
cluster inbound = 200 x 3 = 600 MB/s; outbound = 200 x 2 + 200 x 3 = 1000 MB/s
brokers for network = ceil(1000 / (1250 x 0.5)) = 2
data per day = 17.28 TB; local storage, 7 days x RF 3 = 362.9 TB -> brokers for disk = 65
with tiered storage: local 12 h x RF 3 = 25.9 TB -> brokers for disk = 5; remote tier = 121.0 TB (one copy)
answer without tiering: max(2, 65, 3) = 65 brokers; with tiering: 5 brokers
```

Without tiering the cluster is disk bound by a factor of 30 over the network need, so most of the 65 brokers exist only to hold old segments.
With 12 hours of local retention the requirement collapses to 5 brokers, and the 121 TB of history sits once in object storage instead of three times on broker disks.
The remaining design checks are partitions per broker (40 partitions x RF 3 over 5 brokers is 24 replicas each, trivially small) and whether backfill readers can tolerate object-storage latency.

### Example 2: reading an incident from metrics

Symptoms at 14:02: producer p99 latency rises from 15 ms to 900 ms; `UnderReplicatedPartitions` rises to 140 on a 6-broker cluster; consumer lag is normal.

1. Producer latency with `acks=all` means waiting for followers; break `TotalTimeMs` for Produce into components: remote time is 870 ms, so the leader is waiting on replication, not on its own disk.
2. The 140 under-replicated partitions all have broker 4 as a follower; broker 4's `IsrShrinksPerSec` spiked and its disk await time is high.
3. Broker 4 has a degraded disk; followers on it fall out of the ISR after `replica.lag.time.max.ms`, and until they drop out, leaders wait for them.
4. Mitigation: move leadership away from broker 4 and replace the disk or the broker; the remaining replicas keep `min.insync.replicas=2`, so no writes are refused.
5. Follow-up: alert on `UnderReplicatedPartitions` grouped by broker, which points at the failing broker in one step.

### Example 3: an active-passive MirrorMaker 2 setup

```properties
# connect-mirror-maker.properties, illustrative for Kafka 4.x
clusters = primary, dr
primary.bootstrap.servers = primary-1:9092,primary-2:9092
dr.bootstrap.servers = dr-1:9092,dr-2:9092

primary->dr.enabled = true
primary->dr.topics = orders.*, payments.*
primary->dr.groups = .*
primary->dr.emit.checkpoints.enabled = true
primary->dr.sync.group.offsets.enabled = true
dr->primary.enabled = false

replication.factor = 3
dr.exactly.once.source.support = enabled
```

Failover procedure: stop producers in the primary region (or accept that they are gone), wait for MirrorMaker lag to drain if the primary is reachable, point consumers at `dr` where `primary.orders` holds the replicated data and their offsets were synced, then point producers at `dr`.
RPO is the replication lag at the moment of failure; measure it continuously from the heartbeat and replication-latency metrics, not during the incident.

## Pitfalls

- Sizing partitions from producer throughput only, then discovering the database-writing consumer needs three times as many.
- Over-partitioning "for the future": each replica costs files, replication work and recovery time.
- Treating replication factor 3 with `min.insync.replicas=1` as durable; one acknowledged replica can be lost.
- Lowering `min.insync.replicas` during an incident to make producers succeed, which turns an availability problem into data loss risk.
- Enabling tiered storage on compacted topics, which it does not support.
- Setting a client quota and expecting it to be cluster-wide; it applies per broker.
- Deploying racks with uneven broker counts, which concentrates replicas on the smaller rack.
- Failing over to a MirrorMaker 2 replica without translated offsets, so consumers restart at `latest` and skip data or at `earliest` and replay everything.
- Running a stretched cluster across regions, paying cross-region latency on every `acks=all` write.

## Interview questions

> [!question]- stream-kops-binding-constraint | A topic takes 200 MB/s with RF 3 and three consumer groups. How much traffic leaves the brokers, and why does that matter?
> 1,000 MB/s: 400 MB/s of follower replication plus 600 MB/s of consumer reads.
> Replication and fan-out multiply ingress, so network, not producer throughput, often decides the broker count.

> [!question]- stream-kops-tiered-effect | How does tiered storage change cluster sizing?
> Broker disks hold only the local retention window, so a disk-bound cluster becomes network-bound and needs far fewer brokers.
> Old data lives once in object storage, at the cost of higher latency for backfill reads.

> [!question]- stream-kops-urp-vs-minisr | What is the difference between UnderReplicatedPartitions and UnderMinIsrPartitionCount?
> Under-replicated means some replica is out of the ISR, but writes may still succeed.
> Under min ISR means the ISR is smaller than `min.insync.replicas`, so `acks=all` writes to those partitions fail.

> [!question]- stream-kops-totaltime | Producer p99 latency jumps. How do you use TotalTimeMs to find the cause?
> Split it into queue, local, remote and response-send time.
> High remote time points at slow followers, high local time at the leader's disk, and high queue time at saturated request threads.

> [!question]- stream-kops-quota-scope | A tenant's producer quota is 10 MB/s, yet they write 60 MB/s to the cluster. Is the quota broken?
> Probably not: byte-rate quotas are enforced per broker.
> A client writing to leaders on six brokers can reach six times the quota cluster-wide.

> [!question]- stream-kops-follower-fetch | Why enable follower fetching in a cloud deployment, and what is the trade-off?
> Consumers read from a replica in their own availability zone, avoiding cross-zone transfer charges and latency.
> Followers trail the leader slightly, so consumers see data a little later.

> [!question]- stream-kops-mm2-offsets | Why can consumers not reuse their offsets after failing over to a MirrorMaker 2 replica?
> The replica topic is a different log with different offsets.
> MirrorMaker 2's checkpoint connector translates committed offsets, and with group offset sync the target cluster already holds a nearby position, leaving a small duplicate window.

> [!question]- stream-kops-durability | Which settings give "no acknowledged write is lost if one broker fails"?
> Replication factor 3, `min.insync.replicas=2`, producer `acks=all` and unclean leader election disabled.
> Every acknowledged write is on at least two replicas, and only in-sync replicas can become leader.

> [!question]- stream-kops-dr-choice | When is a stretched multi-zone cluster better than MirrorMaker 2 for disaster recovery?
> For zone failures within one region, where synchronous replication across zones gives zero RPO with tolerable latency.
> For region failures, asynchronous MirrorMaker 2 replication is needed because synchronous cross-region writes are too slow.

## Further reading

- Apache Kafka documentation, [Operations](https://kafka.apache.org/44/operations/basic-kafka-operations/), [Monitoring](https://kafka.apache.org/44/operations/monitoring/) and [Tiered Storage](https://kafka.apache.org/44/operations/tiered-storage/).
- Apache Kafka documentation, [Geo-Replication with MirrorMaker 2](https://kafka.apache.org/44/operations/geo-replication-cross-cluster-data-mirroring/).
- Apache Kafka, KIP-405 "Kafka Tiered Storage", KIP-392 "Allow consumers to fetch from closest replica" and KIP-966 "Eligible Leader Replicas".
- Gwen Shapira et al., *Kafka: The Definitive Guide*, 2nd edition, chapters 10 to 13 (cross-cluster mirroring, administration and monitoring).
- [Back-of-the-Envelope Estimation](../17-System-Design/02-Back-of-the-Envelope-Estimation.md) and [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md) for the arithmetic habits behind Example 1.

## Related in the library

- [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - rebalance storms, under-replicated partitions, page-cache pollution and the ISR latency and retention formulas.
- [AWS Messaging and Streaming: SQS, SNS, EventBridge and MSK](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_13_Messaging_and_Streaming_SQS_SNS_EventBridge_and_MSK.md) - MSK capacity sizing and enabling tiered storage on a managed cluster.
