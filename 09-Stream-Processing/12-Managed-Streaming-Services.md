---
type: concept
track: [streaming, platform, pipelines]
tier: core
status: solid
prereqs: [kafka-producers-and-consumers]
est_hours: 1.5
aliases: [Kinesis, Pub/Sub, Event Hubs, Pulsar, Redpanda, Amazon MSK, Streaming backbone, Diskless Kafka]
sources: [Amazon Kinesis Data Streams Developer Guide - Quotas and limits https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html, Amazon Kinesis Data Streams Developer Guide - Capacity modes https://docs.aws.amazon.com/streams/latest/dev/how-do-i-size-a-stream.html, Amazon Kinesis Data Streams Developer Guide - Enhanced fan-out https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html, Amazon MSK Developer Guide - Express brokers https://docs.aws.amazon.com/msk/latest/developerguide/msk-broker-types-express.html, Google Cloud Pub/Sub - Quotas and limits https://cloud.google.com/pubsub/quotas, Google Cloud Pub/Sub - Exactly-once delivery https://cloud.google.com/pubsub/docs/exactly-once-delivery, Azure Event Hubs - Compare tiers https://learn.microsoft.com/en-us/azure/event-hubs/compare-tiers, Azure Event Hubs - Scalability https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-scalability, Azure Event Hubs - Event Hubs for Apache Kafka https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview, Apache Pulsar documentation - Messaging concepts and Scalable topics https://pulsar.apache.org/docs/concepts-scalable-topics, Apache Pulsar downloads page (5.0 LTS on 2026-10-05) https://pulsar.apache.org/download/, Redpanda documentation - Architecture and Cloud Topics https://docs.redpanda.com/current/get-started/architecture/, WarpStream documentation - Architecture https://docs.warpstream.com/warpstream/overview/architecture, Apache Kafka KIP-1150 Diskless Topics (accepted), All documentation checked 2026-12-06, Arithmetic executed with uv]
---

# Managed Streaming Services

Every cloud offers a streaming backbone, and there are several Kafka-compatible alternatives to running Apache Kafka yourself.
They differ less in what they store (an ordered, retained, partitioned log of events) than in how capacity is bought, how ordering and parallelism are expressed, what protocol clients speak, and who operates what.
TDE's cloud chapters cover Kinesis shards and capacity modes, Pub/Sub ordering keys and Dataflow, and MSK versus Google Managed Service for Apache Kafka sizing in depth ([AWS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_13_Messaging_and_Streaming_SQS_SNS_EventBridge_and_MSK.md), [GCP](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_14_Messaging_and_Streaming_Cloud_Pub_Sub_and_Dataflow.md), [AWS vs GCP translation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_04_AWS_vs_GCP_Translation/Chapter_05_Messaging_Streaming_and_Analytics_Translation.md)); this note recaps those briefly and spends its words on Azure Event Hubs, Apache Pulsar, Redpanda, the object-storage-native ("diskless") designs, and a decision framework for choosing a backbone.

## TL;DR

- Kinesis Data Streams buys capacity in shards (1 MB/s or 1,000 records/s in, 2 MB/s out each) or on demand; Pub/Sub has no partitions to manage and orders only within an ordering key; Event Hubs buys throughput units, processing units or capacity units and exposes partitions plus a Kafka endpoint.
- Ordering is always scoped: per shard, per partition or per ordering key; the unit that carries ordering also caps per-key throughput (Pub/Sub publishes at most 1 MB/s per ordering key).
- Kafka-compatible services (MSK, Confluent Cloud, Event Hubs' Kafka endpoint, Redpanda, WarpStream) let you keep Kafka clients, Connect and stream processors, but compatibility varies feature by feature: transactions, compaction, compression and Kafka Streams are where gaps appear.
- Pulsar separates stateless brokers from BookKeeper storage and offers queue and stream semantics through subscription types; Pulsar 5.0 LTS (October 2026) adds scalable topics that split and merge key ranges automatically.
- Object-storage-native designs (WarpStream, Redpanda Cloud Topics, Kafka's accepted KIP-1150 diskless topics) trade produce latency for much lower storage and cross-zone network cost.
- Choose by ecosystem first (which cloud, which processors and connectors), then by ordering and replay needs, then by operational model and cost shape.

## Learning objectives

- Compare Amazon Kinesis, Google Pub/Sub, Azure Event Hubs, Apache Pulsar and Redpanda, alongside managed Kafka.
- Explain shards, partitions, ordering keys and the ordering guarantee each provides.
- Compare cost and operational models by their pricing dimensions and capacity units.
- Choose a streaming backbone for a scenario and justify it.

## Core concepts

### The common model and where services differ

All of these systems store an append-only, retained log, split into units that are ordered internally and processed in parallel externally, with consumers tracking their own position.
They differ along five axes:

| Axis | Question to ask |
| :--- | :--- |
| Unit of order and parallelism | Shard, partition, ordering key or key range, and can it change without breaking order? |
| Capacity model | Do you provision units (shards, TUs, brokers) or pay per byte with automatic scaling? |
| Protocol | Native API, Kafka protocol, or both, and which Kafka features work? |
| Consumption model | Offset-based replay per consumer group, or per-message acknowledgement with redelivery? |
| Retention and replay | How long can data be retained, and can a new consumer start from the beginning? |

### Amazon Kinesis Data Streams (recap)

- A provisioned shard supports up to 1 MB/s or 1,000 records/s of writes and up to 2 MB/s of reads, shared among consumers polling with `GetRecords`; enhanced fan-out gives each registered consumer a dedicated 2 MB/s per shard over a push API.
- The partition key is hashed to a shard, and ordering holds per shard.
- Three capacity modes exist as of December 2026: provisioned (you choose shard counts), On-demand Standard (automatic scaling, pay per GB written and read) and On-demand Advantage (an account-level mode with capacity warming and, per AWS, at least 60% lower ingest, retrieval and extended-retention rates than On-demand Standard).
- Records can be up to 10 MiB; retention is 24 hours minimum and up to 365 days.
- The TDE AWS chapter covers shard splitting, the Kinesis Client Library and MSK; Amazon MSK now also offers Express brokers with pay-as-you-go storage that needs no sizing, which AWS describes as up to 3x more throughput per broker than standard brokers.

### Google Cloud Pub/Sub (recap)

- There are no partitions to size: topics scale automatically and you pay for data volume.
- Ordering is opt-in per ordering key, with a documented maximum publish throughput of 1 MB/s per ordering key.
- Messages are acknowledged individually and redelivered after the acknowledgement deadline, so consumption is queue-like; replay uses seek to a timestamp or snapshot within retention.
- Subscriptions retain unacknowledged messages for 7 days by default; with topic retention configured, messages can be kept up to 31 days.
- Exactly-once delivery works only for pull subscriptions (including StreamingPull) and only when subscribers connect in the same region; push and export subscriptions do not support it.
- The TDE GCP chapter covers Pub/Sub with Dataflow and Google's managed Kafka service.

### Azure Event Hubs

Event Hubs is Azure's partitioned log, conceptually mapped onto Kafka: a namespace is a cluster, an event hub is a topic, and partitions, consumer groups and offsets mean the same thing.
Capacity is bought per namespace, in units that depend on the tier.

| Limit (Microsoft documentation, December 2026) | Basic | Standard | Premium | Dedicated |
| :--- | :--- | :--- | :--- | :--- |
| Capacity unit | throughput unit (TU) | TU | processing unit (PU) | capacity unit (CU) |
| Maximum units | 40 TUs | 40 TUs | 16 PUs | 10 CUs (more on request) |
| Throughput per unit | in: 1 MB/s or 1,000 events/s; out: 2 MB/s or 4,096 events/s | same as Basic | no fixed per-unit limit | no fixed per-unit limit |
| Partitions per event hub | 32 | 32 | 100 (200 per PU per namespace) | 1,024 |
| Maximum retention | 1 day | 7 days | 90 days | 90 days |
| Consumer groups per event hub | 1 | 20 | 100 | 1,000 |
| Maximum publication size | 256 KB | 1 MB | 1 MB | 20 MB |
| Kafka endpoint | no | yes | yes | yes |
| Capture to storage | no | priced separately | included | included |
| Dynamic partition scale-out | no | no | yes | yes |

Points that matter for data engineers:

- **Throttling is by unit.**
  Exceeding purchased TUs throttles ingress with a `ServiceBusy` error; egress is capped without errors, so slow consumers look like lag rather than failures.
- **Kafka compatibility is partial and tier-dependent.**
  The Kafka endpoint supports clients from Kafka 1.0 on Standard and above, but Microsoft documents Kafka transactions and Kafka Streams as public preview in Premium and Dedicated only, and Kafka client-side compression as supported only in Premium and Dedicated.
  Test every feature your pipeline relies on (idempotence, transactions, compaction, compression) against the specific tier.
- **Capture** writes events to Azure Blob Storage or Data Lake Storage without a consumer application, a built-in landing path for the lakehouse.
- **Partition counts are fixed** in Basic and Standard, so per-key ordering survives only if you size partitions up front, as with Kafka.

### Apache Pulsar

```mermaid
flowchart LR
    P[Producers] --> B1[Broker: stateless, serves topics]
    P --> B2[Broker]
    B1 --> BK[(BookKeeper bookies: segment storage, quorum writes)]
    B2 --> BK
    BK --> TS[(Tiered storage: S3 or GCS for old segments)]
    B1 --> C[Consumers via subscriptions]
    B2 --> C
    MD[(Metadata store: ZooKeeper or Oxia)] -.- B1
    MD -.- B2
```

- **Compute and storage are separate.**
  Brokers hold no durable data; topic data lives in BookKeeper ledgers spread across storage nodes (bookies), so brokers can be added or replaced without moving data, and a topic's history is not bound to one machine.
  The cost is two clustered systems to operate (plus a metadata store) instead of one.
- **Subscription types give queue or stream semantics on the same topic.**
  `Exclusive` (the default) allows one consumer; `Failover` has one active consumer per partition with standbys; `Shared` spreads messages across consumers with individual acknowledgements (a work queue); `Key_Shared` spreads keys across consumers while keeping per-key order.
  Kafka needed share groups (KIP-932, production ready in Kafka 4.2) to offer comparable queue semantics ([Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md)).
- **Multi-tenancy and geo-replication are built in**, with tenants and namespaces as first-class objects.
- **Pulsar 5.0 LTS** (released 5 October 2026) introduces scalable topics, which are divided into key-range segments that the broker splits under load and merges when load drops, preserving per-key order for ordered consumers without a fixed partition count; it also promotes Oxia to the recommended metadata store, and 4.x clusters can upgrade while keeping existing topics.
- The Kafka ecosystem is larger: Kafka Connect, Kafka Streams and most stream processors treat Kafka as the default, so choosing Pulsar means checking connector and processor support first.

### Redpanda

- **Kafka API, different implementation.**
  Redpanda is a Kafka-protocol-compatible broker written in C++ on the Seastar framework with a thread-per-core model (threads pinned to cores, message passing instead of locks), and it replicates each partition with its own Raft group instead of Kafka's ISR protocol, with no separate metadata service to run.
- **Operational appeal.**
  A single binary with no JVM, plus tiered storage, makes it attractive for edge deployments, small teams and latency-sensitive workloads; performance claims should be measured on your own workload rather than taken from vendor benchmarks.
- **Licensing.**
  The core is source-available under the Business Source License 1.1, whose additional use grant excludes offering it as a commercial streaming or queuing service; enterprise features need a license.
- **Versions.**
  Releases are numbered by year (v26.2.2 was the newest tag in August 2026).
- **Cloud Topics** store data in object storage and acknowledge a produce only after the upload, which raises produce and end-to-end latency in exchange for lower cost, and require an Enterprise license.

### Object-storage-native ("diskless") Kafka

The largest costs of running Kafka in a cloud are often replicated block storage and cross-availability-zone replication traffic, not compute.
A newer family writes the log directly to object storage:

- **WarpStream** replaces brokers with stateless agents that speak the Kafka protocol and keep data only in your object storage bucket, with a separate metadata service.
- **Redpanda Cloud Topics** use the same idea inside a Redpanda cluster.
- **KIP-1150 (Diskless Topics)** has been accepted for Apache Kafka; check the release notes of your Kafka version before assuming it is available.
- **Kafka tiered storage** is the conservative middle ground: recent data on broker disks, older data in object storage ([Kafka Operations and Tuning](06-Kafka-Operations-and-Tuning.md)).

The trade-off is latency: acknowledging only after an object-store upload adds batching delay and the object store's write latency to every produce, which is acceptable for analytics pipelines and wrong for request-path messaging.

### Comparison

| | Amazon Kinesis | Google Pub/Sub | Azure Event Hubs | Managed Kafka (MSK, Confluent Cloud) | Apache Pulsar | Redpanda |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Unit of order | shard | ordering key | partition | partition | partition, or key range in scalable topics | partition |
| Capacity model | shards, or on-demand per GB | per GB, automatic | TUs, PUs or CUs | brokers, or serverless or Express options | brokers plus bookies, or a vendor service | brokers, or vendor cloud |
| Consumption | offset per consumer application | per-message ack, redelivery | offset per consumer group | offset per group; share groups for queues | subscriptions: exclusive, failover, shared, key-shared | Kafka semantics |
| Maximum retention | 365 days | 31 days (topic retention) | 90 days (Premium and Dedicated) | unlimited with tiered storage | unlimited with tiered storage | unlimited with tiered storage |
| Kafka protocol | no | no (separate managed Kafka service exists) | yes, Standard and above, partial features | native | via protocol handlers or vendor services | native compatible |
| Ecosystem fit | AWS services, Lambda, Firehose, Flink on AWS | Dataflow, BigQuery subscriptions | Azure Functions, Stream Analytics, Capture | everything Kafka | Pulsar Functions and IO, Flink | everything Kafka |

## Worked examples

### Example 1: capacity units for one workload

Workload: 50 MB/s of ingress at 40,000 records/s, read in full by three independent consumer applications.
Limits are the documented per-unit figures above; prices are deliberately left out, because they vary by region and change often.

```python
write_shards = max(ceil(50 / 1), ceil(40_000 / 1000))
shared_read_shards = ceil(50 * 3 / 2)
tu_in = max(ceil(50 / 1), ceil(40_000 / 1000))
tu_out = max(ceil(50 * 3 / 2), ceil(40_000 * 3 / 4096))
```

```text
Kinesis write shards = max(ceil(50/1), ceil(40000/1000)) = 50
Kinesis shards if 3 consumers share GetRecords reads = ceil(50 x 3 / 2) = 75
Kinesis shards with enhanced fan-out = 50 (each consumer gets 2 MB/s per shard)
Event Hubs TUs: ingress 50, egress max(ceil(150/2), ceil(120000/4096)) = 75 -> 75 TUs; Standard maximum is 40 -> needs Premium or Dedicated
```

- On Kinesis, read fan-out, not writes, sets the shard count unless consumers use enhanced fan-out, which has its own per-consumer charge; on-demand mode removes the sizing but bills per GB written and read, so three readers triple the read bill.
- On Event Hubs, the workload exceeds the Standard tier's 40-TU ceiling on both ingress and egress, so it belongs on Premium or Dedicated, where capacity is bought as processing or capacity units without a fixed per-unit throughput.
- On Pub/Sub there are no units to size; cost scales with bytes published and delivered to each subscription, so three subscriptions again roughly triple delivery volume.
- The general lesson: fan-out is a first-class cost driver on every service.

### Example 2: choosing a backbone

| Scenario | Choice | Reasoning |
| :--- | :--- | :--- |
| AWS-native company, CDC from Aurora into an Iceberg lakehouse with Flink, Debezium already in use | Amazon MSK (Express brokers) | Debezium runs on Kafka Connect, Flink's Kafka connector gives exactly-once sinks, and Express brokers remove storage sizing; Kinesis would mean replacing the connector ecosystem |
| GCP analytics team ingesting app events into BigQuery with a few transformations | Pub/Sub with a BigQuery subscription, or Dataflow | No partitions to size, direct BigQuery delivery; ordering is not needed for analytics events |
| Azure enterprise with existing Kafka clients and Azure Functions consumers, 7-day replay | Event Hubs Standard or Premium with the Kafka endpoint | Keeps Kafka clients; Capture lands raw data in ADLS; verify transactions and compression on the chosen tier |
| Multi-tenant SaaS needing both ordered streams and work queues, geo-replication across regions | Apache Pulsar (self-managed or vendor) | Subscription types cover queues and ordered streams on one system; tenants and geo-replication are built in |
| Edge sites with small hardware and Kafka-based tooling | Redpanda | Single binary, no JVM, Kafka API; check the BSL terms against how you deploy it |
| High-volume telemetry where seconds of latency are fine and storage dominates cost | Object-storage-native Kafka (WarpStream or similar) or Kafka with tiered storage | Removes replicated disks and most cross-zone traffic; produce latency rises |

The decision framework behind the table:

1. **Ecosystem.** Which cloud and which processors, connectors and sinks must it work with? This usually narrows the field to one or two options.
2. **Semantics.** Is per-key ordering required, how many keys, and how hot is the hottest? Is replay from the beginning required, and for how long? Are queue semantics needed?
3. **Operating model.** Who is on call? Serverless and on-demand options trade unit cost for zero sizing.
4. **Cost shape.** Price ingress, fan-out, retention and cross-zone traffic for your workload, not a vendor's benchmark.
5. **Exit cost.** Kafka-protocol services keep the option to move; proprietary APIs make migration a rewrite of producers and consumers.

## Pitfalls

- Choosing by headline throughput and discovering that consumer fan-out, not ingress, drives shard, TU or delivery costs.
- Assuming "Kafka compatible" means every Kafka feature works; transactions, compaction, compression and Kafka Streams are tier- and vendor-dependent.
- Using a single Pub/Sub ordering key for a whole stream and hitting the 1 MB/s per-key limit.
- Relying on Pub/Sub exactly-once delivery with push subscriptions or subscribers in another region, where it does not apply.
- Sizing Event Hubs Standard partitions too low; the count cannot be scaled out later on that tier, so per-key ordering forces a new event hub.
- Running Pulsar without the operational capacity for brokers, bookies and a metadata store.
- Putting a latency-sensitive request path on object-storage-native Kafka.
- Treating vendor benchmark numbers as capacity plans instead of measuring with your record sizes and consumer counts.

## Interview questions

> [!question]- stream-managed-ordering-scope | How is ordering scoped in Kinesis, Pub/Sub, Event Hubs and Kafka?
> Per shard in Kinesis, per ordering key in Pub/Sub, and per partition in Event Hubs and Kafka.
> No service orders a whole topic; choose the key so the entity that needs order maps to one unit.

> [!question]- stream-managed-fanout-cost | Why can three consumers triple the cost of a Kinesis or Pub/Sub stream?
> Reads are a billed or provisioned dimension: Kinesis shards share 2 MB/s of reads unless consumers pay for enhanced fan-out, and Pub/Sub bills delivery per subscription.
> Fan-out, not ingress, often sets capacity and cost.

> [!question]- stream-managed-eventhubs-kafka | What do you verify before moving Kafka clients to the Event Hubs Kafka endpoint?
> The tier and every Kafka feature you rely on.
> Microsoft documents Kafka transactions and Kafka Streams as preview and client compression as supported only in Premium and Dedicated, and Basic has no Kafka endpoint at all.

> [!question]- stream-managed-pulsar-arch | What is architecturally different about Pulsar compared with Kafka?
> Pulsar separates stateless brokers from BookKeeper storage, so brokers scale and fail over without moving data.
> It also offers queue and stream semantics through subscription types, at the cost of operating more components.

> [!question]- stream-managed-pubsub-eod | What are the limits of Pub/Sub exactly-once delivery?
> It applies only to pull subscriptions, including StreamingPull, and only when subscribers connect in the same region.
> Push and export subscriptions, or subscribers spread across regions, can still see duplicates.

> [!question]- stream-managed-diskless | What do object-storage-native Kafka designs trade away, and what do they gain?
> They acknowledge writes only after data reaches object storage, raising produce and end-to-end latency.
> In exchange they remove replicated broker disks and most cross-zone replication traffic, which dominate Kafka's cloud cost.

> [!question]- stream-managed-redpanda | Why might a team choose Redpanda over Apache Kafka, and what should they check?
> A single C++ binary with a thread-per-core design, per-partition Raft and no JVM, while keeping the Kafka API and tooling.
> Check the Business Source License terms, enterprise-only features, and performance on their own workload.

> [!question]- stream-managed-choice | What is the first question when choosing a streaming backbone?
> Which ecosystem it must fit: the cloud, the connectors and the stream processors that will read and write it.
> Semantics, operating model and cost come next, and Kafka-protocol services keep the option to migrate later.

## Further reading

- AWS documentation, [Kinesis Data Streams quotas and limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html) and [capacity modes](https://docs.aws.amazon.com/streams/latest/dev/how-do-i-size-a-stream.html).
- Google Cloud documentation, [Pub/Sub quotas and limits](https://cloud.google.com/pubsub/quotas) and [exactly-once delivery](https://cloud.google.com/pubsub/docs/exactly-once-delivery).
- Microsoft documentation, [Event Hubs tiers](https://learn.microsoft.com/en-us/azure/event-hubs/compare-tiers) and [Event Hubs for Apache Kafka](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview).
- Apache Pulsar documentation, [Messaging concepts](https://pulsar.apache.org/docs/next/concepts-messaging/) and [Scalable topics](https://pulsar.apache.org/docs/concepts-scalable-topics).
- Redpanda documentation, [Architecture](https://docs.redpanda.com/current/get-started/architecture/).
- [AWS Data Services](../12-Cloud-Data-Platforms/01-AWS-Data-Services.md), [Google Cloud Data Services](../12-Cloud-Data-Platforms/02-Google-Cloud-Data-Services.md) and [Azure Data Services](../12-Cloud-Data-Platforms/03-Azure-Data-Services.md) for the surrounding platforms.

## Related in the library

- [AWS Messaging and Streaming: SQS, SNS, EventBridge and MSK](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_13_Messaging_and_Streaming_SQS_SNS_EventBridge_and_MSK.md) - Kinesis shards and capacity modes, MSK sizing and tiered storage.
- [Cloud Pub/Sub and Dataflow](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_14_Messaging_and_Streaming_Cloud_Pub_Sub_and_Dataflow.md) - Pub/Sub ordering keys, delivery semantics and Dataflow streaming.
- [Messaging, Streaming and Analytics: AWS vs GCP Translation](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_04_AWS_vs_GCP_Translation/Chapter_05_Messaging_Streaming_and_Analytics_Translation.md) - service-by-service mapping, including MSK and Google Managed Service for Apache Kafka.
- [The-Data-Scientist archive: AWS notebooks](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/AWS) - optional practice with Kinesis CLI snippets.
