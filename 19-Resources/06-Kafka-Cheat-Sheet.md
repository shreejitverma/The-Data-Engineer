---
type: reference
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [kafka-producers-and-consumers]
est_hours: 0.5
aliases: [Kafka CLI cheat sheet, Kafka configuration reference]
sources: [Apache Kafka 4.3.1 - command-line tools run in the official apache/kafka Docker image, Apache Kafka 4.4 configuration reference https://kafka.apache.org/documentation/#configuration, KIP-1030 Change constraints and default values for various configurations, Apache Kafka 4.2.0 release announcement https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/, Apache Kafka 4.3.1 - ProducerConfig ConsumerConfig KafkaConfig and LogConfig defaults read from the release jars, Apache Kafka documentation https://kafka.apache.org/documentation/, Apache Kafka 4.0.0 release announcement https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/]
---

# Kafka Cheat Sheet

## TL;DR

- Every command below was run against a single-node KRaft broker from the official `apache/kafka` image, version 4.3.1, and every default was read from the 4.3.1 release jars.
- All tools take `--bootstrap-server host:port`; the old `--zookeeper` flags are gone because Kafka 4 runs only in KRaft mode.
- In 4.3.1 the console producer's `--property` is deprecated in favour of `--reader-property`, and the console consumer takes `--formatter-property`.
- The latest release is 4.4.0 (October 2026); every default listed here is identical in the 4.4 configuration reference.
- The durable baseline is replication factor 3, `min.insync.replicas=2`, producer `acks=all` (the default) and idempotence on (the default).
- For concepts and interview reasoning, see [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md), [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md) and [Streaming and Kafka Interview Questions](../18-Interview-Prep/06-Streaming-and-Kafka-Interview-Questions.md).

## Topics

```sh
B="--bootstrap-server localhost:9092"
kafka-topics.sh $B --create --topic orders --partitions 3 --replication-factor 1 --config retention.ms=604800000
kafka-topics.sh $B --create --topic customers --partitions 3 --replication-factor 1 --config cleanup.policy=compact
kafka-topics.sh $B --list
kafka-topics.sh $B --describe --topic orders
kafka-topics.sh $B --alter --topic orders --partitions 6      # partitions can only grow; keys remap
kafka-topics.sh $B --delete --topic orders
```

`--describe` output on 4.3.1 also shows eligible leader replicas (`Elr`):

```text
Topic: orders	TopicId: DA5um2eUSUun6PssPBPwJg	PartitionCount: 3	ReplicationFactor: 1	Configs: min.insync.replicas=1,segment.bytes=1073741824,retention.ms=604800000
	Topic: orders	Partition: 0	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr: 
```

## Configs

```sh
kafka-configs.sh $B --entity-type topics --entity-name orders --alter --add-config retention.ms=86400000,max.message.bytes=2097152
kafka-configs.sh $B --entity-type topics --entity-name orders --describe
kafka-configs.sh $B --entity-type topics --entity-name orders --alter --delete-config max.message.bytes
kafka-configs.sh $B --entity-type brokers --entity-name 1 --describe --all   # every broker setting in effect
```

## Producing and consuming

```sh
printf 'k1:v1\nk2:v2\nk1:v3\n' | kafka-console-producer.sh $B --topic orders \
  --reader-property parse.key=true --reader-property key.separator=:

kafka-console-consumer.sh $B --topic orders --from-beginning --group g2 \
  --formatter-property print.key=true --formatter-property print.partition=true \
  --formatter-property print.offset=true --max-messages 3
```

```text
Partition:3	Offset:0	k2	v2
Partition:5	Offset:0	k1	v1
Partition:5	Offset:1	k1	v3
```

| Task | Command |
| :--- | :--- |
| Latest offset per partition | `kafka-get-offsets.sh $B --topic orders` (prints `orders:5:2`) |
| Earliest offset per partition | `kafka-get-offsets.sh $B --topic orders --time -2` |
| Delete records before an offset | `kafka-delete-records.sh $B --offset-json-file offsets.json` |
| Load test a producer | `kafka-producer-perf-test.sh --bootstrap-server localhost:9092 --topic t --num-records 1000000 --record-size 1024 --throughput -1` |
| Inspect a segment file | `kafka-dump-log.sh --files <segment>.log --print-data-log` |

## Consumer groups

```sh
kafka-consumer-groups.sh $B --list
kafka-consumer-groups.sh $B --describe --group g2            # lag per partition
kafka-consumer-groups.sh $B --describe --group g2 --members  # who owns what
kafka-groups.sh $B --list                                    # group type: Classic, Consumer, Share, Streams
kafka-consumer-groups.sh $B --delete --group g1
```

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
g2              orders          3          1               1               0               -               -               -
g2              orders          5          2               2               0               -               -               -
```

Resetting offsets requires the group to have no active members; always run `--dry-run` before `--execute`:

| Reset to | Flag |
| :--- | :--- |
| Start of the log | `--to-earliest` |
| End of the log | `--to-latest` |
| A specific offset | `--to-offset 42` |
| Relative move | `--shift-by -100` |
| A point in time | `--to-datetime 2026-01-01T00:00:00.000` |
| A duration ago | `--by-duration PT1H` |

```sh
kafka-consumer-groups.sh $B --group g1 --topic orders --reset-offsets --to-earliest --dry-run
kafka-consumer-groups.sh $B --group g1 --topic orders --reset-offsets --to-earliest --execute
```

## KRaft cluster operations

```sh
kafka-storage.sh random-uuid                                   # new cluster id
kafka-storage.sh format --config server.properties --cluster-id <id> --standalone   # single controller
kafka-metadata-quorum.sh $B describe --status                  # leader, epoch, voters, follower lag
kafka-features.sh $B describe                                  # metadata.version and feature levels
kafka-broker-api-versions.sh $B
kafka-log-dirs.sh $B --describe --topic-list orders            # partition sizes on disk
```

`kafka-storage.sh format` also accepts `--initial-controllers` for a multi-controller quorum and `--release-version` (minimum `3.3-IV3`, default `4.3-IV0` in 4.3.1).

## Producer configuration (4.3.1 defaults)

| Key | Default | Notes |
| :--- | :--- | :--- |
| `acks` | `all` | Wait for all in-sync replicas. |
| `enable.idempotence` | `true` | Broker drops duplicate retries per partition. |
| `retries` | 2147483647 | Bounded in practice by `delivery.timeout.ms`. |
| `delivery.timeout.ms` | 120000 | Total time for a send including retries. |
| `request.timeout.ms` | 30000 | Per-request timeout. |
| `max.in.flight.requests.per.connection` | 5 | At most 5 keeps ordering with idempotence. |
| `linger.ms` | 5 | Wait to fill batches. |
| `batch.size` | 16384 | Bytes per partition batch. |
| `compression.type` | `none` | Common choices: `lz4`, `zstd`. |
| `buffer.memory` | 33554432 | Bytes buffered before `send` blocks. |
| `max.request.size` | 1048576 | Largest request; pair with topic `max.message.bytes`. |
| `transactional.id` | null | Set to enable transactions and fencing. |
| `transaction.timeout.ms` | 60000 | Coordinator aborts transactions open longer than this. |
| `partitioner.ignore.keys` | `false` | When true, keyed records are spread like unkeyed ones. |

## Consumer configuration (4.3.1 defaults)

| Key | Default | Notes |
| :--- | :--- | :--- |
| `group.protocol` | `classic` | `consumer` enables the KIP-848 protocol. |
| `enable.auto.commit` | `true` | Disable and commit after processing for at-least-once. |
| `auto.commit.interval.ms` | 5000 | Auto-commit period. |
| `auto.offset.reset` | `latest` | Where a group with no committed offset starts. |
| `isolation.level` | `read_uncommitted` | Use `read_committed` with transactional producers. |
| `max.poll.records` | 500 | Records per `poll`. |
| `max.poll.interval.ms` | 300000 | Maximum gap between polls before leaving the group. |
| `session.timeout.ms` | 45000 | Heartbeat timeout (classic protocol). |
| `heartbeat.interval.ms` | 3000 | Heartbeat period. |
| `fetch.min.bytes` | 1 | Raise to batch fetches and cut request rate. |
| `fetch.max.wait.ms` | 500 | Wait for `fetch.min.bytes`. |
| `max.partition.fetch.bytes` | 1048576 | Bytes per partition per fetch. |
| `partition.assignment.strategy` | `RangeAssignor, CooperativeStickyAssignor` | Classic protocol assignors. |
| `group.instance.id` | null | Static membership; avoids rebalances on restarts. |

## Broker and topic configuration (4.3.1 defaults)

| Key | Default | Notes |
| :--- | :--- | :--- |
| `num.partitions` | 1 | For auto-created topics. |
| `default.replication.factor` | 1 | For auto-created topics. |
| `min.insync.replicas` | 1 | Raise to 2 with replication factor 3. |
| `auto.create.topics.enable` | `true` | Usually disabled in production. |
| `unclean.leader.election.enable` | `false` | Never elect an out-of-sync replica. |
| `offsets.topic.replication.factor` | 3 | Internal `__consumer_offsets` topic. |
| `transaction.state.log.replication.factor` | 3 | Internal transaction log. |
| `transaction.state.log.min.isr` | 2 | |
| `replica.lag.time.max.ms` | 30000 | A follower behind this long leaves the ISR. |
| `group.initial.rebalance.delay.ms` | 3000 | Delay before the first rebalance of a new group. |
| `group.coordinator.rebalance.protocols` | `classic,consumer,streams` | Protocols the broker accepts. |
| `offsets.retention.minutes` | 10080 | Committed offsets of empty groups expire after 7 days. |
| `log.retention.hours` | 168 | Broker default retention. |
| `message.max.bytes` | 1048588 | Largest record batch the broker accepts. |
| Topic `cleanup.policy` | `delete` | `compact` keeps the latest value per key. |
| Topic `retention.ms` | 604800000 | 7 days. |
| Topic `retention.bytes` | -1 | No size limit. |
| Topic `segment.bytes` | 1073741824 | 1 GiB segments. |
| Topic `delete.retention.ms` | 86400000 | Tombstone retention on compacted topics. |
| Topic `min.compaction.lag.ms` | 0 | Minimum age before a record can be compacted. |
| Topic `min.cleanable.dirty.ratio` | 0.5 | Dirty fraction that triggers cleaning. |
| Topic `compression.type` | `producer` | Keep whatever the producer sent. |
| Topic `message.timestamp.type` | `CreateTime` | `LogAppendTime` uses broker time. |
| Topic `remote.storage.enable` | `false` | Tiered storage per topic. |

## Version notes (Kafka 4.0 to 4.4)

| Change | Release |
| :--- | :--- |
| ZooKeeper removed; KRaft only | 4.0 |
| KIP-848 consumer group protocol generally available; enabled on brokers, opt-in on clients with `group.protocol=consumer` | 4.0 |
| Producer `linger.ms` default raised from 0 to 5 (KIP-1030) | 4.0 |
| Share groups (KIP-932, queue semantics) production-ready | 4.2 |
| Streams rebalance protocol (KIP-1071) production-ready; default still classic | 4.2 |
| Dead-letter queue support for share groups (KIP-1191) | 4.4 |

With the KIP-848 protocol, session and heartbeat timeouts move to the broker: `group.consumer.session.timeout.ms` (default 45000) and `group.consumer.heartbeat.interval.ms` (default 5000).
Why these settings matter, and how to tune them, is explained in [Kafka Producers and Consumers](../09-Stream-Processing/05-Kafka-Producers-and-Consumers.md) and [Kafka Operations and Tuning](../09-Stream-Processing/06-Kafka-Operations-and-Tuning.md).

## Related in the library

- [The-Distinguished-Engineer: Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md) - Kafka's architecture as a system-design building block.
