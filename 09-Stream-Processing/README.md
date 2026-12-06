---
type: moc
prefix: stream
title: Stream Processing
summary: Windows, watermarks, state and exactly-once in practice with Kafka clients, Flink, Spark Structured Streaming and Kafka Streams; Kafka internals and the Dataflow model are linked.
---

# Stream Processing

Windows, watermarks, state and exactly-once in practice with Kafka clients, Flink, Spark Structured Streaming and Kafka Streams; Kafka internals and the Dataflow model are linked.

## How to study this section

- Start with the theory spine in order: [Streaming Fundamentals](01-Streaming-Fundamentals.md), [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md), [Stateful Stream Processing](03-Stateful-Stream-Processing.md) and [Exactly Once Processing](04-Exactly-Once-Processing.md); about 9 hours, and every later note assumes them.
- Pipelines track: add [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md), [Schema Registry and Stream Serialization](07-Schema-Registry-and-Stream-Serialization.md) and one engine note ([Spark Structured Streaming](09-Spark-Structured-Streaming.md) if your platform is Spark-centric, otherwise [Apache Flink Deep Dive](08-Apache-Flink-Deep-Dive.md)); about 17 hours in total.
- Platform track: add [Kafka Operations and Tuning](06-Kafka-Operations-and-Tuning.md) and [Managed Streaming Services](12-Managed-Streaming-Services.md) after the Kafka clients note, then the Flink note.
- Streaming track: read everything; take [Kafka Streams and ksqlDB](10-Kafka-Streams-and-ksqlDB.md) before [Stream-Table Duality and Streaming Joins](11-Stream-Table-Duality-and-Streaming-Joins.md), and finish with [Streaming Databases and Incremental Views](13-Streaming-Databases-and-Incremental-Views.md); about 30 hours.
- Before the Kafka notes, skim TDE's [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md); before the windows note, read the watermark sections of TDE's [MillWheel and Dataflow chapter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md).
- Rerun the worked examples rather than reading them: the windowing, watermark, exactly-once and state examples are small Python scripts, the joins note runs in the DuckDB CLI, and the Structured Streaming example runs on a laptop with PySpark.
- Test yourself with the cards in each note, then with [Streaming and Kafka Interview Questions](../18-Interview-Prep/06-Streaming-and-Kafka-Interview-Questions.md) and the [Real-Time Fraud Detection](../17-System-Design/04-Case-Study-Real-Time-Fraud-Detection.md) and [Ad Click Aggregation](../17-System-Design/07-Case-Study-Ad-Click-Aggregation.md) case studies.

## Concept map

```mermaid
flowchart TD
    F[Streaming Fundamentals] --> W[Windows, Watermarks and Late Data]
    W --> S[Stateful Stream Processing]
    S --> E[Exactly Once Processing]
    K[Kafka Producers and Consumers] --> O[Kafka Operations and Tuning]
    K --> R[Schema Registry and Stream Serialization]
    K --> M[Managed Streaming Services]
    K --> KS[Kafka Streams and ksqlDB]
    E --> FL[Apache Flink Deep Dive]
    S --> FL
    W --> SS[Spark Structured Streaming]
    E --> SS
    S --> KS
    E --> KS
    KS --> J[Stream Table Duality and Streaming Joins]
    W --> J
    J --> DB[Streaming Databases and Incremental Views]
    K --> E
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Streaming Fundamentals](01-Streaming-Fundamentals.md) | concept | core | 2 | solid | [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) |
| 02 | [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md) | concept | core | 2 | solid | [Streaming Fundamentals](01-Streaming-Fundamentals.md), [Time Clocks and Ordering](../01-Foundations/10-Time-Clocks-and-Ordering.md) |
| 03 | [Stateful Stream Processing](03-Stateful-Stream-Processing.md) | concept | advanced | 2.5 | solid | [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md) |
| 04 | [Exactly Once Processing](04-Exactly-Once-Processing.md) | concept | advanced | 2.5 | solid | [Stateful Stream Processing](03-Stateful-Stream-Processing.md) |
| 05 | [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md) | concept | core | 3 | solid | [Distributed Systems Fundamentals](../01-Foundations/09-Distributed-Systems-Fundamentals.md) |
| 06 | [Kafka Operations and Tuning](06-Kafka-Operations-and-Tuning.md) | concept | advanced | 2.5 | solid | [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md) |
| 07 | [Schema Registry and Stream Serialization](07-Schema-Registry-and-Stream-Serialization.md) | concept | core | 2 | solid | [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md), [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) |
| 08 | [Apache Flink Deep Dive](08-Apache-Flink-Deep-Dive.md) | concept | advanced | 3.5 | solid | [Stateful Stream Processing](03-Stateful-Stream-Processing.md), [Exactly Once Processing](04-Exactly-Once-Processing.md) |
| 09 | [Spark Structured Streaming](09-Spark-Structured-Streaming.md) | concept | advanced | 2.5 | solid | [Spark RDDs, DataFrames and Datasets](../08-Batch-Processing/02-Spark-RDDs-DataFrames-and-Datasets.md), [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md) |
| 10 | [Kafka Streams and ksqlDB](10-Kafka-Streams-and-ksqlDB.md) | concept | advanced | 2 | solid | [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md), [Stateful Stream Processing](03-Stateful-Stream-Processing.md) |
| 11 | [Stream-Table Duality and Streaming Joins](11-Stream-Table-Duality-and-Streaming-Joins.md) | concept | advanced | 2.5 | solid | [Windows, Watermarks and Late Data](02-Windows-Watermarks-and-Late-Data.md), [Kafka Streams and ksqlDB](10-Kafka-Streams-and-ksqlDB.md) |
| 12 | [Managed Streaming Services](12-Managed-Streaming-Services.md) | concept | core | 1.5 | solid | [Kafka Producers and Consumers](05-Kafka-Producers-and-Consumers.md) |
| 13 | [Streaming Databases and Incremental Views](13-Streaming-Databases-and-Incremental-Views.md) | concept | senior | 2 | solid | [Stream-Table Duality and Streaming Joins](11-Stream-Table-Duality-and-Streaming-Joins.md) |

13 notes, 13 solid, about 30.5 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Event time and watermark theory (MillWheel and the Dataflow model): [Chapter 14 MillWheel and Dataflow Model](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_14_MillWheel_and_Dataflow_Model.md).
- Apache Kafka architecture: log, ISR, KRaft and compaction: [Apache Kafka](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/06-Messaging-and-Streaming/Apache-Kafka.md).
- Apache Beam and Google Cloud Dataflow: [Chapter 14 Messaging and Streaming Cloud Pub Sub and Dataflow](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_14_Messaging_and_Streaming_Cloud_Pub_Sub_and_Dataflow.md).
