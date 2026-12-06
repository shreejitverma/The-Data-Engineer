---
type: moc
prefix: found
title: Foundations
summary: What data engineering is, and the computer-science, systems and distributed-systems ground every later section stands on.
---

# Foundations

What data engineering is, and the computer-science, systems and distributed-systems ground every later section stands on.

## How to study this section

- Start with [Data Engineering Lifecycle](01-Data-Engineering-Lifecycle.md) and [Roles, Teams and the Modern Data Stack](02-Roles-Teams-and-the-Modern-Data-Stack.md) (about 3.5 hours together); every later section is organized around their vocabulary.
- Then read the systems pair, [Computer Systems for Data Engineers](03-Computer-Systems-for-Data-Engineers.md) followed by [Networking Essentials for Data Engineers](04-Networking-Essentials-for-Data-Engineers.md), because the cost estimates in storage, batch and system design all reuse their arithmetic.
- Read the distributed trio in order, [Distributed Systems Fundamentals](09-Distributed-Systems-Fundamentals.md), [Delivery Semantics and Idempotency](11-Delivery-Semantics-and-Idempotency.md) and [Time Clocks and Ordering](10-Time-Clocks-and-Ordering.md); idempotency is the single most reused idea in the vault, so do not skip it.
- [Python for Data Engineering](06-Python-for-Data-Engineering.md), [Git and Collaboration for Data Teams](05-Git-and-Collaboration-for-Data-Teams.md), [Algorithms and Data Structures for Data Engineering](07-Algorithms-and-Data-Structures-for-Data-Engineering.md) and [Data Encoding and Serialization](08-Data-Encoding-and-Serialization.md) can be read in any order, in parallel with the SQL section.
- Analytics track: prioritize 01, 02, 05 and 10 (time zones and business days), and skim 03, 04 and 09.
- Pipelines and platform tracks: read everything, with extra time on 03, 07, 09 and 11.
- Streaming track: 09, 10 and 11 are prerequisites for the whole stream-processing section; read them before it.
- The whole section is about 27 hours of focused study; run every worked example rather than reading the output.

## Concept map

```mermaid
flowchart TD
    L[Data Engineering Lifecycle] --> R[Roles, Teams and the Modern Data Stack]
    CS[Computer Systems for Data Engineers] --> N[Networking Essentials for Data Engineers]
    CS --> A[Algorithms and Data Structures for Data Engineering]
    N --> D[Distributed Systems Fundamentals]
    D --> T[Time Clocks and Ordering]
    D --> I[Delivery Semantics and Idempotency]
    T -->|ordering and late data| I
    E[Data Encoding and Serialization] -->|the network is homogeneous fallacy| D
    P[Python for Data Engineering] -->|generators and chunked I/O| A
    G[Git and Collaboration for Data Teams] -->|reviewed and versioned pipeline code| L
    L -->|ingestion must be idempotent| I
    A -->|external sort and hash partitioning| D
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Data Engineering Lifecycle](01-Data-Engineering-Lifecycle.md) | concept | core | 2 | solid | - |
| 02 | [Roles, Teams and the Modern Data Stack](02-Roles-Teams-and-the-Modern-Data-Stack.md) | concept | core | 1.5 | solid | [Data Engineering Lifecycle](01-Data-Engineering-Lifecycle.md) |
| 03 | [Computer Systems for Data Engineers](03-Computer-Systems-for-Data-Engineers.md) | concept | core | 3 | solid | - |
| 04 | [Networking Essentials for Data Engineers](04-Networking-Essentials-for-Data-Engineers.md) | concept | core | 2 | solid | [Computer Systems for Data Engineers](03-Computer-Systems-for-Data-Engineers.md) |
| 05 | [Git and Collaboration for Data Teams](05-Git-and-Collaboration-for-Data-Teams.md) | concept | core | 1.5 | solid | - |
| 06 | [Python for Data Engineering](06-Python-for-Data-Engineering.md) | concept | core | 4 | solid | - |
| 07 | [Algorithms and Data Structures for Data Engineering](07-Algorithms-and-Data-Structures-for-Data-Engineering.md) | concept | core | 4 | solid | [Computer Systems for Data Engineers](03-Computer-Systems-for-Data-Engineers.md) |
| 08 | [Data Encoding and Serialization](08-Data-Encoding-and-Serialization.md) | concept | core | 2 | solid | - |
| 09 | [Distributed Systems Fundamentals](09-Distributed-Systems-Fundamentals.md) | concept | core | 3 | solid | [Networking Essentials for Data Engineers](04-Networking-Essentials-for-Data-Engineers.md) |
| 10 | [Time Clocks and Ordering](10-Time-Clocks-and-Ordering.md) | concept | advanced | 2 | solid | [Distributed Systems Fundamentals](09-Distributed-Systems-Fundamentals.md) |
| 11 | [Delivery Semantics and Idempotency](11-Delivery-Semantics-and-Idempotency.md) | concept | core | 2 | solid | [Distributed Systems Fundamentals](09-Distributed-Systems-Fundamentals.md) |

11 notes, 11 solid, about 27 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Linux and the shell for data work: [Big Data Pipelines](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/16-Performance/Big-Data-Pipelines.md); [Structured Data Wrangling Jq Yq and Coreutils](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/01-Command-Line/Structured-Data-Wrangling-Jq-Yq-and-Coreutils.md); [Idempotent Scripts](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/13-Robust-Scripting/Idempotent-Scripts.md).
- Replication and quorums: [Replication and Quorums](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Replication-and-Quorums.md).
- Partitioning, sharding and consistent hashing: [Partitioning and Sharding](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Partitioning-and-Sharding.md); [Consistent Hashing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Consistent-Hashing.md).
- Consistency models, consensus and coordination services: [Consistency Models](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Consistency-Models.md); [Consensus and Failure Detection](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/00-Concepts/Consensus-and-Failure-Detection.md); [Apache ZooKeeper](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/05-Data-Stores/Apache-ZooKeeper.md).
