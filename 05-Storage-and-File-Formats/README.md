---
type: moc
prefix: stor
title: Storage and File Formats
summary: Object storage, columnar formats, compression, partitioning and the open table formats that turn files into tables.
---

# Storage and File Formats

Object storage, columnar formats, compression, partitioning and the open table formats that turn files into tables.

## How to study this section

- Read in three blocks: files on object storage (01, 02, 03, 06), then layout and performance (04, 05, 07, 08), then tables (09, 10 to 12, 13, 14); allow about 30.5 hours for all fourteen notes.
- Everyone starts with [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md) and [Parquet Deep Dive](03-Parquet-Deep-Dive.md), because request costs and row-group statistics explain most of the rest.
- Pipelines and analytics track: 01, 02, 03, 06, 07, 08, 09 and 14, then one table-format deep dive matching your platform (about 20 hours).
- Platform track: everything, with [Catalogs and Metastores](13-Catalogs-and-Metastores.md) and all three table-format deep dives (10, 11, 12) read side by side.
- Streaming track: add [Apache Hudi Deep Dive](12-Apache-Hudi-Deep-Dive.md) and the merge-on-read sections of 10 and 11 early, since streaming writes create small files and delete files.
- ML track: 03, 05 and 07 first; Arrow interchange and clustered Parquet are what feature pipelines touch most.
- Rerun the worked examples: every number comes from DuckDB 2.0.1, pyarrow, pyiceberg, deltalake or Hudi on TPC-H `lineitem`, and changing one parameter (sort order, codec, file count) teaches more than rereading.

## Concept map

```mermaid
flowchart TD
    OS[Object Storage for Data Lakes] --> PQ[Parquet Deep Dive]
    RF[Row-Oriented Formats: CSV, JSON and Avro] --> PQ
    PQ --> ORC[ORC and Format Comparison]
    PQ --> AR[Apache Arrow and In Memory Columnar Data]
    CC[Compression Codecs] --> PQ
    CC --> ORC
    PQ --> PBC[Partitioning Bucketing and Clustering]
    PBC --> SF[Small Files and Compaction]
    OS --> SF
    OS --> OTF[Open Table Formats]
    PQ --> OTF
    OTF --> ICE[Apache Iceberg Deep Dive]
    OTF --> DL[Delta Lake Deep Dive]
    OTF --> HU[Apache Hudi Deep Dive]
    OTF --> CAT[Catalogs and Metastores]
    ICE --> CAT
    DL --> CAT
    RF --> SE[Schema Evolution and Compatibility]
    OTF --> SE
    SF --> ICE
    SF --> DL
    SF --> HU
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md) | concept | core | 2.5 | solid | [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md) |
| 02 | [Row-Oriented Formats: CSV, JSON and Avro](02-Row-Oriented-Formats-CSV-JSON-and-Avro.md) | concept | core | 2 | solid | [Data Encoding and Serialization](../01-Foundations/08-Data-Encoding-and-Serialization.md) |
| 03 | [Parquet Deep Dive](03-Parquet-Deep-Dive.md) | concept | core | 3 | solid | [Row Stores vs Column Stores](../03-Database-Internals/05-Row-Stores-vs-Column-Stores.md) |
| 04 | [ORC and Format Comparison](04-ORC-and-Format-Comparison.md) | concept | core | 1.5 | solid | [Parquet Deep Dive](03-Parquet-Deep-Dive.md) |
| 05 | [Apache Arrow and In Memory Columnar Data](05-Apache-Arrow-and-In-Memory-Columnar-Data.md) | concept | core | 2 | solid | [Parquet Deep Dive](03-Parquet-Deep-Dive.md) |
| 06 | [Compression Codecs](06-Compression-Codecs.md) | concept | core | 1.5 | solid | [Computer Systems for Data Engineers](../01-Foundations/03-Computer-Systems-for-Data-Engineers.md) |
| 07 | [Partitioning Bucketing and Clustering](07-Partitioning-Bucketing-and-Clustering.md) | concept | core | 2.5 | solid | [Parquet Deep Dive](03-Parquet-Deep-Dive.md) |
| 08 | [Small Files and Compaction](08-Small-Files-and-Compaction.md) | concept | core | 1.5 | solid | [Partitioning Bucketing and Clustering](07-Partitioning-Bucketing-and-Clustering.md) |
| 09 | [Open Table Formats](09-Open-Table-Formats.md) | concept | core | 2 | solid | [Parquet Deep Dive](03-Parquet-Deep-Dive.md), [Object Storage for Data Lakes](01-Object-Storage-for-Data-Lakes.md) |
| 10 | [Apache Iceberg Deep Dive](10-Apache-Iceberg-Deep-Dive.md) | concept | advanced | 3 | solid | [Open Table Formats](09-Open-Table-Formats.md) |
| 11 | [Delta Lake Deep Dive](11-Delta-Lake-Deep-Dive.md) | concept | advanced | 3 | solid | [Open Table Formats](09-Open-Table-Formats.md) |
| 12 | [Apache Hudi Deep Dive](12-Apache-Hudi-Deep-Dive.md) | concept | advanced | 2 | solid | [Open Table Formats](09-Open-Table-Formats.md) |
| 13 | [Catalogs and Metastores](13-Catalogs-and-Metastores.md) | concept | advanced | 2 | solid | [Open Table Formats](09-Open-Table-Formats.md) |
| 14 | [Schema Evolution and Compatibility](14-Schema-Evolution-and-Compatibility.md) | concept | core | 2 | solid | [Row-Oriented Formats: CSV, JSON and Avro](02-Row-Oriented-Formats-CSV-JSON-and-Avro.md), [Open Table Formats](09-Open-Table-Formats.md) |

14 notes, 14 solid, about 30.5 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Block, file and object storage; GFS, HDFS and Colossus: [Chapter 05 Storage Media and Block Storage Foundations](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_00_Foundations_Under_the_Cloud/Chapter_05_Storage_Media_and_Block_Storage_Foundations.md); [Chapter 09 GFS and Colossus](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_13_Seminal_Papers_and_Case_Studies/Chapter_09_GFS_and_Colossus.md).
