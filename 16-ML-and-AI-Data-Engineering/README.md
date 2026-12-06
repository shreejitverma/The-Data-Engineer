---
type: moc
prefix: mlde
title: ML and AI Data Engineering
summary: Training data, LLM data pipelines, unstructured data and AI-assisted data work; feature stores, MLOps, vector search and RAG are linked.
---

# ML and AI Data Engineering

Training data, LLM data pipelines, unstructured data and AI-assisted data work; feature stores, MLOps, vector search and RAG are linked.

## How to study this section

- Start with [Data Engineering for Machine Learning](01-Data-Engineering-for-Machine-Learning.md): point-in-time joins, entity splits and dataset versioning are the foundation for everything else here, and they come up in most ML data engineering interviews.
- Then read [Unstructured Data Processing](03-Unstructured-Data-Processing.md) and [LLM Training Data Pipelines](02-LLM-Training-Data-Pipelines.md), which share the extract, filter, deduplicate and catalog pattern at different scales; the LLM note is senior tier.
- Read [AI-Assisted Data Engineering](04-AI-Assisted-Data-Engineering.md) at any point after the SQL section; it is the shortest note and the most immediately useful in day-to-day work.
- The whole section takes about 7.5 hours; run the DuckDB, Python and Ray examples rather than only reading their output.
- Feature stores, MLOps, vector databases and RAG are owned by The Distinguished Engineer; follow the links in "Covered elsewhere in the library" below when a note points to them.

## Concept map

```mermaid
flowchart TD
    DE4ML[Data Engineering for Machine Learning] --> UNS[Unstructured Data Processing]
    DE4ML --> LLM[LLM Training Data Pipelines]
    UNS --> LLM
    DE4ML --> AI[AI-Assisted Data Engineering]
    LLM -.->|dedup and quality ideas| UNS
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [Data Engineering for Machine Learning](01-Data-Engineering-for-Machine-Learning.md) | concept | core | 2 | solid | [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) |
| 02 | [LLM Training Data Pipelines](02-LLM-Training-Data-Pipelines.md) | concept | senior | 2 | solid | [Data Engineering for Machine Learning](01-Data-Engineering-for-Machine-Learning.md) |
| 03 | [Unstructured Data Processing](03-Unstructured-Data-Processing.md) | concept | advanced | 2 | solid | [Data Engineering for Machine Learning](01-Data-Engineering-for-Machine-Learning.md) |
| 04 | [AI-Assisted Data Engineering](04-AI-Assisted-Data-Engineering.md) | concept | core | 1.5 | solid | [SQL Patterns for Analytics](../02-SQL/15-SQL-Patterns-for-Analytics.md) |

4 notes, 4 solid, about 7.5 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Feature stores: offline and online planes, point-in-time joins: [Chapter 05 Feature Stores and Real Time Data Serving](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_05_Feature_Stores_and_Real_Time_Data_Serving.md).
- ML pipelines, model registries and drift monitoring: [Chapter 04 MLOps Pipelines SageMaker vs Vertex AI](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_04_MLOps_Pipelines_SageMaker_vs_Vertex_AI.md); [Chapter 06 Model Evaluation Monitoring and Drift Detection](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_06_Model_Evaluation_Monitoring_and_Drift_Detection.md).
- Embeddings, ANN indexes and vector databases: [Chapter 01 Vector Databases and Similarity Search on Cloud](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_01_Vector_Databases_and_Similarity_Search_on_Cloud.md); [Chapter 03 Vector Search Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/13-Agentic-AI/Agentic_AI_Zero_to_Godhood/Volume_05_RAG_and_Knowledge_Systems/Chapter_03_Vector_Search_Internals.md).
- RAG ingestion, chunking, hybrid retrieval and evaluation: [Chapter 02 Enterprise Retrieval Augmented Generation Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_02_Enterprise_Retrieval_Augmented_Generation_Architecture.md); [Chapter 02 Chunking and Indexing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/13-Agentic-AI/Agentic_AI_Zero_to_Godhood/Volume_05_RAG_and_Knowledge_Systems/Chapter_02_Chunking_and_Indexing.md).
- Real-time feature pipelines and online serving: [Chapter 04 Design Global Real Time Feature Store](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_14_Staff_Plus_Interview_Arena/Chapter_04_Design_Global_Real_Time_Feature_Store.md).
