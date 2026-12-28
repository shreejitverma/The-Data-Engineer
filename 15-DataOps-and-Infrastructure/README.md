---
type: moc
prefix: ops
title: DataOps and Infrastructure
summary: "Engineering practice for data: DataOps, CI/CD, testing, monitoring, environments and data workloads on Kubernetes; IaC and containers are linked."
---

# DataOps and Infrastructure

Engineering practice for data: DataOps, CI/CD, testing, monitoring, environments and data workloads on Kubernetes; IaC and containers are linked.

## How to study this section

- Start with [DataOps Principles](01-DataOps-Principles.md): it defines the loop, the metrics and the functional design rules that every other note applies.
- Pipelines track: read [Testing Data Pipeline Code](04-Testing-Data-Pipeline-Code.md), [Software Engineering for Data Engineers](07-Software-Engineering-for-Data-Engineers.md) and [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md) in that order, then [Monitoring, Logging and Alerting](05-Monitoring-Logging-and-Alerting.md); about 9 hours.
- Platform track: add [Environments and Data Versioning](06-Environments-and-Data-Versioning.md) after CI/CD and finish with [Kubernetes for Data Engineers](03-Kubernetes-for-Data-Engineers.md), which assumes Spark deployment knowledge; about 14 hours for the whole section.
- Run the worked examples yourself: every one executes locally with DuckDB, uv, Docker or promtool, and changing an input is the fastest way to see why each rule exists.
- Read the linked sibling chapters on IaC, containers and configuration before the Kubernetes note if they are new to you; this section links rather than repeats them.

## Concept map

```mermaid
flowchart TD
    DP[DataOps Principles] --> CICD[CI/CD for Data Pipelines]
    DP --> MON[Monitoring, Logging and Alerting]
    SWE[Software Engineering for Data Engineers] --> TEST[Testing Data Pipeline Code]
    TEST --> CICD
    SWE --> CICD
    CICD --> ENV[Environments and Data Versioning]
    ENV --> CICD
    CICD --> K8S[Kubernetes for Data Engineers]
    K8S --> MON
    MON --> DP
```

<!-- de:moc:start -->
| # | Note | Type | Tier | Hours | Status | Prerequisites |
| ---: | :--- | :--- | :--- | ---: | :--- | :--- |
| 01 | [DataOps Principles](01-DataOps-Principles.md) | concept | core | 1 | solid | [Data Engineering Lifecycle](../01-Foundations/01-Data-Engineering-Lifecycle.md) |
| 02 | [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md) | concept | core | 2 | solid | [DataOps Principles](01-DataOps-Principles.md), [Git and Collaboration for Data Teams](../01-Foundations/05-Git-and-Collaboration-for-Data-Teams.md) |
| 03 | [Kubernetes for Data Engineers](03-Kubernetes-for-Data-Engineers.md) | concept | advanced | 3 | solid | [Spark Deployment and Operations](../08-Batch-Processing/08-Spark-Deployment-and-Operations.md) |
| 04 | [Testing Data Pipeline Code](04-Testing-Data-Pipeline-Code.md) | concept | core | 2 | solid | [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md) |
| 05 | [Monitoring, Logging and Alerting](05-Monitoring-Logging-and-Alerting.md) | concept | core | 2 | solid | [DataOps Principles](01-DataOps-Principles.md) |
| 06 | [Environments and Data Versioning](06-Environments-and-Data-Versioning.md) | concept | advanced | 2 | solid | [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md) |
| 07 | [Software Engineering for Data Engineers](07-Software-Engineering-for-Data-Engineers.md) | concept | core | 2 | solid | [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md) |

7 notes, 7 solid, about 14 hours of focused study.
<!-- de:moc:end -->

## Covered elsewhere in the library

These topics belong to this section's subject but are owned by a sibling repository, so they are linked rather than repeated.

- Infrastructure as code with Terraform and OpenTofu: [Chapter 01 Terraform and OpenTofu Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_06_Infrastructure_as_Code_and_Delivery/Chapter_01_Terraform_and_OpenTofu_Internals.md).
- Docker images, layers and multi-stage builds: [OCI Images Layers Multi Stage and Distroless](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/07-Packaging-and-Release/OCI-Images-Layers-Multi-Stage-and-Distroless.md); [Docker and Container Runtimes](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/07-Infrastructure-and-Orchestration/Docker-and-Container-Runtimes.md).
- Configuration precedence and runtime secrets: [Configuration Precedence](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/13-Robust-Scripting/Configuration-Precedence.md); [Pydantic Settings Environment Secret Files and Source Priority](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/09-Pydantic-v2-Internals-and-Validation/Pydantic-Settings-Environment-Secret-Files-and-Source-Priority.md).
