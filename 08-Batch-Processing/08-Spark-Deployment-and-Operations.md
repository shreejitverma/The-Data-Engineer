---
type: concept
track: [pipelines, platform, ml]
tier: advanced
status: solid
prereqs: [spark-rdds-dataframes-and-datasets]
est_hours: 2
aliases: [spark-submit, Spark on Kubernetes, Spark on YARN, Dynamic allocation, Spark history server, Spark Connect]
sources: [Apache Spark 4.3.0 docs - Cluster Mode Overview https://spark.apache.org/docs/latest/cluster-overview.html, Apache Spark 4.3.0 docs - Running on YARN https://spark.apache.org/docs/latest/running-on-yarn.html, Apache Spark 4.3.0 docs - Running on Kubernetes https://spark.apache.org/docs/latest/running-on-kubernetes.html, Apache Spark 4.3.0 docs - Job Scheduling https://spark.apache.org/docs/latest/job-scheduling.html, Apache Spark 4.3.0 docs - Monitoring and Instrumentation https://spark.apache.org/docs/latest/monitoring.html, Apache Spark 4.3.0 docs - Spark Connect Overview https://spark.apache.org/docs/latest/spark-connect-overview.html, Apache Spark 4.3.0 docs - Configuration https://spark.apache.org/docs/latest/configuration.html, Examples executed on PySpark 4.3.0 local mode]
---

# Spark Deployment and Operations

## TL;DR

- Spark 4.3.0 supports three cluster managers: standalone, YARN and Kubernetes; the deploy mode decides whether the driver runs inside the cluster (`cluster`) or in the submitting process (`client`).
- Kubernetes runs the driver and executors as pods from a container image, so the image is the deployment artifact; YARN runs them in containers on a Hadoop cluster with jars and archives shipped through its distributed cache.
- Dynamic allocation scales executors with the task backlog, and it is safe only if shuffle files outlive removed executors: an external shuffle service on YARN, shuffle tracking (default on) or decommissioning with block migration on Kubernetes.
- Operate from evidence: event logs (rolling, compressed) feed the history server, the REST API exposes the same data programmatically, and the metrics system can export to Prometheus.
- Spark Connect splits the client from the driver: clients send unresolved plans over gRPC and receive Arrow batches, which isolates and upgrades applications independently, but drops RDDs and `SparkContext`.

## Learning objectives

- Run Spark on YARN, Kubernetes and managed services, and explain what changes between them.
- Use dynamic allocation and autoscaling without losing shuffle data.
- Configure event logs, the history server and metrics.
- Explain Spark Connect, its architecture and its limits.

## Core concepts

### Where Spark runs

Every Spark application is one driver plus executors, whichever cluster manager provides the processes (the runtime is recapped in [Spark RDDs, DataFrames and Datasets](02-Spark-RDDs-DataFrames-and-Datasets.md)).
The cluster manager only allocates resources; scheduling of stages and tasks is always Spark's own.

| Manager | Resource unit | Shipping code | Shuffle durability for autoscaling | Typical home |
| :--- | :--- | :--- | :--- | :--- |
| Standalone | Worker processes on fixed hosts | Files and jars on hosts or URLs | External shuffle service on workers | Small dedicated clusters, tests |
| YARN | YARN containers under queues | `spark.yarn.archive`, `--archives`, HDFS distributed cache | External shuffle service as a NodeManager auxiliary service | Existing Hadoop clusters, EMR on EC2 |
| Kubernetes | Pods from a container image | Image contents (`local://`), remote URIs, `spark.kubernetes.file.upload.path` | Shuffle tracking, decommissioning with migration, remote shuffle services | Platform teams standardizing on Kubernetes |

The Cluster Mode Overview for 4.3.0 lists exactly these three; Mesos is no longer among them.

Managed services wrap one of these models and add their own image, autoscaling and job APIs: Amazon EMR (on EC2 with YARN, on EKS, and Serverless), Google Managed Service for Apache Spark (formerly Dataproc; clusters and serverless), Azure and Microsoft Fabric Spark pools, AWS Glue, and Databricks.
The trade is control for operations: a managed runtime picks Spark versions, patches and defaults for you, so pin versions explicitly and read the effective configuration from the running session, not from documentation of open-source defaults.
Platform choice is covered in the [Cloud Data Platforms](../12-Cloud-Data-Platforms/README.md) section.

### spark-submit and deploy modes

```bash
# YARN, cluster mode: the driver runs inside the YARN ApplicationMaster
spark-submit --master yarn --deploy-mode cluster \
  --conf spark.executor.memory=8g --conf spark.executor.cores=4 \
  --conf spark.dynamicAllocation.enabled=true \
  --archives pyspark_venv.tar.gz#environment \
  src/orders_job/main.py --date 2026-01-01

# Kubernetes, cluster mode: the driver runs in a pod and creates executor pods
spark-submit --master k8s://https://<api-server-host>:443 --deploy-mode cluster \
  --conf spark.kubernetes.container.image=<registry>/orders-job:4.3.0-1 \
  --conf spark.kubernetes.namespace=data-jobs \
  --conf spark.executor.instances=10 \
  local:///opt/app/main.py --date 2026-01-01
```

These commands are illustrative; the flags and configuration keys are from the Spark 4.3.0 YARN and Kubernetes guides.

- **Cluster mode** puts the driver inside the cluster, so the submitter can disconnect; it is the mode for scheduled production jobs.
- **Client mode** runs the driver where you submit (a notebook, an orchestrator worker, an edge node); executors must be able to reach that host, and the job dies with it.
- On YARN, `--master yarn` reads the ResourceManager address from `HADOOP_CONF_DIR`, and in cluster mode the driver's memory is `spark.driver.memory` while `spark.yarn.am.memory` sizes the ApplicationMaster only in client mode.
- On Kubernetes, the driver pod creates executor pods with owner references, so deleting the driver pod deletes the executors; pod templates (`spark.kubernetes.driver.podTemplateFile`, `spark.kubernetes.executor.podTemplateFile`) carry node selectors, tolerations, sidecars and volumes that Spark settings do not cover.
- The separate Apache Spark Kubernetes Operator project adds `SparkApplication` (short name `sparkapp`) and `SparkCluster` custom resources for declarative deployment on the same scheduler backend.

### Dynamic allocation

Static executor counts waste money on bursty jobs: a pipeline with a wide scan stage and a narrow final aggregate needs hundreds of executors for minutes and a handful afterwards.
Dynamic allocation (`spark.dynamicAllocation.enabled`, default `false`) requests executors when tasks have been pending for `schedulerBacklogTimeout` (1 s), doubling the request each round (1, 2, 4, 8, ...), and releases an executor idle for `executorIdleTimeout` (60 s), between `minExecutors` (0) and `maxExecutors` (unbounded by default).

```mermaid
stateDiagram-v2
    [*] --> Running: initialExecutors
    Running --> ScalingUp: tasks pending longer than schedulerBacklogTimeout
    ScalingUp --> Running: request 1, 2, 4, 8 executors per round
    Running --> Idle: executor has no tasks
    Idle --> Running: new tasks assigned
    Idle --> Removed: idle longer than executorIdleTimeout and no shuffle or cache it must keep
    Removed --> [*]
```

The hard part is shuffle data.
Map output lives on the executor that wrote it, so removing that executor would force recomputation of the stage.
The Spark 4.3.0 job scheduling guide lists four ways to make removal safe: an external shuffle service on each node (`spark.shuffle.service.enabled`), shuffle tracking (`spark.dynamicAllocation.shuffleTracking.enabled`, default `true`), decommissioning with shuffle block migration (`spark.decommission.enabled` and `spark.storage.decommission.shuffleBlocks.enabled`), or a custom shuffle storage plugin with reliable storage.
Shuffle tracking is the usual answer on Kubernetes, where no per-node shuffle service runs; its cost is that executors holding live shuffle data are kept (`shuffleTracking.timeout` is infinite by default), so a job with many shuffles scales down slowly.
Executors with cached data are also never removed by default (`cachedExecutorIdleTimeout` is infinite), which is one more reason to unpersist.

Always set `maxExecutors`; an unbounded scale-up on a shared cluster turns one skewed or mis-partitioned job into everyone's outage.

### Event logs and the history server

The live UI on port 4040 dies with the driver, so production clusters must persist event logs.

```properties
spark.eventLog.enabled            true
spark.eventLog.dir                s3a://logs-bucket/spark-events/
spark.history.fs.logDirectory     s3a://logs-bucket/spark-events/
spark.history.fs.cleaner.enabled  true
spark.history.fs.cleaner.maxAge   30d
```

- `spark.eventLog.enabled` defaults to `false`, so a job without it leaves no record once it finishes.
- Logs are rolling (`spark.eventLog.rolling.enabled`, default `true`) and compressed (`spark.eventLog.compress`, default `true`); Example 1 shows the resulting `eventlog_v2_<appId>` directory with a `.zstd` file.
- The history server (`./sbin/start-history-server.sh`, port 18080) replays them into the same UI, and `spark.history.fs.eventLog.rolling.maxFilesToRetain` enables compaction, which the docs warn is lossy.
- The history server's cleaner is off by default (`spark.history.fs.cleaner.enabled=false`, `maxAge` 7d when enabled), so log directories grow without bound unless you turn it on.
- The REST API is mounted at `/api/v1` on both the live UI and the history server; the shuffle, skew and memory examples in this section read stage and executor metrics from it.

### Metrics

Spark's metrics system (Dropwizard) is configured in `metrics.properties` and supports console, CSV, JMX, servlet, Graphite, SLF4J and StatsD sinks, plus an experimental `PrometheusServlet` that exposes `/metrics/prometheus/` and `/metrics/executors/prometheus/` on the driver UI port.
Executor memory metrics (`JVMHeapMemory`, `OnHeapExecutionMemory`, `MajorGCTime` and others) travel to the driver with heartbeats every 10 seconds, and `spark.eventLog.logStageExecutorMetrics` writes per-stage peaks to the event log for post-mortems.
What to alert on for batch jobs is mostly job-level, not JVM-level: duration against its history, input and output row counts, failed task count and stage retries, spill and executor loss (see [SLAs, SLOs and Data Incident Management](../13-Data-Quality-and-Observability/08-SLAs-SLOs-and-Data-Incident-Management.md)).

### Spark Connect

Classic PySpark runs the driver JVM inside the client's process tree: a notebook kernel that crashes the driver kills the session, the client must match the cluster's Spark version and Python environment, and many users cannot share one driver safely.
Spark Connect, available for Python since 3.4 and for Scala since 3.5, moves the driver to a server.

```mermaid
sequenceDiagram
    participant C as Client (pyspark-client, Scala, Go...)
    participant S as Spark Connect server in the driver
    participant E as Executors
    C->>S: ExecutePlan(unresolved logical plan as protobuf) over gRPC
    S->>S: Analyze, optimize, plan with Catalyst
    S->>E: Tasks
    E-->>S: Results
    S-->>C: Arrow record batches streamed over gRPC
```

- The protocol carries unresolved logical plans, not code, so a client library is thin and can exist for languages other than Python and Scala.
- Benefits listed by the Spark docs: stability (a client that uses too much memory affects only itself), upgradability (the server can be upgraded independently of clients as long as the RPC definitions stay compatible), debuggability from the IDE, and isolation.
- Costs: `SparkContext` and the RDD API are not supported, the client cannot read static Spark configuration, and there is no built-in authentication, so production servers sit behind an authenticating proxy.
- Start a server with `./sbin/start-connect-server.sh`, connect with `SparkSession.builder.remote("sc://host")`, `pyspark --remote`, or the `SPARK_REMOTE` environment variable; the lightweight Python client is the `pyspark-client` package.
- Since 4.0, `spark.api.mode` (`classic` or `connect`) lets a classic application start a local Connect server automatically, and `SparkSession.builder.remote("local[2]")` does the same for testing (Example 2).

Databricks Connect is built on the open Spark Connect protocol, so code that runs against Spark Connect is the portable subset across these platforms.

### Operating checklist

- Pin the Spark version per job image, and upgrade jobs one at a time with the migration guide open (ANSI mode in 4.0 is the classic surprise).
- Run cluster mode for scheduled jobs, with the orchestrator only submitting and polling (see [Orchestration Fundamentals](../10-Orchestration/01-Orchestration-Fundamentals.md)).
- Enable event logs to durable storage and the history server cleaner on every cluster.
- Set `maxExecutors`, queue or namespace quotas, and executor sizes explicitly per job.
- Decide how shuffle data survives executor loss before enabling dynamic allocation or spot capacity.
- Record per-run duration, rows in and out, and stage retries so regressions are visible before users notice.

## Worked examples

All examples ran on PySpark 4.3.0 in local mode with `pyspark[connect]` installed; cluster commands earlier in the note are illustrative.

### Example 1: what an event log contains

```python
s = (SparkSession.builder.master("local[2]").appName("evlog")
     .config("spark.eventLog.enabled", "true")
     .config("spark.eventLog.dir", "file:///tmp/batch-events")
     .getOrCreate())
s.range(1000).groupBy((F.col("id") % 3).alias("k")).count().collect()
s.stop()
```

```text
/tmp/batch-events/eventlog_v2_<appId>/appstatus_<appId> 0 bytes
/tmp/batch-events/eventlog_v2_<appId>/events_1_<appId>.zstd 41338 bytes
```

Decompressing the file and counting the `Event` field of each JSON line:

```text
  SparkListenerApplicationEnd: 1
  SparkListenerApplicationStart: 1
  SparkListenerBlockManagerAdded: 1
  SparkListenerEnvironmentUpdate: 1
  SparkListenerExecutorAdded: 1
  SparkListenerJobEnd: 2
  SparkListenerJobStart: 2
  SparkListenerLogStart: 1
  SparkListenerResourceProfileAdded: 1
  SparkListenerStageCompleted: 2
  SparkListenerStageSubmitted: 2
  SparkListenerTaskEnd: 3
  SparkListenerTaskStart: 3
  org.apache.spark.sql.execution.ui.SparkListenerDriverAccumUpdates: 2
  org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate: 3
  org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd: 1
  org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart: 1
```

The log is a rolling directory (`eventlog_v2_...`) with a zstd-compressed events file, which is what the history server replays.
The `SparkListenerSQLAdaptiveExecutionUpdate` events record each AQE re-plan, so the final plan of a finished query can be inspected after the fact.
A trivial query already produced two jobs and three tasks; `TaskEnd` events carry the per-task metrics that the UI aggregates, which is why event logs for large jobs reach gigabytes and rolling plus cleanup matter.

### Example 2: Spark Connect from Python

```python
c = SparkSession.builder.remote("local[2]").getOrCreate()
print(type(c).__module__, type(c).__name__)
df = (c.range(10).groupBy((F.col("id") % 2).alias("parity"))
        .agg(F.sum("id").alias("s")).orderBy("parity"))
print(df.collect())
c.sparkContext
df.rdd
```

```text
pyspark.sql.connect.session SparkSession
[Row(parity=0, s=20), Row(parity=1, s=25)]
PySparkAttributeError [JVM_ATTRIBUTE_NOT_SUPPORTED] Attribute `sparkContext` is not supported in Spark Connect as it depends on the JVM. If you need to use this attribute, do not use Spark Connect when creating your sessio...
PySparkNotImplementedError [NOT_IMPLEMENTED] rdd is not implemented.
```

The same DataFrame code ran unchanged through a different `SparkSession` class.
The two errors are the migration checklist: any code touching `sparkContext` (accumulators, `setCheckpointDir`, `addPyFile`, broadcast variables through the context) or `.rdd` must be rewritten before it can move to Spark Connect.

### Example 3: sizing dynamic allocation ramp-up (reasoned)

A job with `minExecutors=2`, `maxExecutors=100`, 4 cores per executor and a stage of 2,000 tasks, using the default request policy (first request after 1 s of backlog, then every `sustainedSchedulerBacklogTimeout`, which defaults to the same 1 s, doubling each round):

| Round | Executors added | Total |
| ---: | ---: | ---: |
| 1 | 1 | 3 |
| 2 | 2 | 5 |
| 3 | 4 | 9 |
| 4 | 8 | 17 |
| 5 | 16 | 33 |
| 6 | 32 | 65 |
| 7 | 35 (capped) | 100 |

Spark caps each request at the number needed to run all pending tasks, here $2000 / 4 = 500$ executors, and at `maxExecutors`, so the cap of 100 binds at round 7.
Request rounds are only seconds apart, but each new executor still has to be scheduled by YARN or Kubernetes, pull an image and start a JVM, so on Kubernetes node provisioning usually dominates; a non-zero `initialExecutors` or pre-warmed node pools shorten the ramp for latency-sensitive jobs.

## Pitfalls

- Running scheduled production jobs in client mode from an orchestrator worker, so the job dies when the worker restarts.
- Enabling dynamic allocation on Kubernetes or spot capacity without thinking about where shuffle files live, then debugging fetch failures and stage retries.
- Leaving `maxExecutors` unbounded on a shared cluster.
- Leaving event logs disabled, or enabled with no cleaner, so either no post-mortem is possible or log storage grows forever.
- Building one giant "Spark image" for every job, so a library upgrade for one pipeline forces regression testing of all of them.
- Matching client and cluster versions by habit rather than by pin, especially for PySpark and Spark Connect clients.
- Exposing a Spark Connect endpoint without an authenticating proxy, since the server has no built-in authentication.
- Moving code to Spark Connect or serverless runtimes without first removing `sparkContext` and RDD usage.

## Interview questions

> [!question]- batch-deploy-client-vs-cluster | What is the difference between client and cluster deploy mode, and which should a scheduled job use?
> In cluster mode the driver runs inside the cluster, so the submitter can disconnect; in client mode the driver runs in the submitting process.
> Scheduled jobs should use cluster mode so an orchestrator restart does not kill them.

> [!question]- batch-deploy-dynamic-allocation-shuffle | Why does dynamic allocation need an external shuffle service, shuffle tracking or decommissioning?
> Executors hold the shuffle files they wrote.
> Removing an idle executor would delete map output that later stages still need, forcing recomputation; those mechanisms keep the files available or keep the executor alive.

> [!question]- batch-deploy-k8s-shuffle-tracking | What is the cost of shuffle tracking on Kubernetes?
> Executors holding live shuffle data are not removed until that data is no longer needed, and the timeout is infinite by default.
> Jobs with many shuffles therefore scale down slowly and hold resources longer than with an external shuffle service.

> [!question]- batch-deploy-history-server | A job failed overnight and the driver is gone. How do you see its stages and task metrics?
> From the history server, which replays the event log written to durable storage.
> That requires `spark.eventLog.enabled=true` with a shared `spark.eventLog.dir` that the history server reads.

> [!question]- batch-deploy-connect-architecture | How does Spark Connect work, and what does it not support?
> The client sends unresolved logical plans as protobuf over gRPC to a server inside the driver, which plans and runs them and streams results back as Arrow batches.
> It does not support `SparkContext` or the RDD API, and has no built-in authentication.

> [!question]- batch-deploy-connect-benefits | Why would a platform team move notebook users to Spark Connect?
> Clients no longer share the driver's process, so a misbehaving notebook cannot crash the driver for others, and the server can be upgraded independently of client libraries.
> Clients become thin and IDE-debuggable.

> [!question]- batch-deploy-max-executors | Why should every job set spark.dynamicAllocation.maxExecutors?
> The default is unbounded, and the request size doubles each round while tasks are pending.
> One skewed or mis-partitioned job can then take a shared cluster's entire capacity.

> [!question]- batch-deploy-memory-overhead-k8s | What changes in executor memory sizing when a PySpark job moves from YARN to Kubernetes?
> The default overhead factor for non-JVM jobs on Kubernetes is 0.40 instead of 0.10, so pods request more memory for the same heap.
> Executor cores and other defaults also differ by manager, so set them explicitly.

## Further reading

- Apache Spark documentation, [Running on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html) and [Running on YARN](https://spark.apache.org/docs/latest/running-on-yarn.html).
- Apache Spark documentation, [Job Scheduling](https://spark.apache.org/docs/latest/job-scheduling.html) - dynamic allocation and fair scheduling within an application.
- Apache Spark documentation, [Monitoring and Instrumentation](https://spark.apache.org/docs/latest/monitoring.html) - history server, REST API and metrics sinks.
- Apache Spark documentation, [Spark Connect Overview](https://spark.apache.org/docs/latest/spark-connect-overview.html).
- [Spark Memory and Performance Tuning](06-Spark-Memory-and-Performance-Tuning.md) - sizing what you deploy.
- [Hadoop Ecosystem](01-Hadoop-Ecosystem.md) - YARN's resource model in more depth.
- [Kubernetes for Data Engineers](../15-DataOps-and-Infrastructure/03-Kubernetes-for-Data-Engineers.md) - pods, namespaces, quotas and node pools that Spark on Kubernetes builds on.
