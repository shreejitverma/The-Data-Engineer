---
type: concept
track: [platform, pipelines]
tier: advanced
status: solid
prereqs: [spark-deployment-and-operations]
est_hours: 3
aliases: [Spark on Kubernetes, Flink on Kubernetes, Airflow on Kubernetes, Spark Operator, Flink Kubernetes Operator]
sources: [Apache Spark 4.3.0 documentation - Running Spark on Kubernetes https://spark.apache.org/docs/latest/running-on-kubernetes.html, Apache Spark 4.3.0 documentation - Configuration https://spark.apache.org/docs/latest/configuration.html, Kubeflow Spark Operator documentation - Writing a SparkApplication https://spark.kubeflow.org/en/latest/user-guide/writing-sparkapplication.html, Apache Flink Kubernetes Operator 1.16 documentation - Custom resource overview and reference https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-stable/docs/custom-resource/overview/, Apache Airflow documentation - Executor (multiple executors) https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/index.html, Apache Airflow cncf.kubernetes provider - KubernetesPodOperator https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html, Kubernetes documentation - Resource management for pods and containers https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/, Manifests validated against operator CRD schemas from kubeflow/spark-operator and apache/flink-kubernetes-operator main branches (December 2026), DAG parsed with Airflow 3.4.0 and cncf.kubernetes provider 11.1.0]
---

# Kubernetes for Data Engineers

## TL;DR

- Kubernetes runs data engines through operators: the Kubeflow Spark Operator turns a `SparkApplication` resource into a driver pod that creates its own executor pods, the Apache Flink Kubernetes Operator manages `FlinkDeployment` clusters and their upgrades, and Airflow runs tasks as pods through the KubernetesExecutor or KubernetesPodOperator.
- Data workloads differ from services: they are bursty, memory-heavy, write large local shuffle and state files, and lose work when a pod dies, so sizing, disks and interruption handling dominate the design.
- Size executor pods to tile the node: pod memory is heap plus overhead (10% by default for JVM jobs, 40% for non-JVM jobs on Kubernetes), and a core count that does not divide the node's allocatable CPU strands capacity.
- Kubernetes has no external shuffle service for Spark, so dynamic allocation needs shuffle tracking, and spot interruptions need decommissioning, PVC reuse or fallback storage to avoid recomputing stages.
- Put drivers, Flink JobManagers and Airflow control-plane components on on-demand nodes; put executors and TaskManagers on spot or preemptible pools only with the recovery mechanisms configured.

## Learning objectives

- Run Spark, Flink and Airflow on Kubernetes with their operators and executors.
- Size pods, executors and node pools for data workloads, accounting for overhead and bin packing.
- Handle spot interruption, shuffle storage and local disks for data jobs.
- Debug failing data pods from their status, events and logs.

## Core concepts

### Why data platforms run on Kubernetes, and what it costs

Kubernetes reconciles declared resources into running pods through control loops and schedules pods onto nodes by their resource requests; The Distinguished Engineer covers this in [Kubernetes Control Loop Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_01_Kubernetes_Control_Loop_Internals.md) and [Kubernetes Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/07-Infrastructure-and-Orchestration/Kubernetes-Architecture.md).
This note covers what changes when the workload is Spark, Flink or Airflow.

Teams move data engines to Kubernetes for four reasons:

- **One platform** for services, batch, streaming and ML, with shared tooling for deployment, secrets, logging and access control.
- **Containers pin dependencies**, so each job ships its own Spark, Python and library versions instead of sharing a cluster's.
- **Elastic, mixed capacity**, with node autoscalers adding spot and on-demand nodes as pods appear; see [Autoscaling at Scale: HPA, KEDA and Karpenter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_04_Autoscaling_at_Scale_HPA_KEDA_and_Karpenter.md).
- **Isolation and quotas** per team through namespaces and resource quotas; see [Multi-Tenancy, Isolation and Resource Quotas](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_05_Multi_Tenancy_Isolation_and_Resource_Quotas.md).

The costs are specific to data:

- **No data locality.**
  Compute and storage are separate, so all input is read from object storage over the network; see [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md).
- **No external shuffle service.**
  On YARN, a node-level service keeps shuffle files alive after an executor exits; on Kubernetes, shuffle files live and die with the executor pod.
- **Pod startup and scheduling latency** for jobs that create hundreds of pods, plus the risk of many drivers starting at once and starving each other's executors.
- **Operational surface:** operators, CRDs, RBAC, storage classes and node pools that a managed service would hide.

How Spark itself is deployed and tuned across cluster managers is in [Spark Deployment and Operations](../08-Batch-Processing/08-Spark-Deployment-and-Operations.md).

### Spark on Kubernetes

```mermaid
sequenceDiagram
    participant U as CI or Airflow
    participant API as Kubernetes API
    participant OP as Spark Operator
    participant D as Driver pod
    participant E as Executor pods
    U->>API: apply SparkApplication
    API-->>OP: watch event
    OP->>API: spark-submit creates driver pod
    D->>API: request executor pods
    API-->>E: schedule on executor node pool
    E->>D: register, run tasks, shuffle on local disk
    D->>API: delete executors when done
    OP->>API: update SparkApplication status
```

Spark has a native Kubernetes scheduler backend: `spark-submit --master k8s://...` creates a driver pod, and the driver asks the API server for executor pods directly.
The Kubeflow Spark Operator wraps this in a `SparkApplication` custom resource (`sparkoperator.k8s.io/v1beta2`), adding declarative specs, retries, scheduled applications and status in the Kubernetes API, so Airflow or GitOps tools manage Spark jobs like any other resource.

The settings that matter on Kubernetes, all from the Spark 4.3.0 documentation:

| Concern | Setting | Why |
| :--- | :--- | :--- |
| Dynamic allocation | `spark.dynamicAllocation.shuffleTracking.enabled=true` | Kubernetes has no external shuffle service, so Spark keeps executors that hold live shuffle data |
| Graceful scale-down and spot | `spark.decommission.enabled`, `spark.storage.decommission.enabled`, `.shuffleBlocks.enabled`, `.rddBlocks.enabled` | A decommissioning executor migrates its blocks to peers instead of losing them |
| Last-resort block storage | `spark.storage.decommission.fallbackStorage.path` (for example an `s3a://` path) | Blocks survive even when no peer can take them; Spark does not clean it up, so set a bucket TTL |
| Shuffle disk that outlives a pod | `spark.kubernetes.executor.volumes.persistentVolumeClaim.<name>.options.claimName=OnDemand` with `spark.kubernetes.driver.ownPersistentVolumeClaim`, `reusePersistentVolumeClaim` and `spark.shuffle.sort.io.plugin.class=org.apache.spark.shuffle.KubernetesLocalDiskShuffleDataIO` | The driver owns per-executor PVCs and hands them to replacement executors; PVC reuse alone only saves provisioning time, and the Kubernetes shuffle I/O plugin is what recovers the shuffle data left on the reused volume |
| Spill and shuffle location | Volumes named `spark-local-dir-*` | Spark uses them as local directories instead of the container's writable layer |
| Memory overhead | `spark.executor.memoryOverheadFactor` (default 0.10, or 0.40 for non-JVM jobs on Kubernetes), minimum `spark.executor.minMemoryOverhead` (384 MiB) | The pod's memory request is heap plus overhead; PySpark workers and native memory live in the overhead |
| Pod details Spark has no setting for | `spark.kubernetes.{driver,executor}.podTemplateFile` | Tolerations, affinities, sidecars, init containers |

Batch scheduling is the other gap.
The default Kubernetes scheduler places pods one at a time, so ten drivers can start, each create some executors, and together exhaust the cluster with none able to finish.
Spark documents integrations with Volcano and Apache YuniKorn, which add gang scheduling and queue-based fair sharing so a job starts only when its minimum resources are available.

### Flink on Kubernetes

The Apache Flink Kubernetes Operator (1.16 at the time of writing) manages `FlinkDeployment` resources (`flink.apache.org/v1beta1`): one JobManager deployment and its TaskManagers, normally running one job in application mode.
Its value is lifecycle management for stateful streaming jobs:

- **Upgrades with state.**
  Changing the spec triggers an upgrade according to `job.upgradeMode`: `savepoint` takes a savepoint, stops the job and restores from it; `last-state` restores from the latest checkpoint or savepoint (faster, and usable when the job cannot take a savepoint); `stateless` starts with empty state.
- **High availability** through Kubernetes-based leader election and an HA storage directory, so a JobManager restart recovers the job.
- **Desired state** `running` or `suspended`, plus nonce fields that trigger savepoints or redeploys declaratively.
- **Resources** through `jobManager.resources` and `taskManager.resources`, which take standard Kubernetes requests and limits; the older `resource` field (`cpu`, `memory`) is deprecated in the 1.16 reference.

Flink's state lives in RocksDB on TaskManager local disk and in checkpoints in object storage, so TaskManager pods need fast local disk sized for state and a checkpoint interval that bounds the work lost on a pod failure.
Flink internals are in [Apache Flink Deep Dive](../09-Stream-Processing/08-Apache-Flink-Deep-Dive.md) and state handling in [Stateful Stream Processing](../09-Stream-Processing/03-Stateful-Stream-Processing.md).

### Airflow on Kubernetes

Airflow uses Kubernetes in two independent ways, often together:

- **KubernetesExecutor** runs each task instance in its own pod, created when the task is scheduled and deleted after.
  It gives per-task isolation and zero idle workers, at the cost of pod startup latency per task.
  In Airflow 3, the hybrid CeleryKubernetesExecutor is gone; instead the `executor` setting lists several executors (for example Celery and Kubernetes) and individual tasks pick one with the operator's `executor` argument.
- **KubernetesPodOperator** runs any container image as a task, from any executor.
  It is the standard way to keep heavy dependencies out of the Airflow image: the pipeline code ships in its own image, tagged by commit, and Airflow only orchestrates.

Airflow's own components (API server, scheduler, DAG processor, triggerer) run as deployments, usually from the official Helm chart, with task logs shipped to object storage because task pods are deleted; see [Apache Airflow Architecture](../10-Orchestration/02-Apache-Airflow-Architecture.md) and The Distinguished Engineer's [Helm Package Manager](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/07-Infrastructure-and-Orchestration/Helm-Package-Manager.md).

### Requests, limits and node pools

The scheduler places pods by **requests**; the kubelet enforces **limits**.
For data pods three rules prevent most trouble:

- **Memory limit equals memory request.**
  On a node under memory pressure the kubelet evicts pods using more than their request first, and a container above its limit is OOM-killed; with the two equal, a pod can never exceed what the scheduler reserved for it, so its only memory failure mode is a deterministic OOM kill at a known size.
- **Be deliberate about CPU limits.**
  A CPU limit throttles the container through CFS quotas even when the node is idle, which slows JVM garbage collection and tail tasks; many platforms set CPU requests for scheduling and leave CPU limits off for executors.
- **Separate node pools by role.**
  Drivers, JobManagers and Airflow components on on-demand nodes, because losing them loses the job; executors and TaskManagers on spot or preemptible pools with taints and tolerations so only interruption-tolerant pods land there.
  Advanced placement (affinity, topology spread) is covered in [Advanced Scheduling and Topology-Aware Placement](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_02_Advanced_Scheduling_and_Topology_Aware_Placement.md).

### Shuffle storage and local disks

Where a job writes shuffle, spill and state determines both performance and survival:

| Option | Speed | Survives pod loss | Caveat |
| :--- | :--- | :--- | :--- |
| Container writable layer | Slow | No | Counts toward ephemeral-storage; avoid |
| `emptyDir` on node disk | Node-disk speed | No | Pods are evicted when node ephemeral storage runs out |
| `emptyDir` with `medium: Memory` (tmpfs) | Fastest | No | Counts against the pod's memory limit; raise memory overhead |
| Local NVMe instance storage | Fast | No (dies with the node) | Needs node setup and a storage class or host path |
| On-demand PVC (network block storage) | Slower than local | Yes, with PVC reuse | Attach and detach latency; zonal |
| Fallback storage in object store | Slow | Yes | Last resort for decommissioned blocks |

Size local disk from the job's shuffle volume per executor, not from defaults, and set `ephemeral-storage` requests so the scheduler accounts for it.

### Spot and preemptible interruptions

Spot capacity is cheaper because the provider can reclaim it with short notice, and Kubernetes turns that notice into a node drain that sends pods SIGTERM.
What breaks depends on the pod:

- **Spark executor lost:** its shuffle files are lost, so downstream stages hit fetch failures and Spark recomputes the lost map outputs, sometimes whole stages; decommissioning migrates blocks during the notice window, and PVC reuse or fallback storage keeps them when migration cannot finish.
- **Spark driver lost:** the application fails; keep drivers off spot.
- **Flink TaskManager lost:** the job restarts from the last completed checkpoint and reprocesses input since then; frequent interruptions with long checkpoint intervals can stall progress entirely.
- **Airflow task pod lost:** the task fails and is retried, which is safe only if the task is idempotent; see [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md).

The cost model is expected rework: spot is worth it when the discount exceeds the cost of recomputation times the interruption rate, which favors short stages, small shuffles and frequent checkpoints.

### Debugging failing data pods

| Symptom | Where to look | Usual cause | Fix |
| :--- | :--- | :--- | :--- |
| Pod `Pending` | `kubectl describe pod` events | Requests exceed any node's allocatable, quota exhausted, no toleration for the tainted pool | Resize requests to fit nodes, raise quota, add tolerations |
| `OOMKilled`, exit code 137 | `kubectl describe pod` last state | Container exceeded its memory limit: overhead too small (PySpark, Arrow, RocksDB, tmpfs) | Raise overhead or factor, reduce partition size, fix skew |
| `Evicted` | Pod status message, node events | Node ran out of ephemeral storage or memory | Set ephemeral-storage requests, move spill to a sized volume, memory limit equal to request |
| `ImagePullBackOff` | Events | Wrong tag or registry credentials | Immutable tags from CI, image pull secrets |
| `CrashLoopBackOff` | `kubectl logs --previous` | Application error at startup, bad config | Read the previous container's logs |
| Driver cannot create executors | Driver log | Service account lacks RBAC on pods | Role allowing create, list, watch and delete of pods in the namespace |
| `FetchFailed`, executor lost | Spark UI, driver log, events | Executor killed (OOM, spot, eviction) and its shuffle lost | Find why the executor died first; then decommissioning or PVC reuse |
| Job slow but healthy | Spark UI, `kubectl top pod` | CPU throttling from limits, skew, small files | Remove CPU limits, fix skew per [Spark Joins and Data Skew](../08-Batch-Processing/05-Spark-Joins-and-Data-Skew.md) |

The sequence is always the same: pod status, then events, then the previous container's logs, then the engine's own UI.
`kubectl get events --sort-by=.lastTimestamp -n <namespace>` shows scheduling, eviction and pull failures that application logs never contain; [kubectl and jq](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/19-Containers-CI-and-Cloud/kubectl-and-jq.md) covers the command-line side.

## Worked examples

### Example 1: sizing executors to tile a node

The script packs executor pods onto a 16 vCPU, 128 GiB node, assuming 1 vCPU and 8 GiB are reserved for the kubelet, system daemons and daemonsets (measure your own allocatable with `kubectl describe node`).

```python
NODE_CPU, NODE_MEM_GIB = 16, 128
RESERVED_CPU, RESERVED_MEM_GIB = 1.0, 8.0
MIN_OVERHEAD_MIB = 384                     # spark.executor.minMemoryOverhead default

alloc_cpu = NODE_CPU - RESERVED_CPU
alloc_mib = int((NODE_MEM_GIB - RESERVED_MEM_GIB) * 1024)

def plan(cores, overhead_factor):
    per_node = math.floor(alloc_cpu / cores)
    pod_mib = alloc_mib // per_node
    heap_mib = math.floor(pod_mib / (1 + overhead_factor))
    overhead = max(math.ceil(heap_mib * overhead_factor), MIN_OVERHEAD_MIB)
    while heap_mib + overhead > pod_mib:
        heap_mib -= 1
        overhead = max(math.ceil(heap_mib * overhead_factor), MIN_OVERHEAD_MIB)
    ...
```

Output (`uv run --no-project python sizing.py`):

```text
allocatable per node: 15 vCPU, 122880 MiB
cores=4 factor=0.10: 3 executors/node, spark.executor.memory=37236m overhead=3724m pod_request=40960Mi, idle_cpu_per_node=3
cores=5 factor=0.10: 3 executors/node, spark.executor.memory=37236m overhead=3724m pod_request=40960Mi, idle_cpu_per_node=0
cores=5 factor=0.40: 3 executors/node, spark.executor.memory=29257m overhead=11703m pod_request=40960Mi, idle_cpu_per_node=0
```

The habitual 4-core executor strands 3 of 15 allocatable vCPUs on every node, 20% of the CPU you pay for, because 15 is not a multiple of 4; 5 cores tiles the node exactly.
Sizing must start from allocatable, not from the instance's advertised size, or the last executor on each node never schedules and sits `Pending`.
For a PySpark job with Python UDFs the 0.40 non-JVM default moves 8 GiB per executor from heap to overhead, because Python worker processes live outside the JVM heap but inside the pod's memory limit; leaving the factor at 0.10 for such jobs is the classic cause of `OOMKilled` executors with a healthy-looking heap.

### Example 2: a SparkApplication for a daily batch job

The manifest is illustrative (no cluster was available) but was validated against the `SparkApplication` CRD schema from the kubeflow/spark-operator repository, with unknown fields treated as errors: `SparkApplication v1beta2: 0 schema error(s)`.

```yaml
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: daily-orders-2026-03-01
  namespace: data-batch
spec:
  type: Python
  mode: cluster
  image: registry.example.com/data/orders-etl:3f9c2e1   # immutable tag = git SHA
  mainApplicationFile: local:///opt/app/jobs/daily_orders.py
  arguments: ["--ds", "2026-03-01"]
  sparkVersion: "4.3.0"
  restartPolicy:
    type: OnFailure
    onFailureRetries: 2
    onFailureRetryInterval: 60
    onSubmissionFailureRetries: 3
    onSubmissionFailureRetryInterval: 30
  sparkConf:
    spark.dynamicAllocation.shuffleTracking.enabled: "true"
    spark.decommission.enabled: "true"
    spark.storage.decommission.enabled: "true"
    spark.storage.decommission.shuffleBlocks.enabled: "true"
    spark.storage.decommission.rddBlocks.enabled: "true"
    spark.storage.decommission.fallbackStorage.path: "s3a://example-spark-fallback/daily-orders/"
    spark.kubernetes.driver.ownPersistentVolumeClaim: "true"
    spark.kubernetes.driver.reusePersistentVolumeClaim: "true"
    spark.kubernetes.driver.waitToReusePersistentVolumeClaim: "true"
    spark.shuffle.sort.io.plugin.class: "org.apache.spark.shuffle.KubernetesLocalDiskShuffleDataIO"
    spark.kubernetes.executor.volumes.persistentVolumeClaim.spark-local-dir-1.options.claimName: "OnDemand"
    spark.kubernetes.executor.volumes.persistentVolumeClaim.spark-local-dir-1.options.storageClass: "fast-ssd"
    spark.kubernetes.executor.volumes.persistentVolumeClaim.spark-local-dir-1.options.sizeLimit: "200Gi"
    spark.kubernetes.executor.volumes.persistentVolumeClaim.spark-local-dir-1.mount.path: "/data/spark-local"
    spark.kubernetes.executor.volumes.persistentVolumeClaim.spark-local-dir-1.mount.readOnly: "false"
  driver:
    cores: 1
    memory: 4g
    serviceAccount: spark-driver
    nodeSelector:
      capacity-type: on-demand          # the driver must not be on spot
  executor:
    cores: 5
    memory: 29257m
    memoryOverhead: 11703m
    nodeSelector:
      capacity-type: spot
  dynamicAllocation:
    enabled: true
    initialExecutors: 6
    minExecutors: 2
    maxExecutors: 60
```

Every block answers a concern from above.
The image tag is a commit SHA, so a rerun of 1 March uses exactly the code that ran then.
The driver is pinned to on-demand nodes and executors to spot, with decommissioning, driver-owned reusable PVCs named `spark-local-dir-1` (so Spark uses them for shuffle and spill) with the Kubernetes shuffle I/O plugin that recovers shuffle files from a reused PVC, and an object-store fallback, so a reclaimed spot node costs a block migration rather than a stage recomputation.
Executor memory comes from Example 1's 5-core, non-JVM plan, so three executors fill a node.
`restartPolicy` retries the whole application twice, which is only safe because the job overwrites its date partition; see [DataOps Principles](01-DataOps-Principles.md).
The label key `capacity-type` is a placeholder; use whatever label your node provisioner sets for spot and on-demand capacity.

### Example 3: a FlinkDeployment with savepoint upgrades

Validated against the `FlinkDeployment` CRD schema from the apache/flink-kubernetes-operator repository: `FlinkDeployment v1beta1: 0 schema error(s)`; the `flinkConfiguration` keys were checked against the Flink 1.20 configuration reference.

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: clickstream-sessionizer
  namespace: data-streaming
spec:
  image: flink:1.20
  flinkVersion: v1_20
  serviceAccount: flink
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "4"
    state.backend.type: rocksdb
    execution.checkpointing.interval: 60s
    execution.checkpointing.dir: s3://example-flink/checkpoints/clickstream
    execution.checkpointing.savepoint-dir: s3://example-flink/savepoints/clickstream
    high-availability.type: kubernetes
    high-availability.storageDir: s3://example-flink/ha/clickstream
  jobManager:
    resources:
      requests: {memory: "2048Mi", cpu: "1"}
      limits: {memory: "2048Mi"}
  taskManager:
    resources:
      requests: {memory: "8192Mi", cpu: "4"}
      limits: {memory: "8192Mi"}
  job:
    jarURI: local:///opt/flink/usrlib/sessionizer.jar
    parallelism: 16
    upgradeMode: savepoint
    state: running
```

With 4 slots per TaskManager and parallelism 16, the operator runs four TaskManagers.
`upgradeMode: savepoint` means a new image tag in this spec stops the job with a savepoint and restores the new version from it, so a deploy loses no state; `flinkConfiguration` values pass through to Flink unvalidated by the CRD, so check them against the Flink version's configuration reference.
To show that the schema check is meaningful, a copy with two typos (`upgradMode`, and `parallelism: "sixteen"`) was rejected:

```text
flink_typo.yaml: FlinkDeployment v1beta1: 2 schema error(s)
   spec/job Additional properties are not allowed ('upgradMode' was unexpected)
   spec/job/parallelism 'sixteen' is not of type 'integer'
```

`kubectl apply` (v1.37) defaults to `--validate=strict` and would reject these, but clients that send `ignore` or `warn` field validation let the API server silently drop unknown fields, so a misspelled `upgradMode` would vanish and the job would upgrade with the operator's default mode.
Validating manifests against the CRD schema in CI catches the typo before any client touches the cluster.

### Example 4: running a pipeline step as a pod from Airflow 3

The DAG was executed with Airflow 3.4.0 and `apache-airflow-providers-cncf-kubernetes` 11.1.0 and builds without error (`daily_orders ['load_orders'] KubernetesPodOperator`); it was not run against a cluster.

```python
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

with DAG(dag_id="daily_orders", schedule="@daily", start_date=datetime(2026, 1, 1), catchup=False) as dag:
    KubernetesPodOperator(
        task_id="load_orders",
        name="load-orders",
        namespace="data-batch",
        image="registry.example.com/data/orders-etl:3f9c2e1",
        cmds=["python", "-m", "orders_etl.load"],
        arguments=["--ds", "{{ ds }}"],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "1", "memory": "2Gi"},
            limits={"memory": "2Gi"},
        ),
        get_logs=True,
        on_finish_action="delete_succeeded_pod",
    )
```

The task's code and dependencies live in their own image, so the Airflow image stays small and upgrading a library in one pipeline cannot break another.
The logical date is passed as an argument (`{{ ds }}`), never read from the clock inside the container, so retries and backfills work.
Memory request and limit are equal and there is no CPU limit, per the rules above.
`delete_succeeded_pod` keeps failed pods for inspection with `kubectl describe` and `kubectl logs` while cleaning up successes.

## Pitfalls

- Sizing executors from the instance size instead of node allocatable, leaving the last executor per node unschedulable.
- Running PySpark on Kubernetes with the JVM overhead assumptions, then chasing `OOMKilled` executors whose heap looks fine.
- Enabling dynamic allocation without shuffle tracking, or assuming an external shuffle service exists.
- Putting drivers or Flink JobManagers on spot nodes.
- Using spot executors for shuffle-heavy jobs without decommissioning, PVC reuse or fallback storage, then paying for repeated stage recomputation.
- Writing shuffle and spill to the container's writable layer, which triggers ephemeral-storage evictions.
- Using tmpfs local directories without raising memory overhead, so shuffle files count against the memory limit.
- Setting CPU limits on executors and blaming Spark for slow, throttled tasks.
- Starting many Spark applications at once with the default scheduler, so partial allocations deadlock the cluster; use gang scheduling or queues.
- Deploying custom resources without schema validation in CI, so a client with lenient field validation silently prunes misspelled fields.
- Reading only application logs when debugging, and missing the scheduling and eviction events that explain the failure.

## Interview questions

> [!question]- ops-k8s-operator-why | What does the Spark Operator add over spark-submit with a k8s master?
> A `SparkApplication` custom resource with declarative spec, retries, scheduling and status in the Kubernetes API.
> Orchestrators and GitOps tools can then manage Spark jobs like any other resource instead of shelling out to spark-submit.

> [!question]- ops-k8s-shuffle-tracking | Why does Spark dynamic allocation on Kubernetes need shuffle tracking?
> Kubernetes has no external shuffle service, so shuffle files die with the executor pod.
> Shuffle tracking keeps executors that hold live shuffle data until it is no longer needed.

> [!question]- ops-k8s-overhead | Why do PySpark executors get OOMKilled on Kubernetes while the JVM heap looks healthy?
> Python workers, Arrow buffers and native memory live outside the heap but inside the pod's memory limit.
> Spark's non-JVM default overhead factor on Kubernetes is 0.40, not 0.10; size overhead for it.

> [!question]- ops-k8s-tiling | A node has 15 allocatable vCPUs. Why might 5-core executors beat 4-core ones?
> Three 5-core executors use all 15 vCPUs, while three 4-core executors strand 3 vCPUs per node.
> Size executors to divide node allocatable CPU and memory exactly.

> [!question]- ops-k8s-spot | What happens when a spot node running Spark executors is reclaimed, and how do you mitigate it?
> The executors' shuffle files are lost, causing fetch failures and recomputation of map stages.
> Enable decommissioning to migrate blocks, reuse driver-owned PVCs, configure fallback storage, and keep drivers on on-demand nodes.

> [!question]- ops-k8s-flink-upgrade | What do the Flink operator's upgrade modes mean?
> `savepoint` stops with a savepoint and restores from it, `last-state` restores from the latest checkpoint or savepoint, and `stateless` starts with empty state.
> Stateful production jobs normally use `savepoint` or `last-state`.

> [!question]- ops-k8s-airflow-modes | KubernetesExecutor versus KubernetesPodOperator: what is the difference?
> The executor runs every Airflow task instance in its own pod; the operator runs an arbitrary container image as one task from any executor.
> The operator keeps pipeline dependencies out of the Airflow image.

> [!question]- ops-k8s-limits | Why set memory limit equal to request, and often omit CPU limits, for data pods?
> With equal memory, the pod never uses more than the scheduler reserved, so it is not an early eviction target under node pressure and fails only by a predictable OOM kill.
> CPU limits throttle through CFS quotas even on idle nodes, slowing GC and tail tasks.

> [!question]- ops-k8s-gang | Why can many Spark jobs starting together deadlock a cluster, and what fixes it?
> Each driver grabs resources and starts some executors, leaving none with enough to finish.
> Gang scheduling and queues (Volcano or YuniKorn) start a job only when its minimum resources are available.

> [!question]- ops-k8s-debug-order | A data pod failed. In what order do you investigate?
> Pod status and last state, then `kubectl get events`, then `kubectl logs --previous`, then the engine's own UI.
> Scheduling, eviction and OOM causes appear in status and events, not in application logs.

## Further reading

- Apache Spark documentation, [Running Spark on Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html) and [Configuration](https://spark.apache.org/docs/latest/configuration.html) (dynamic allocation and decommissioning).
- Kubeflow Spark Operator, [Writing a SparkApplication](https://spark.kubeflow.org/en/latest/user-guide/writing-sparkapplication.html).
- Apache Flink Kubernetes Operator, [custom resource overview](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-stable/docs/custom-resource/overview/).
- Apache Airflow, [Executors](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/index.html) and the [KubernetesPodOperator](https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html).
- Kubernetes documentation, [Resource management for pods and containers](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/).
- [Cloud Cost Optimization](../12-Cloud-Data-Platforms/07-Cloud-Cost-Optimization.md) - spot economics and rightsizing across services.

## Related in the library

- [Kubernetes Control Loop Internals](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_01_Kubernetes_Control_Loop_Internals.md) - controllers, reconciliation and the API server.
- [Advanced Scheduling and Topology-Aware Placement](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_02_Advanced_Scheduling_and_Topology_Aware_Placement.md) - affinity, taints and topology spread.
- [Autoscaling at Scale: HPA, KEDA and Karpenter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_04_Autoscaling_at_Scale_HPA_KEDA_and_Karpenter.md) - pod and node autoscaling, spot provisioning.
- [Multi-Tenancy, Isolation and Resource Quotas](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_05_Kubernetes_and_Platform_Engineering/Chapter_05_Multi_Tenancy_Isolation_and_Resource_Quotas.md) - namespaces, quotas and priority.
- [Kubernetes Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/07-Infrastructure-and-Orchestration/Kubernetes-Architecture.md) - control plane, operators, CRDs and CSI storage.
- [Helm Package Manager](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/07-Infrastructure-and-Orchestration/Helm-Package-Manager.md) - charts used to install operators and Airflow.
- [kubectl and jq](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/19-Containers-CI-and-Cloud/kubectl-and-jq.md) - command-line inspection of pods and events.
