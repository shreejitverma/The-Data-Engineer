---
type: concept
track: [pipelines, platform, ml]
tier: core
status: solid
prereqs: [spark-rdds-dataframes-and-datasets, python-for-data-engineering]
est_hours: 2.5
aliases: [PySpark, pandas UDF, Arrow UDF, PySpark testing, Py4J]
sources: [Apache Spark 4.3.0 docs - PySpark Overview https://spark.apache.org/docs/latest/api/python/index.html, Apache Spark 4.3.0 docs - Apache Arrow in PySpark https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html, Apache Spark 4.3.0 docs - Python Package Management https://spark.apache.org/docs/latest/api/python/tutorial/python_packaging.html, Apache Spark 4.3.0 docs - Testing PySpark https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html, Apache Spark 4.3.0 docs - Configuration https://spark.apache.org/docs/latest/configuration.html, Examples executed on PySpark 4.3.0 local mode with Python 3.12 and pandas 2.x and pytest]
---

# PySpark in Practice

## TL;DR

- PySpark is a Python client for a JVM engine: the driver talks to the JVM through Py4J (or to a remote server through Spark Connect), and executors start Python worker processes only when your code needs Python, such as UDFs, RDD lambdas and `mapInPandas`.
- Anything expressed with `pyspark.sql.functions` runs entirely in the JVM at Scala speed; a UDF ships every row to a Python worker and back, blocks pushdown, and breaks whole-stage code generation.
- Prefer built-ins, then pandas UDFs or Arrow-optimized Python UDFs (the default for `udf` in Spark 4.3.0), and use classic pickled row-at-a-time UDFs only when nothing else fits.
- Write transformations as pure `DataFrame -> DataFrame` functions, test them with a session-scoped local `SparkSession` fixture and `assertDataFrameEqual`, and keep I/O and configuration in a thin entry point.
- Ship dependencies as a packed environment (`--archives` with venv-pack, conda-pack or PEX), not by installing libraries on cluster nodes by hand.

## Learning objectives

- Explain the Python-to-JVM boundary, where Python actually runs, and what crossing it costs.
- Compare Python UDFs, Arrow-optimized UDFs, pandas UDFs and built-in functions by plan and speed.
- Test PySpark code with local sessions and fixtures.
- Structure, package and ship PySpark projects for production.

## Core concepts

### Recap and scope

The-Distinguished-Engineer's [Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) note explains the PySpark serialization bottleneck and includes a driver script.
General Python engineering for data work (typing, packaging, environments) is in [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md), and Arrow itself in [Apache Arrow and In-Memory Columnar Data](../05-Storage-and-File-Formats/05-Apache-Arrow-and-In-Memory-Columnar-Data.md).
This note is the working practice: where Python runs, which UDF type to choose, how to test, and how to lay out and ship a project.

### Where Python runs

```mermaid
flowchart LR
    subgraph Driver host
        PYD[Python driver program] -->|Py4J calls build the plan| JVMD[Driver JVM: Catalyst, scheduler]
    end
    subgraph Executor host
        JVME[Executor JVM: scans, joins, shuffles] -->|rows or Arrow batches over a local socket| PW[Python worker processes]
        PW -->|results| JVME
    end
    JVMD -->|tasks| JVME
    C[Spark Connect client] -.->|unresolved plans over gRPC| JVMD
```

On the driver, `df.filter(...)` and `groupBy(...)` are thin wrappers: Py4J forwards each call to the JVM, which builds the same logical plan a Scala program would.
That is why PySpark DataFrame code that uses only built-in functions runs at the same speed as Scala.
On executors, Python runs only when the plan contains a Python node: `BatchEvalPython` (pickled UDF), `ArrowEvalPython` (pandas or Arrow-optimized UDF), `MapInPandas`, `FlatMapGroupsInPandas`, or an RDD lambda.
Then the executor starts Python worker processes (reused across tasks when `spark.python.worker.reuse` is `true`, the default), streams input to them over a local socket, and reads results back.
The costs at that boundary: serialization in both directions, Python interpretation, a break in whole-stage codegen, lost predicate pushdown through the UDF (see [Spark SQL, Catalyst and Tungsten](03-Spark-SQL-Catalyst-and-Tungsten.md)), and Python process memory that counts against executor overhead, not heap (see [Spark Memory and Performance Tuning](06-Spark-Memory-and-Performance-Tuning.md)).
With Spark Connect, the driver-side Py4J hop is replaced by a gRPC client, but executors still run Python workers in the same way (see [Spark Deployment and Operations](08-Spark-Deployment-and-Operations.md)).

### The function ladder

Choose the highest rung that can express the logic.

| Rung | What it is | Plan node | When to use |
| :--- | :--- | :--- | :--- |
| 1. Built-in functions and SQL | `F.when`, `F.regexp_extract`, `F.transform`, higher-order functions on arrays and maps | none (JVM codegen) | Always first; the function library covers most needs |
| 2. pandas UDF | `@pandas_udf` over `pd.Series` batches | `ArrowEvalPython` | Vectorizable numeric or string logic, calling NumPy or a model |
| 3. Arrow-optimized Python UDF | `udf(f, useArrow=True)`, the default in Spark 4.3.0 | `ArrowEvalPython` | Row-at-a-time logic that is hard to vectorize |
| 4. Pickled Python UDF | `udf(f, useArrow=False)` | `BatchEvalPython` | Only when Arrow conversion of the types misbehaves |
| 5. Partition functions | `mapInPandas`, `mapInArrow`, `applyInPandas` | `MapInPandas`, `FlatMapGroupsInPandas` | Per-partition or per-group processing with arbitrary Python |

In Spark 4.3.0, `spark.sql.execution.pythonUDF.arrow.enabled` is `true` (verified on a running session), so a plain `@udf` already uses Arrow batches; the configuration table says the option exists since 3.4.
Arrow batches default to `spark.sql.execution.arrow.maxRecordsPerBatch` = 10,000 rows, which bounds Python-side memory per batch; lower it for wide rows.
`spark.sql.execution.arrow.pyspark.enabled` (default `true`) separately makes `toPandas()` and `createDataFrame(pandas_df)` use Arrow.

Higher-order functions are the most underused rung-1 tool: `F.transform`, `F.filter`, `F.aggregate` and `F.exists` operate on array elements inside the JVM, which removes the most common excuse for a UDF ("I need to loop over the array").

### Testing

PySpark code is testable like any Python code if transformations are pure functions of DataFrames.

- One `SparkSession` per test session (a `scope="session"` pytest fixture), because JVM start-up takes seconds.
- `local[2]` rather than `local[1]`, so code that only works with one partition fails in tests.
- Small `spark.sql.shuffle.partitions` (for example 2) so tests do not schedule 200 empty tasks per shuffle.
- A fixed `spark.sql.session.timeZone` (for example UTC) and a fixed `TZ` for the test process, so timestamp tests do not depend on the laptop; the session setting alone is not enough, because naive Python `datetime` values in test data are converted to `TimestampType` using the Python process's local time zone.
- `pyspark.testing.assertDataFrameEqual` compares schema and rows and ignores row order by default; `assertSchemaEqual` checks schemas alone.
- Test data built inline with an explicit DDL schema string, so a test documents its input.

Unit tests prove logic on tiny data; they do not prove performance or behavior at scale.
Add a small number of integration tests that run the real entry point against a sample in the real storage format, and data-quality checks in the pipeline itself (see [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md)).

### Project structure

```text
orders_job/
  pyproject.toml
  src/orders_job/
    __init__.py
    transforms.py     # pure DataFrame -> DataFrame functions, no I/O
    io.py             # readers and writers: paths, formats, table names
    main.py           # argparse, config, SparkSession, wiring
  tests/
    conftest.py       # session-scoped SparkSession fixture
    test_transforms.py
```

- Keep `SparkSession` creation in the entry point and pass `spark` or DataFrames into functions; modules that create sessions at import time cannot be tested or reused.
- Keep paths, dates and table names as parameters, so the same job runs a daily partition, a backfill range or a test fixture (see [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md)).
- Chain steps with `df.transform(step)` so the pipeline reads top to bottom and each step has a test.
- Pin `pyspark` to the cluster's Spark version in development; a 4.3 client against a 3.5 cluster fails in confusing ways.

### Shipping dependencies

Spark's packaging guide gives four mechanisms.
`--py-files` (or `spark.submit.pyFiles`) ships `.py`, `.zip` and `.egg` files, but not wheels, so it cannot carry packages with native code such as pandas or PyArrow.
For real dependencies, pack an environment and ship it with `--archives`: venv-pack (needs the same Python interpreter on every node), conda-pack (packs its own interpreter) or PEX (shipped with `--files`).

```bash
python -m venv pyspark_venv && source pyspark_venv/bin/activate
pip install pyarrow pandas venv-pack ./orders_job
venv-pack -o pyspark_venv.tar.gz
export PYSPARK_PYTHON=./environment/bin/python
spark-submit --archives pyspark_venv.tar.gz#environment src/orders_job/main.py --date 2026-01-01
```

This is illustrative; managed platforms (Databricks, EMR, Google Managed Service for Apache Spark) layer their own library and image mechanisms on top, and container images are the equivalent on Kubernetes.

## Worked examples

All examples ran on PySpark 4.3.0 in `local[4]` mode with Python 3.12.

> [!WARNING]
> With pandas 3.0 installed, PySpark 4.3.0 prints `FutureWarning: PySpark does not yet fully support pandas >= 3.0.0 ... It is recommended to use pandas < 3.0.0 for now.`
> The examples therefore pin `pandas<3`; check the PySpark release notes before upgrading pandas in a Spark image.

### Example 1: four ways to compute price times 1.2, and their plans

```python
def with_tax_py(p): return p * 1.2 if p is not None else None
py_pickle  = udf(with_tax_py, "double", useArrow=False)
py_arrow   = udf(with_tax_py, "double", useArrow=True)
py_default = udf(with_tax_py, "double")

@pandas_udf("double")
def with_tax_pd(p: pd.Series) -> pd.Series:
    return p * 1.2
```

```text
pythonUDF.arrow.enabled = true
built-in expression            ['*(1) Project [(price#3 * 1.2) AS t#8]']
pandas_udf                     ['*(1) Project [pythonUDF0#11 AS t#10]', '+- ArrowEvalPython [with_tax_pd(price#3)#4], [pythonUDF0#11]']
python udf (useArrow=False)    ['*(2) Project [pythonUDF0#13 AS t#12]', '+- BatchEvalPython [with_tax_py(price#3)#5], [pythonUDF0#13]']
python udf (useArrow=True)     ['*(1) Project [pythonUDF0#15 AS t#14]', '+- ArrowEvalPython [with_tax_py(price#3)#6], [pythonUDF0#15]']
python udf (default)           ['*(1) Project [pythonUDF0#17 AS t#16]', '+- ArrowEvalPython [with_tax_py(price#3)#7], [pythonUDF0#17]']
```

Only the built-in stays a single JVM projection.
Every UDF adds a Python evaluation node, and the default `udf` already uses Arrow in this version.

### Example 2: what the boundary costs

`SELECT sum(<expression>)` over five million Parquet rows, best of three runs, on four local cores:

```text
built-in expression              0.40s
pandas_udf                       2.99s
python udf (useArrow=False)      4.45s
python udf (useArrow=True)       2.87s
```

The built-in is about seven times faster than the best UDF; Arrow batching saves about a third relative to pickled rows.
On a cluster the ratios shift with row width and function cost, but the ordering holds, and the UDF versions also lose pushdown and codegen.
These are local, indicative timings.

### Example 3: toPandas with and without Arrow

```text
arrow=true: 7.11s rows=1000000
arrow=false: 18.83s rows=1000000
```

Arrow transfers column batches instead of pickled rows, so the same one-million-row conversion took less than half the time.
Either way, the result must fit in driver memory; `toPandas()` is for small, already-aggregated results.

### Example 4: a tested transformation module

`src/orders_job/transforms.py`:

```python
from pyspark.sql import DataFrame, Window, functions as F


def latest_per_order(orders: DataFrame) -> DataFrame:
    """Keep the most recent version of each order; ties broken by ingest_seq."""
    w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("ingest_seq").desc())
    return orders.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")


def revenue_by_day(orders: DataFrame) -> DataFrame:
    return (orders.where(F.col("status") != "cancelled")
            .groupBy(F.to_date("updated_at").alias("day"))
            .agg(F.sum("amount").alias("revenue")))
```

`tests/conftest.py`:

```python
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder.master("local[2]")
               .appName("unit-tests")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .getOrCreate())
    yield session
    session.stop()
```

`tests/test_transforms.py`:

```python
from datetime import datetime

from pyspark.testing import assertDataFrameEqual

from orders_job.transforms import latest_per_order, revenue_by_day

SCHEMA = "order_id int, status string, amount double, updated_at timestamp, ingest_seq int"


def test_latest_per_order_breaks_ties_by_ingest_seq(spark):
    t = datetime(2026, 1, 1, 10, 0)
    orders = spark.createDataFrame(
        [(1, "placed", 10.0, t, 1), (1, "paid", 10.0, t, 2), (2, "placed", 5.0, t, 3)], SCHEMA)
    expected = spark.createDataFrame([(1, "paid", 10.0, t, 2), (2, "placed", 5.0, t, 3)], SCHEMA)
    assertDataFrameEqual(latest_per_order(orders), expected)


def test_revenue_excludes_cancelled(spark):
    orders = spark.createDataFrame(
        [(1, "paid", 10.0, datetime(2026, 1, 1, 9), 1),
         (2, "cancelled", 99.0, datetime(2026, 1, 1, 9), 2),
         (3, "paid", 5.5, datetime(2026, 1, 2, 9), 3)], SCHEMA)
    expected = spark.createDataFrame(
        [(datetime(2026, 1, 1).date(), 10.0), (datetime(2026, 1, 2).date(), 5.5)], "day date, revenue double")
    assertDataFrameEqual(revenue_by_day(orders), expected)
```

```text
$ PYTHONPATH=src python -m pytest -q tests
..                                                                       [100%]
2 passed in 85.35s (0:01:25)
```

The first test pins the tie-breaking rule that makes deduplication deterministic, the bug class described in [Window Functions](../02-SQL/07-Window-Functions.md).
Most of the 85 seconds is JVM start-up and first-query compilation on a cold machine, which is why the fixture is session-scoped; add tests to the same session rather than starting new ones.

## Pitfalls

- Writing a UDF for logic that `pyspark.sql.functions` or a higher-order function already provides, and losing pushdown, codegen and an order of magnitude of speed.
- Calling `collect()` or `toPandas()` inside a loop or on unaggregated data.
- Using Python loops over `df.collect()` to drive per-row Spark jobs instead of one set-based transformation.
- Creating a `SparkSession` at import time in library modules, which makes them untestable and couples them to one configuration.
- Running PySpark with many cores per executor and default overhead, so Python workers get the container killed.
- Shipping dependencies with `--py-files` when they include native wheels, then debugging import errors on executors.
- Letting the local `pyspark` version drift from the cluster's Spark version, or upgrading pandas past what PySpark supports.
- Testing with `local[1]` and one partition, so bugs that depend on partitioning or ordering never show up.
- Comparing DataFrames in tests with `collect()` in arbitrary order instead of `assertDataFrameEqual`.

## Interview questions

> [!question]- batch-pyspark-where-python-runs | In a PySpark job that uses only built-in DataFrame functions, where does Python code run?
> Only on the driver, to build the plan through Py4J.
> Executors run the plan entirely in the JVM, so no Python worker is started and performance matches Scala.

> [!question]- batch-pyspark-udf-cost | What does a Python UDF cost beyond the Python execution itself?
> Rows are serialized to a Python worker and back, whole-stage codegen breaks at the Python node, predicates through the UDF cannot be pushed into the scan, and the workers' memory counts against executor overhead.

> [!question]- batch-pyspark-udf-ladder | In what order should you reach for built-ins, pandas UDFs, Arrow Python UDFs and pickled UDFs?
> Built-in functions and higher-order functions first, then pandas UDFs for vectorizable logic, then Arrow-optimized row UDFs, and pickled UDFs last.
> Each step down adds Python overhead and removes optimizer visibility.

> [!question]- batch-pyspark-arrow-default | In Spark 4.3, does a plain @udf use Arrow?
> Yes.
> `spark.sql.execution.pythonUDF.arrow.enabled` is `true`, so the plan shows `ArrowEvalPython`; pass `useArrow=False` to get the pickled `BatchEvalPython` path.

> [!question]- batch-pyspark-test-fixture | How do you set up fast, reliable PySpark unit tests?
> A session-scoped pytest fixture creating `local[2]` with few shuffle partitions, the UI off and a fixed session time zone.
> Pure transformation functions with inline DDL-typed inputs, and `assertDataFrameEqual` for order-insensitive comparison.

> [!question]- batch-pyspark-shipping-deps | Why can --py-files not ship pandas to executors, and what do you use instead?
> `--py-files` handles `.py`, `.zip` and `.egg` files but not wheels, so packages with native code cannot be shipped that way.
> Pack an environment with venv-pack, conda-pack or PEX and ship it with `--archives` or `--files`, pointing `PYSPARK_PYTHON` at it.

> [!question]- batch-pyspark-array-loop | A teammate writes a UDF to loop over an array column and keep elements above a threshold. What do you suggest?
> `F.filter(col, lambda x: x > threshold)`, a higher-order function that runs in the JVM.
> It keeps the plan optimizable and avoids Python workers entirely.

> [!question]- batch-pyspark-structure | How should a production PySpark job be structured?
> Pure `DataFrame -> DataFrame` transformation functions with no I/O, a separate I/O module, and a thin entry point that parses parameters, creates the session and wires steps with `transform`.
> Dates and paths are parameters so the same code serves daily runs, backfills and tests.

## Further reading

- Apache Spark documentation, [Apache Arrow in PySpark](https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html) - pandas UDFs, Arrow conversion and batch sizes.
- Apache Spark documentation, [Python Package Management](https://spark.apache.org/docs/latest/api/python/tutorial/python_packaging.html) - `--py-files`, conda-pack, venv-pack and PEX.
- Apache Spark documentation, [Testing PySpark](https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html) - `assertDataFrameEqual` and test setup.
- Apache Spark documentation, [PySpark API reference](https://spark.apache.org/docs/latest/api/python/index.html) - the function library to search before writing a UDF.
- [DataFrame Libraries and Python Parallelism](11-DataFrame-Libraries-and-Python-Parallelism.md) - when pandas, Polars, Dask or Ray fit better than Spark.

## Related in the library

- [The-Distinguished-Engineer: Apache Spark](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/08-Big-Data/Apache-Spark.md) - the PySpark serialization bottleneck and a live PySpark driver script.
- [The-Data-Scientist: Scaling Beyond Memory with Dask and PySpark](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/09-Scaling-Beyond-Memory-Dask-and-PySpark.md) - PySpark from the data scientist's side; the archived [Spark notebooks](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/17-Big-Data-and-Cloud/Spark) hold legacy-API practice.
