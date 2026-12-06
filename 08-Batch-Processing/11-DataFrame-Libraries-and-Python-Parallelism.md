---
type: concept
track: [pipelines, platform, ml]
tier: core
status: solid
prereqs: [python-for-data-engineering]
est_hours: 2
aliases: [pandas, Dask, Ray Data, Copy-on-Write, Arrow-backed dtypes, Python parallelism]
sources: [pandas 3.0.0 release notes https://pandas.pydata.org/docs/whatsnew/v3.0.0.html, pandas docs - PyArrow functionality https://pandas.pydata.org/docs/user_guide/pyarrow.html, pandas docs - Copy-on-Write https://pandas.pydata.org/docs/user_guide/copy_on_write.html, Dask docs - DataFrame query optimizer https://docs.dask.org/en/stable/dataframe-optimizer.html, Ray docs - Ray Data overview https://docs.ray.io/en/latest/data/data.html, Python docs - multiprocessing start methods https://docs.python.org/3/library/multiprocessing.html, Examples executed with pandas 3.1.2 and pyarrow 26.0.1 and Dask 2026.11.0 and Ray 2.61.0 and Polars 2.2.0]
---

# DataFrame Libraries and Python Parallelism

## TL;DR

- pandas is single-threaded and eager, and its memory footprint is usually several times the Parquet size, so most "pandas is slow" problems are dtype, copying and row-wise code problems first.
- pandas 3.0 (January 2026) changed the rules: Copy-on-Write is always on, so chained assignment never modifies the original and only raises a warning, and strings default to a dedicated `str` dtype backed by PyArrow when it is installed.
- Arrow-backed dtypes (`dtype_backend="pyarrow"`) give nullable integers, compact strings and zero-copy exchange with Polars, DuckDB and Spark.
- To use more than one core, first try an engine that is parallel inside (Polars, DuckDB); reach for `multiprocessing` for embarrassingly parallel per-file work, Dask for pandas-shaped work across many partitions or machines, and Ray when the workload is Python tasks, actors or ML pipelines mixing CPU and GPU.
- Every parallel layer has a fixed cost (process start-up, pickling, a scheduler, a cluster); measure it against the work it parallelizes, because on one machine it often loses.

## Learning objectives

- Avoid pandas pitfalls: dtypes, copies and chained assignment, row-wise code and memory blowups.
- Use Arrow-backed data types and know what they change.
- Scale Python with `multiprocessing`, Dask and Ray, and know each one's overhead.
- Choose a DataFrame library for a task with explicit criteria.

## Core concepts

### Recap and scope

Process pools, start methods, pickling and the GIL are owned by The-Distinguished-Engineer's [Multiprocessing and Parallelism](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/15-Multiprocessing-and-Parallelism.md) and [Concurrency Fundamentals and Threading](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/14-Concurrency-Fundamentals-and-Threading.md); profiling pandas and memory is in its [benchmarking](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/05-Profiling/Python/Python-Benchmarking-pyperf-asv-and-NumPy-Pandas-Profiling.md) and [memory profiling](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/05-Profiling/Python/Python-Memory-Profiling-Memray-and-Line-Profiler.md) notes.
The engines that make a single node fast are in [Single-Node Engines: DuckDB and Polars](10-Single-Node-Engines-DuckDB-and-Polars.md), and Spark from Python in [PySpark in Practice](07-PySpark-in-Practice.md).
This note covers the DataFrame layer a data engineer writes against: pandas correctness and memory, Arrow-backed types, and the scale-out options in Python.

### pandas memory, row-wise code and merges: what matters in pipelines

The-Data-Scientist owns pandas performance.
[pandas Performance and Memory](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/07-pandas-Performance-and-Memory.md) covers choosing and measuring dtypes, reading only the columns you need and why row loops are slow, and [pandas Joins, Merges and Concatenation](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/06-pandas-Joins-Merges-and-Concatenation.md) covers many-to-many explosions and `validate=`.
Three consequences matter specifically when pandas runs inside a pipeline, and the examples below measure them on pandas 3:

- **Missing integers corrupt keys.**
  NumPy integers cannot hold a missing value, so a nullable source column becomes `float64` and silently loses precision above $2^{53}$; declare `Int64` or `int64[pyarrow]` at read time (Example 1).
- **Size workers from peak memory, not file size.**
  Most operations allocate new columns, so peak memory is a multiple of resting size, and resting size is itself commonly two to three times the compressed Parquet size (40.1 MiB in memory for a 16.5 MiB file in Example 3).
- **An unvalidated merge multiplies rows downstream.**
  Keys duplicated on both sides return the product of the duplicates, so two 2,000-row tables produced two million rows in Example 2; `validate=` turns that into an error at the step that caused it.

### Copy-on-Write and chained assignment in pandas 3

Before pandas 3.0, whether `df[mask]` returned a view or a copy depended on internals, and `df[mask]["b"] = 1` might or might not modify `df`, which is what `SettingWithCopyWarning` tried to flag.
Since pandas 3.0, Copy-on-Write is the only mode: any subset or derived object behaves as a copy, and data is physically copied only when one of the objects is modified.
The release notes spell out the consequences.

- Chained assignment never works; pandas emits `ChainedAssignmentError` (a warning) and the original is unchanged.
- `SettingWithCopyWarning` is gone, and defensive `.copy()` calls to silence it are no longer needed.
- Modifying a subset never modifies its parent.
- The `mode.copy_on_write` option has no effect and is deprecated.

The correct pattern is one indexing step: `df.loc[mask, "b"] = 1`.
Code migrated from pandas 1.x or 2.x that relied on chained assignment silently stops updating data, so treat that warning as an error in pipelines and tests, with `warnings.simplefilter("error", pd.errors.ChainedAssignmentError)` or a pytest `filterwarnings` entry.

### Other pandas 3 changes that bite pipelines

- `pd.Series(["a", "b"]).dtype` is now `str`, backed by PyArrow if installed, with `NaN` as the missing value; code that checks `dtype == object` for strings changes behavior.
- Datetime parsing now infers resolution: strings parse to microseconds (`datetime64[us]`) unless they need nanoseconds, so `astype("int64")` on timestamps yields numbers 1,000 times smaller than before; use `as_unit()` explicitly.
- pandas 3.0 requires Python 3.11 or newer.
- Downstream libraries may lag: PySpark 4.3.0 warns that it does not yet fully support pandas 3 (see [PySpark in Practice](07-PySpark-in-Practice.md)), so pin pandas per environment.

### Arrow-backed dtypes

`pd.read_parquet(path, dtype_backend="pyarrow")` (also `read_csv` and others) stores columns as Arrow arrays: `int64[pyarrow]`, `string[pyarrow]`, `timestamp[us][pyarrow]` and so on (see [Apache Arrow and In-Memory Columnar Data](../05-Storage-and-File-Formats/05-Apache-Arrow-and-In-Memory-Columnar-Data.md)).

- Every type is nullable without changing type, so integer columns with gaps stay integers.
- Strings are stored contiguously with offsets, not as Python objects.
- Conversion to and from Polars, DuckDB, Spark (`toPandas` with Arrow) and Parquet can avoid copies and per-value conversion.
- The trade-off is uneven operation coverage: some pandas operations convert to NumPy internally, and libraries that expect NumPy arrays may convert or fail.

`dtype_backend="numpy_nullable"` gives pandas' own nullable extension types (`Int64`, `Float64`, `string`) as a middle ground.

### Scaling out in Python

```mermaid
flowchart TD
    A[pandas too slow or too big] --> B{Fix dtypes, columns, vectorize first?}
    B -->|not yet| F[Do that: often 2 to 10 times less memory, 10 to 1000 times faster]
    B -->|done| C{Fits one machine after pruning?}
    C -->|yes| D{Tabular transform?}
    D -->|yes| E[Polars or DuckDB: parallel inside one process]
    D -->|no, arbitrary Python per file| MP[multiprocessing or concurrent.futures]
    C -->|no| G{Shape of the work}
    G -->|pandas-like DataFrame ops over many partitions| DA[Dask DataFrame on a cluster]
    G -->|Python tasks, actors, ML preprocessing and inference with GPUs| RA[Ray and Ray Data]
    G -->|large SQL or DataFrame ETL| SP[Spark or a warehouse]
```

**multiprocessing.**
The standard library's process pools sidestep the GIL by running separate interpreters, so they suit CPU-bound work that splits into independent pieces, such as one file per task, with small results.
Costs: process start-up, pickling arguments and results between processes, and duplicated memory per worker.
On macOS and Windows the default start method is `spawn`, which re-imports the main module in every worker, so pool creation must sit under `if __name__ == "__main__":` or every worker fails while bootstrapping (Example 4 shows the real error).
Return partial aggregates, not DataFrames, so the pickled results stay small.

**Dask.**
Dask DataFrame splits a logical DataFrame into many pandas partitions and runs a task graph over them with a local scheduler or a distributed cluster.
Since version 2024.03.0 it plans queries before running them: projection and filter pushdown into the reader, partition pruning, shuffle avoidance and automatic partition resizing.
It is the closest drop-in for pandas code that has outgrown one process, but it inherits pandas' per-partition costs and adds scheduler overhead per task, so many small partitions are slow; operations needing global order or a full shuffle are expensive.

**Ray.**
Ray is a general distributed runtime for Python tasks and stateful actors with a shared object store; Ray Data, on top of it, describes itself as a scalable data processing library for AI workloads with a streaming execution engine that keeps CPUs and GPUs busy together.
Its sweet spot is batch inference, training data ingest and preprocessing with heterogeneous resources, not SQL-style analytics; for a pure aggregation on one machine it carries a large start-up cost (Example 4).

**Free-threaded Python.**
CPython's free-threaded builds remove the GIL so threads can run Python code in parallel; library support is still settling, and the trade-offs against process pools are covered in The-Distinguished-Engineer's [ProcessPoolExecutor vs free-threaded Python](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/12-ASGI-Servers-and-Async-Runtime/Offloading-CPU-Bound-Work-ProcessPoolExecutor-vs-Free-Threaded-Python-3-15t.md) note.

### Choosing a library

| Situation | First choice | Why |
| :--- | :--- | :--- |
| Notebook exploration of data that fits in memory, ecosystem integrations | pandas with Arrow-backed dtypes | Universal API and library support |
| Production transforms on one machine, Python codebase | Polars lazy | Parallel, optimized plans, typed expressions, low memory |
| SQL transforms on files, embedded in tools or tests | DuckDB | SQL, pruning, spill, many readers |
| pandas code that must scale past one machine with minimal rewrite | Dask | pandas semantics per partition, cluster scheduler |
| ML preprocessing, batch inference, CPU and GPU pipelines | Ray Data | Streaming execution across heterogeneous resources |
| Large ETL, shared platform, table-format writes | Spark | Fault-tolerant distributed engine with SQL and DataFrames |
| Independent per-file Python work on one machine | `concurrent.futures.ProcessPoolExecutor` | Standard library, no new dependency |

## Worked examples

All examples ran on a 12-core laptop shared with other jobs, so timings are indicative; outputs, dtypes, row counts and memory sizes are exact.
Versions: pandas 3.1.2, NumPy 2.5.5, PyArrow 26.0.1, Dask 2026.11.0, Ray 2.61.0.

### Example 1: dtypes, memory and missing integers

```python
c = countries[rng.integers(0, 8, 2_000_000)]          # eight country codes
for dtype in (None, object, "category", "string[pyarrow]"):
    s = pd.Series(c, dtype=dtype); print(s.dtype, s.memory_usage(deep=True) / 2**20)
print(pd.Series([1, 2, None]).dtype, pd.Series([1, 2, None], dtype="Int64").dtype,
      pd.Series([1, 2, None], dtype="int64[pyarrow]").dtype)
```

```text
default          dtype=str                             19.1 MiB
object           dtype=object                          97.3 MiB
category         dtype=category                         1.9 MiB
string[pyarrow]  dtype=string                          19.1 MiB
float64 Int64 int64[pyarrow]
float64 round trip of 2**53+1: False  Int64: True
```

The pandas 3 default `str` is five times smaller than `object` for the same data, and `category` another ten times smaller for low-cardinality text.
A missing value turned the integer list into `float64`, and $2^{53} + 1$ did not survive the round trip, while `Int64` kept it exactly; for ids and amounts in cents, that is a correctness issue, not a performance one.

### Example 2: chained assignment, merges and row-wise code

```python
df = pd.DataFrame({"a": [1, -2, 3], "b": [0, 0, 0]})
df[df["a"] > 0]["b"] = 1            # chained assignment
df.loc[df["a"] > 0, "b"] = 1        # single indexing step
sub = df[["a"]]; sub.iloc[0, 0] = 100
```

```text
after chained assignment: [0, 0, 0] | warnings: ['ChainedAssignmentError: A value is being set on a copy of a DataFrame or Series through chained assignment.']
after .loc assignment:    [1, 0, 1]
parent after modifying a subset: [1, -2, 3]
```

Under Copy-on-Write the chained form changed nothing and only warned, `.loc` worked, and modifying `sub` left `df` untouched.

```python
left = pd.DataFrame({"k": np.repeat([1, 2], 1000), "x": 1})
right = pd.DataFrame({"k": np.repeat([1, 2], 1000), "y": 2})
len(left.merge(right, on="k"))
left.merge(right, on="k", validate="one_to_one")
```

```text
left 2000 right 2000 merged 2000000
MergeError Merge keys are not unique in either left or right dataset; not a one-to-one merge.
```

Then `price * qty` on 200,000 rows three ways:

```text
vectorized      0.6 ms | itertuples    976.3 ms | apply(axis=1)  13734.5 ms | equal: True
```

### Example 3: dtype backends on one Parquet file

One million rows of the events data (16.5 MiB as Parquet), read three ways:

```text
numpy_nullable 1001472 {'event_id': 'Int64', 'ts': 'datetime64[us]', 'user_id': 'Int64', 'country': 'string', 'amount': 'Float64'} 43.0 MiB
pyarrow 1001472 {'event_id': 'int64[pyarrow]', 'ts': 'timestamp[us][pyarrow]', 'user_id': 'int64[pyarrow]', 'country': 'string[pyarrow]', 'amount': 'double[pyarrow]'} 36.3 MiB
default {'event_id': 'int64', 'ts': 'datetime64[us]', 'user_id': 'int64', 'country': 'str', 'amount': 'float64'} 40.1 MiB
as category: 31.5 MiB
```

The Arrow backend was the most compact of the three backends, because nullable NumPy extension types carry a separate mask array per column.
All in-memory forms are 2 to 2.6 times the Parquet file, which compresses and encodes what memory stores plainly.
Note `datetime64[us]`: pandas 3 inferred microsecond resolution from Parquet's timestamp type.

### Example 4: one aggregation, five ways

Sum of `amount` by `country` over 16 million rows in 12 Parquet files (271 MB), each run in a fresh process; peak resident memory from `getrusage`, with child processes reported separately.

```text
pandas            11.15s  peak RSS self   1045 MiB children      0 MiB  US=100000522.09
pandas-cols        9.79s  peak RSS self    604 MiB children      0 MiB  US=100000522.09
multiprocessing    8.26s  peak RSS self    100 MiB children    266 MiB  US=100000522.09
dask              22.38s  peak RSS self    637 MiB children      0 MiB  US=100000522.09
```

Ray Data, timed separately with `ray.init(num_cpus=6)`:

```text
ray 2.61.0 query run 1: 49.42s  US=100000522.09
ray 2.61.0 query run 2: 24.60s  US=100000522.09
ray.init: 30.59s
```

Reading only two columns saved 40% of peak memory for free.
Six worker processes each aggregating one file and returning a tiny partial result were fastest and kept the parent at 100 MiB.
Dask's threaded scheduler was slower than plain pandas here because the work is small per partition and dominated by Parquet decoding in pandas; it pays off when data exceeds one process's memory or runs on a cluster.
Ray took 30 s to start and 25 to 50 s per query, overhead that only makes sense for long-running, heterogeneous or GPU workloads.
All five produced the same US total; checking that is part of any parallelization change.

The first multiprocessing attempt had no `if __name__ == "__main__":` guard and failed in every worker:

```text
RuntimeError:
        An attempt has been made to start a new process before the
        current process has finished its bootstrapping phase.
...
concurrent.futures.process.BrokenProcessPool: A process in the process pool was terminated abruptly while the future was running or pending.
```

With the `spawn` start method, each worker re-imports the script, re-executes the top-level pool creation and aborts; wrapping the entry point in a `main()` called under the guard fixes it.

## Pitfalls

- Relying on chained assignment after upgrading to pandas 3, where it silently stops modifying data and only warns.
- Letting integer ids or cents become `float64` because of one missing value.
- Loading every column with `read_parquet` or `read_csv` and then selecting a few.
- Keeping low-cardinality strings as `object` or `str` instead of `category` in memory-bound jobs.
- Using `apply(axis=1)` or `iterrows()` for arithmetic that vectorizes.
- Merging without `validate=` and shipping a fan-out that multiplies revenue.
- Starting process pools without the `__main__` guard, or returning whole DataFrames from workers so pickling dominates.
- Reaching for Dask or Ray on one machine before trying Polars or DuckDB, then paying scheduler and start-up overhead for no gain.
- Upgrading pandas in an environment shared with PySpark or other libraries that have not certified the new major version.

## Interview questions

> [!question]- batch-pydf-cow | What does Copy-on-Write in pandas 3 change for code like df[df.a > 0]["b"] = 1?
> It never modifies `df`: every indexing step behaves as a copy, so the assignment hits a temporary and pandas emits `ChainedAssignmentError` as a warning.
> Use a single `df.loc[mask, "b"] = 1`.

> [!question]- batch-pydf-nullable-int | Why can an integer id column with one missing value be a correctness bug in pandas?
> NumPy integers cannot represent missing values, so the column becomes `float64`, which cannot represent integers above $2^{53}$ exactly.
> Use `Int64` or `int64[pyarrow]`.

> [!question]- batch-pydf-arrow-backend | What do Arrow-backed dtypes give you, and what is the catch?
> Nullable types for every column, compact strings and cheap interchange with Polars, DuckDB, Spark and Parquet.
> The catch is uneven operation coverage, where some operations fall back to NumPy conversions.

> [!question]- batch-pydf-merge-validate | How do you stop a pandas merge from silently multiplying rows?
> Pass `validate="one_to_one"`, `"one_to_many"` or `"many_to_one"`.
> pandas raises `MergeError` when the keys violate the stated cardinality.

> [!question]- batch-pydf-spawn-guard | Why must process pool creation be under if __name__ == "__main__" on macOS?
> The default start method there is `spawn`, which starts a fresh interpreter that re-imports the main module.
> Unguarded top-level code would try to create pools again while bootstrapping, and every worker fails.

> [!question]- batch-pydf-dask-vs-ray | When would you choose Dask over Ray, and the reverse?
> Dask when the work is pandas-shaped DataFrame operations over many partitions that outgrew one process.
> Ray when the work is general Python tasks and actors or ML pipelines such as batch inference that mix CPUs and GPUs.

> [!question]- batch-pydf-parallel-overhead | A teammate parallelized a 30-second pandas job with Ray and it now takes two minutes on a laptop. What happened?
> Fixed overheads dominate: cluster start-up, scheduling, serialization and the object store cost more than the work saved.
> Fix dtypes and column selection first, then use an in-process parallel engine such as Polars or DuckDB.

## Further reading

- pandas documentation, [What's new in 3.0.0](https://pandas.pydata.org/docs/whatsnew/v3.0.0.html), [Copy-on-Write](https://pandas.pydata.org/docs/user_guide/copy_on_write.html) and [PyArrow functionality](https://pandas.pydata.org/docs/user_guide/pyarrow.html).
- Dask documentation, [DataFrame query optimizer](https://docs.dask.org/en/stable/dataframe-optimizer.html).
- Ray documentation, [Ray Data](https://docs.ray.io/en/latest/data/data.html).
- Python documentation, [multiprocessing](https://docs.python.org/3/library/multiprocessing.html) - start methods and the main-module guard.
- [Single-Node Engines: DuckDB and Polars](10-Single-Node-Engines-DuckDB-and-Polars.md) and [PySpark in Practice](07-PySpark-in-Practice.md).

## Related in the library

- [The-Distinguished-Engineer: Multiprocessing and Parallelism](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/15-Multiprocessing-and-Parallelism.md) - start methods, pickling, Pool versus executors.
- [The-Distinguished-Engineer: Concurrency Fundamentals and Threading](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/14-Concurrency-Fundamentals-and-Threading.md) - the GIL and threading.
- [The-Distinguished-Engineer: Python Benchmarking and NumPy and pandas Profiling](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/05-Profiling/Python/Python-Benchmarking-pyperf-asv-and-NumPy-Pandas-Profiling.md) - measuring pandas code properly.
- [The-Distinguished-Engineer: Python Memory Profiling](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/05-Profiling/Python/Python-Memory-Profiling-Memray-and-Line-Profiler.md) - finding pandas memory blowups with Memray.
- [The-Distinguished-Engineer: ProcessPoolExecutor vs Free-Threaded Python](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/12-ASGI-Servers-and-Async-Runtime/Offloading-CPU-Bound-Work-ProcessPoolExecutor-vs-Free-Threaded-Python-3-15t.md) - offloading CPU-bound work.
- [The-Quant-Prep: Numerical Python, NumPy and Numba](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/11-Numerical-Python-NumPy-and-Numba.md) - applied in finance: views versus copies, dtype pitfalls and Numba for loops.
- [The-Data-Scientist: pandas Performance and Memory](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/07-pandas-Performance-and-Memory.md) and [Scaling Beyond Memory with Dask and PySpark](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/09-Scaling-Beyond-Memory-Dask-and-PySpark.md) - the data scientist's view of the same libraries.
