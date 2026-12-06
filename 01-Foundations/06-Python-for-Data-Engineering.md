---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 4
aliases: [Python pipelines, Generators for ETL, Chunked I/O]
sources: [Python documentation - itertools.batched https://docs.python.org/3/library/itertools.html, Python documentation - What's New in Python 3.14 https://docs.python.org/3.14/whatsnew/3.14.html, PEP 779 - Criteria for supported status for free-threaded Python https://peps.python.org/pep-0779/, PEP 751 - A file format to record Python dependencies for installation reproducibility https://peps.python.org/pep-0751/, uv documentation - Locking and syncing https://docs.astral.sh/uv/concepts/projects/sync/, Python documentation - logging HOWTO https://docs.python.org/3/howto/logging.html, Examples executed with CPython 3.14.6 and uv 0.11.26 on an Apple M3 Pro]
---

# Python for Data Engineering

## TL;DR

- Stream, do not materialise: an iterator pipeline holds one row or one batch at a time, so memory stays flat as the input grows; `list(reader)` makes memory proportional to the file.
- Compose a pipeline as small generator stages (read, parse, validate, batch, write) and push bad records to a dead-letter sink instead of crashing or silently dropping them.
- Batch at the sink: per-row writes pay per-call overhead, while `itertools.batched` (Python 3.12 and later) turns a row stream into bulk inserts or row groups.
- Use typed, frozen dataclasses for records, `Decimal` or integer cents for money, module-level loggers with key-value messages, and narrow exception classes that separate bad data from transient failures.
- Threads help I/O-bound extraction because waiting releases the GIL; CPU-bound pure-Python work needs processes, a vectorised engine, or the optional free-threaded build that Python 3.14 officially supports.
- Reproducibility comes from a lock file checked in CI: `uv sync --locked` fails when `pyproject.toml` and `uv.lock` disagree.

## Learning objectives

- Write memory-efficient pipelines with iterators, generators and chunked I/O.
- Use type hints, dataclasses, logging and exceptions to build maintainable pipeline code.
- Explain the GIL and choose between threads, processes and asyncio for I/O-bound and CPU-bound work.
- Package and pin dependencies reproducibly with virtual environments and lock files.

## Core concepts

### Where Python sits in a data platform

Most heavy lifting in a modern platform happens in engines written in C, C++, Rust or the JVM: DuckDB, Polars, Spark, Arrow and the warehouse itself.
Python is the glue that extracts from APIs and files, validates and reshapes records, calls those engines, and orchestrates the steps.
That role decides what matters: memory discipline for data that does not fit, clear failure behaviour, I/O concurrency, and reproducible environments.
Interpreted per-row loops are far slower than vectorised native engines for set-based work, so when a transformation is set-based, hand it to an engine described in [DataFrame Libraries and Python Parallelism](../08-Batch-Processing/11-DataFrame-Libraries-and-Python-Parallelism.md) or [Single-Node Engines: DuckDB and Polars](../08-Batch-Processing/10-Single-Node-Engines-DuckDB-and-Polars.md).

### Iterators and generators as the pipeline backbone

An iterator produces values on demand; a generator function (one containing `yield`) is the easiest way to write one.
The protocol mechanics, `yield from` and generator internals are covered in [Iterators, Generators and yield from](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Volume_03_Generators_Iterators_and_Async_Inception/Chapter_09_Iterators_Generators_and_yield_from/Chapter_09_Iterators_Generators_and_yield_from.md).
What matters for pipelines is the consequence: a chain of generators processes one item through every stage before reading the next, so peak memory is bounded by the largest batch, not by the input size.

```mermaid
flowchart LR
    F[File or API pages] --> R[read_rows: yield dicts]
    R --> P[parse and validate: yield typed records]
    P -->|bad record| D[Dead-letter sink]
    P --> B[batched: yield tuples of N]
    B --> W[write_batch: bulk insert or row group]
    W --> M[Metrics and log line]
```

Each stage has one responsibility and can be unit-tested with a plain list as input.
The cost is that a generator can be consumed only once and fails lazily: an error in row 900,000 surfaces only when that row is pulled, so validation and dead-lettering must sit inside the stream.

### Chunked I/O

Chunking is the same idea applied to I/O calls.
Reading a file line by line is already buffered by Python's I/O layer; the chunk that matters is the unit you hand to the next system.

| Source or sink | Chunking tool | Why the chunk size matters |
| :--- | :--- | :--- |
| CSV and JSON lines | `csv.reader` over an open file, `itertools.batched` | Bounds memory; one batch is one bulk write |
| Large files into DataFrames | pandas `read_csv(chunksize=...)`, `pyarrow.csv.open_csv`, Polars lazy scans | Bounds memory while keeping vectorised parsing |
| Database extraction | DB-API `cursor.fetchmany(n)`, server-side cursors | Avoids loading the whole result set into the client |
| Database load | `executemany`, `COPY`, bulk APIs per batch | Per-statement round trips dominate small writes |
| Object storage | multipart upload parts, ranged reads | Retries a part instead of the whole object |
| Paginated APIs | a generator that yields one page at a time | Each page can be checkpointed for resumable extraction |

Batch size is a trade-off between overhead per call and memory and retry cost per batch; values from a few thousand to a few hundred thousand rows are typical, and the right one is measured, not guessed.

### Records, types and money

Typed records turn implicit dictionary contracts into checked ones.
A `@dataclass(frozen=True, slots=True)` gives an immutable record with no per-instance `__dict__`, which saves memory when many are alive and stops a later stage from mutating data an earlier stage validated.
Dataclass mechanics are covered in [Dataclasses, ContextVars and Dict Ordering](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Volume_04_Expressive_Modern_Python/Chapter_13_Dataclasses_ContextVars_and_Dict_Ordering/Chapter_13_Dataclasses_ContextVars_and_Dict_Ordering.md); for untrusted external payloads, a validation library such as Pydantic adds coercion and error reports at a CPU cost.
Type hints are not enforced at runtime, so they pay off only with a type checker (mypy or pyright) in CI.
Parse monetary amounts with `decimal.Decimal` or as integer minor units, never `float`; the reasons are in [Data Encoding and Serialization](08-Data-Encoding-and-Serialization.md).

### Errors: bad data versus failed infrastructure

A pipeline meets two kinds of failure that need opposite handling.

- **Bad data** (an unparseable amount, a missing key) is deterministic: retrying produces the same error.
  Route the record to a dead-letter sink with the reason, count it, and fail the run only when the count crosses a threshold.
- **Transient infrastructure failures** (timeouts, HTTP 429 and 503, dropped connections) may succeed on retry.
  Retry with exponential backoff and jitter, and only around operations that are idempotent, as [Delivery Semantics and Idempotency](11-Delivery-Semantics-and-Idempotency.md) explains.

Define narrow exception classes (`BadRecord`, `TransientSourceError`) and catch them explicitly.
A bare `except Exception: pass` converts both kinds into silent data loss, which is the most expensive bug a pipeline can have because nothing alerts.
Chain the cause with `raise ... from exc` so the original traceback survives into logs.

### Logging for pipelines

Use `logging.getLogger(__name__)` in every module and configure handlers once, in the entry point.
Log with `%s` arguments rather than f-strings, so formatting is skipped when the level is disabled and log aggregators can group messages by template.
Every run should end with one summary line holding the counters an on-call engineer needs: rows read, written and dead-lettered, the partition or interval processed, and the elapsed time.
Structured (JSON) formatting and log shipping are covered in [Monitoring, Logging and Alerting](../15-DataOps-and-Infrastructure/05-Monitoring-Logging-and-Alerting.md).

### Concurrency: choosing the right tool

In the default CPython build, the global interpreter lock (GIL) lets one thread execute Python bytecode at a time, but it is released while a thread waits on I/O and inside many C extensions.
The full treatment, including asyncio and free-threading bugs, is in [Python Concurrency: Asyncio, Multiprocessing and Free-Threading Bugs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/03-Debugging/Python/Python-Concurrency-Asyncio-Multiprocessing-and-Free-Threading-Bugs.md); the pipeline decision table is short.

| Workload | Use | Why |
| :--- | :--- | :--- |
| Many HTTP calls or file downloads | `ThreadPoolExecutor` | Simple; waiting releases the GIL |
| Thousands of concurrent connections | `asyncio` with an async client | One thread multiplexes sockets; every library in the path must be async |
| Pure-Python CPU work (parsing, hashing) | `ProcessPoolExecutor` | Separate interpreters; the cost is pickling inputs and outputs |
| Set-based transforms | DuckDB, Polars, Arrow, Spark | Native code, vectorised, often multi-threaded internally |

Two version-sensitive facts matter in 2026.
Python 3.14 made the free-threaded build officially supported under PEP 779, but it remains a separate, optional build, and the 3.14 release notes put its single-threaded penalty at roughly 5 to 10 percent.
Python 3.14 also changed the default multiprocessing start method on Unix platforms other than macOS from `fork` to `forkserver`, so code that relied on children inheriting module globals must pass state explicitly.
When to use processes for CPU work in services is analysed in [Offloading CPU-Bound Work: ProcessPoolExecutor vs Free-Threaded Python](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/12-ASGI-Servers-and-Async-Runtime/Offloading-CPU-Bound-Work-ProcessPoolExecutor-vs-Free-Threaded-Python-3-15t.md).

### Reproducible environments

A pipeline that installs "the latest pandas" on every deploy is a different program each week.
Declare direct dependencies with ranges in `pyproject.toml`, resolve them into a lock file that pins every transitive package with hashes, commit the lock file, and install from it everywhere.
With uv, `uv lock` writes `uv.lock`, `uv sync --locked` installs and errors if the lock is stale, and `uv export --format pylock.toml` writes the standard PEP 751 lock format for other installers.
Resolver internals and lock-file formats are covered in [Python Dependency Resolution: pip, uv and PEP 751 Lockfiles](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/07-Packaging-and-Release/Python/Python-Dependency-Resolution-pip-uv-and-PEP-751-Lockfiles.md).
Pin the Python minor version too (`requires-python` plus a `.python-version` file or the container image tag), because worker images and laptops drift.

## Worked examples

All examples ran on CPython 3.14.6 (default GIL build) with uv 0.11.26.
The input is a generated `orders.csv` with 1,000,000 rows (28.1 MiB), four of which have the amount `n/a`.

```python
# make_data.py
import csv, random
random.seed(42)
with open("orders.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["order_id", "customer_id", "amount", "status"])
    for i in range(1_000_000):
        amt = f"{random.randint(100, 50000) / 100:.2f}"
        if i % 250_000 == 7:
            amt = "n/a"  # a few bad rows
        w.writerow([i, random.randint(1, 50_000), amt, random.choice(["complete", "cancelled", "pending"])])
```

### Example 1: materialising versus streaming

```python
import csv, tracemalloc

def eager_total(path: str) -> float:
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))          # materialise everything
    return sum(float(r["amount"]) for r in rows if r["status"] == "complete" and r["amount"] != "n/a")

def lazy_total(path: str) -> float:
    with open(path, newline="") as f:
        rows = csv.DictReader(f)                 # an iterator: one row at a time
        return sum(float(r["amount"]) for r in rows if r["status"] == "complete" and r["amount"] != "n/a")

for fn in (eager_total, lazy_total):
    tracemalloc.start()
    total = fn("orders.csv")
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    print(f"{fn.__name__:<12} total={total:,.2f} peak_MiB={peak / 2**20:,.1f}")
```

```text
eager_total  total=83,400,833.03 peak_MiB=363.4
lazy_total   total=83,400,833.03 peak_MiB=0.2
```

Both functions compute the same answer; the eager one peaks at 363.4 MiB of Python allocations for a 28.1 MiB file, about 13 times the file size, because every row becomes a dictionary of string objects.
The streaming version stays at 0.2 MiB and would stay there for a 100 GB file.
Two runs gave identical numbers.
The one-word difference, `list(...)`, is the most common cause of a Python job being killed by the out-of-memory killer.

### Example 2: a generator pipeline with dead-lettering and batching

```python
from __future__ import annotations

import csv
import logging
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from itertools import batched

log = logging.getLogger("orders_pipeline")


@dataclass(frozen=True, slots=True)
class Order:
    order_id: int
    customer_id: int
    amount: Decimal
    status: str


class BadRecord(ValueError):
    """A row that fails validation; routed to the dead-letter sink, never retried."""


def read_rows(path: str) -> Iterator[dict[str, str]]:
    with open(path, newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)  # the file closes when the generator is exhausted or closed


def parse(row: dict[str, str]) -> Order:
    try:
        return Order(int(row["order_id"]), int(row["customer_id"]), Decimal(row["amount"]), row["status"])
    except (KeyError, ValueError, InvalidOperation) as exc:
        raise BadRecord(f"order_id={row.get('order_id')!r}: {exc!r}") from exc


def validated(rows: Iterable[dict[str, str]], dead_letter: list[dict[str, str]]) -> Iterator[Order]:
    for row in rows:
        try:
            yield parse(row)
        except BadRecord as exc:
            log.warning("dead-lettered %s", exc)
            dead_letter.append(row)


def write_batch(batch: tuple[Order, ...]) -> None:
    pass  # stand-in for an INSERT, a Parquet row group or an API call


def run(path: str, batch_size: int = 100_000) -> None:
    dead: list[dict[str, str]] = []
    written = 0
    total = Decimal(0)
    for batch in batched(validated(read_rows(path), dead), batch_size):
        write_batch(batch)
        written += len(batch)
        total += sum(o.amount for o in batch if o.status == "complete")
    log.info("done path=%s written=%d dead_lettered=%d complete_amount=%s", path, written, len(dead), total)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    run("orders.csv")
```

```text
WARNING orders_pipeline dead-lettered order_id='7': InvalidOperation([<class 'decimal.ConversionSyntax'>])
WARNING orders_pipeline dead-lettered order_id='250007': InvalidOperation([<class 'decimal.ConversionSyntax'>])
WARNING orders_pipeline dead-lettered order_id='500007': InvalidOperation([<class 'decimal.ConversionSyntax'>])
WARNING orders_pipeline dead-lettered order_id='750007': InvalidOperation([<class 'decimal.ConversionSyntax'>])
INFO orders_pipeline done path=orders.csv written=999996 dead_lettered=4 complete_amount=83400833.03
```

The accounting closes: 999,996 written plus 4 dead-lettered equals the 1,000,000 rows read, and a reconciliation check should assert exactly that.
`batched` yields ten tuples here (nine of 100,000 rows and a final one of 99,996), so `write_batch` runs ten times instead of a million.
`Decimal` keeps the amount exact; the float total in Example 1 happens to round to the same cents here, but floats offer no such guarantee.
In production the dead-letter list would be a file or table, and the run would fail if dead-lettered rows exceeded an agreed fraction.

### Example 3: threads for I/O-bound extraction

```python
import time
from concurrent.futures import ThreadPoolExecutor


def fake_api_call(page: int) -> int:
    time.sleep(0.2)  # stands in for a 200 ms HTTP round trip; waiting releases the GIL
    return page


def timed(label: str, fn) -> None:
    t0 = time.perf_counter()
    fn()
    print(f"{label:<24} {time.perf_counter() - t0:4.2f} s")


if __name__ == "__main__":
    pages = range(20)
    timed("sequential, 20 pages", lambda: [fake_api_call(p) for p in pages])
    with ThreadPoolExecutor(max_workers=8) as pool:
        timed("8 threads, 20 pages", lambda: list(pool.map(fake_api_call, pages)))
```

```text
sequential, 20 pages     4.06 s
8 threads, 20 pages      0.61 s
```

The numbers follow from arithmetic: sequential is $20 \times 0.2 = 4.0$ s, and eight threads need $\lceil 20/8 \rceil = 3$ waves of 0.2 s, so 0.6 s.
A second run gave 4.06 s and 0.62 s.
The real limit on API extraction is usually the provider's rate limit, not the thread count, so bound concurrency to the documented quota and back off on HTTP 429.

> [!NOTE]
> A CPU-bound comparison of threads and processes was also run, but the host was heavily loaded during the session (load average above 150), which made wall-clock CPU timings meaningless, so they are not reported here.
> The measured treatment lives in the sibling note on offloading CPU-bound work linked above.

### Example 4: a lock file that CI enforces

```sh
uv init --bare --python 3.14 --name orders-pipeline .
uv add 'pyarrow>=20'          # resolves pyarrow 26.0.1 into uv.lock
# a developer edits pyproject.toml by hand and adds httpx without relocking
uv sync --locked
```

```text
Resolved 9 packages in 24ms
The lockfile at `uv.lock` needs to be updated, but `--locked` was provided. To update the lockfile, run `uv lock`.
```

The command exits with status 1, so a CI step running `uv sync --locked` (or `uv lock --check`) blocks a merge whose lock file does not match its declared dependencies.
`--frozen` is the other option: it installs from the lock file without checking it against `pyproject.toml`, which suits a container build that must not resolve anything.

## Pitfalls

- Calling `list()`, `.readlines()` or `pd.read_csv()` without chunks on input whose size you do not control.
- Iterating a generator twice and getting nothing the second time, for example counting rows and then processing them from the same iterator.
- Returning a generator from inside a `with open(...)` block in a regular function, so the file is closed before the caller iterates.
- Catching `Exception` around a whole batch and skipping it, which loses thousands of good rows to hide one bad one.
- Retrying deterministic data errors, which wastes time and never succeeds.
- Using `float` for currency or for IDs that exceed $2^{53}$.
- Mutable default arguments (`def f(rows=[])`) that accumulate state across pipeline runs in a long-lived worker.
- Using threads for CPU-bound pure-Python parsing and concluding that Python cannot scale, instead of moving the work to processes or a vectorised engine.
- Logging with f-strings at debug level inside a per-row loop, which pays formatting cost even when debug is off.
- Deploying from `pip install -r requirements.txt` with unpinned transitive dependencies, so two workers built a day apart run different library versions.

## Interview questions

> [!question]- found-python-generator-memory | Why does a generator pipeline keep memory flat when the input grows?
> Each stage pulls one item from the previous stage on demand, so only the items in flight and the current batch are alive.
> Materialising with `list()` keeps every row, so memory grows with the input; Example 1 measured 363.4 MiB versus 0.2 MiB.

> [!question]- found-python-dict-overhead | A 28 MiB CSV loaded with list(csv.DictReader(f)) peaks at over 360 MiB. Why?
> Every row becomes a dict and every field a separate str object, each with tens of bytes of header overhead.
> Python objects cost far more than the raw bytes, so stream the rows or load into a columnar engine.

> [!question]- found-python-batching | Why batch writes even when the pipeline streams rows?
> Each write call has fixed overhead such as a network round trip, a transaction or a file footer.
> Batching amortises that overhead while still bounding memory to one batch.

> [!question]- found-python-bad-vs-transient | How should a pipeline treat a bad record differently from a timeout?
> A bad record is deterministic, so route it to a dead-letter sink, count it and alert past a threshold.
> A timeout may be transient, so retry it with backoff, but only around idempotent operations.

> [!question]- found-python-except-pass | What is wrong with `except Exception: pass` around a batch write?
> It turns every failure into silent data loss with no alert.
> Catch narrow exception types, dead-letter or retry explicitly, and keep counts that reconcile input with output.

> [!question]- found-python-threads-vs-processes | You must call a paginated API 10,000 times and then parse each response with pure-Python code. Which concurrency tools fit?
> Threads or asyncio for the API calls, because waiting on the network releases the GIL.
> Processes or a native engine for heavy pure-Python parsing, because in the default build one thread runs bytecode at a time.

> [!question]- found-python-free-threading | Is free-threaded Python the default in Python 3.14?
> No.
> PEP 779 made the free-threaded build officially supported in 3.14, but it is still a separate optional build, with a single-threaded penalty of roughly 5 to 10 percent per the release notes.

> [!question]- found-python-lockfile | What does `uv sync --locked` protect against in CI?
> It fails when `uv.lock` no longer matches `pyproject.toml`, so a dependency change cannot merge without an updated, reviewed lock file.
> Every environment then installs the same pinned versions.

> [!question]- found-python-generator-with | Why can returning a generator expression from inside `with open(path) as f:` break?
> The function returns immediately and the `with` block closes the file before the caller iterates.
> Make the function itself a generator with `yield from`, so the file stays open while rows are consumed.

> [!question]- found-python-frozen-dataclass | Why use frozen, slotted dataclasses for pipeline records?
> Frozen records cannot be mutated by a later stage after validation, and slots remove the per-instance dict, which saves memory.
> Type hints on the fields document the contract and let a type checker catch misuse.

## Further reading

- Python documentation, [itertools](https://docs.python.org/3/library/itertools.html) - `batched`, `islice` and `chain` for stream processing.
- Python documentation, [Logging HOWTO](https://docs.python.org/3/howto/logging.html) - logger hierarchy and configuration.
- Python documentation, [What's New in Python 3.14](https://docs.python.org/3.14/whatsnew/3.14.html) - free-threading status and the multiprocessing start-method change.
- uv documentation, [Locking and syncing](https://docs.astral.sh/uv/concepts/projects/sync/) - `--locked`, `--frozen` and exports.
- [Python Interview Problems for Data Engineers](../18-Interview-Prep/03-Python-Interview-Problems-for-Data-Engineers.md) - practice problems built on these idioms.
- [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md) - unit-testing generator stages with small fixtures.
- [API Extraction Pipelines](../07-Ingestion-and-Integration/05-API-Extraction-Pipelines.md) - pagination, rate limits and checkpointing.

## Related in the library

- [Iterators, Generators and yield from](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Volume_03_Generators_Iterators_and_Async_Inception/Chapter_09_Iterators_Generators_and_yield_from/Chapter_09_Iterators_Generators_and_yield_from.md) - the iterator protocol and generator internals.
- [Dataclasses, ContextVars and Dict Ordering](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python_Zero_to_Godhood/Volume_04_Expressive_Modern_Python/Chapter_13_Dataclasses_ContextVars_and_Dict_Ordering/Chapter_13_Dataclasses_ContextVars_and_Dict_Ordering.md) - dataclass options and their costs.
- [Ultimate Python Advanced Guide](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Ultimate-Python-Advanced-Guide.md) - lazy pipelines and advanced language features.
- [Python Core interview prep](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/02-Python-Core.md) - core-language question bank.
- [Python Concurrency: Asyncio, Multiprocessing and Free-Threading Bugs](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/03-Debugging/Python/Python-Concurrency-Asyncio-Multiprocessing-and-Free-Threading-Bugs.md) - the GIL, threads, processes and asyncio in depth.
- [Offloading CPU-Bound Work: ProcessPoolExecutor vs Free-Threaded Python](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/12-ASGI-Servers-and-Async-Runtime/Offloading-CPU-Bound-Work-ProcessPoolExecutor-vs-Free-Threaded-Python-3-15t.md) - measured CPU-bound concurrency choices.
- [Python Dependency Resolution: pip, uv and PEP 751 Lockfiles](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/07-Packaging-and-Release/Python/Python-Dependency-Resolution-pip-uv-and-PEP-751-Lockfiles.md) - resolvers and lock-file formats.
- [Python Memory Profiling: Memray and Line Profiler](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/05-Profiling/Python/Python-Memory-Profiling-Memray-and-Line-Profiler.md) - finding where a pipeline's memory goes.
- [Numerical Python: NumPy and Numba](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/11-Numerical-Python-NumPy-and-Numba.md) - applied in finance: the ndarray memory model, views and float summation.
- [The-Data-Scientist: Writing Efficient and Testable Data Code](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/10-Writing-Efficient-and-Testable-Data-Code.md) - the analysis-code counterpart; the archived [Python Data Science Toolbox (Part 2)](https://github.com/shreejitverma/The-Data-Scientist/tree/main/90-Archive/03-Python/Python-Data-Science-Toolbox-Part-2) has iterator and generator drills.
