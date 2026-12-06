---
type: problem-set
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [python-for-data-engineering]
est_hours: 5
aliases: [Python coding round for data engineers, Python data manipulation interview]
sources: [Python 3.14 documentation - heapq https://docs.python.org/3/library/heapq.html, Python 3.14 documentation - itertools https://docs.python.org/3/library/itertools.html, Python 3.14 documentation - csv https://docs.python.org/3/library/csv.html, Python 3.14 documentation - hashlib https://docs.python.org/3/library/hashlib.html, Python documentation - object.__hash__ and PYTHONHASHSEED https://docs.python.org/3/reference/datamodel.html, Vitter - Random Sampling with a Reservoir - ACM TOMS 11(1) 1985, Karger et al. - Consistent Hashing and Random Trees - STOC 1997, AWS Architecture Blog - Exponential Backoff and Jitter (2015), Knuth - The Art of Computer Programming Vol. 3 section 5.4 (external sorting), Solutions tested with pytest 9.2.0 on CPython 3.14.6 under uv]
---

# Python Interview Problems for Data Engineers

## TL;DR

- Data-engineering Python rounds test data manipulation, not puzzles: parse messy input, aggregate, deduplicate, merge, window and sample, usually with the standard library only.
- The recurring constraint is memory: say early whether the input fits in RAM, and reach for generators, `heapq`, `deque` and on-disk runs when it does not.
- Correctness lives at the edges: malformed rows, `None`, ties, out-of-order events, duplicates and replays; name each one and show the test that covers it.
- Make side effects injectable (clock, sleep, random, file paths) so retries, rate limiters and samplers are deterministic under test.
- State time and space complexity in terms of rows $n$, distinct keys $d$ and number of inputs $k$, because those three behave very differently at scale.

## Learning objectives

- Solve data-manipulation coding problems in Python without third-party libraries.
- Process streams and large files under explicit memory limits with generators, heaps and external sorting.
- Write clean solutions with tests that prove the edge cases, including deterministic tests for time and randomness.
- Discuss complexity, failure handling and the production trade-off behind each solution.

## Core concepts

### What the round looks like

A data-engineering coding round is usually 45 to 60 minutes in a plain editor, with one or two problems framed as pipeline work: "here is a log file", "here is a stream of change events", "this file is bigger than memory".
Pandas and Spark are normally off the table because the interviewer wants to see the data structures underneath them.
Generic algorithm practice (arrays, graphs, dynamic programming) is covered by the sibling repositories listed at the end; this note covers only the data-shaped problems that DE loops favour.

Interviewers score:

- **Clarifying the contract.**
  Input format, size, ordering guarantees, what to do with bad records, and the output grain.
- **Choosing the structure.**
  `dict` and `Counter` for group-by, `heapq` for top-k and merges, `deque` for windows, generators for streaming.
- **Edge cases and tests.**
  A short test with the nasty cases beats a long solution with none.
- **Production judgment.**
  What happens on retry, on replay, on a 100 GB file, or when the schema changes.

### The memory ladder

```mermaid
flowchart TD
    A[How big is the input?] --> B{Fits in memory?}
    B -- yes --> C[Load, sort, dict or Counter: simplest correct answer]
    B -- no --> D{Need all rows or a summary?}
    D -- summary --> E[Stream once with O of d or O of k state: dict, heap, deque, reservoir]
    D -- all rows ordered --> F[Sorted runs on disk, then k-way merge]
    D -- all rows by key --> G[Hash-partition to files, then process each partition in memory]
```

The answer an interviewer wants is usually one rung below the obvious one: "it fits in memory, but here is how I would stream it if it did not".
[Algorithms and Data Structures for Data Engineering](../01-Foundations/07-Algorithms-and-Data-Structures-for-Data-Engineering.md) explains the structures; this note drills them.

### Python facts that change answers

- `heapq` is a min-heap over a plain list; push negated values for a max-heap, and add a tiebreaker to tuples so unequal payloads are never compared.
- Generators make a pipeline lazy end to end, but a single `list()` or `sorted()` anywhere in the chain materializes everything.
- The built-in `hash()` of `str` and `bytes` is salted per process unless `PYTHONHASHSEED` is set, so it must never decide a partition that outlives the process; use `hashlib`.
- `csv.reader` handles quoted fields and embedded commas; `line.split(",")` does not.
- `itertools.batched` exists from Python 3.12; Problem 5 writes the equivalent with `islice` so it also works on older runtimes.

## Worked examples

Every solution below is a real file tested with pytest 9.2.0 on CPython 3.14.6, run as `uv run --no-project --with pytest python -m pytest -q` (20 tests, all passing).
The code in this note is copied verbatim from the tested files.
Difficulty is easy (one structure), medium (a structure plus an edge-case policy) or hard (a memory or correctness design decision).

### Problem 1 (easy): summarize an access log and count malformed lines

Given web-server log lines in common log format, count status classes (`2xx`, `5xx`) per path, ignoring query strings, and report how many lines did not parse.

```python
import re
from collections import Counter, defaultdict
from collections.abc import Iterable

LINE = re.compile(r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\w+) (\S+) [^"]*" (\d{3}) (\d+|-)$')


def summarize(lines: Iterable[str]) -> tuple[dict[str, Counter], int]:
    """Count status classes per path; return (counts, malformed_line_count)."""
    counts: dict[str, Counter] = defaultdict(Counter)
    bad = 0
    for line in lines:
        m = LINE.match(line.rstrip("\n"))
        if not m:
            bad += 1
            continue
        path = m.group(4).split("?", 1)[0]
        counts[path][m.group(5)[0] + "xx"] += 1
    return dict(counts), bad
```

```python
from p01_logs import summarize

LINES = [
    '10.0.0.1 - - [06/Dec/2026:10:00:00 +0000] "GET /api/orders?id=7 HTTP/1.1" 200 512',
    '10.0.0.2 - - [06/Dec/2026:10:00:01 +0000] "GET /api/orders HTTP/1.1" 503 0',
    '10.0.0.3 - - [06/Dec/2026:10:00:02 +0000] "POST /api/pay HTTP/1.1" 201 -',
    "garbage line",
]


def test_summarize():
    counts, bad = summarize(LINES)
    assert counts == {"/api/orders": {"2xx": 1, "5xx": 1}, "/api/pay": {"2xx": 1}}
    assert bad == 1
```

**Discussion.**
The regex anchors both ends so a truncated line counts as malformed instead of half-matching.
Counting bad lines rather than raising is the pipeline-friendly policy, but the count must be emitted as a metric and alerted on, or a format change silently drops all traffic.
Time is $O(n)$ and memory is $O(d)$ for $d$ distinct paths; with high-cardinality paths (IDs in the URL), normalize them first or memory grows with traffic.

### Problem 2 (easy): keep the latest record per key

```python
from collections.abc import Iterable


def latest_by_key(rows: Iterable[dict], key: str, order: tuple[str, ...]) -> list[dict]:
    """Keep the row with the greatest `order` tuple per key; one pass, O(distinct keys) memory."""
    best: dict = {}
    for row in rows:
        k = row[key]
        rank = tuple(row[c] for c in order)
        if k not in best or rank > best[k][0]:
            best[k] = (rank, row)
    return [row for _, row in sorted(best.values(), key=lambda br: br[1][key])]
```

```python
from p02_dedupe import latest_by_key


def test_tiebreak_on_sequence():
    rows = [
        {"id": 1, "ts": 10, "seq": 1, "v": "a"},
        {"id": 1, "ts": 20, "seq": 3, "v": "c"},
        {"id": 1, "ts": 20, "seq": 2, "v": "b"},
        {"id": 2, "ts": 5, "seq": 4, "v": "x"},
    ]
    out = latest_by_key(rows, "id", ("ts", "seq"))
    assert [r["v"] for r in out] == ["c", "x"]
```

**Discussion.**
Comparing a tuple `(ts, seq)` gives a deterministic winner when timestamps tie, which is the same rule as the SQL `ROW_NUMBER` tiebreaker in [SQL Interview Problems](02-SQL-Interview-Problems.md).
One pass with a dict is $O(n)$ time and $O(d)$ memory; sorting first would be $O(n \log n)$ and hold every row.
If $d$ itself does not fit in memory, hash-partition rows by key to files and deduplicate each file, as [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) describes for pipelines.

### Problem 3 (easy): flatten nested JSON

```python
from typing import Any


def flatten(obj: Any, prefix: str = "", sep: str = ".") -> dict[str, Any]:
    """Flatten nested dicts and lists into one level of dotted keys."""
    out: dict[str, Any] = {}
    if isinstance(obj, dict):
        items = obj.items()
    elif isinstance(obj, list):
        items = ((str(i), v) for i, v in enumerate(obj))
    else:
        return {prefix: obj}
    empty = True
    for k, v in items:
        empty = False
        out.update(flatten(v, f"{prefix}{sep}{k}" if prefix else str(k), sep))
    if empty and prefix:
        out[prefix] = obj  # keep empty containers instead of silently dropping the key
    return out
```

```python
from p03_flatten import flatten


def test_flatten():
    doc = {"id": 7, "user": {"name": "Ana", "tags": ["a", "b"]}, "meta": {}, "items": [{"sku": 1}]}
    assert flatten(doc) == {
        "id": 7,
        "user.name": "Ana",
        "user.tags.0": "a",
        "user.tags.1": "b",
        "meta": {},
        "items.0.sku": 1,
    }
```

**Discussion.**
Keeping empty objects as values preserves the key, so a downstream schema does not lose a column whenever a document happens to have no children.
Exploding list indexes into column names (`items.0.sku`) is right for small fixed lists; for variable-length arrays, the better design emits a child table keyed by parent id and index, which is how [Strings, JSON and Semi-Structured Data](../02-SQL/10-Strings-JSON-and-Semi-Structured-Data.md) handles `UNNEST`.
Recursion depth is the nesting depth, which is safe for real documents but can hit Python's recursion limit on adversarial input; an explicit stack removes that risk.

### Problem 4 (easy): group-by aggregation without pandas

```python
from collections import defaultdict
from collections.abc import Iterable


def group_stats(rows: Iterable[dict], key: str, value: str) -> dict:
    """Streaming count, sum, min, max and mean per key; NULL values are counted separately."""
    acc: dict = defaultdict(lambda: {"n": 0, "nulls": 0, "sum": 0.0, "min": None, "max": None})
    for row in rows:
        a = acc[row[key]]
        v = row.get(value)
        if v is None:
            a["nulls"] += 1
            continue
        a["n"] += 1
        a["sum"] += v
        a["min"] = v if a["min"] is None else min(a["min"], v)
        a["max"] = v if a["max"] is None else max(a["max"], v)
    return {k: {**a, "mean": a["sum"] / a["n"] if a["n"] else None} for k, a in acc.items()}
```

```python
from p04_groupby import group_stats


def test_group_stats():
    rows = [{"k": "a", "v": 2}, {"k": "a", "v": 4}, {"k": "b", "v": None}, {"k": "a", "v": None}]
    out = group_stats(rows, "k", "v")
    assert out["a"] == {"n": 2, "nulls": 1, "sum": 6.0, "min": 2, "max": 4, "mean": 3.0}
    assert out["b"]["mean"] is None and out["b"]["nulls"] == 1
```

**Discussion.**
Count, sum, min and max are all decomposable (they combine across partitions), which is why the same accumulator works in a streaming job or a map-reduce combiner; [Aggregation and Grouping](../02-SQL/03-Aggregation-and-Grouping.md) covers the SQL side.
`None` is counted separately and excluded from the mean, matching SQL's `AVG`, which ignores `NULL`.
Median and distinct count are not decomposable this way; they need the values, a sketch, or a second pass.

### Problem 5 (easy): batch an iterator for bulk writes

```python
from collections.abc import Iterable, Iterator
from itertools import islice


def batches(items: Iterable, size: int) -> Iterator[list]:
    """Yield lists of at most `size` items; holds one batch in memory."""
    if size < 1:
        raise ValueError("size must be >= 1")
    it = iter(items)
    while batch := list(islice(it, size)):
        yield batch
```

```python
import pytest

from p05_batches import batches


def test_batches_lazy_and_ragged():
    def gen():
        yield from range(7)
    assert list(batches(gen(), 3)) == [[0, 1, 2], [3, 4, 5], [6]]
    assert list(batches([], 3)) == []
    with pytest.raises(ValueError):
        list(batches([1], 0))
```

**Discussion.**
Batching amortizes per-request overhead in bulk inserts and API calls while bounding memory to one batch.
The walrus loop stops on the first empty batch, so it works on generators of unknown length; Python 3.12 and later provide `itertools.batched`, which yields tuples.
Validate `size` up front: `islice(it, 0)` would return an empty batch and the loop would end silently with nothing written.

### Problem 6 (medium): k-way merge of sorted streams

Several log files are each sorted by timestamp; produce one sorted stream without loading them.

```python
import heapq
from collections.abc import Iterable, Iterator


def merge_sorted(*streams: Iterable[tuple]) -> Iterator[tuple]:
    """Merge streams already sorted by their first field; O(k) memory, O(n log k) time."""
    heap = []
    iters = [iter(s) for s in streams]
    for i, it in enumerate(iters):
        first = next(it, None)
        if first is not None:
            heap.append((first[0], i, first))  # i breaks ties so rows are never compared
    heapq.heapify(heap)
    while heap:
        _, i, row = heap[0]
        yield row
        nxt = next(iters[i], None)
        if nxt is None:
            heapq.heappop(heap)
        else:
            heapq.heapreplace(heap, (nxt[0], i, nxt))
```

```python
import heapq

from p06_kway import merge_sorted


def test_merge_matches_stdlib():
    a = [(1, "a"), (4, "a"), (9, "a")]
    b = [(2, "b"), (4, "b")]
    c: list = []
    ours = list(merge_sorted(a, b, c))
    assert [t for t, _ in ours] == [1, 2, 4, 4, 9]
    assert ours == list(heapq.merge(a, b, c, key=lambda r: r[0]))
```

**Discussion.**
The heap holds one row per input, so memory is $O(k)$ and time is $O(n \log k)$.
The stream index in the heap tuple breaks ties so Python never compares two row payloads, which would fail for dicts and change order for tuples.
In practice `heapq.merge(*streams, key=...)` does this; write it by hand when asked, then say you would use the library, as the test does to check equivalence.

### Problem 7 (medium): top-k most frequent with deterministic ties

```python
import heapq
from collections import Counter
from collections.abc import Iterable


def top_k(words: Iterable[str], k: int) -> list[tuple[str, int]]:
    """Top k by count, ties broken alphabetically; O(n + d log k) for d distinct words."""
    counts = Counter(words)
    return heapq.nsmallest(k, counts.items(), key=lambda wc: (-wc[1], wc[0]))
```

```python
from p07_topk import top_k


def test_top_k_ties():
    words = "b a c a b d a".split()
    assert top_k(words, 2) == [("a", 3), ("b", 2)]
    assert top_k(["y", "x"], 1) == [("x", 1)]
```

**Discussion.**
`heapq.nsmallest` keeps a heap of size $k$, so after counting, selection costs $O(d \log k)$ instead of $O(d \log d)$ for a full sort.
`Counter.most_common` breaks ties by first occurrence, which depends on input order; the explicit `(-count, word)` key makes the answer reproducible.
When even the distinct words do not fit in memory, use a Count-Min sketch with a heap of candidates for approximate heavy hitters, or partition by word hash and take top-k per partition, then merge.

### Problem 8 (hard): external sort under a memory limit

Sort a file that is larger than memory, holding at most a fixed number of lines at once.

```python
import heapq
import os
import tempfile
from collections.abc import Iterable, Iterator
from itertools import islice


def external_sort(lines: Iterable[str], max_lines_in_memory: int, tmpdir: str) -> Iterator[str]:
    """Sort newline-terminated lines with bounded memory: sorted runs on disk, then a k-way merge."""
    runs: list[str] = []
    it = iter(lines)
    while chunk := sorted(islice(it, max_lines_in_memory)):
        fd, path = tempfile.mkstemp(dir=tmpdir, suffix=".run")
        with os.fdopen(fd, "w") as f:
            f.writelines(chunk)
        runs.append(path)
    files = [open(p) for p in runs]
    try:
        yield from heapq.merge(*files)
    finally:
        for f in files:
            f.close()
        for p in runs:
            os.remove(p)
```

```python
import os
import random

from p08_external_sort import external_sort


def test_external_sort(tmp_path):
    rng = random.Random(7)
    data = [f"{rng.randrange(10**6):07d}\n" for _ in range(10_000)]
    out = list(external_sort(data, max_lines_in_memory=1_000, tmpdir=str(tmp_path)))
    assert out == sorted(data)
    assert os.listdir(tmp_path) == []  # runs are cleaned up
```

**Discussion.**
Phase one sorts memory-sized chunks into runs on disk; phase two streams a k-way merge over the runs, so peak memory is one chunk, then one line per run.
With $n$ lines and a chunk of $m$, there are $\lceil n/m \rceil$ runs and every line is read and written twice; if the run count exceeds the open-file limit, merge in several passes.
The `finally` block closes and deletes runs even if the consumer stops early, which is the kind of resource hygiene interviewers look for.
This is the same sort-spill-merge machinery that Spark uses when a sort or shuffle exceeds executor memory, described in [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md).

### Problem 9 (medium): count events in a sliding time window

```python
from collections import deque


class SlidingWindowCounter:
    """Count events in the last `window` seconds; events must arrive in time order."""

    def __init__(self, window: float):
        self.window = window
        self.times: deque[float] = deque()

    def add(self, t: float) -> int:
        if self.times and t < self.times[-1]:
            raise ValueError("out-of-order event")
        self.times.append(t)
        return self.count(t)

    def count(self, now: float) -> int:
        while self.times and self.times[0] <= now - self.window:
            self.times.popleft()
        return len(self.times)
```

```python
import pytest

from p09_sliding_count import SlidingWindowCounter


def test_window_expiry():
    c = SlidingWindowCounter(window=60)
    assert [c.add(t) for t in (0, 10, 59, 60, 125)] == [1, 2, 3, 3, 1]
    with pytest.raises(ValueError):
        c.add(100)
```

**Discussion.**
Each timestamp enters and leaves the deque once, so the amortized cost per event is $O(1)$ and memory is the number of events inside one window.
The boundary rule (an event exactly `window` seconds old is expired) must be stated, because off-by-one boundaries are where window tests fail.
Rejecting out-of-order events is a policy choice; a real stream processor buffers them until a watermark passes instead, as [Windows, Watermarks and Late Data](../09-Stream-Processing/02-Windows-Watermarks-and-Late-Data.md) explains.
For very high rates, bucketed counts (one counter per second in a ring) trade exactness for $O(\text{window})$ memory.

### Problem 10 (medium): running median of a stream

```python
import heapq


class RunningMedian:
    """Median of a stream in O(log n) per insert using a max-heap (low) and a min-heap (high)."""

    def __init__(self):
        self.low: list[float] = []   # negated values, holds the smaller half
        self.high: list[float] = []  # holds the larger half

    def add(self, x: float) -> None:
        heapq.heappush(self.low, -x)
        heapq.heappush(self.high, -heapq.heappop(self.low))
        if len(self.high) > len(self.low):
            heapq.heappush(self.low, -heapq.heappop(self.high))

    def median(self) -> float:
        if not self.low:
            raise ValueError("empty stream")
        if len(self.low) > len(self.high):
            return float(-self.low[0])
        return (-self.low[0] + self.high[0]) / 2
```

```python
import random
import statistics

from p10_running_median import RunningMedian


def test_matches_statistics_median():
    rng = random.Random(1)
    rm, seen = RunningMedian(), []
    for _ in range(500):
        x = rng.randint(-50, 50)
        rm.add(x)
        seen.append(x)
        assert rm.median() == statistics.median(seen)
```

**Discussion.**
The low heap holds the smaller half as negated values and the high heap the larger half; pushing through both heaps on every insert keeps every low value at most every high value.
Insert is $O(\log n)$ and median is $O(1)$, but memory is $O(n)$, so an unbounded stream needs a sliding window (with lazy deletion) or an approximate quantile sketch such as t-digest.
The randomized test compares against `statistics.median` after every insert, which catches rebalancing bugs a few hand-picked cases miss.

### Problem 11 (medium): sessionize a sorted event stream

```python
from collections.abc import Iterable, Iterator
from itertools import groupby


def sessionize(events: Iterable[tuple[str, int]], gap: int) -> Iterator[tuple[str, int, int, int]]:
    """Yield (user, start, end, n_events) per session; input sorted by (user, ts)."""
    for user, evs in groupby(events, key=lambda e: e[0]):
        start = prev = None
        n = 0
        for _, ts in evs:
            if prev is not None and ts - prev > gap:
                yield user, start, prev, n
                start, n = None, 0
            if start is None:
                start = ts
            prev = ts
            n += 1
        yield user, start, prev, n
```

```python
from p11_sessionize import sessionize

MIN = 60


def test_sessions():
    ev = [("u1", 0), ("u1", 10 * MIN), ("u1", 45 * MIN), ("u1", 50 * MIN), ("u1", 120 * MIN),
          ("u2", 0), ("u2", 29 * MIN)]
    assert list(sessionize(ev, gap=30 * MIN)) == [
        ("u1", 0, 600, 2), ("u1", 2700, 3000, 2), ("u1", 7200, 7200, 1), ("u2", 0, 1740, 2),
    ]
```

**Discussion.**
`groupby` relies on the input being sorted by user and then time, which is exactly the guarantee to ask about; on unsorted input it silently produces several groups per user.
Memory is $O(1)$ beyond the current session, so this works on files of any size once sorted (Problem 8).
The SQL version of the same logic is Problem 9 in [SQL Interview Problems](02-SQL-Interview-Problems.md); the streaming version is a session window.

### Problem 12 (medium): reservoir sampling

Return a uniform random sample of $k$ items from a stream whose length is unknown in advance.

```python
import random
from collections.abc import Iterable


def reservoir_sample(stream: Iterable, k: int, rng: random.Random) -> list:
    """Uniform sample of k items from a stream of unknown length (Algorithm R); O(k) memory."""
    sample: list = []
    for i, item in enumerate(stream):
        if i < k:
            sample.append(item)
        else:
            j = rng.randrange(i + 1)  # item survives with probability k / (i + 1)
            if j < k:
                sample[j] = item
    return sample
```

```python
import random
from collections import Counter

from p12_reservoir import reservoir_sample


def test_uniformity():
    rng = random.Random(42)
    hits = Counter()
    trials = 20_000
    for _ in range(trials):
        hits.update(reservoir_sample(range(10), 3, rng))
    expected = trials * 3 / 10
    assert all(abs(hits[i] - expected) / expected < 0.05 for i in range(10))
    assert reservoir_sample(range(2), 5, rng) == [0, 1]
```

**Discussion.**
Item $i$ (zero-based) enters the reservoir with probability $k/(i+1)$, and an induction argument shows every item seen so far remains with probability $k/n$ after $n$ items.
The random generator is a parameter, so the statistical test is reproducible; the test checks that 20,000 trials put each of 10 items in the sample within 5% of the expected 6,000 times.
Uses include sampling rows for data-quality profiling and building test fixtures from production-sized streams.

### Problem 13 (medium): token-bucket rate limiter for an API extractor

```python
from collections.abc import Callable


class TokenBucket:
    """Allow bursts up to `capacity` and a sustained `rate` per second; the clock is injected for tests."""

    def __init__(self, rate: float, capacity: float, clock: Callable[[], float]):
        self.rate, self.capacity, self.clock = rate, capacity, clock
        self.tokens = capacity
        self.last = clock()

    def allow(self, cost: float = 1.0) -> bool:
        now = self.clock()
        self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if self.tokens >= cost:
            self.tokens -= cost
            return True
        return False
```

```python
from p13_token_bucket import TokenBucket


def test_burst_then_refill():
    t = [0.0]
    b = TokenBucket(rate=2, capacity=3, clock=lambda: t[0])
    assert [b.allow() for _ in range(4)] == [True, True, True, False]
    t[0] = 0.5  # one token refilled
    assert [b.allow(), b.allow()] == [True, False]
    t[0] = 100.0  # refill is capped at capacity
    assert sum(b.allow() for _ in range(5)) == 3
```

**Discussion.**
The bucket refills continuously at `rate` and caps at `capacity`, allowing short bursts while bounding the sustained rate, which matches how most SaaS APIs publish their limits.
Injecting the clock makes the test exact; a real extractor passes `time.monotonic`, never `time.time`, which can jump when the wall clock is adjusted.
Across several worker processes the bucket must live in shared state (for example Redis) or each worker gets a fraction of the limit; see [API Extraction Pipelines](../07-Ingestion-and-Integration/05-API-Extraction-Pipelines.md).

### Problem 14 (medium): retry with capped exponential backoff and jitter

```python
import random
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


class TransientError(Exception):
    """Errors worth retrying: timeouts, HTTP 429 and 5xx, dropped connections."""


def retry(fn: Callable[[], T], *, attempts: int, base: float, cap: float,
          sleep: Callable[[float], None], rng: random.Random) -> T:
    """Call fn, retrying TransientError with capped exponential backoff and full jitter."""
    for attempt in range(attempts):
        try:
            return fn()
        except TransientError:
            if attempt == attempts - 1:
                raise
            sleep(rng.uniform(0, min(cap, base * 2 ** attempt)))
    raise AssertionError("unreachable")
```

```python
import random

import pytest

from p14_retry import TransientError, retry


def flaky(failures: int):
    calls = {"n": 0}

    def fn():
        calls["n"] += 1
        if calls["n"] <= failures:
            raise TransientError("503")
        return "ok"
    return fn, calls


def test_succeeds_after_retries_with_bounded_sleeps():
    sleeps: list[float] = []
    fn, calls = flaky(3)
    assert retry(fn, attempts=5, base=1, cap=4, sleep=sleeps.append, rng=random.Random(0)) == "ok"
    assert calls["n"] == 4 and len(sleeps) == 3
    assert all(0 <= s <= c for s, c in zip(sleeps, [1, 2, 4]))


def test_gives_up_and_does_not_retry_other_errors():
    fn, calls = flaky(10)
    with pytest.raises(TransientError):
        retry(fn, attempts=3, base=1, cap=4, sleep=lambda s: None, rng=random.Random(0))
    assert calls["n"] == 3

    def bad():
        calls["n"] += 1
        raise ValueError("bad request")
    calls["n"] = 0
    with pytest.raises(ValueError):
        retry(bad, attempts=3, base=1, cap=4, sleep=lambda s: None, rng=random.Random(0))
    assert calls["n"] == 1
```

**Discussion.**
Only transient errors are retried; retrying a 400 Bad Request wastes quota and hides a bug, which the second test asserts.
Full jitter (a uniform sleep between 0 and the capped exponential delay) spreads out clients that failed together, avoiding synchronized retry storms.
Retries are only safe when the operation is idempotent; a retried `POST` that creates a record needs an idempotency key, as [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md) explains.

### Problem 15 (medium): load a CSV and quarantine bad rows

```python
import csv
from collections.abc import Iterable
from datetime import date

SCHEMA = {"order_id": int, "order_date": date.fromisoformat, "amount": float}


def load_csv(lines: Iterable[str]) -> tuple[list[dict], list[tuple[int, str, str]]]:
    """Parse and type rows; bad rows go to quarantine as (line_no, raw_row, reason) instead of failing the load."""
    good, bad = [], []
    reader = csv.reader(lines)
    header = next(reader)
    if header != list(SCHEMA):
        raise ValueError(f"unexpected header {header}")  # a schema change is a contract break: fail loudly
    for row in reader:
        line_no = reader.line_num
        if len(row) != len(SCHEMA):
            bad.append((line_no, ",".join(row), f"expected {len(SCHEMA)} fields, got {len(row)}"))
            continue
        try:
            rec = {col: cast(val) for (col, cast), val in zip(SCHEMA.items(), row)}
        except ValueError as e:
            bad.append((line_no, ",".join(row), str(e)))
            continue
        if rec["amount"] < 0:
            bad.append((line_no, ",".join(row), "negative amount"))
            continue
        good.append(rec)
    return good, bad
```

```python
import pytest

from p15_quarantine import load_csv

DATA = """order_id,order_date,amount
1,2026-12-01,10.5
2,2026-13-01,3.0
3,2026-12-02
4,2026-12-02,-1
5,2026-12-03,"1,000"
6,2026-12-03,7
""".splitlines(keepends=True)


def test_quarantine():
    good, bad = load_csv(DATA)
    assert [r["order_id"] for r in good] == [1, 6]
    assert [b[0] for b in bad] == [3, 4, 5, 6]
    assert bad[0][2].startswith("month must be in 1..12")


def test_header_drift_fails_loudly():
    with pytest.raises(ValueError):
        load_csv(["id,order_date,amount\n"])
```

**Discussion.**
The design separates two failure classes: a row-level problem (bad date, missing field, negative amount) goes to quarantine with its line number and reason, while a header change fails the whole load because it is a contract break, not dirty data.
`csv.reader` keeps the quoted `"1,000"` as one field, which then fails `float()` and is quarantined with a reason, instead of being silently split into two columns.
In production the quarantine is a table with the raw row, reason and batch id, and the load fails if the bad-row fraction crosses a threshold; see [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md) and [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md).

### Problem 16 (easy): merge overlapping intervals

```python
def merge_intervals(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Merge overlapping or touching [start, end] intervals; O(n log n)."""
    merged: list[list[int]] = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)  # max handles intervals nested in a long one
        else:
            merged.append([start, end])
    return [(s, e) for s, e in merged]
```

```python
from p16_intervals import merge_intervals


def test_merge():
    assert merge_intervals([(9, 10), (1, 5), (2, 3), (5, 7), (12, 12)]) == [(1, 7), (9, 10), (12, 12)]
    assert merge_intervals([]) == []
```

**Discussion.**
Sorting by start makes every overlap adjacent, so one pass suffices; `max` on the end handles an interval nested inside a longer one.
`start <= end` merges touching intervals; whether `[5, 7]` should merge with `[1, 5]` is a business rule to confirm.
The SQL equivalent with a running maximum is Problem 14 in [SQL Interview Problems](02-SQL-Interview-Problems.md).

### Problem 17 (hard): stable partitioning and consistent hashing

Route keys to partitions so that routing is stable across processes and adding a node moves as few keys as possible.

```python
import bisect
import hashlib


def stable_hash(key: str) -> int:
    """Process-independent 64-bit hash; Python's hash() of str is salted per process."""
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest(), "big")


def mod_partition(key: str, n: int) -> int:
    return stable_hash(key) % n


class HashRing:
    """Consistent hashing with virtual nodes: adding a node moves about 1/N of the keys."""

    def __init__(self, nodes: list[str], vnodes: int = 100):
        self.ring = sorted((stable_hash(f"{n}#{i}"), n) for n in nodes for i in range(vnodes))
        self.points = [p for p, _ in self.ring]

    def node_for(self, key: str) -> str:
        i = bisect.bisect(self.points, stable_hash(key)) % len(self.ring)
        return self.ring[i][1]
```

```python
from p17_partitioning import HashRing, mod_partition

KEYS = [f"user-{i}" for i in range(20_000)]


def moved_fraction(before, after):
    return sum(b != a for b, a in zip(before, after)) / len(before)


def test_ring_moves_few_keys_mod_moves_most():
    ring4, ring5 = HashRing(["a", "b", "c", "d"]), HashRing(["a", "b", "c", "d", "e"])
    ring_moved = moved_fraction([ring4.node_for(k) for k in KEYS], [ring5.node_for(k) for k in KEYS])
    mod_moved = moved_fraction([mod_partition(k, 4) for k in KEYS], [mod_partition(k, 5) for k in KEYS])
    print(f"ring moved {ring_moved:.3f}, modulo moved {mod_moved:.3f}")
    assert 0.12 < ring_moved < 0.28  # ideal is 1/5 = 0.2
    assert mod_moved > 0.75          # ideal is 4/5 = 0.8
```

Running the test with `-s` printed:

```text
ring moved 0.230, modulo moved 0.802
```

**Discussion.**
With modulo partitioning, going from 4 to 5 partitions moves about 4/5 of keys (measured 0.802), because a key stays put only when its hash gives the same remainder for both counts.
The ring with 100 virtual nodes per server moved 0.230 of keys, close to the ideal 1/5 for a fifth node; more virtual nodes reduce the variance.
`stable_hash` uses BLAKE2b from `hashlib` because `hash()` on strings is randomized per process, so two workers would disagree on routing.
Kafka's default partitioner, Spark's hash partitioning and Dynamo-style stores all face the same trade-off; [Partitioning, Bucketing and Clustering](../05-Storage-and-File-Formats/07-Partitioning-Bucketing-and-Clustering.md) covers it for storage layouts.

### Problem 18 (hard): apply CDC events idempotently

Apply a stream of change events to a key-value state so that duplicates, replays and late events cannot corrupt it.

```python
from collections.abc import Iterable


def apply_changes(state: dict, events: Iterable[dict]) -> dict:
    """Apply CDC events idempotently: an event older than or equal to the stored version is ignored."""
    versions = state.setdefault("_versions", {})
    rows = state.setdefault("rows", {})
    for ev in events:
        k, v = ev["key"], ev["version"]
        if v <= versions.get(k, -1):
            continue  # duplicate or out-of-order replay
        versions[k] = v
        if ev["op"] == "delete":
            rows.pop(k, None)
        else:
            rows[k] = ev["data"]
    return state
```

```python
from p18_cdc_apply import apply_changes

EVENTS = [
    {"key": 1, "version": 1, "op": "upsert", "data": "a"},
    {"key": 1, "version": 3, "op": "upsert", "data": "c"},
    {"key": 1, "version": 2, "op": "upsert", "data": "b"},   # late
    {"key": 2, "version": 4, "op": "upsert", "data": "x"},
    {"key": 2, "version": 5, "op": "delete", "data": None},
]


def test_replay_is_idempotent_and_order_safe():
    once = apply_changes({}, EVENTS)
    twice = apply_changes(apply_changes({}, EVENTS), EVENTS)
    assert once["rows"] == {1: "c"}
    assert twice == once
    # a stale upsert after the delete must not resurrect key 2
    assert apply_changes(once, [{"key": 2, "version": 4, "op": "upsert", "data": "x"}])["rows"] == {1: "c"}
```

**Discussion.**
Each key remembers the highest version applied, and any event at or below it is ignored, so applying the same batch twice yields the same state (idempotence) and a late event cannot overwrite a newer one.
The version is kept after a delete (a tombstone), which is what stops the stale upsert from resurrecting key 2; dropping tombstones too early is a classic CDC bug.
Tombstones grow without bound, so real systems expire them after a retention period longer than the maximum replay window, the same reasoning as Kafka's `delete.retention.ms` for compacted topics.
This is the in-memory model of a `MERGE` with a version guard, covered in [DML, MERGE and Upserts](../02-SQL/11-DML-MERGE-and-Upserts.md) and [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).

## Pitfalls

- Calling `sorted()`, `list()` or `readlines()` in the middle of a "streaming" solution, which quietly loads everything into memory.
- Using `hash()` for partitioning or bucketing that must agree across processes or runs.
- Splitting CSV lines on commas instead of using `csv`, which breaks on quoted fields.
- Comparing heap entries whose payloads are not comparable, or relying on `Counter.most_common` order for ties.
- Retrying non-idempotent calls, retrying non-transient errors, or retrying without jitter.
- Using `time.time()` for intervals instead of `time.monotonic()`.
- Swallowing bad rows without a count, a reason and an alert threshold.
- Assuming input order (`groupby`, sessionization, sliding windows) without asking or asserting it.
- Deleting CDC tombstones before the replay window has passed.
- Writing tests only for the happy path; the interviewer is looking for the `None`, the tie and the duplicate.

## Interview questions

> [!question]- int-pyp-generator-memory | When does a generator pipeline stop being constant-memory?
> As soon as any stage materializes its input, for example `sorted()`, `list()`, `set()` or `Counter` over raw rows.
> Memory is then proportional to the data, not to one row or one batch.

> [!question]- int-pyp-heap-tiebreak | Why put a sequence number in heap tuples like (key, i, row)?
> When keys tie, Python compares the next tuple element.
> A unique integer guarantees the payloads are never compared, which would raise for dicts or reorder rows unexpectedly.

> [!question]- int-pyp-kway-complexity | What are the time and memory costs of merging k sorted streams with a heap?
> $O(n \log k)$ time and $O(k)$ memory.
> The heap holds only the current head of each stream.

> [!question]- int-pyp-external-sort | How do you sort a file ten times larger than memory?
> Sort memory-sized chunks into runs on disk, then k-way merge the runs.
> Every row is read and written about twice, and too many runs require a multi-pass merge.

> [!question]- int-pyp-builtin-hash | Why must you not use Python's hash() to assign records to partitions?
> String hashing is salted per process unless `PYTHONHASHSEED` is fixed, so different workers or runs assign the same key differently.
> Use a stable hash from `hashlib` instead.

> [!question]- int-pyp-consistent-hashing | What does consistent hashing buy over hash modulo N?
> Adding or removing a node moves about 1/N of the keys instead of nearly all of them.
> Virtual nodes even out the load across physical nodes.

> [!question]- int-pyp-decomposable | Which aggregates can be computed per partition and combined, and which cannot?
> Count, sum, min and max combine directly, and mean combines as sum and count.
> Median and exact distinct count do not; they need all values, a second pass or a sketch.

> [!question]- int-pyp-topk-memory | How do you find the top-k frequent keys when distinct keys do not fit in memory?
> Hash-partition by key to files and take top-k per partition, then merge the candidates, which is exact.
> Or use a Count-Min sketch with a candidate heap, which is approximate but single-pass.

> [!question]- int-pyp-running-median | How does the two-heap running median work and what does it cost?
> A max-heap holds the lower half and a min-heap the upper half, rebalanced so sizes differ by at most one.
> Inserts are $O(\log n)$ and the median is read from the heap tops, but memory grows with the stream.

> [!question]- int-pyp-reservoir | Why does reservoir sampling replace with probability k/(i+1)?
> It keeps every item seen so far in the sample with equal probability $k/n$, proven by induction on $n$.
> It needs one pass and $O(k)$ memory without knowing the stream length.

> [!question]- int-pyp-token-bucket | Why use a token bucket for an API extractor, and what breaks with several workers?
> It allows short bursts up to the capacity while bounding the sustained request rate.
> Each worker has its own bucket, so N workers send N times the limit unless the bucket is shared.

> [!question]- int-pyp-retry-safety | Which conditions must hold before you retry a failed call?
> The error must be transient, such as a timeout, 429 or 5xx, and the operation must be idempotent or carry an idempotency key.
> Add capped exponential backoff with jitter so failing clients do not retry in lockstep.

> [!question]- int-pyp-monotonic | Why measure intervals with time.monotonic rather than time.time?
> `time.time` follows the wall clock, which can jump backwards or forwards when it is adjusted.
> `time.monotonic` only moves forward, so rate limiters and timeouts stay correct.

> [!question]- int-pyp-quarantine | Bad CSV rows versus a changed header: how should a loader treat each?
> Quarantine bad rows with their line number and reason, and fail the batch only above a threshold.
> Fail immediately on a header change, because it is a schema contract break rather than dirty data.

> [!question]- int-pyp-idempotent-apply | How do you make applying CDC events idempotent and safe against late events?
> Store the highest applied version per key and ignore any event at or below it.
> Keep that version after deletes as a tombstone so a stale upsert cannot resurrect the row.

> [!question]- int-pyp-sliding-window | What does a deque-based sliding window count cost per event?
> Amortized $O(1)$, because every timestamp is appended once and popped once.
> Memory is the number of events inside one window.

> [!question]- int-pyp-groupby-sorted | What silent bug does itertools.groupby introduce on unsorted input?
> It groups only consecutive equal keys, so an unsorted input produces several groups for the same key.
> Sort first or use a dict.

## Further reading

- Python documentation: [heapq](https://docs.python.org/3/library/heapq.html), [itertools](https://docs.python.org/3/library/itertools.html), [csv](https://docs.python.org/3/library/csv.html) and [hashlib](https://docs.python.org/3/library/hashlib.html).
- Jeffrey S. Vitter, "Random Sampling with a Reservoir", ACM Transactions on Mathematical Software 11(1), 1985.
- David Karger et al., "Consistent Hashing and Random Trees", STOC 1997.
- Marc Brooker, "Exponential Backoff and Jitter", AWS Architecture Blog, 2015 - the full-jitter analysis used in Problem 14.
- Donald Knuth, *The Art of Computer Programming*, Volume 3, section 5.4 - external sorting.
- [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md) and [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md) - the language and testing background these problems assume.

## Related in the library

- [The-Distinguished-Engineer: Python Coding Round](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/11-Coding-Round.md) - generic coding-round practice and technique.
- [The-Distinguished-Engineer: NeetCode 150 in Python](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/NeetCode-150-Python.md) - the standard algorithm problem set.
- [The-Distinguished-Engineer: Blind 75 in Python](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Blind-75-LeetCode-Python.md) - the shorter algorithm list.
- [The-Distinguished-Engineer: Python interview question bank and mock rounds](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/06-Interview-Prep/04-Market-Risk-Quartz-Python/07-Interview-Question-Bank-and-Mock-Rounds.md) - Python internals (GIL, generators, memory) questions.
- [The-Quant-Prep: Coding Interviews for Quants](https://github.com/shreejitverma/The-Quant-Prep/blob/main/13-Interview-Playbook/07-Coding-Interviews-for-Quants.md) - streaming statistics, deques and heaps applied in finance.
- [The-Quant-Prep: Data Structures and Algorithms for Quant Interviews](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/05-Data-Structures-and-Algorithms-for-Quant-Interviews.md) - time-window VWAP, two heaps and parsing applied in finance.
