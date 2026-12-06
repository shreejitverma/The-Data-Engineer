---
type: concept
track: [platform, pipelines]
tier: core
status: solid
prereqs: [python-for-data-engineering]
est_hours: 2
aliases: [Pipeline unit tests, Data code testing, Ephemeral test databases, Golden-file tests]
sources: [pytest documentation https://docs.pytest.org, Hypothesis documentation and source of hypothesis 6.170.29 (settings profiles) https://hypothesis.readthedocs.io, testcontainers-python documentation https://testcontainers-python.readthedocs.io, DuckDB Python API documentation https://duckdb.org/docs/stable/clients/python/overview, PySpark documentation - pyspark.testing https://spark.apache.org/docs/latest/api/python/reference/pyspark.testing.html, dbt documentation - Unit tests https://docs.getdbt.com/docs/build/unit-tests, Feathers - Working Effectively with Legacy Code ch. 9 and ch. 13, Examples executed with pytest 9.2.0 and hypothesis 6.170.29 and DuckDB 2.0.1 and testcontainers 4.15.0 with postgres 17-alpine]
---

# Testing Data Pipeline Code

## TL;DR

- Test pipeline code (does the transformation do what the spec says on known input?) separately from pipeline data (is today's real input acceptable?); this note covers the first, and [Data Testing Strategies](../13-Data-Quality-and-Observability/02-Data-Testing-Strategies.md) covers the second.
- Make code testable before testing it: pure transformations, I/O at the edges, and the clock, randomness and configuration passed in as parameters.
- Run SQL against a real engine in tests: an in-memory DuckDB per test costs milliseconds, and a throwaway Postgres or Kafka in a container gives fidelity when dialect behavior matters.
- Use property-based tests for invariants such as conservation, idempotency and order independence; in the example below Hypothesis found a money-losing rounding bug with the input `total=1, ws=[1, 1]`.
- Golden-file tests catch unintended output changes cheaply, but only if outputs are rendered deterministically and every update is reviewed as a diff.
- Determinism is a precondition: fixed clocks, seeded randomness, explicit `ORDER BY`, pinned time zones and isolated state per test.

## Learning objectives

- Write unit tests for transformations with pytest, including fixtures and parametrization.
- Write integration tests with ephemeral databases, in-process (DuckDB) and in containers (testcontainers).
- Use property-based and golden-file tests for data code, and know what each catches.
- Make tests deterministic, and diagnose the usual sources of flakiness in data tests.

## Core concepts

### Two kinds of test, two different failure sources

A pipeline can break because its code changed or because its input changed.
Those need different tests that run at different times:

| | Code tests (this note) | Data tests |
| :--- | :--- | :--- |
| Question | Does the logic do what the spec says? | Is this batch of real data acceptable? |
| Input | Small, hand-built, known fixtures | Today's production data |
| Runs | In CI on every change, before deploy | In production on every run, before publish |
| Failure means | A bug in the change; block the merge | Bad or surprising input; block the publish and alert |
| Tools | pytest, Hypothesis, dbt unit tests, pyspark.testing | dbt data tests, Great Expectations, Soda, custom checks |

Most data teams over-invest in the right-hand column and under-invest in the left, which leaves every logic bug to be found by a data test in production, after the code has shipped.
The general pytest and Hypothesis mechanics are covered in The Distinguished Engineer's [Testing, Debugging and Production](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/10-Testing-Debugging-Production.md) and [Hypothesis and Type Checkers as Bug Prevention](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/03-Debugging/Python/Python-Hypothesis-and-Type-Checkers-as-Bug-Prevention.md); this note covers their application to pipelines.

### The test pyramid for pipelines

```mermaid
flowchart TB
    E2E[End-to-end: whole DAG on a sampled or synthetic dataset in a staging environment]
    INT[Integration: SQL and loaders against a real engine, in-process or in a container]
    PROP[Property and golden-file tests over transformations]
    UNIT[Unit: pure functions and single SQL models on tiny fixtures]
    UNIT --> PROP --> INT --> E2E
```

- **Unit tests** exercise one transformation on a handful of rows that encode one rule each.
  They run in milliseconds and should be the majority.
- **Property and golden-file tests** cover the input space and the output surface more broadly than hand-written cases.
- **Integration tests** run the real SQL and loaders against a real engine, to catch dialect, type, transaction and idempotency problems that pure Python tests cannot see.
- **End-to-end tests** run the orchestrated pipeline in a staging environment on representative data; they are slow and few, and environments for them are in [Environments and Data Versioning](06-Environments-and-Data-Versioning.md).

### Designing pipeline code to be testable

Untestable pipeline code has a recognizable shape: a single function that reads from production, calls `datetime.now()`, transforms, and writes, all inline.
Testing it requires production credentials and a real day.
The fix is the functional core, imperative shell pattern:

- **Pure transformations** take data and parameters and return data, with no I/O, globals or clock.
- **Edges** (readers, writers, the orchestrator task) are thin and do only I/O.
- **Time, randomness and configuration are parameters.**
  A function that decides staleness takes `now` as an argument, so a test can pin it.
- **SQL is a module too.**
  Keep SQL in files or functions that accept a connection, so tests can run it against a test database instead of embedding it in an orchestrator callback.

[Software Engineering for Data Engineers](07-Software-Engineering-for-Data-Engineers.md) covers the dependency-injection side of this design.

### Fixtures and test data

Test data should be the smallest set of rows that makes each rule observable, written inline so a reader sees input and expected output together.
Each fixture row earns its place by exercising a case: a cancelled order, a timestamp at 23:59, a NULL key, a duplicate with the same `updated_at`.
Avoid copying production samples into tests: they are large, they contain PII, they change meaning when production changes, and they rarely contain the edge cases that matter.
pytest fixtures give each test a fresh, isolated resource, and fixture scope (`function`, `module`, `session`) trades isolation for speed: a container is worth sharing per module, an in-memory database is cheap enough to create per test.

### Ephemeral databases

SQL that is never executed in tests is untested, whatever its Python wrapper's coverage says.
Three tiers of ephemeral database exist:

| Option | Startup | Fidelity | Use for |
| :--- | :--- | :--- | :--- |
| In-process DuckDB (`:memory:`) | Milliseconds | DuckDB dialect only | Transformation SQL that is portable, Python plus SQL pipelines, Parquet handling |
| Container via testcontainers (Postgres, MySQL, Kafka, MinIO) | Seconds once the image is cached | The real engine and version | Dialect-specific SQL, upserts, transactions, connectors |
| Cloud sandbox (Snowflake zero-copy clone, BigQuery dataset, Databricks schema) | Seconds to minutes; costs money | Production engine | Warehouse-specific SQL in CI, run less often |

The dialect gap is the trade-off.
Testing Snowflake SQL on DuckDB catches logic bugs but not Snowflake-specific behavior, so if the SQL relies on engine-specific semantics (`MERGE` details, `QUALIFY` availability, timestamp types), add a smaller suite on the real engine.
SQLite is a poor stand-in for analytical SQL: its type affinity accepts values a warehouse would reject.

For dbt projects, dbt unit tests (dbt Core 1.8 and later) let a model be tested against mocked input rows declared in YAML, and run in the warehouse; see [dbt Testing and Documentation](../11-Analytics-Engineering/04-dbt-Testing-and-Documentation.md).
For Spark, a session-scoped local `SparkSession` fixture plus `pyspark.testing.assertDataFrameEqual` (Spark 3.5 and later) covers most unit tests; see [PySpark in Practice](../08-Batch-Processing/07-PySpark-in-Practice.md).

### Property-based tests for data code

Example-based tests check the cases you thought of.
Property-based tests state an invariant and let a library such as Hypothesis generate inputs, then shrink any failure to a minimal example.
Data code is rich in invariants:

- **Conservation:** allocations, currency conversions and re-aggregations preserve totals.
- **Idempotency:** applying a dedup or a merge twice equals applying it once; loading the same batch twice leaves the same table.
- **Order independence:** the result does not depend on input row order or partitioning.
- **Round trip:** serialize then parse returns the input; see [Data Encoding and Serialization](../01-Foundations/08-Data-Encoding-and-Serialization.md).
- **Metamorphic relations:** aggregating per partition then summing equals aggregating the whole; filtering before or after a join gives the same rows when the predicate touches only one side.

Generators should produce the nasty values data really contains: empty inputs, NULLs, duplicates, extreme numbers, Unicode, timestamps at DST boundaries.

### Golden-file tests

A golden-file (snapshot) test renders a pipeline's output to a stable text form, compares it to a committed file, and fails on any difference.
It catches the changes nobody wrote an assertion for, such as a join that starts returning an extra row.
Its risk is rubber-stamping: if updating the golden file is one command, a wrong output gets blessed.
Keep golden files small enough to review, render them deterministically (sorted rows, fixed number formatting, no timestamps of the run), and review every golden diff in code review like code.
The technique in general is covered in [Golden Output Tests](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/14-Testing-and-Static-Analysis/Golden-Output-Tests.md).

### Determinism and flakiness

A flaky data test is usually a nondeterministic pipeline, not a bad test.
The common sources and their fixes:

| Source | Symptom | Fix |
| :--- | :--- | :--- |
| Wall clock | Passes except near midnight or month end | Inject `now`; never call the clock inside logic |
| Unordered results | Row order differs between runs or engines | `ORDER BY` with a unique key, or compare sorted rows or multisets |
| Ties in `ROW_NUMBER` | Different row kept per run | Add a unique tiebreaker; see [Window Functions](../02-SQL/07-Window-Functions.md) |
| Randomness | Sampling or splits vary | Seed it, or derive it from a stable hash of the key |
| Time zone | Fails on CI runners in UTC | Use explicit time zones in code; pin `TZ` in CI |
| Float arithmetic | Off in the last digit | Compare with a tolerance, or use decimals for money |
| Shared state | Passes alone, fails in the suite | Fresh database or schema per test; no module-level connections |
| Container startup | Timeouts on slow runners | Wait strategies, shared containers per module, retries only at startup |

Hypothesis itself is randomized by default, which is what finds bugs, but a CI run should be reproducible.
In Hypothesis 6.170 a built-in `ci` profile becomes active whenever the `CI` environment variable (or a vendor-specific equivalent) is set; it sets `derandomize=True`, disables the example database and deadlines, and prints a blob that reproduces any failure locally.

## Worked examples

The examples are one small project: a `pipeline` package with pure transformations (`transforms.py`) and an idempotent loader (`load.py`), and a `tests` directory.
They were run with `uv run --no-project --with pytest --with duckdb --with hypothesis --with "testcontainers[postgres]" --with "psycopg[binary]" pytest -v` (pytest 9.2.0, Hypothesis 6.170.29, DuckDB 2.0.1, testcontainers 4.15.0, Docker 29.8.2).

### Example 1: unit tests for a pure transformation

```python
# pipeline/transforms.py
def latest_per_key(rows: list[dict]) -> list[dict]:
    """Keep the newest row per order_id; ties on updated_at go to the higher ingest_seq."""
    best: dict[int, dict] = {}
    for r in rows:
        cur = best.get(r["order_id"])
        if cur is None or (r["updated_at"], r["ingest_seq"]) > (cur["updated_at"], cur["ingest_seq"]):
            best[r["order_id"]] = r
    return sorted(best.values(), key=lambda r: r["order_id"])

def is_stale(last_loaded_at: datetime, now: datetime, max_age_hours: int) -> bool:
    """The clock is a parameter, never datetime.now() inside the function."""
    return (now - last_loaded_at).total_seconds() > max_age_hours * 3600
```

```python
# tests/test_transforms.py
def test_latest_per_key_breaks_ties_on_ingest_seq():
    rows = [
        row(1, "2026-03-01T10:00", 1, "created"),
        row(1, "2026-03-01T10:05", 2, "paid"),
        row(1, "2026-03-01T10:05", 3, "refunded"),  # same timestamp, later ingest
        row(2, "2026-03-01T09:00", 4, "created"),
    ]
    assert [(r["order_id"], r["status"]) for r in latest_per_key(rows)] == [(1, "refunded"), (2, "created")]

def test_latest_per_key_is_order_independent():
    rows = [row(1, "t1", 1, "a"), row(1, "t2", 2, "b")]
    assert latest_per_key(rows) == latest_per_key(list(reversed(rows)))

@pytest.mark.parametrize("hours_ago, expected", [(5, False), (6, False), (7, True)],
                         ids=["fresh", "exactly-at-limit", "stale"])
def test_is_stale_with_injected_clock(hours_ago, expected):
    now = datetime(2026, 3, 2, 12, 0)
    loaded = datetime(2026, 3, 2, 12 - hours_ago, 0)
    assert is_stale(loaded, now, max_age_hours=6) is expected
```

Each fixture row exists to exercise one rule: the tie on `updated_at` is the case that makes dedup nondeterministic in production.
The parametrized ids make the boundary explicit; "exactly at the limit is fresh" is a spec decision the test records.
Because `now` is a parameter, the test never depends on when it runs.

### Example 2: integration tests on an ephemeral DuckDB

```python
# tests/conftest.py
@pytest.fixture
def warehouse():
    """A fresh in-memory DuckDB per test: real SQL engine, no shared state, milliseconds to create."""
    con = duckdb.connect(":memory:")
    con.execute("""
        CREATE TABLE orders (order_id INT, order_ts TIMESTAMP, country VARCHAR, status VARCHAR, amount DECIMAL(10,2));
        CREATE TABLE daily_revenue (day DATE, country VARCHAR, revenue DECIMAL(18,2), orders BIGINT);
        INSERT INTO orders VALUES
          (1, '2026-03-01 09:00', 'DE', 'paid',      10.00),
          (2, '2026-03-01 23:59', 'DE', 'paid',      15.50),
          (3, '2026-03-01 12:00', 'FR', 'cancelled', 99.00),
          (4, '2026-03-02 00:00', 'FR', 'paid',      20.00);
    """)
    yield con
    con.close()
```

```python
# pipeline/load.py: delete-then-insert one day inside a transaction
def load_daily_revenue(con, run_date) -> int:
    con.execute("BEGIN")
    con.execute("DELETE FROM daily_revenue WHERE day = ?", [run_date])
    con.execute("""
        INSERT INTO daily_revenue
        SELECT CAST(order_ts AS DATE) AS day, country, SUM(amount) AS revenue, COUNT(*) AS orders
        FROM orders
        WHERE CAST(order_ts AS DATE) = ? AND status <> 'cancelled'
        GROUP BY ALL""", [run_date])
    con.execute("COMMIT")
    return con.execute("SELECT count(*) FROM daily_revenue WHERE day = ?", [run_date]).fetchall()[0][0]
```

```python
# tests/test_load.py
def test_load_excludes_cancelled_and_respects_day_boundary(warehouse):
    load_daily_revenue(warehouse, date(2026, 3, 1))
    rows = warehouse.execute("SELECT day, country, revenue, orders FROM daily_revenue ORDER BY country").fetchall()
    assert rows == [(date(2026, 3, 1), "DE", Decimal("25.50"), 2)]

def test_load_is_idempotent(warehouse):
    first = load_daily_revenue(warehouse, date(2026, 3, 1))
    second = load_daily_revenue(warehouse, date(2026, 3, 1))
    total = warehouse.execute("SELECT count(*) FROM daily_revenue").fetchall()[0][0]
    assert first == second == total == 1
```

The fixture data is chosen so a wrong implementation fails: the 23:59 order tests the day boundary, the cancelled French order tests the business rule, and the midnight order on 2 March must not leak into 1 March.
The idempotency test runs the load twice, which is exactly what an orchestrator retry does; see [Delivery Semantics and Idempotency](../01-Foundations/11-Delivery-Semantics-and-Idempotency.md).

### Example 3: a real Postgres in a container

```python
# tests/test_postgres_integration.py
pytestmark = pytest.mark.skipif(shutil.which("docker") is None, reason="needs Docker")

@pytest.fixture(scope="module")
def pg_url():
    from testcontainers.community.postgres import PostgresContainer
    with PostgresContainer("postgres:17-alpine", driver=None) as pg:
        yield pg.get_connection_url()

def test_upsert_is_idempotent_on_real_postgres(pg_url):
    with psycopg.connect(pg_url, autocommit=True) as con:
        con.execute("CREATE TABLE dim_customer (id INT PRIMARY KEY, email TEXT, updated_at TIMESTAMPTZ)")
        upsert = """
            INSERT INTO dim_customer VALUES (%s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email, updated_at = EXCLUDED.updated_at
            WHERE dim_customer.updated_at < EXCLUDED.updated_at
        """
        batch = [(1, "a@x.test", "2026-03-01T10:00Z"), (1, "b@x.test", "2026-03-01T11:00Z"),
                 (1, "stale@x.test", "2026-03-01T09:00Z")]
        for _ in range(2):  # replaying the batch must not change the result
            for r in batch:
                con.execute(upsert, r)
        assert con.execute("SELECT id, email FROM dim_customer").fetchall() == [(1, "b@x.test")]
```

`ON CONFLICT ... WHERE` is Postgres-specific, so testing it on DuckDB or SQLite would prove nothing; the container runs the actual engine version used in production.
The test also encodes the out-of-order rule: the stale 09:00 update arrives last and must not win, and replaying the whole batch must be a no-op.
In testcontainers 4.15 the Postgres module lives at `testcontainers.community.postgres` (the old `testcontainers.postgres` import still works with a deprecation warning), and `driver=None` returns a plain `postgresql://` URL for psycopg 3 instead of a SQLAlchemy `+psycopg2` URL.
The fixture is module-scoped because container startup dominates: the first run, which also pulled the image, took 273 seconds for the whole suite and the cached run 100 seconds on this machine, against well under a second for everything else, which is why container tests belong in a separate CI stage.

### Example 4: a property test that finds a real bug

```python
# pipeline/transforms.py
def allocate_cents(total_cents: int, weights: list[int]) -> list[int]:
    """Split total_cents across weights in proportion (BUGGY on purpose: rounds each share)."""
    s = sum(weights)
    return [round(total_cents * w / s) for w in weights]
```

```python
# tests/test_properties.py
totals = st.integers(min_value=0, max_value=10_000_000)
weights = st.lists(st.integers(min_value=1, max_value=1_000), min_size=1, max_size=20)

@given(totals, weights)
def test_allocation_conserves_money(total, ws):
    assert sum(allocate_cents(total, ws)) == total
```

```text
E       assert 0 == 1
E        +  where 0 = sum([0, 0])
E        +    where [0, 0] = allocate_cents(1, [1, 1])
E       Failing test case: test_allocation_conserves_money(
E           total=1,
E           ws=[1, 1],
E       )
FAILED tests/test_properties.py::test_allocation_conserves_money - assert 0 == 1
```

Hypothesis shrank a failure to the smallest possible case: splitting one cent two ways gives two shares of `round(0.5) = 0`, because Python rounds half to even, and a cent disappears.
Rounding each share independently loses or invents money whenever remainders do not cancel, which a hand-written test with "nice" numbers such as 100 split 50/50 never shows.
The fix is largest-remainder allocation, and its property test asserts both conservation and fairness:

```python
def allocate_cents_fixed(total_cents: int, weights: list[int]) -> list[int]:
    """Largest-remainder allocation: shares are proportional and always sum to total_cents."""
    s = sum(weights)
    base = [total_cents * w // s for w in weights]
    remainders = sorted(range(len(weights)), key=lambda i: (-(total_cents * weights[i] % s), i))
    for i in remainders[: total_cents - sum(base)]:
        base[i] += 1
    return base

@given(totals, weights)
def test_fixed_allocation_conserves_money_and_is_fair(total, ws):
    parts = allocate_cents_fixed(total, ws)
    assert sum(parts) == total
    exact = [total * w / sum(ws) for w in ws]
    assert all(abs(p - e) < 1 for p, e in zip(parts, exact))
```

That test passes.
The tiebreak on index `i` inside the sort key makes the allocation deterministic when remainders tie, which is itself a property worth stating.

### Example 5: a golden-file test catching a regression

```python
GOLDEN = Path(__file__).parent / "golden" / "daily_revenue.csv"

def render(con) -> str:
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n")
    w.writerow(["day", "country", "revenue", "orders"])
    w.writerows(con.execute("SELECT * FROM daily_revenue ORDER BY day, country").fetchall())
    return out.getvalue()

def test_daily_revenue_matches_golden(warehouse):
    for d in (date(2026, 3, 1), date(2026, 3, 2)):
        load_daily_revenue(warehouse, d)
    actual = render(warehouse)
    if os.environ.get("UPDATE_GOLDEN") == "1":
        GOLDEN.write_text(actual)
    assert actual == GOLDEN.read_text(), "output changed; review the diff, then rerun with UPDATE_GOLDEN=1"
```

The committed golden file, created with `UPDATE_GOLDEN=1` and reviewed:

```text
day,country,revenue,orders
2026-03-01,DE,25.50,2
2026-03-02,FR,20.00,1
```

To show what it catches, the cancellation filter was removed from `load.py` and the test re-run:

```text
E       AssertionError: output changed; review the diff, then rerun with UPDATE_GOLDEN=1
E         + 2026-03-01,FR,99.00,1
E           2026-03-02,FR,20.00,1
1 failed in 6.90s
```

No test asserted "France has no revenue on 1 March", yet the golden diff shows the cancelled order leaking in.
The `ORDER BY day, country` and the fixed CSV formatting are what make the comparison stable; without them the file would differ on row order alone and the team would learn to update it blindly.

### Example 6: the full run

```text
tests/test_golden.py::test_daily_revenue_matches_golden PASSED           [  9%]
tests/test_load.py::test_load_excludes_cancelled_and_respects_day_boundary PASSED [ 18%]
tests/test_load.py::test_load_is_idempotent PASSED                       [ 27%]
tests/test_postgres_integration.py::test_upsert_is_idempotent_on_real_postgres PASSED [ 36%]
tests/test_properties.py::test_allocation_conserves_money FAILED         [ 45%]
tests/test_properties.py::test_fixed_allocation_conserves_money_and_is_fair PASSED [ 54%]
tests/test_transforms.py::test_latest_per_key_breaks_ties_on_ingest_seq PASSED [ 63%]
tests/test_transforms.py::test_latest_per_key_is_order_independent PASSED [ 72%]
tests/test_transforms.py::test_is_stale_with_injected_clock[fresh] PASSED [ 81%]
tests/test_transforms.py::test_is_stale_with_injected_clock[exactly-at-limit] PASSED [ 90%]
tests/test_transforms.py::test_is_stale_with_injected_clock[stale] PASSED [100%]
=================== 1 failed, 10 passed in 100.37s (0:01:40) ===================
```

The one failure is the deliberately buggy `allocate_cents`, kept to show the property test's output; in a real project the buggy function is replaced, not kept.

## Pitfalls

- Testing only the Python wrapper while the SQL it runs is never executed in any test.
- Writing transformations that read from production or call the clock internally, so they cannot be tested without production and a specific date.
- Using production samples as fixtures, which leak PII, change over time and rarely contain the edge cases.
- Treating DuckDB or SQLite results as proof that warehouse-specific SQL works.
- Comparing query results without `ORDER BY` or a sorted comparison, then calling the test flaky.
- Updating golden files without reading the diff.
- Disabling a flaky test instead of finding the nondeterminism it exposed in the pipeline.
- Sharing one database across tests, so test order changes outcomes.
- Starting a container per test function, which makes the suite too slow to run on every change.
- Treating data tests in production as a substitute for code tests in CI, so logic bugs are found after deployment.

## Interview questions

> [!question]- ops-testing-code-vs-data | What is the difference between testing pipeline code and testing pipeline data?
> Code tests run in CI on fixed fixtures and fail when a change breaks the logic.
> Data tests run in production on real input and fail when the input is bad; you need both, at different times.

> [!question]- ops-testing-testable-design | How do you make a pipeline transformation unit-testable?
> Make it a pure function of its inputs and parameters, with I/O at the edges.
> Pass the clock, randomness and configuration in, so a test controls them.

> [!question]- ops-testing-ephemeral-db | DuckDB in memory, a container, or a cloud sandbox: how do you choose for integration tests?
> DuckDB for portable SQL at millisecond cost, containers when the engine's own dialect or transactions matter, cloud sandboxes for warehouse-specific SQL run less often.
> The trade-off is speed against fidelity to the production engine.

> [!question]- ops-testing-properties | Name three properties worth testing in data transformations.
> Conservation of totals, idempotency of loads and dedups, and independence from input order or partitioning.
> Round trips and metamorphic relations such as aggregate-then-sum are also common.

> [!question]- ops-testing-rounding-bug | Why does rounding each share of an allocation lose money, and how did a property test show it?
> Independent rounding does not preserve the sum; one cent split two ways rounds to 0 and 0 under round-half-to-even.
> Hypothesis generated inputs, found a sum mismatch and shrank it to `total=1, ws=[1, 1]`.

> [!question]- ops-testing-golden | What do golden-file tests catch, and what makes them dangerous?
> They catch any output change, including ones no assertion anticipated.
> They are dangerous when updates are blessed without review or when nondeterministic rendering trains people to update blindly.

> [!question]- ops-testing-flaky | A data test passes locally and fails in CI near midnight UTC. What is the likely cause?
> The code reads the wall clock or uses the runner's local time zone.
> Inject `now` and use explicit time zones; pin `TZ` in CI.

> [!question]- ops-testing-hypothesis-ci | How do you keep Hypothesis tests reproducible in CI without losing their bug-finding power?
> Run derandomized in CI, which Hypothesis's built-in `ci` profile does when `CI` is set, and keep randomized runs locally.
> On failure, the printed blob or `@example` reproduces the case exactly.

> [!question]- ops-testing-container-scope | Why are container-backed fixtures usually module- or session-scoped?
> Container startup takes seconds to minutes, dwarfing the tests themselves.
> Share the container and isolate tests with fresh schemas or transactions instead.

## Further reading

- pytest documentation, [fixtures](https://docs.pytest.org/en/stable/how-to/fixtures.html) and [parametrize](https://docs.pytest.org/en/stable/how-to/parametrize.html).
- Hypothesis documentation, [settings and profiles](https://hypothesis.readthedocs.io/en/latest/tutorial/settings.html).
- testcontainers-python, [documentation](https://testcontainers-python.readthedocs.io).
- PySpark documentation, [pyspark.testing](https://spark.apache.org/docs/latest/api/python/reference/pyspark.testing.html).
- dbt documentation, [Unit tests](https://docs.getdbt.com/docs/build/unit-tests).
- Michael Feathers, *Working Effectively with Legacy Code*, ch. 9 and ch. 13 - getting untestable code under test.
- [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md) - where these suites run.

## Related in the library

- [Testing, Debugging and Production](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Python-Backend-Interview-Prep/10-Testing-Debugging-Production.md) - pytest fixtures, parametrize, mocking and integration tests for services.
- [Hypothesis and Type Checkers as Bug Prevention](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/03-Debugging/Python/Python-Hypothesis-and-Type-Checkers-as-Bug-Prevention.md) - property-based testing in depth.
- [Property-Based API Testing with Schemathesis and Hypothesis](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/08-OpenAPI-JSON-Schema-and-Contracts/Property-Based-API-Testing-with-Schemathesis-and-Hypothesis.md) - generating inputs from schemas.
- [Golden Output Tests](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/19-Shell-and-Unix-Engineering/14-Testing-and-Static-Analysis/Golden-Output-Tests.md) - snapshot testing technique and update workflow.
- [Testing Trading and Numerical Code](https://github.com/shreejitverma/The-Quant-Prep/blob/main/12-Quant-Development/14-Testing-Trading-and-Numerical-Code.md) - float tolerances, metamorphic tests and replay regression, applied in finance.
- [The-Data-Scientist: Writing Efficient and Testable Data Code](https://github.com/shreejitverma/The-Data-Scientist/blob/main/03-Python-Data-Stack/10-Writing-Efficient-and-Testable-Data-Code.md) - pure functions and boundary validation in analysis code.
- [The-Data-Scientist: Testing ML Systems](https://github.com/shreejitverma/The-Data-Scientist/blob/main/17-ML-in-Production/04-Testing-ML-Systems.md) - testing models and training code rather than pipelines.
