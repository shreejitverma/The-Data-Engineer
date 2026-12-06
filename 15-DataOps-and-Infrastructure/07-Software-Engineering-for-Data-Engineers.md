---
type: concept
track: [platform, pipelines]
tier: core
status: solid
prereqs: [python-for-data-engineering]
est_hours: 2
aliases: [SQL style guide, SQL linting, Data code review, Data platform tech debt]
sources: [SQLFluff documentation - Rules reference https://docs.sqlfluff.com/en/stable/reference/rules.html, Ruff documentation - Rules https://docs.astral.sh/ruff/rules/, Python typing documentation - Protocols https://typing.python.org/en/latest/spec/protocol.html, dbt documentation - Manifest JSON file https://docs.getdbt.com/reference/artifacts/manifest-json, Sculley et al. - Hidden Technical Debt in Machine Learning Systems NeurIPS 2015, Ousterhout - A Philosophy of Software Design ch. 4 and ch. 5, Fowler - Refactoring 2nd ed. ch. 3, Examples executed with sqlfluff 4.6.0 and ruff 0.17.6 and pytest 9.2.0 and DuckDB 2.0.1 and dbt Core 1.12.8]
---

# Software Engineering for Data Engineers

## TL;DR

- Pipelines are long-lived production software whose bugs corrupt data silently, so they deserve the same engineering discipline as services: modules, interfaces, tests, linters, review and deliberate debt management.
- Structure pipeline code as a pure core with thin I/O adapters behind small interfaces, and pass the logical date, configuration and dependencies in; that one design choice makes code testable, backfillable and portable.
- Automate style with linters and formatters (sqlfluff for SQL, ruff for Python) in pre-commit and CI, so review time goes to semantics; in the example below, sqlfluff fixed 8 of the 10 reported violations automatically and left the 2 that needed a human decision.
- Review data code for grain, join cardinality, NULLs, time zones, idempotency, backfill safety, cost and privacy, with a data diff attached; those are the defects linters and unit tests miss.
- Manage platform debt with an inventory built from metadata (untested, undocumented and unused models) and a deprecation process, not with periodic heroics.

## Learning objectives

- Apply modularity, interfaces and dependency injection to pipelines.
- Write readable SQL and Python with style guides, linters and formatters enforced in CI.
- Review data code effectively with a checklist aimed at data defects.
- Measure and manage technical debt in data platforms.

## Core concepts

### Why data code decays faster than service code

Data code often starts as a notebook or an ad hoc query that worked once, then becomes a scheduled job without ever being redesigned.
Three forces make it decay faster than service code:

- **Failures are silent.**
  A service bug throws errors; a pipeline bug writes plausible numbers that nobody questions for weeks.
- **Logic is spread across languages and layers.**
  The same business rule may live in a SQL model, a Python UDF, a BI calculated field and a spreadsheet.
- **Dependencies are invisible in code.**
  A pipeline depends on upstream tables, schemas and arrival times that no import statement shows.

Sculley et al. described the ML version of this as hidden technical debt in pipeline jungles, glue code and undeclared consumers; the same patterns dominate data platforms.
The general principles (cohesion, coupling, deep modules, SOLID) are covered in The Distinguished Engineer's [SOLID Principles Staff Deep Dive](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/01-LLD/00-Foundations/SOLID-Principles-Staff-Deep-Dive.md) and [Ultimate Python Design Patterns](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Ultimate-Python-Design-Patterns.md); this note applies them to pipelines.

### Modularity: a pure core with adapters

```mermaid
flowchart LR
    ORCH[Orchestrator task: supplies logical date, config, adapters] --> RUN[run function]
    RUN --> SRC[Source adapter: warehouse, API, files]
    RUN --> CORE[Pure transformations: no I/O, no clock, no globals]
    RUN --> SINK[Sink adapter: table, files, topic]
    SRC -.->|implements| P1[OrderSource interface]
    SINK -.->|implements| P2[RevenueSink interface]
    TEST[Tests] -->|fakes| RUN
    TEST --> CORE
```

- **The core** is pure functions over in-memory data or SQL models over declared inputs: given the same inputs and parameters, the same output.
- **Adapters** do I/O and nothing else: read a table, call an API, write a partition.
- **Interfaces** between them are small; in Python, a `typing.Protocol` with one or two methods states what the core needs without tying it to DuckDB, Snowflake or S3.
- **The entry point** takes the logical date, configuration and adapters as parameters; the orchestrator, not the code, decides them.

The payoff is concrete: the core is unit-testable without infrastructure, adapters are integration-testable against an ephemeral database (see [Testing Data Pipeline Code](04-Testing-Data-Pipeline-Code.md)), backfills are loops over dates, and moving engines means rewriting adapters only.
In SQL projects the equivalent is layering, staging models per source, intermediate models for reusable logic and marts per business grain, covered in [dbt Project Structure and Best Practices](../11-Analytics-Engineering/05-dbt-Project-Structure-and-Best-Practices.md).

A warning about the opposite failure: generic, metadata-driven pipeline frameworks ("one YAML file configures any ingestion") remove duplication but move logic into configuration that has no types, no tests and no debugger.
Prefer a small amount of explicit, duplicated code over an in-house framework until the third or fourth real use case shows what the abstraction actually is.

### Readable SQL

SQL is most of the code in most data platforms, and it is read far more than written.
A team style guide, enforced by a linter, settles the arguments once:

- **Consistent case** for keywords, functions and identifiers (lower or upper; consistency is the point).
- **Explicit joins** (`inner join ... on`) instead of comma joins with conditions in `where`, so join logic and filters are visibly separate and a forgotten condition cannot silently become a cross join.
- **Explicit aliases** with `as`, and every derived column named.
- **CTEs for steps**, one transformation per CTE with a descriptive name, instead of nested subqueries; see [Subqueries and CTEs](../02-SQL/05-Subqueries-and-CTEs.md).
- **Explicit `group by` columns** rather than positions, so reordering the select list cannot change the grouping.
- **No `select *` in published models**, so upstream additions do not silently change downstream schemas.
- **One grain per model**, stated in its documentation and enforced by a unique test.

sqlfluff implements these as configurable rules with dialect awareness and a dbt templater; its `fix` command applies the mechanical ones.

### Readable Python

For pipeline Python, the tooling consensus is a fast linter and formatter (ruff), a type checker (mypy or pyright) and pre-commit hooks that run them before every commit, with CI running the same configuration so nothing depends on local setup.
Lint rules worth enabling for data code go beyond style:

| Ruff rule family | Catches in pipelines |
| :--- | :--- |
| `F` (Pyflakes) | Unused imports and variables, undefined names |
| `B` (bugbear) | Mutable default arguments, loop-variable closures |
| `S` (bandit) | SQL built by string formatting (`S608`), hard-coded credentials |
| `BLE` and `E722` | Blind or bare `except` that swallows failures and returns empty data |
| `DTZ` | Naive `datetime.now()` and friends without a time zone |
| `UP`, `I`, `E` | Modern syntax, import order, style |

The bare `except` that returns an empty list is the single most damaging pattern in pipeline code: the job "succeeds", writes nothing, and the freshness monitor is the first to notice.

### Reviewing data code

Code review for pipelines must look for defects that pass compilation, linting and often unit tests.
General review practice at scale is in [Code Review and Readability Systems at Scale](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/09-Engineering-Systems-at-Scale/Code-Review-and-Readability-Systems-at-Scale.md); a data-specific checklist:

| Area | Question |
| :--- | :--- |
| Grain | What is one row of each output, and is there a uniqueness test on that key? |
| Joins | Can any join fan out (many-to-many) or drop rows (inner join on optional keys)? See [Joins Deep Dive](../02-SQL/04-Joins-Deep-Dive.md) |
| NULLs | What happens to NULL keys, NULL amounts, `NOT IN` with NULLs? |
| Time | Which time zone, which timestamp (event or load), half-open date ranges? |
| Idempotency | Does a rerun or retry of the same logical date produce the same output? |
| Incremental logic | How are late-arriving and updated rows handled; is there a full-refresh path? |
| Backfill | Can this run for any past date without reading the clock or today's dimension state? |
| Performance and cost | Does it prune partitions, avoid full scans and cross joins, and fit the warehouse size? |
| Privacy | Does it move PII into a wider-access table or log? |
| Evidence | Is a data diff attached; are tests and documentation updated; who downstream is affected (lineage)? |

The reviewer's most valuable artifact is the data diff from CI (see [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md)): it turns "does this SQL look right" into "is this change in the numbers intended".

### Technical debt in data platforms

Data platform debt has recognizable forms:

- **Dead and unused assets:** tables, models and dashboards nobody queries, still built and paid for every day.
- **Duplicated logic:** the same metric defined in several models with slightly different filters, producing conflicting numbers; the cure is a [semantic layer](../11-Analytics-Engineering/06-Semantic-Layer-and-Metrics.md).
- **Untested and undocumented models**, especially ones that look like leaves but feed spreadsheets and reverse ETL.
- **Hard-coded values:** dates, ids and exchange rates inlined in SQL.
- **Orphaned jobs and one-off scripts** that became production without an owner.
- **Schema drift** between sources, contracts and models.

Debt is managed like any backlog: measure it, rank it by cost and risk, and pay it down continuously.
Metadata makes measurement cheap: the dbt manifest knows which models have tests, descriptions and children; warehouse query history knows which tables are read and by whom; the catalog knows owners.
Removing an asset needs a deprecation process (announce, mark deprecated in the catalog, watch access logs, then drop), because undeclared consumers are the norm; [Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) make the consumers declared.

## Worked examples

### Example 1: linting and fixing SQL with sqlfluff

A model as it often arrives in review:

```sql
select o.customer_id, C.country, SUM(o.amount) as revenue, count(*)
from orders o, customers C
where o.customer_id = C.customer_id and o.status != 'cancelled'
group by 1,2
```

The project's `.sqlfluff` sets the dialect and three team conventions:

```ini
[sqlfluff]
dialect = duckdb
max_line_length = 100

[sqlfluff:rules:capitalisation.keywords]
capitalisation_policy = lower

[sqlfluff:rules:capitalisation.functions]
extended_capitalisation_policy = lower

[sqlfluff:rules:ambiguous.column_references]
group_by_and_order_by_style = explicit
```

`sqlfluff lint bad_model.sql` (sqlfluff 4.6.0):

```text
== [bad_model.sql] FAIL
L:   1 | P:   1 | LT09 | Select targets should be on a new line unless there is
                       | only one select target. [layout.select_targets]
L:   1 | P:  23 | CP02 | Unquoted identifiers must be consistently lower case.
                       | [capitalisation.identifiers]
L:   1 | P:  34 | CP03 | Function names must be lower case.
                       | [capitalisation.functions]
L:   1 | P:  60 | AL03 | Column expression without alias. Use explicit `AS`
                       | clause. [aliasing.expression]
L:   2 | P:  13 | AL01 | Implicit/explicit aliasing of table. [aliasing.table]
L:   2 | P:  26 | AL01 | Implicit/explicit aliasing of table. [aliasing.table]
L:   2 | P:  26 | CP02 | Unquoted identifiers must be consistently lower case.
                       | [capitalisation.identifiers]
L:   3 | P:  23 | CP02 | Unquoted identifiers must be consistently lower case.
                       | [capitalisation.identifiers]
L:   4 | P:   1 | AM06 | Inconsistent column references in 'GROUP BY/ORDER BY'
                       | clauses. [ambiguous.column_references]
L:   4 | P:  12 | LT01 | Expected single whitespace between comma ',' and numeric
                       | literal. [layout.spacing]
All Finished!
```

`sqlfluff fix` reported `10 fixable linting violations found` and `[2 unfixable linting violations found]`.
Its fixable count is 10, not 8, because inserting `AS` for `AL01` first produced 2 upper-case keyword (`CP01`) violations, which it then fixed as well.
The rewritten file:

```sql
select
    o.customer_id,
    c.country,
    sum(o.amount) as revenue,
    count(*)
from orders as o, customers as c
where o.customer_id = c.customer_id and o.status != 'cancelled'
group by 1, 2
```

The two remaining violations, `AL03` (unnamed `count(*)`) and `AM06` (positional `group by`), need a human choice of name and columns.
The comma join was not flagged by any enabled rule; replacing it with an explicit `inner join` is a review comment, which is why linters complement review rather than replace it.
The hand-finished version passes with exit code 0:

```sql
select
    o.customer_id,
    c.country,
    sum(o.amount) as revenue,
    count(*) as order_count
from orders as o
inner join customers as c
    on o.customer_id = c.customer_id
where o.status != 'cancelled'
group by o.customer_id, c.country
```

### Example 2: what a linter finds in pipeline Python

```python
import os, json
from datetime import datetime
import duckdb

def run(date=None, config={}):
    con = duckdb.connect("/data/prod.duckdb")
    date = date or datetime.now().strftime("%Y-%m-%d")
    try:
        rows = con.execute(f"select * from orders where ds = '{date}'").fetchall()
    except:
        rows = []
    total = 0
    for r in rows:
        total = total + r[3]
    print("total", total)
    return total
```

`ruff check bad_job.py --output-format concise` (ruff 0.17.6, rule families `E F B S BLE DTZ UP I`):

```text
bad_job.py:1:1: E401 [*] Multiple imports on one line
bad_job.py:1:1: I001 [*] Import block is un-sorted or un-formatted
bad_job.py:1:8: F401 [*] `os` imported but unused
bad_job.py:1:12: F401 [*] `json` imported but unused
bad_job.py:5:27: B006 Do not use mutable data structures for argument defaults
bad_job.py:7:20: DTZ005 `datetime.datetime.now()` called without a `tz` argument
bad_job.py:9:28: S608 Possible SQL injection vector through string-based query construction
bad_job.py:10:5: E722 Do not use bare `except`
Found 8 errors.
[*] 4 fixable with `--fix` (1 unsafe fix available with `--fix --unsafe-fixes`).
```

The four auto-fixable findings are cosmetic; the other four are data bugs.
`E722` is the silent-failure trap: any error, including a missing table or a network blip, turns into an empty result and a total of 0 that the job reports as success.
`DTZ005` and the `date or datetime.now()` default make the job depend on the machine's clock and time zone, so a backfill or a retry after midnight processes the wrong day.
`S608` flags string-built SQL; with a parameter (`where ds = ?`) the value can never change the query's structure.
What no linter reports is the design problem: the connection path is hard-coded and the function mixes I/O, logic and output, which Example 3 fixes.

### Example 3: the same job with a pure core and injected adapters

```python
# src/pipeline/job.py
@dataclass(frozen=True)
class Order:
    order_id: int
    status: str
    amount: Decimal

class OrderSource(Protocol):
    def orders_for(self, ds: date) -> Iterable[Order]: ...

class RevenueSink(Protocol):
    def write(self, ds: date, revenue: Decimal) -> None: ...

def daily_revenue(orders: Iterable[Order]) -> Decimal:
    """Pure: no I/O, no clock, no globals."""
    return sum((o.amount for o in orders if o.status != "cancelled"), Decimal("0"))

def run(ds: date, source: OrderSource, sink: RevenueSink) -> Decimal:
    """The logical date and the dependencies are parameters; the orchestrator supplies them."""
    revenue = daily_revenue(source.orders_for(ds))
    sink.write(ds, revenue)
    return revenue
```

```python
# src/pipeline/duckdb_io.py: the only module that knows about DuckDB
class DuckDBOrderSource:
    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con

    def orders_for(self, ds: date) -> Iterator[Order]:
        rows = self._con.execute(
            "select order_id, status, amount from orders where ds = ? order by order_id", [ds]
        ).fetchall()
        for order_id, status, amount in rows:
            yield Order(order_id, status, Decimal(amount))

class DuckDBRevenueSink:
    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con

    def write(self, ds: date, revenue: Decimal) -> None:
        self._con.execute("delete from daily_revenue where ds = ?", [ds])
        self._con.execute("insert into daily_revenue values (?, ?)", [ds, revenue])
```

Two tests, one with fakes and one with the real adapters on an in-memory DuckDB:

```python
def test_run_with_fakes_needs_no_database():
    source = FakeSource(
        [Order(1, "paid", Decimal("10.00")), Order(2, "cancelled", Decimal("99.00"))]
    )
    sink = FakeSink()
    assert run(date(2026, 3, 1), source, sink) == Decimal("10.00")
    assert source.requested == [date(2026, 3, 1)]
    assert sink.written == {date(2026, 3, 1): Decimal("10.00")}

def test_run_with_real_adapters_is_idempotent():
    con = duckdb.connect(":memory:")
    ...  # create orders and daily_revenue, insert two paid orders for 2026-03-01
    for _ in range(2):
        run(date(2026, 3, 1), DuckDBOrderSource(con), DuckDBRevenueSink(con))
    rows = con.execute("select * from daily_revenue").fetchall()
    assert rows == [(date(2026, 3, 1), Decimal("15.50"))]
```

```text
$ ruff check src tests
All checks passed!
$ pytest -q
..                                                                       [100%]
2 passed in 2.71s
```

The fakes are plain classes that satisfy the protocols structurally, so no mocking library and no patching of module internals is needed.
The logical date flows from the caller to the source query and the sink's partition, so there is no clock anywhere in the job.
Errors now propagate: a missing table raises instead of becoming revenue 0, and the orchestrator marks the task failed.
The ruff configuration ignores `S101` (use of `assert`) only under `tests/`, because pytest relies on bare asserts; per-path rule exceptions keep the strict rules everywhere else.

### Example 4: a debt inventory from the dbt manifest

```python
manifest = json.load(open(sys.argv[1]))
nodes, child_map = manifest["nodes"], manifest["child_map"]
exposed = {dep for e in manifest.get("exposures", {}).values() for dep in e["depends_on"]["nodes"]}

for uid, node in sorted(nodes.items()):
    if node["resource_type"] != "model":
        continue
    children = child_map.get(uid, [])
    tests = [c for c in children if c.startswith("test.")]
    models = [c for c in children if c.startswith("model.")]
    documented = bool(node.get("description"))
    flags = []
    if not tests:
        flags.append("untested")
    if not documented:
        flags.append("undocumented")
    if not models and uid not in exposed:
        flags.append("leaf_without_exposure")
    ...
```

Run on the five-model project from [CI/CD for Data Pipelines](02-CI-CD-for-Data-Pipelines.md) (manifest written by dbt Core 1.12.8):

```text
model                tests model_children documented  flags
dim_country              0              0      False  untested, undocumented, leaf_without_exposure
fct_revenue              2              1      False  undocumented
rpt_revenue_share        0              0      False  untested, undocumented, leaf_without_exposure
stg_customers            0              1      False  untested, undocumented
stg_orders               0              1      False  untested, undocumented
```

Every model lacks a description, four of five lack tests, and two are leaves with no declared exposure.
A leaf without an exposure is not automatically dead: it may feed a dashboard or spreadsheet nobody declared, which is exactly the undeclared-consumer debt.
Join this inventory to warehouse query history (reads per table in the last 90 days) before deprecating anything, and turn the remaining flags into a tracked backlog with owners rather than a one-time cleanup.

## Pitfalls

- Leaving a notebook or one-off script in production without restructuring it into testable modules.
- Mixing I/O, business logic and orchestration in one function, so nothing can be tested without production.
- Building an in-house metadata-driven framework before the use cases justify it.
- Bare or blind `except` clauses that turn failures into empty successful runs.
- String-formatted SQL with runtime values.
- Reading the wall clock inside pipeline logic.
- Enforcing style by review comments instead of linters and formatters in pre-commit and CI.
- Reviewing data code without a data diff or a grain and join-cardinality check.
- Treating "no children in the DAG" as "unused" without checking query history for undeclared consumers.
- Paying down debt in occasional cleanup sprints instead of tracking it continuously.

## Interview questions

> [!question]- ops-sweng-pure-core | Why structure a pipeline as a pure core with I/O adapters?
> The core becomes unit-testable without infrastructure, backfills become loops over dates, and switching engines means rewriting adapters only.
> I/O failures also surface at the edges instead of being hidden inside logic.

> [!question]- ops-sweng-protocols | How do Python Protocols help with dependency injection in pipelines?
> A Protocol states the methods the core needs, and any class with those methods satisfies it structurally.
> Tests pass simple fakes and production passes real adapters, with no mocking or inheritance.

> [!question]- ops-sweng-bare-except | Why is a bare except returning an empty list so harmful in a pipeline?
> Any failure becomes a successful run that writes nothing or zero.
> The error is hidden until freshness or a consumer notices, long after the cause.

> [!question]- ops-sweng-sql-style | Name SQL style rules that prevent real bugs rather than just looking nicer.
> Explicit joins instead of comma joins, explicit `group by` columns instead of positions, named derived columns, and no `select *` in published models.
> Each prevents a silent semantic change when code or upstream schemas change.

> [!question]- ops-sweng-linter-vs-review | What should linters catch and what should reviewers focus on in data code?
> Linters catch style and mechanical defects such as unused imports, naive datetimes and string-built SQL.
> Reviewers focus on grain, join cardinality, NULLs, time zones, idempotency, backfill safety, cost, privacy and the data diff.

> [!question]- ops-sweng-framework | When is an in-house metadata-driven pipeline framework a mistake?
> When it is built before several real use cases show the right abstraction.
> It moves logic into untyped, untested configuration that is harder to debug than duplicated explicit code.

> [!question]- ops-sweng-debt-inventory | How do you measure technical debt in a dbt-based platform?
> Read the manifest for models without tests, descriptions or consumers, and join with warehouse query history for actual usage.
> Track the results as an owned backlog and deprecate through a process, since undeclared consumers are common.

> [!question]- ops-sweng-duplicate-metrics | Why is duplicated metric logic a serious form of data debt?
> Slightly different definitions in different models produce conflicting numbers, which destroys trust in all of them.
> Define metrics once in a semantic layer and point consumers at it.

## Further reading

- SQLFluff documentation, [Rules reference](https://docs.sqlfluff.com/en/stable/reference/rules.html).
- Ruff documentation, [Rules](https://docs.astral.sh/ruff/rules/).
- Python typing specification, [Protocols](https://typing.python.org/en/latest/spec/protocol.html).
- dbt documentation, [Manifest JSON file](https://docs.getdbt.com/reference/artifacts/manifest-json).
- John Ousterhout, *A Philosophy of Software Design* (2nd ed., 2021), ch. 4 and ch. 5 - deep modules and information hiding.
- Martin Fowler, *Refactoring* (2nd ed., 2018), ch. 3 - code smells.
- D. Sculley et al., "Hidden Technical Debt in Machine Learning Systems", NeurIPS 2015.
- [Git and Collaboration for Data Teams](../01-Foundations/05-Git-and-Collaboration-for-Data-Teams.md) and [Python for Data Engineering](../01-Foundations/06-Python-for-Data-Engineering.md).

## Related in the library

- [Code Review and Readability Systems at Scale](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/09-Engineering-Systems-at-Scale/Code-Review-and-Readability-Systems-at-Scale.md) - review process and readability programs.
- [Python Advanced and OOP Design Patterns](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/06-Interview-Prep/04-Market-Risk-Quartz-Python/03-Python-Advanced-and-OOP-Design-Patterns.md) - dependency injection and OOP patterns in Python.
- [Ultimate Python Design Patterns](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/Ultimate-Python-Design-Patterns.md) - the pattern catalogue.
- [SOLID Principles Staff Deep Dive](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/01-LLD/00-Foundations/SOLID-Principles-Staff-Deep-Dive.md) - design principles behind modular code.
- [Coding Best Practices](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/02-Programming-Languages/Python/CodingBestPractices/coding_best_practices.md) - general Python coding practice.
