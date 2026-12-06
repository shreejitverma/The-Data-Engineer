---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: [schema-evolution-and-compatibility, data-testing-strategies]
est_hours: 2
aliases: [Data contract, ODCS, Open Data Contract Standard, Producer-consumer agreement]
sources: [Bitol - Open Data Contract Standard v3.2.0 https://github.com/bitol-io/open-data-contract-standard, ODCS reader site https://bitol-io.github.io/open-data-contract-standard/latest/, dbt documentation - Model contracts https://docs.getdbt.com/docs/mesh/govern/model-contracts, Soda v4 Contract Language reference https://docs.soda.io/soda-v4/reference/contract-language-reference, Chad Sanderson and Mark Freeman and B.E. Schmidt - Data Contracts - Developing Production-Grade Pipelines at Scale (O'Reilly 2025), Examples executed with Python 3 and duckdb 2.0.1 and PyYAML]
---

# Data Contracts

## TL;DR

- A data contract is a versioned, machine-readable agreement between a data producer and its consumers covering schema, semantics, quality rules, service levels and ownership.
- It exists because the team that changes a source system rarely pays for the breakage downstream; a contract moves the check, and the cost, to the producer's side of the boundary.
- Enforce it twice: statically in the producer's CI (diff the new contract and schema against the published one and fail on breaking changes) and at runtime at ingestion (validate every batch or event and quarantine violations).
- Breaking changes from the consumer's view include removing or retyping a column, making a required field nullable, adding enum values that exhaustive consumers do not handle, and loosening an SLA; they need a new major version and a migration window, not a silent deploy.
- Rollout is organizational: start with the few sources whose breakage hurts most, put the contract in the producer's repository, and move from observe to warn to enforce.

## Learning objectives

- Define a data contract and its parts: schema, semantics, quality rules, SLAs and ownership.
- Enforce contracts in CI and at runtime, and say what each layer catches.
- Version contracts and manage breaking changes with migration windows.
- Plan a contract rollout across producer teams.

## Core concepts

### The problem contracts solve

Most analytical data is a by-product of operational systems.
A checkout team renames `customer_id` to `buyer_id` in its database, CDC replicates the change, and the next morning a revenue model, three dashboards and a churn feature are broken.
The checkout team did nothing wrong by its own standards: the column was internal, its service tests passed, and nobody told it the table had consumers.
The data team absorbs the cost, and it does so after the fact, in production.

The root cause is an implicit interface.
Consumers depend on a schema and on meanings that the producer never promised and does not know about.
A data contract makes the interface explicit, puts it under version control on the producer's side, and gives both sides a check that fails before the breakage reaches production.

API engineering solved the same problem for request-response services with OpenAPI, consumer-driven contract tests and breaking-change gates in CI; that material lives in The-Distinguished-Engineer and is linked below.
Data contracts add what APIs rarely specify: the meaning and quality of the data at rest, service levels such as freshness, and the fact that consumers read history, not just the next response.

### What a contract contains

| Part | Examples | Why it matters |
| :--- | :--- | :--- |
| Schema | column names, types, nullability, primary key, partitioning | the structural interface that queries and parsers bind to |
| Semantics | grain ("one row per order line"), units and currency, time zone, enum meanings, how deletes and corrections appear | most real breakages are semantic, such as amounts switching from cents to dollars |
| Quality rules | uniqueness of the key, ranges, allowed values, referential rules, row-count expectations | turns semantics into checks both sides can run |
| Service levels | freshness (data no older than 60 minutes), delivery time (by 06:00 UTC), availability, retention, support hours | lets consumers design around a promise instead of observed behavior |
| Ownership and support | owning team, contacts, escalation channel, deprecation policy | someone must be paged and someone must approve changes |
| Governance | data classification, PII columns, allowed uses, access roles | links the contract to [access control](../14-Governance-and-Security/03-Access-Control-and-Row-and-Column-Security.md) and privacy obligations |

The Open Data Contract Standard (ODCS), maintained by the Bitol project under the LF AI and Data Foundation and at version v3.2.0 since September 2026, is the main vendor-neutral format.
Its sections include fundamentals (id, version, status, domain), schema with per-property metadata, data quality rules, team and roles, support channels, servers, and `slaProperties` such as `latency`, `frequency`, `retention` and `timeOfAvailability`.
Tools such as Soda v4 use their own contract YAML; dbt model contracts cover the schema part for dbt models.
The format matters less than the discipline: one file per interface, owned by the producer, versioned and checked.

### Where the contract sits

A contract belongs on an interface the producer intends to support, not on its internal tables.
Putting a contract on raw CDC of an operational database freezes the producer's internal schema, which is exactly what application teams will resist.
The usual remedies:

- **Outbox or published events.**
  The service writes domain events in a contracted shape alongside its internal tables, and only the events are consumed; see [Change Data Capture](../07-Ingestion-and-Integration/03-Change-Data-Capture.md).
- **A producer-owned view or data product.**
  The producer maintains a stable view over its internals, and the contract binds the view; this is the "data product" of [Data Mesh](../06-Data-Architecture/07-Data-Mesh.md).
- **Stream schemas.**
  For Kafka topics the schema registry enforces structural compatibility per subject; see [Schema Registry and Stream Serialization](../09-Stream-Processing/07-Schema-Registry-and-Stream-Serialization.md).
  The contract adds semantics, quality and SLAs on top of what the registry checks.

### Enforcement: CI and runtime

```mermaid
flowchart LR
    subgraph Producer[Producer repository]
        C[Contract YAML v1.3.0] --> CI{CI: diff against published v1.2.0}
        CODE[Service code and migrations] --> CI
        CI -- breaking without major bump --> F[Fail the pull request]
        CI -- compatible --> D[Deploy and publish contract]
    end
    D --> E[Events or tables]
    E --> R{Runtime validation at ingestion}
    R -- valid --> W[Warehouse and consumers]
    R -- invalid --> Q[Quarantine or dead letter, alert producer]
```

- **Static checks in CI** compare the proposed contract (and, ideally, the schema the code actually emits) with the published version and classify each change.
  They catch removed columns, type changes and semantic edits before deploy, at the moment the producer's engineer is still looking at the change.
  They cannot catch data that violates an unchanged contract, such as a bug that emits negative amounts.
- **Runtime checks** validate every batch or event against the contract where data crosses the boundary.
  They catch value-level violations and undeclared schema drift from systems that bypassed CI, and route violations to quarantine or a dead-letter queue with the producer as the alert owner.
  Their cost is latency and compute on the hot path, so they focus on the rules that matter most.
- dbt model contracts are a build-time variant for dbt-produced tables: with `contract: enforced: true`, dbt runs a preflight check that the model's query returns exactly the declared column names and types, and fails the build otherwise; on comparison with a previous state, removing a column, changing its type or modifying its constraints raises a contract error.

The rules engine itself is a validation framework from [Validation Frameworks](03-Validation-Frameworks.md); the contract is the source the rules are generated from.

### Versioning and breaking changes

Contracts use semantic versioning: major for breaking changes, minor for compatible additions, patch for clarifications.
What breaks depends on whose view you take; for a contract, the reader is the consumer.

| Change | Consumer impact | Classification |
| :--- | :--- | :--- |
| Add an optional column | none for name-based readers | compatible (minor) |
| Remove or rename a column | queries fail | breaking (major) |
| Change a type (BIGINT to VARCHAR) | casts, joins and comparisons fail or change meaning | breaking |
| Required to nullable | consumers now see NULLs they never handled | breaking |
| Nullable to required | a stronger guarantee | compatible |
| Add an enum value | exhaustive `CASE` or mapping tables silently miss it | breaking for exhaustive consumers |
| Change a unit, grain or time zone | numbers change meaning with no schema change | breaking, and the hardest to detect |
| Loosen an SLA (60 to 180 minutes freshness) | downstream deadlines are missed | breaking |

The structural compatibility rules (backward, forward and full, and the Avro and Protobuf specifics) are owned by [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md).

A breaking change ships as a migration, not a deploy:

1. Publish v2 alongside v1, for example as a new topic, table or view version.
2. Notify every registered consumer of v1; lineage from [Data Lineage and OpenLineage](06-Data-Lineage-and-OpenLineage.md) tells you who they are.
3. Run both for an agreed deprecation window, during which the producer keeps v1 correct.
4. Remove v1 only when its consumers have moved or the window has expired.

This is the expand-and-contract pattern from database migrations applied across team boundaries, and its cost is that the producer runs two interfaces for a while.

### Rolling contracts out across producer teams

Contracts fail more often for organizational than technical reasons, because they ask producers to take on work for someone else's benefit.
A rollout that tends to work:

- **Start where it hurts.**
  Pick the three to five sources whose breakage caused the most recent incidents; a contract there pays for itself visibly.
- **Contract as code in the producer's repository.**
  The producer reviews and merges changes, and the CI check runs in their pipeline, not the data team's.
- **Platform provides the tooling.**
  A shared CI action, a validation library and a contract template make adopting one cost an afternoon, not a project.
- **Observe, warn, enforce.**
  Run runtime validation in shadow mode first to measure the violation rate, then alert the producer, then block or quarantine; jumping straight to blocking on a source with a 5 percent violation rate halts the pipeline on day one.
- **Make the consumer visible.**
  A registry of consumers per contract turns "some data team" into named dashboards and models with owners, which changes the producer's risk calculation.
- **Measure.**
  Track contract coverage of critical sources, breaking changes caught in CI, and incidents caused by upstream changes per quarter.

## Worked examples

### Example 1: a breaking-change detector for CI

Two versions of a minimal contract (this toy format keeps only what the example needs; ODCS is the production-grade equivalent):

```yaml
# orders.v1.yaml
name: orders
version: 1.2.0
owner: checkout-team
columns:
  order_id:    {type: BIGINT,        required: true, unique: true}
  customer_id: {type: BIGINT,        required: true}
  amount:      {type: "DECIMAL(12,2)", required: true, min: 0}
  currency:    {type: VARCHAR,       required: true, enum: [USD, GBP, EUR]}
  status:      {type: VARCHAR,       required: true, enum: [pending, paid, refunded]}
  coupon_code: {type: VARCHAR,       required: false}
sla:
  freshness_minutes: 60
  delivered_by_utc: "06:00"
```

The proposed v1.3.0 removes `coupon_code`, adds an optional `channel`, retypes `customer_id` to `VARCHAR`, makes `currency` optional and adds `JPY`, and loosens freshness to 180 minutes.
The checker classifies each change from the consumer's side and fails when breaking changes arrive without a major version bump:

```python
import sys
import yaml


def load(path):
    with open(path) as f:
        return yaml.safe_load(f)


def diff(old, new):
    changes = []  # (severity, column, message)
    oc, nc = old["columns"], new["columns"]
    for col in sorted(oc.keys() - nc.keys()):
        changes.append(("BREAKING", col, "column removed"))
    for col in sorted(nc.keys() - oc.keys()):
        changes.append(("compatible", col, "column added"))
    for col in sorted(oc.keys() & nc.keys()):
        o, n = oc[col], nc[col]
        if o["type"] != n["type"]:
            changes.append(("BREAKING", col, f"type {o['type']} -> {n['type']}"))
        if o.get("required") and not n.get("required"):
            changes.append(("BREAKING", col, "required -> nullable: consumers may now see NULL"))
        if not o.get("required") and n.get("required"):
            changes.append(("compatible", col, "nullable -> required: a stronger guarantee"))
        added = sorted(set(n.get("enum", [])) - set(o.get("enum", [])))
        removed = sorted(set(o.get("enum", [])) - set(n.get("enum", [])))
        if added:
            changes.append(("BREAKING", col, f"enum values added {added}: exhaustive consumers break"))
        if removed:
            changes.append(("compatible", col, f"enum values removed {removed}"))
    if new["sla"]["freshness_minutes"] > old["sla"]["freshness_minutes"]:
        changes.append(("BREAKING", "<sla>", f"freshness loosened {old['sla']['freshness_minutes']} -> "
                        f"{new['sla']['freshness_minutes']} min"))
    return changes


old, new = load(sys.argv[1]), load(sys.argv[2])
changes = diff(old, new)
for sev, col, msg in changes:
    print(f"{sev:10s} {col:12s} {msg}")
breaking = sum(1 for s, _, _ in changes if s == "BREAKING")
old_major, new_major = int(old["version"].split(".")[0]), int(new["version"].split(".")[0])
print(f"{breaking} breaking change(s); version {old['version']} -> {new['version']}")
if breaking and new_major == old_major:
    print("FAIL: breaking changes require a new major version and a migration window")
    sys.exit(1)
```

`uv run --with pyyaml python contract_diff.py orders.v1.yaml orders.v2.yaml` prints, with exit code 1:

```text
BREAKING   coupon_code  column removed
compatible channel      column added
BREAKING   currency     required -> nullable: consumers may now see NULL
BREAKING   currency     enum values added ['JPY']: exhaustive consumers break
BREAKING   customer_id  type BIGINT -> VARCHAR
BREAKING   <sla>        freshness loosened 60 -> 180 min
5 breaking change(s); version 1.2.0 -> 1.3.0
FAIL: breaking changes require a new major version and a migration window
```

The producer now has three honest options: revert the breaking parts, ship them as v2.0.0 alongside v1, or negotiate with the named consumers.
The checker cannot see semantic changes such as `amount` switching from dollars to cents; those need a human review rule ("any change to a column description requires consumer sign-off") or a runtime distribution check.

### Example 2: runtime enforcement at ingestion

The same contract compiles into SQL predicates that select violating rows from an incoming batch in DuckDB (duckdb 2.0.1):

```python
import sys
import duckdb
import yaml

contract = yaml.safe_load(open(sys.argv[1]))
con = duckdb.connect()
con.execute("""
CREATE TABLE batch AS SELECT * FROM (VALUES
  (1, 10, 25.00, 'USD', 'paid',     NULL),
  (2, 11, 40.00, 'GBP', 'pending',  'SPRING'),
  (3, 12, -5.00, 'EUR', 'refunded', NULL),
  (4, 13, 12.00, 'JPY', 'paid',     NULL),
  (4, 13, 12.00, 'JPY', 'paid',     NULL),
  (5, NULL, 9.00, 'USD', 'shipped', NULL)
) t(order_id, customer_id, amount, currency, status, coupon_code)
""")

# 1. schema: every contracted column present, no undeclared columns (type comparison omitted for brevity)
actual = dict(con.execute("SELECT column_name, data_type FROM information_schema.columns "
                          "WHERE table_name = 'batch'").fetchall())
expected = contract["columns"]
schema_errors = sorted(set(expected) ^ set(actual))
print("schema: missing or undeclared columns:", schema_errors or "none")

# 2. semantics: compile each column rule to a predicate that selects violating rows
rules = []
for col, spec in expected.items():
    if spec.get("required"):
        rules.append((f"{col} required", f"{col} IS NULL"))
    if spec.get("unique"):
        rules.append((f"{col} unique",
                      f"{col} IN (SELECT {col} FROM batch GROUP BY {col} HAVING COUNT(*) > 1)"))
    if "min" in spec:
        rules.append((f"{col} >= {spec['min']}", f"{col} < {spec['min']}"))
    if "enum" in spec:
        values = ", ".join(f"'{v}'" for v in spec["enum"])
        rules.append((f"{col} in enum", f"{col} NOT IN ({values})"))

for name, predicate in rules:
    n, ids = con.execute(f"SELECT COUNT(*), list(DISTINCT order_id ORDER BY order_id) "
                         f"FROM batch WHERE {predicate}").fetchone()
    print(f"{'FAIL' if n else 'ok  '} {name:22s} violations={n} order_ids={ids if n else []}")
```

Output against `orders.v1.yaml` (identical on two runs):

```text
schema: missing or undeclared columns: none
ok   order_id required      violations=0 order_ids=[]
FAIL order_id unique        violations=2 order_ids=[4]
FAIL customer_id required   violations=1 order_ids=[5]
ok   amount required        violations=0 order_ids=[]
FAIL amount >= 0            violations=1 order_ids=[3]
ok   currency required      violations=0 order_ids=[]
FAIL currency in enum       violations=2 order_ids=[4]
ok   status required        violations=0 order_ids=[]
FAIL status in enum         violations=1 order_ids=[5]
```

Order 4 shows the producer already emitting `JPY` without a contract change, the exact drift the CI check in Example 1 would have flagged had the producer updated its contract.
Order 3 is a refund with a negative amount, which violates `min: 0`; either the producer has a bug or the contract misstates the semantics (refunds as negative amounts), and resolving that is a conversation between owner and consumers, not a threshold tweak.
Order 5 has a `shipped` status the contract never listed and no customer, so it goes to quarantine with the producer as the alert owner.

### Example 3: the same ideas in ODCS and dbt (illustrative)

An ODCS v3.2.0 fragment for the same interface, using fields from the standard's published example; it was not validated against the ODCS JSON schema here:

```yaml
apiVersion: v3.2.0
kind: DataContract
id: 3f1c2a7e-0d55-4c3e-9d0b-2b1f6a9e8c11
version: 1.2.0
status: active
domain: checkout
schema:
  - name: orders
    physicalType: table
    properties:
      - name: order_id
        logicalType: integer
        required: true
        primaryKey: true
      - name: currency
        logicalType: string
        required: true
    quality:
      - metric: rowCount
        mustBeGreaterThan: 0
        dimension: completeness
        severity: error
slaProperties:
  - property: latency
    value: 1
    unit: d
team:
  name: checkout-team
```

A dbt model contract that fails the build if the model's columns or types drift from the declaration (dbt documentation, model contracts):

```yaml
models:
  - name: fct_orders
    config:
      contract:
        enforced: true
    columns:
      - name: order_id
        data_type: bigint
        constraints:
          - type: not_null
      - name: currency
        data_type: varchar
```

### Example 4: planning a rollout

A company has 40 operational sources and 12 data incidents last quarter, 9 caused by upstream schema or semantic changes from four services.
A reasoned plan:

- Quarter 1: contracts for the four services' published interfaces, CI breaking-change checks in their repositories, runtime validation in shadow mode measuring violation rates.
- Quarter 2: warn-level alerts routed to producer on-call; consumer registry populated from lineage so each contract lists its dependents.
- Quarter 3: enforce (quarantine plus alert) on the rules with violation rates under 0.1 percent; extend to the next five sources by incident count.
- Success measure: upstream-caused incidents per quarter, which should fall from 9 toward 0 for contracted sources.

## Pitfalls

- Treating the schema as the whole contract and missing semantic changes such as units, grain or time zone.
- Putting contracts on raw internal tables, which freezes the producer's schema and guarantees resistance.
- Writing the contract in the data team's repository, so producers never see the check fail.
- Enforcing only at runtime, which catches the breakage after deploy, or only in CI, which misses value-level violations.
- Jumping to blocking enforcement before measuring the current violation rate.
- Versioning without a consumer registry, so nobody knows whom a v2 migration affects.
- Treating added enum values as harmless when consumers map them exhaustively.
- Contracts with no owner or support channel, which become stale documentation.

## Interview questions

> [!question]- dq-contracts-definition | What is a data contract, and what does it contain beyond a schema?
> A versioned, machine-readable agreement between a data producer and its consumers.
> Beyond the schema it states semantics such as grain and units, quality rules, service levels such as freshness, ownership and support, and governance metadata such as PII classification.
> Most real breakages are semantic, so a schema-only contract misses them.

> [!question]- dq-contracts-why | Why do data contracts move cost to the producer, and why is that the right place?
> The producer is the only party that can prevent a breaking change cheaply, at the moment it is made.
> Without a contract the consumers discover it in production and pay for diagnosis and repair.
> A CI check in the producer's repository makes the breakage visible before deploy.

> [!question]- dq-contracts-ci-vs-runtime | What does CI enforcement catch that runtime enforcement does not, and the reverse?
> CI catches declared interface changes such as removed or retyped columns before they deploy.
> Runtime catches value-level violations of an unchanged contract and drift from systems that bypassed CI.
> You need both.

> [!question]- dq-contracts-enum | Why can adding an enum value be a breaking change?
> Consumers that map values exhaustively, with a CASE or a lookup table, silently send the new value to a default or NULL.
> No query fails, so the error surfaces as wrong numbers.
> Treat it as breaking or require consumers to handle unknown values explicitly.

> [!question]- dq-contracts-nullable | Is changing a column from required to nullable breaking?
> Yes, for consumers.
> They were promised no NULLs and may compute aggregates, joins or filters that now behave differently.
> The reverse change, nullable to required, strengthens the guarantee and is compatible.

> [!question]- dq-contracts-breaking-process | How do you ship a breaking change to a contracted dataset?
> Publish a new major version alongside the old one, notify registered consumers, and keep both correct for an agreed deprecation window.
> Remove the old version only after consumers migrate or the window expires.
> It is expand-and-contract across team boundaries.

> [!question]- dq-contracts-where | Why should a contract bind an outbox or published view rather than raw CDC of internal tables?
> Contracting internal tables freezes the producer's implementation and makes every refactor a breaking change.
> A published interface lets the producer evolve internals freely while keeping the promise stable.
> That trade is what makes producers willing to sign up.

> [!question]- dq-contracts-rollout | How do you roll out contracts to producer teams who did not ask for them?
> Start with the few sources that caused the most incidents, provide tooling so adoption is cheap, and put the contract and its check in the producer's repository.
> Move from shadow validation to warnings to enforcement as violation rates fall.
> Show producers their named consumers and measure upstream-caused incidents.

> [!question]- dq-contracts-dbt | What does a dbt model contract enforce, and what does it not?
> With `contract: enforced: true`, dbt checks before building that the model returns exactly the declared column names and data types, and fails otherwise.
> Constraints are enforced only where the platform supports them at build time.
> It covers the schema of dbt-built models, not semantics, SLAs or producers outside dbt.

## Further reading

- Bitol, [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard) - the vendor-neutral contract format, v3.2.0 at the time of writing.
- dbt, [Model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts) - preflight checks and breaking-change detection for dbt models.
- Soda, [Contract Language reference (v4)](https://docs.soda.io/soda-v4/reference/contract-language-reference) - a contract format compiled to warehouse checks.
- Chad Sanderson, Mark Freeman and B.E. Schmidt, Data Contracts: Developing Production-Grade Pipelines at Scale (O'Reilly, 2025) - the organizational case and rollout patterns.
- [Schema Evolution and Compatibility](../05-Storage-and-File-Formats/14-Schema-Evolution-and-Compatibility.md) - backward, forward and full compatibility rules.
- [SLAs, SLOs and Data Incident Management](08-SLAs-SLOs-and-Data-Incident-Management.md) - turning the contract's service levels into measured objectives.

## Related in the library

- [The-Distinguished-Engineer: Consumer-Driven Contract Testing vs Bi-Directional Contract Verification](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/08-OpenAPI-JSON-Schema-and-Contracts/Consumer-Driven-Contract-Testing-vs-Bi-Directional-Contract-Verification.md) - contract testing for APIs, the model data contracts borrow from.
- [The-Distinguished-Engineer: Breaking-Change Detection and Semantic OpenAPI Diffing](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/08-OpenAPI-JSON-Schema-and-Contracts/Breaking-Change-Detection-and-Semantic-OpenAPI-Diffing.md) - CI gates that classify API changes as breaking.
- [The-Distinguished-Engineer: Compatibility Taxonomy (AIP-180)](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/07-Versioning-Evolution-and-API-Guidelines/Compatibility-Taxonomy-Wire-Source-and-Semantic-Compatibility-AIP-180.md) - wire, source and semantic compatibility for interfaces.
