---
type: concept
track: [pipelines, platform, streaming]
tier: core
status: solid
prereqs: [ingestion-patterns, python-for-data-engineering]
est_hours: 2
aliases: [API ingestion, REST extraction, SaaS extraction]
sources: [Reis and Housley - Fundamentals of Data Engineering ch. 7, Airbyte documentation - Airbyte Protocol https://docs.airbyte.com/platform/understanding-airbyte/airbyte-protocol, dlt documentation - Cursor-based incremental loading https://dlthub.com/docs/general-usage/incremental/cursor, Singer specification https://hub.meltano.com/singer/spec/, Examples executed with Python 3.12]
---

# API Extraction Pipelines

## TL;DR

- An API extractor is a long-running, resumable cursor over someone else's data: its correctness lives in the state it persists, not in the HTTP calls it makes.
- Land every raw response before parsing it, write it atomically, and only then advance the checkpoint, so a crash causes a re-read rather than a gap and any parsing bug can be fixed by replaying raw pages.
- Offset pagination over a changing collection skips and repeats records; prefer keyset or server cursors, sort by a stable composite key, and treat every extraction as at-least-once.
- APIs drift without notice: keep raw JSON, validate against an expected schema, quarantine what does not fit, and never let a new field fail the load.
- Rate limits are a budget: compute requests per run from record counts and page sizes before you schedule, and leave headroom for other consumers of the same quota.

## Learning objectives

- Design extractors that keep incremental state, checkpoint progress and resume after failure.
- Land raw API responses so that they can be replayed and reparsed.
- Handle schema drift, partial pages and inconsistent snapshots in source APIs.
- Budget extraction against API rate limits and quotas.

## Core concepts

### What this note owns and what it links

HTTP-level mechanics are general software engineering and live in The-Distinguished-Engineer: how keyset and offset pagination work on the server, retry with exponential backoff and jitter, `429` and `Retry-After` semantics, OAuth client-credentials flows and webhook verification.
Use those notes for the mechanics.
This note is about the data-engineering layer above them: what state an extractor keeps, how it lands data so it can be replayed, and how it stays correct when the source changes underneath it.

### The extractor as a state machine

```mermaid
stateDiagram-v2
    [*] --> LoadState
    LoadState --> FetchPage: cursor from last checkpoint
    FetchPage --> LandRaw: 2xx response
    FetchPage --> Backoff: 429 or 5xx
    Backoff --> FetchPage
    FetchPage --> Fail: 4xx other than 429, or budget exhausted
    LandRaw --> Checkpoint: raw page durably written
    Checkpoint --> FetchPage: more pages
    Checkpoint --> Done: last page
    Done --> [*]
    Fail --> [*]
```

Three pieces of state matter:

- **The cursor.**
  Whatever lets the next request continue where the last one stopped: an `updated_since` timestamp, a keyset pair such as `(updated_at, id)`, or an opaque server-issued token.
- **The run window.**
  For incremental extraction, the lower and upper bounds of the change window this run covers.
  Fix the upper bound at run start (for example "now minus 5 minutes") so the run has a defined end even if the source keeps changing.
- **The checkpoint.**
  The durable record of the last cursor whose page was safely landed.

The ordering rule is the same as for database loads in [Full and Incremental Loads](02-Full-and-Incremental-Loads.md): land the data, then advance the checkpoint.
Write both atomically (temporary name, then rename) so a crash never leaves a half-written page or a checkpoint that points past data that does not exist.
Frameworks encode exactly this contract: the Airbyte Protocol has sources emit `STATE` messages that the destination echoes back only after the records before them are committed, and Singer taps emit `STATE` messages that targets pass on once preceding records are processed.

### Pagination over a moving target

Offset pagination (`?offset=200&limit=100`) indexes into a result set that is recomputed on every request.
If a record earlier in the sort order is inserted, deleted or moves (because its `updated_at` changed and the API sorts by it), every later record shifts and the extractor either skips one or reads one twice.
Example 1 reproduces the skip.
Keyset pagination (`?after=(updated_at,id)`) asks for "records strictly after this key", which is stable under inserts and moves, provided the sort key is unique; a timestamp alone is not unique, so the tie-breaker id is mandatory.
Server-issued cursors are usually keyset underneath; read the API's documentation for whether the cursor is a stable snapshot or a live view.

Even with keyset pagination, a record updated during the run may be seen twice (old position, then new position) or, if it moves backwards past the cursor, not until the next run.
So design for at-least-once: deduplicate downstream on `(id, updated_at)` or keep the latest version per id, and let the next incremental window catch records that moved behind the cursor.

### Inconsistent snapshots

A REST API rarely gives you a transactionally consistent view across pages, let alone across endpoints.
An order and its line items fetched from two endpoints a minute apart can disagree.
Practical defenses:

- Extract related endpoints within the same bounded window and accept eventual consistency, documenting it for consumers.
- Prefer export or bulk APIs when the vendor offers them; they usually produce a point-in-time file per object.
- Reconcile counts against any totals the API exposes, and re-extract windows that disagree.
- For critical data, re-extract a trailing window (for example the last 3 days) on every run so late corrections arrive.

### Partial and malformed pages

Pages fail in quieter ways than HTTP errors: a `200` with an empty `data` array and a non-null `next` cursor, a truncated JSON body behind a proxy, a page with fewer items than `limit` in the middle of a result set, or an error object inside a `200`.
Validate each page before landing: parseable JSON, the expected envelope, item count consistent with the declared total if any, and a cursor that advanced.
A cursor that does not advance is the classic infinite loop; stop and alert rather than paging forever.

### Raw landing for replay

Land each response body as-is, with request metadata:

```text
raw/<vendor>/<endpoint>/ingest_date=2026-03-01/run_id=<run_id>/page-00042.json
{"request": {"url": "...", "params": {...}, "fetched_at": "..."}, "response": {"status": 200, "headers": {...}, "body": {...}}}
```

Raw pages are cheap compared with re-extraction, which may be rate-limited, slow or impossible (many APIs only expose recent history).
They let you fix parsing bugs, add a field you ignored, and prove what the vendor sent during a dispute.
Strip or encrypt secrets in headers before writing.

### Schema drift

SaaS APIs add fields, change types, nest objects and deprecate endpoints, often without versioning.
The robust split is:

- **Bronze:** raw JSON, never typed, never rejected for shape.
- **Silver:** typed columns extracted with explicit paths and casts; unknown fields kept in a JSON column; rows whose required fields fail to cast go to a quarantine table with the reason.
- **Contract checks:** a schema fingerprint per page (sorted key paths and types) compared with the previous run, so drift raises an alert the day it happens.

Libraries such as dlt automate parts of this with schema inference and schema contracts per table, and managed connectors do it for you, see [Managed ELT and Connector Frameworks](07-Managed-ELT-and-Connector-Frameworks.md).
[Data Contracts](../13-Data-Quality-and-Observability/04-Data-Contracts.md) covers negotiating stability with internal API owners.

### Budgeting against rate limits

Retry and backoff mechanics are owned by The-Distinguished-Engineer: honor `Retry-After`, back off exponentially with jitter, and never retry non-idempotent requests blindly.
Budgeting is the data-engineering question: will this extraction finish inside its schedule at all?

$$\text{requests} \approx \left\lceil \frac{\text{records}}{\text{page size}} \right\rceil \times \text{endpoints}, \qquad \text{duration} \approx \frac{\text{requests}}{\text{allowed requests per minute}}$$

Rate limits are usually per credential or per account, shared with every other integration using it, so plan against your share, not the headline limit.
Levers, in order of preference: larger page sizes, incremental windows instead of full pulls, bulk export endpoints, field selection to cut response size, fewer redundant endpoints, and parallelism only up to the limit.

## Worked examples

### Example 1: offset pagination skips a record; keyset with checkpoints does not

The script below (Python 3.12, standard library only) defines an in-memory API of 10 records sorted by `(updated_at, id)`.
In part 1 it pages with `offset` and `limit=3`, and after the first page a concurrent writer updates record 2 so it moves to the end of the sort order.

```python
DB = [{"id": i, "updated_at": f"2026-03-01T10:{i:02d}:00Z", "v": i} for i in range(1, 11)]

def api_offset(offset, limit):
    rows = sorted(DB, key=lambda r: (r["updated_at"], r["id"]))
    return rows[offset : offset + limit]

def api_keyset(after, limit):
    rows = sorted(DB, key=lambda r: (r["updated_at"], r["id"]))
    if after is not None:
        rows = [r for r in rows if (r["updated_at"], r["id"]) > after]
    return rows[:limit]

def touch(record_id, ts):
    for r in DB:
        if r["id"] == record_id:
            r["updated_at"] = ts

seen = []
for page_no, offset in enumerate(range(0, 10, 3)):
    page = api_offset(offset, 3)
    seen += [r["id"] for r in page]
    if page_no == 0:
        touch(2, "2026-03-01T10:59:00Z")
```

```text
offset paging saw ids: [1, 2, 3, 5, 6, 7, 8, 9, 10, 2] missing: [4]
```

Record 2 moved behind the current offset, every later record shifted left by one, and record 4 fell into the gap between pages.
Record 2 was also returned a second time on the last page, so offset paging both skips and duplicates under concurrent updates.

Part 2 extracts with keyset pagination, lands each page atomically, checkpoints after landing, and crashes after two pages.
While it is down, record 2 changes again.

```python
def run(run_id, crash_after_pages=None):
    state = json.loads(STATE.read_text()) if STATE.exists() else {"cursor": None}
    cursor = tuple(state["cursor"]) if state["cursor"] else None
    page_no = 0
    while True:
        page = api_keyset(cursor, 3)
        if not page:
            break
        name = f"{run_id}-p{page_no:03d}.json"
        tmp = LAND / (name + ".tmp")
        tmp.write_text(json.dumps({"request": {"after": cursor, "limit": 3}, "records": page}))
        tmp.rename(LAND / name)                      # 1. land the raw page atomically
        cursor = (page[-1]["updated_at"], page[-1]["id"])
        STATE.with_suffix(".tmp").write_text(json.dumps({"cursor": cursor}))
        STATE.with_suffix(".tmp").rename(STATE)      # 2. then advance the checkpoint
        page_no += 1
        if crash_after_pages is not None and page_no == crash_after_pages:
            raise Crash(f"{run_id} crashed after {page_no} pages")
```

```text
run1 crashed after 2 pages | checkpoint: ['2026-03-01T10:06:00Z', 6]
run2 finished, cursor=('2026-03-01T10:59:00Z', 2)
landed files: ['run1-p000.json', 'run1-p001.json', 'run2-p000.json', 'run2-p001.json']
landed ids in order: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 2]
distinct ids: 10 of 10
```

The resumed run started from the checkpoint, so nothing was re-read and nothing was missed.
Record 2 landed twice, once per version, which is correct at-least-once behavior; the silver layer keeps the latest version per id.

### Example 2: budgeting a backfill against a quota

A CRM exposes 1,200,000 contacts, pages of at most 100, and 100 requests per minute per account.
The marketing sync already uses about half that quota during business hours.
A full pull is $1{,}200{,}000 / 100 = 12{,}000$ requests, which at a 50 requests-per-minute share takes $12{,}000 / 50 = 240$ minutes.
A daily incremental pull of the roughly 1% of contacts that change is 120 requests, under 3 minutes.
So the backfill runs once, overnight, at the full 100 requests per minute (120 minutes), and the daily job runs incrementally; scheduling the full pull hourly is impossible inside the quota whatever the retry logic does.

### Example 3: a page that lies

An API returns `200` with `{"data": [], "next_cursor": "abc"}` and the next request with `abc` returns the same body.
A naive loop pages forever, burning quota.
The validation rule "the cursor must change, and an empty page must have a null next cursor" catches it on the second request; the extractor stops, lands the suspicious page for evidence and raises an alert instead of reporting success.

## Pitfalls

- Advancing the checkpoint before the page is durably landed, so a crash loses a page silently.
- Offset pagination over a collection sorted by a mutable field.
- Keyset pagination on a non-unique key such as a timestamp alone, which skips ties at page boundaries.
- No fixed upper bound on the run window, so a busy source keeps the run paging forever.
- Parsing and typing before landing, so a vendor schema change fails the job and nothing is kept for replay.
- Treating every `200` as success without validating the envelope, item counts and cursor progress.
- Retrying a request that creates or mutates something without an idempotency key.
- Scheduling extractions against the headline rate limit while other integrations share the same quota.
- Writing credentials or tokens from request headers into raw landing files.

## Interview questions

> [!question]- ingest-api-checkpoint-order | In what order should an API extractor land a page and advance its checkpoint?
> Land the page durably and atomically first, then advance the checkpoint atomically.
> A crash between them re-reads one page, which downstream deduplication absorbs, instead of skipping it forever.

> [!question]- ingest-api-offset-skip | Why does offset pagination skip records when the collection changes during extraction?
> Each request recomputes the sorted result set, so a record inserted, deleted or moved before the current offset shifts all later records.
> One falls between pages and is never returned.
> Keyset pagination on a unique composite key is stable under those changes.

> [!question]- ingest-api-raw-landing | Why land raw API responses before parsing them?
> Re-extraction may be rate-limited, slow or impossible once the API's history window passes.
> Raw pages let you fix parsing bugs, add ignored fields and prove what the vendor sent, all without calling the API again.

> [!question]- ingest-api-schema-drift | How do you keep a vendor adding or changing fields from breaking an API pipeline?
> Keep raw JSON untyped in bronze, extract typed columns explicitly in silver with unknown fields preserved in a JSON column, and quarantine rows that fail required casts.
> Compare a schema fingerprint per run so drift alerts the same day.

> [!question]- ingest-api-budget | An API allows 100 requests per minute, pages hold 100 records, and you share the quota equally with one other integration. How long does a 1.2 million record full pull take?
> 12,000 requests at a 50 per minute share, so 240 minutes.
> Budget before scheduling, and prefer incremental windows or bulk exports for repeated pulls.

> [!question]- ingest-api-run-window | Why fix the upper bound of an incremental extraction window at run start?
> It gives the run a defined end on a busy source and makes the next run's lower bound exact.
> Without it, records changing during the run keep extending it and windows can overlap or gap unpredictably.

> [!question]- ingest-api-cursor-stall | What should an extractor do when the next cursor does not change between pages?
> Stop, land the suspicious response as evidence and alert.
> Continuing loops forever, burns quota and still reports success.

> [!question]- ingest-api-at-least-once | Why treat API extraction as at-least-once even with keyset pagination?
> Records updated during a run can appear in two positions, and resumed runs may re-read a page.
> Deduplicate downstream on id and version, keeping the latest per id.

## Further reading

- Airbyte documentation, [Airbyte Protocol](https://docs.airbyte.com/platform/understanding-airbyte/airbyte-protocol) - how sources emit state and destinations confirm it.
- [Singer specification](https://hub.meltano.com/singer/spec/) - the SCHEMA, RECORD and STATE message contract many extractors still follow.
- dlt documentation, [Cursor-based incremental loading](https://dlthub.com/docs/general-usage/incremental/cursor) - inclusive cursors and boundary deduplication in a Python library.
- [Deduplication and Late Arriving Data](11-Deduplication-and-Late-Arriving-Data.md) - cleaning up the at-least-once output of extractors.

## Related in the library

- [The-Distinguished-Engineer: Keyset Seek Pagination](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/05-Pagination-Filtering-and-Query-Patterns/Keyset-Seek-Pagination-and-Composite-Tie-Breaker-Cursors.md) - composite tie-breaker cursors from the server's side.
- [The-Distinguished-Engineer: Offset Limit Pagination](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/05-Pagination-Filtering-and-Query-Patterns/Offset-Limit-Pagination-Mechanics-Cost-and-Window-Drift.md) - window drift and the cost of deep offsets.
- [The-Distinguished-Engineer: Pagination Strategies](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/04-APIs-and-Protocols/Pagination-Strategies.md) - the system-design comparison of offset, keyset and cursor pagination.
- [The-Distinguished-Engineer: Retries and Exponential Backoff](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/16-Resilience-Rate-Limiting-and-Idempotency/Retries-Exponential-Backoff-Full-vs-Decorrelated-Jitter-and-Stamina.md) - full and decorrelated jitter.
- [The-Distinguished-Engineer: RateLimit Headers and 429 Retry-After](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/16-Resilience-Rate-Limiting-and-Idempotency/Standard-RateLimit-Headers-IETF-Draft-and-429-Retry-After-Semantics.md) - reading the server's rate-limit signals.
- [The-Distinguished-Engineer: Client Credentials and Token Exchange](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/14-API-Authentication-and-Identity/Service-to-Service-Identity-Client-Credentials-and-Token-Exchange-RFC-8693.md) - authenticating a service extractor.
- [The-Distinguished-Engineer: Rate Limiter design](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/02-Rate-Limiter/design.md) - the algorithms on the other side of your quota.
- [The-Data-Scientist: APIs and Web Scraping](https://github.com/shreejitverma/The-Data-Scientist/blob/main/04-Data-Acquisition-and-Wrangling/02-APIs-and-Web-Scraping.md) - calling APIs and scraping for analysis; this note covers production extractors.
