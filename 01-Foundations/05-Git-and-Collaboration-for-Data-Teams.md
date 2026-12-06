---
type: concept
track: [analytics, pipelines, platform, streaming, ml]
tier: core
status: solid
prereqs: []
est_hours: 1.5
aliases: [Git for data teams, Version control for SQL, dbt Git workflow]
sources: [Git documentation - git-config merge.conflictStyle and rerere.enabled (git 2.55.0), Git documentation - gitattributes merge drivers, GitHub Docs - About large files on GitHub https://docs.github.com/en/repositories/working-with-files/managing-large-files/about-large-files-on-github, dbt documentation - dbt init https://docs.getdbt.com/reference/commands/init, dbt documentation - About profiles.yml https://docs.getdbt.com/docs/core/connect-data-platform/profiles.yml, dbt documentation - Data tests https://docs.getdbt.com/docs/build/data-tests, Examples executed with git 2.55.0 and DuckDB v2.0.1 and PyYAML 6.0.4 and ruamel.yaml 0.19.1]
---

# Git and Collaboration for Data Teams

## TL;DR

- A data repository versions code that describes data (SQL, YAML, Python, configuration), never the data itself, the credentials that reach it, or the artifacts a build regenerates.
- Use short-lived branches off one trunk and express environments as targets and schemas, not as long-lived `dev`, `staging` and `prod` branches that drift apart.
- A clean Git merge is a textual statement, not a semantic one: two edits to one `SELECT` list can merge into SQL that parses, runs and returns a mislabelled column.
- Turn on `merge.conflictStyle zdiff3` (or `diff3`) so every conflict shows the common ancestor, then resolve by intent and rebuild the affected models before committing.
- YAML loaders such as PyYAML keep the last of two duplicate keys silently, so a conflict resolved by "keep both" can delete tests without any error.
- Review data changes by their effect: compile, run the changed models and their children in CI, and diff the output data, not only the SQL text.

## Learning objectives

- Use branches, rebases, pull requests and code review for SQL and pipeline code.
- Choose a branching model for a data repository and explain its trade-offs.
- Keep secrets, large files and generated artifacts out of version control.
- Resolve merge conflicts in SQL and YAML without breaking downstream models.

## Core concepts

### What is different about a data repository

Git mechanics are the same for every repository: commits form a directed acyclic graph, branches are movable pointers, and merge or rebase combines lines of history.
Branching models, merge queues, rebase and code-review practice in general are covered in [Git Branching Models, Merge Queues and Code Review](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Git-Branching-Models-Merge-Queues-and-Code-Review.md), so this note covers only what changes when the repository holds data code.

Three properties make data repositories different.

- **The code is a description of state that lives elsewhere.**
  A dbt model, an Airflow DAG or a Spark job is versioned in Git, but the table it builds lives in a warehouse with its own history.
  Reverting a commit does not revert the table; you have to rebuild or restore it.
- **Correctness depends on data, not only on code.**
  A change that compiles and passes unit tests can still double-count rows when it meets production data, so review needs evidence from running the change.
- **Many files are declarative and highly concurrent.**
  `schema.yml`, `sources.yml`, `dbt_project.yml` and DAG configuration files are edited by many people at once, which makes conflicts in YAML and in wide `SELECT` lists the everyday case.

### What belongs in the repository

| Belongs in Git | Stays out of Git | Why it stays out |
| :--- | :--- | :--- |
| SQL models, macros, tests | `target/`, `logs/`, compiled SQL, `manifest.json` | Regenerated on every build; committing them creates merge conflicts in machine output |
| YAML properties and sources | `dbt_packages/`, virtual environments | Reproducible from `packages.yml` or a lock file |
| Python pipeline code and DAGs | `.env`, `profiles.yml` with literal passwords, key files | Credentials; Git history is permanent and copied to every clone |
| Small seed CSVs (reference data, tens of rows) | Parquet, CSV extracts, database dumps | Large, binary or sensitive; belong in object storage or a data versioning tool |
| Lock files (`uv.lock`, `package-lock.yml`) | Notebook outputs with query results | Outputs leak data and churn on every run |

`dbt init` generates a `.gitignore` containing `target/`, `dbt_packages/` and `logs/`, and from dbt v1.12 also `.env`.
dbt Core does not inspect Git, so a project that was created by hand or migrated has whatever ignore rules someone wrote.

Credentials belong outside the project.
dbt's documentation recommends `~/.dbt/profiles.yml` as the default location and `{{ env_var('...') }}` for secrets inside it, so the file can be shared without the passwords.
A secret that reaches a pushed commit must be treated as leaked and rotated; rewriting history afterwards is cleanup, not remediation, as [Remove Secrets and Rewrite Git History](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Remove-Secrets-and-Rewrite-Git-History.md) explains.
Block the commit in the first place with a secret scanner such as gitleaks in a pre-commit hook.

Large files are a hosting limit as well as a design smell.
GitHub warns when a pushed file exceeds 50 MiB and blocks files larger than 100 MiB; Git LFS lifts the limit but only moves the storage problem, as [Git Submodules, Subtrees, LFS and Attributes](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Git-Submodules-Subtrees-LFS-and-Attributes.md) covers.
Data belongs in object storage, with versioning handled by table formats or tools described in [Environments and Data Versioning](../15-DataOps-and-Infrastructure/06-Environments-and-Data-Versioning.md).

### Branching for data: trunk plus environments as targets

The tempting model is one Git branch per environment: merge `feature` into `dev`, `dev` into `staging`, `staging` into `main`.
It fails for data because each environment branch accumulates hotfixes and partial merges, the branches drift, and a promotion merge then ships changes nobody reviewed together.

The model that works is trunk-based: one long-lived `main`, short-lived feature branches, and environments expressed as configuration.

```mermaid
flowchart LR
    B[Feature branch] --> D[Dev run in personal schema dbt_alice]
    D --> PR[Pull request]
    PR --> CI[CI: build changed models and children in a PR schema]
    CI --> RV[Review SQL plus data diff]
    RV --> M[Merge to main]
    M --> P[Deploy job builds prod schema from main]
```

- Each developer builds into a personal schema (a dbt target such as `dev` writing to `dbt_alice`), so two branches never overwrite each other's tables.
- CI builds only the modified models and their descendants into a throwaway schema; in dbt this is "slim CI" with `state:modified+` and deferral, covered in [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md).
- Production is built from `main` by the orchestrator, never from a developer laptop.
- Release branches are justified only when a regulated process requires a frozen, signed-off version; the cost is back-porting every fix.

Merge versus rebase is a team convention with real trade-offs, analysed in [Decision Record: Merge vs Rebase and Branching](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Decision-Record-Merge-vs-Rebase-and-Branching.md).
For data repositories, squash-merging pull requests is common because one model change then maps to one commit on `main`, which makes `git revert` of a bad model a single operation.

### Why SQL and YAML conflict so often

Git merges line by line against the common ancestor.
A conflict appears when both sides changed the same or adjacent lines, regardless of whether the changes are logically independent.

- **Trailing commas** make "add a column at the end" a two-line change: the previous last line gains a comma and a new line follows.
  Two people adding columns therefore always touch the same line.
- **Leading commas** (`, amount`) make each added column a one-line insertion, which gives smaller diffs and removes the "missing comma" failure in resolutions.
  They do not prevent the conflict itself, because two insertions at the same position still overlap.
- **Long, unformatted lines** turn a one-token change into a whole-line conflict; a formatter such as SQLFluff or sqlfmt, enforced in CI, keeps one column or one predicate per line.
- **YAML lists of columns and tests** grow at the end, so concurrent additions collide at the same spot.

### Conflict style: always show the base

By default Git writes conflicts in `merge` style: your side, `=======`, their side.
That hides the most important input, the common ancestor, so you cannot tell whether a line was added, changed or deleted on each side.
`git config --global merge.conflictStyle zdiff3` adds a `|||||||` section with the original text; `diff3` does the same, and `zdiff3` additionally pulls lines common to both sides out of the conflict region.
`rerere.enabled` records how you resolved a conflict and replays it if the same conflict reappears, which helps when a long-running branch is rebased repeatedly.

### Resolve by intent, then prove it

A resolution is correct when it preserves the intent of both changes, and the only proof is to build the result.

```mermaid
flowchart TD
    C[Conflict] --> A[Read base and both sides]
    A --> I[Write down each side's intent]
    I --> R[Edit to satisfy both intents]
    R --> L[Lint and compile]
    L --> B[Build changed models and children]
    B --> T[Run data tests and compare row counts]
    T --> K[Commit the merge]
```

The `union` merge driver in `.gitattributes` avoids conflict markers by taking lines from both sides; Git's own documentation warns that it leaves added lines in random order and should not be used without understanding the implications.
It is unsafe for SQL and YAML, which have syntax that line-union does not respect.

## Worked examples

All examples were run on macOS with git 2.55.0, DuckDB v2.0.1, PyYAML 6.0.4 and ruamel.yaml 0.19.1.
Commit dates are pinned with `GIT_AUTHOR_DATE` and `GIT_COMMITTER_DATE`, so the abbreviated base hash is reproducible.

### Example 1: a real SQL conflict in diff3 style

The base model selects three columns ending with `amount`.
Branch `feature/currency` adds `currency`; `main` meanwhile adds `order_date`.

```sh
git config merge.conflictStyle diff3
git merge feature/currency
```

```text
Auto-merging models/fct_orders.sql
CONFLICT (content): Merge conflict in models/fct_orders.sql
Automatic merge failed; fix conflicts and then commit the result.
```

```text
select
    order_id,
    customer_id,
<<<<<<< HEAD
    amount,
    order_date
||||||| 31675bc
    amount
=======
    amount,
    currency
>>>>>>> feature/currency
from {{ ref('stg_orders') }}
where status = 'complete'
```

The base section shows that `amount` had no comma, so both sides made the same edit to that line and each appended one column.
The intent of both sides is "add one column", so the resolution keeps `amount,` once and both new columns.
With `zdiff3` instead of `diff3`, Git moves the shared `amount,` line out of the conflict, which leaves only the two genuinely different lines:

```text
    amount,
<<<<<<< HEAD
    order_date
||||||| 31675bc
    amount
=======
    currency
>>>>>>> feature/currency
```

### Example 2: a resolution that runs and is still wrong

A hurried resolution deletes the markers and keeps both new lines but forgets the comma between them.
SQL treats a bare identifier after an expression as an alias, so this is valid:

```sql
CREATE TABLE stg_orders AS
SELECT * FROM (VALUES (1, 10, 25.00, DATE '2026-01-05', 'EUR'))
  t(order_id, customer_id, amount, order_date, currency);

SELECT
    order_id,
    customer_id,
    amount,
    order_date
    currency
FROM stg_orders;
```

| order_id | customer_id | amount | currency |
| ---: | ---: | ---: | :--- |
| 1 | 10 | 25.00 | 2026-01-05 |

The query succeeds, the model builds, and a column called `currency` now holds dates while the real currency column is gone.
Compilation and syntax linting cannot catch this; a data test (`accepted_values` on `currency`) or a column-type contract can, which is why the resolution flow ends with building and testing the model.
Leading commas would have made the missing separator visible at the start of the line.

### Example 3: a YAML resolution that silently drops tests

Two branches each added a test list to the same column, and the conflict was resolved by keeping both hunks:

```yaml
version: 2
models:
  - name: fct_orders
    columns:
      - name: order_id
        data_tests: [unique, not_null]
        data_tests: [relationships_to_orders]
```

PyYAML (`yaml.safe_load`) accepts the duplicate key and keeps the last value:

```text
[{'name': 'order_id', 'data_tests': ['relationships_to_orders']}]
```

The `unique` and `not_null` tests have disappeared without any error.
ruamel.yaml's round-trip loader rejects the same file:

```text
while constructing a mapping
  in "dup.yml", line 5, column 9
found duplicate key "data_tests" with value "['relationships_to_orders']" (original value: "['unique', 'not_null']")
  in "dup.yml", line 7, column 9
```

The correct resolution merges the lists: `data_tests: [unique, not_null, relationships_to_orders]`.
Run a duplicate-key-aware YAML linter in pre-commit and CI; yamllint's `key-duplicates` rule reports the same file:

```text
dup.yml
  7:9       error    duplication of key "data_tests" in mapping  (key-duplicates)
```

After a large YAML merge, also compare the number of tests in the dbt manifest before and after.
The key `data_tests` replaced `tests` when dbt added unit tests; `tests` is still accepted as an alias, but one resource cannot use both keys.

### Example 4: checking what the ignore rules actually cover

A dbt project with a minimal `.gitignore`:

```text
target/
dbt_packages/
logs/
.env
*.parquet
```

`git check-ignore -v` prints the rule that matches each path, and `git status` shows what would be committed:

```text
.gitignore:1:target/	target/manifest.json
.gitignore:4:.env	.env
.gitignore:5:*.parquet	data/orders.parquet
--- status
?? .gitignore
?? models/a.sql
?? profiles.yml
```

`profiles.yml` in the project root is not ignored, so a `git add -A` would commit whatever credentials it holds.
Either keep the profile in `~/.dbt/` with `env_var()` for every secret, or add it to `.gitignore` and commit a `profiles.example.yml` instead.
Remember that `.gitignore` only affects untracked files; a file that was committed once stays tracked until `git rm --cached` removes it, and it remains in history after that.

### Example 5: reviewing a data change

A pull request that changes the join in `fct_orders` from `inner` to `left` has a two-character diff.
Reviewing the SQL tells you the intent; it does not tell you the effect.
A useful pull request for a data repository includes:

- the list of modified models and their downstream children, from `dbt ls --select state:modified+`;
- CI output that built those models into a PR schema and ran their tests;
- a data diff against production: row counts, null rates of the changed columns, and a sample of rows that differ, as described in [Testing Data Pipeline Code](../15-DataOps-and-Infrastructure/04-Testing-Data-Pipeline-Code.md);
- a statement of whether a backfill is needed and how it will run, linked to [Backfills and Reprocessing](../07-Ingestion-and-Integration/10-Backfills-and-Reprocessing.md).

The reviewer then judges whether "row count up 4 percent, all from orders without a customer" is the intended outcome.

## Pitfalls

- Using long-lived `dev`, `staging` and `prod` branches as environments, so promotions merge unreviewed drift.
- Committing `target/`, `manifest.json` or compiled SQL, which then conflicts on every merge and leaks database names.
- Committing `profiles.yml` or `.env` with real credentials and believing a later deletion fixes it; the secret is in history and every clone.
- Storing extracts or Parquet files in Git and hitting the 100 MiB GitHub limit, or slowing every clone.
- Resolving conflicts in the default `merge` style without seeing the base, then guessing which side deleted a line.
- Declaring a conflict resolved because the SQL compiles; Example 2 compiles and is wrong.
- Keeping both sides of a YAML conflict and creating duplicate keys that the loader silently collapses.
- Using the `union` merge driver for SQL or YAML to avoid conflicts.
- Reformatting a whole file in the same pull request as a logic change, which hides the logic change and guarantees conflicts for everyone else.
- Reverting a model commit and assuming the table is reverted; the table needs a rebuild, and incremental models may need a full refresh.

## Interview questions

> [!question]- found-git-env-branches | Why are long-lived dev, staging and prod branches a poor fit for a data repository?
> They drift apart through hotfixes and partial merges, so a promotion ships a combination nobody reviewed together.
> Use one trunk with short-lived branches and express environments as targets and schemas built from the same commit.

> [!question]- found-git-what-to-ignore | Which files in a dbt project should never be committed, and why?
> `target/`, `logs/` and `dbt_packages/`, because they are regenerated build output or reproducible dependencies.
> `.env` and any `profiles.yml` with literal credentials, because Git history is permanent and copied to every clone.
> Data extracts, because they are large, often sensitive and belong in object storage.

> [!question]- found-git-leaked-secret | A password was pushed to the shared repository an hour ago. What do you do first?
> Rotate the credential immediately.
> Anyone with a clone or a fork already has it, so rewriting history only removes it from future clones.
> Then purge it from history and add a secret scanner to pre-commit and CI.

> [!question]- found-git-diff3 | Why set merge.conflictStyle to diff3 or zdiff3?
> It shows the common ancestor between the two sides.
> Without the base you cannot tell whether each side added, changed or deleted a line, so you resolve by guessing.

> [!question]- found-git-alias-bug | Two branches each added a column after the last item of a SELECT list; the resolved SQL runs fine. What can still be wrong?
> A missing comma turns `order_date currency` into `order_date AS currency`.
> The query is valid, but one column is lost and another is mislabelled.
> Only building the model and running data tests or contracts catches it.

> [!question]- found-git-leading-commas | Do leading commas in SQL prevent merge conflicts?
> No, two insertions at the same position still conflict.
> They make each added column a one-line change, which shrinks diffs and removes the missing-comma failure during resolution.

> [!question]- found-git-yaml-duplicate | Why is "keep both hunks" dangerous when resolving a dbt schema.yml conflict?
> It can create duplicate mapping keys such as two `data_tests:` entries.
> PyYAML keeps only the last one without error, so tests vanish silently.
> Merge the lists and lint YAML with a duplicate-key check.

> [!question]- found-git-revert-table | You revert the commit that broke an incremental model. Is production fixed?
> No, reverting code does not revert the table the bad code already wrote.
> Rebuild the affected models, usually with a full refresh or a targeted backfill of the bad window.

> [!question]- found-git-data-review | What should a pull request that changes a model's logic contain beyond the SQL diff?
> The list of modified models and their children, CI results from building them, and a data diff against production.
> The SQL shows intent; only the data diff shows effect, such as a row-count change from a join type change.

> [!question]- found-git-union-driver | Why not set merge=union for SQL and YAML files to avoid conflicts?
> The union driver takes lines from both sides in arbitrary order and ignores syntax.
> It turns visible conflicts into invisible bugs, such as duplicate keys or broken SELECT lists.

## Further reading

- Git documentation, `git help config` (entries `merge.conflictStyle` and `rerere.enabled`) and `git help gitattributes` (built-in merge drivers).
- dbt documentation, [About dbt init](https://docs.getdbt.com/reference/commands/init) and [About profiles.yml](https://docs.getdbt.com/docs/core/connect-data-platform/profiles.yml).
- GitHub Docs, [About large files on GitHub](https://docs.github.com/en/repositories/working-with-files/managing-large-files/about-large-files-on-github).
- [dbt Project Structure and Best Practices](../11-Analytics-Engineering/05-dbt-Project-Structure-and-Best-Practices.md) - folder layout and naming that reduce conflicts.
- [CI/CD for Data Pipelines](../15-DataOps-and-Infrastructure/02-CI-CD-for-Data-Pipelines.md) - slim CI, deferral and deployment from `main`.
- [Software Engineering for Data Engineers](../15-DataOps-and-Infrastructure/07-Software-Engineering-for-Data-Engineers.md) - code review and formatting conventions.

## Related in the library

- [Git Branching Models, Merge Queues and Code Review](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Git-Branching-Models-Merge-Queues-and-Code-Review.md) - trunk-based development, GitFlow, merge queues and review practice in depth.
- [Decision Record: Merge vs Rebase and Branching](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Decision-Record-Merge-vs-Rebase-and-Branching.md) - the merge, rebase and squash trade-offs.
- [Git Submodules, Subtrees, LFS and Attributes](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Git-Submodules-Subtrees-LFS-and-Attributes.md) - Git LFS and `.gitattributes` mechanics.
- [Remove Secrets and Rewrite Git History](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/18-Developer-Toolchain/02-Version-Control/Remove-Secrets-and-Rewrite-Git-History.md) - purging leaked secrets with history rewriting tools.
