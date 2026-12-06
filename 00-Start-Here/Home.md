---
type: guide
status: solid
---

# The Data Engineer

A complete, interview-grade curriculum for data engineering, written as an Obsidian vault that also reads well on GitHub.
Start with [How to Use This Vault](How-to-Use-This-Vault.md), pick a track in [Learning Paths](Learning-Paths.md), and open the [Curriculum Map](Curriculum-Map.canvas) to see how every topic connects.

> [!TIP]
> Run `python3 tools/obsidian/bootstrap.py` once after cloning to install the pinned plugins and theme, then reopen the vault.
> The live tables on this page need the Dataview and Tasks plugins.

## Next up on your learning path

```tasks
not done
path includes 00-Start-Here/Learning-Paths
limit 8
hide task count
hide backlink
```

## Progress by section

```dataview
TABLE WITHOUT ID
  link(key + "/README", key) AS "Section",
  length(rows) AS "Topics",
  length(filter(rows, (r) => r.status = "solid" OR r.status = "canonical")) AS "Solid",
  sum(rows.est_hours) AS "Hours"
FROM -"00-Start-Here" AND -"90-Archive" AND -"_templates"
WHERE type = "concept" OR type = "problem-set" OR type = "playbook" OR type = "case-study"
GROUP BY file.folder
SORT key ASC
```

## Core topics by estimated effort

```dataview
TABLE WITHOUT ID file.link AS "Topic", est_hours AS "Hours", status AS "Status"
FROM -"00-Start-Here" AND -"90-Archive" AND -"_templates"
WHERE tier = "core" AND (type = "concept" OR type = "problem-set")
SORT est_hours DESC
LIMIT 15
```

## Recently updated

```dataview
TABLE WITHOUT ID file.link AS "Note", file.folder AS "Section", file.mtime AS "Modified"
FROM -"00-Start-Here" AND -"90-Archive" AND -"_templates"
SORT file.mtime DESC
LIMIT 10
```

## Everything else

- [Curriculum table view](Curriculum.base) - every topic as a filterable table (Obsidian Bases).
- [Note Conventions](Note-Conventions.md) - how notes are written and checked.
- [Obsidian setup](../tools/obsidian/README.md) - plugins, theme and settings.
- [Glossary](../19-Resources/01-Glossary.md) and [Latency and Throughput Numbers](../19-Resources/08-Latency-and-Throughput-Numbers.md) for quick lookup.
