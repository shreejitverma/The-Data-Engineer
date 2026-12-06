---
type: guide
status: solid
---

# How to Use This Vault

This vault is built for active learning, not passive reading.
Each topic note is short enough to finish in one sitting and ends with question cards you should be able to answer from memory.

## Set up once

1. Clone the repository and open the folder as a vault in Obsidian (File, Open vault, Open folder as vault).
2. Install the pinned plugins and theme from the repository root:

   ```sh
   python3 tools/obsidian/bootstrap.py
   ```

3. Reopen the vault and allow community plugins when Obsidian asks.
   The [Home](Home.md) dashboard opens on startup.
4. Optional: clone the sibling repositories next to this one so cross-repo links can be verified locally.

## Study loop

1. Pick a track in [Learning Paths](Learning-Paths.md) and open the first unticked topic.
2. Read the TL;DR, then the learning objectives, so you know what you are about to be able to do.
3. Work through the core concepts and rerun every worked example yourself; SQL examples run as-is in the `duckdb` CLI.
4. Try each question card before expanding it.
5. When you can answer every card, tick the topic in the learning path.
6. Review cards with spaced repetition: run `python3 tools/vault.py cards`, then use the Spaced Repetition plugin's "Review flashcards" command.

## How the vault is organized

- Numbered folders are sections, ordered roughly from foundations to specialization; each has a README with an overview and a generated table of its notes.
- Notes declare `prereqs` in their frontmatter, and the [Curriculum Map](Curriculum-Map.canvas) draws those dependencies.
- Topics owned by a sibling repository are linked, not repeated; follow the "Related in the library" links for depth beyond data engineering.
- `90-Archive/DataCamp-SQL/` holds the original SQL course exercises, used as drills by the [SQL Practice Workbook](../02-SQL/17-SQL-Practice-Workbook.md).

## Plugins and what they are for

| Plugin | Use in this vault |
| :--- | :--- |
| Dataview | Live progress tables on the Home dashboard and section pages. |
| Tasks | Learning-path checklists and the "next up" query. |
| Spaced Repetition | Reviews the exported question cards on a schedule. |
| Templater | New notes from `_templates/` with the right frontmatter and sections. |
| Excalidraw | Sketch architectures while studying; drawings go in `_attachments/`. |
| Homepage | Opens the dashboard on startup. |
| Omnisearch | Fast full-text search that also matches aliases and inside code. |
| Advanced Tables | Comfortable editing of Markdown tables. |
| Iconize | Section icons in the file explorer. |
| Style Settings | Tunes the Minimal theme. |
| Git | Pull updates from inside Obsidian; it never commits or pushes automatically. |

Core features used: Canvas for the curriculum map, Bases for the [curriculum table](Curriculum.base), callouts for cards and warnings, Mermaid for diagrams, the graph view with one colour per section, and properties for frontmatter.

## Keyboard habits worth learning

- Quick switcher: open any note by title or alias.
- Command palette: run "Templater: Create new note from template", "Spaced Repetition: Review flashcards" and "Omnisearch: Vault search".
- Hover a link with the modifier key held to preview it without leaving the page.
