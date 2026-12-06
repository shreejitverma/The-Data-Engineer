# The-Data-Engineer conventions

This repo is a public data-engineering curriculum and an Obsidian vault at once.
Everything committed here is public.

## Layout

- `00-Start-Here/` guides, dashboard, learning paths and the curriculum canvas; `01-` to `19-` the syllabus, one numbered folder per section.
- `90-Archive/DataCamp-SQL/` the original DataCamp SQL course exercises, kept as practice material; never edit them and never treat them as topic notes.
- `_templates/` Templater templates; `_attachments/` images and Excalidraw drawings; `_flashcards/` generated decks (gitignored, they hold personal review history).
- `tools/vault.py` checks, index generation and flashcard export (standard library only); `tools/obsidian/` plugin lock and bootstrap; `.obsidian/` shared settings only.

## Sibling repositories

- Each topic lives in exactly one of The-Data-Engineer, The-Distinguished-Engineer (TDE), The-Data-Scientist and The-Quant-Prep; see the table in `00-Start-Here/Note-Conventions.md`.
- Never duplicate content a sibling owns: write the data-engineering angle and link the sibling note with an absolute GitHub URL on `main`.
- `python3 tools/vault.py check --strict-siblings` verifies those links against local clones in `../` (override with `DE_SIBLINGS`).

## Notes

- Follow `00-Start-Here/Note-Conventions.md`: frontmatter schema, required sections for `solid`, card format `> [!question]- <id> | <prompt>`, card id prefixes per section.
- Note id is the file name without its `NN-` prefix, lower-cased; `prereqs` lists ids.
- Frontmatter is flat; list items must not contain commas.
- Never change a published card id.
- Relative Markdown links only, no wikilinks, no heading anchors.
- Every output or number in a worked example comes from running it (DuckDB for SQL); never fabricate output.
- No emojis, no em dashes, one sentence per line.

## Checks

Run before committing; `.no-mistakes.yaml` runs the same, and CI runs all but the sibling check:

```sh
python3 tools/vault.py check --strict-siblings
python3 tools/vault.py index        # after adding, renaming or re-statusing notes
python3 -m unittest discover -s tools/tests -t .
ruff check . && ruff format --check .
```

Changes reach GitHub only through the `no-mistakes` pipeline.
