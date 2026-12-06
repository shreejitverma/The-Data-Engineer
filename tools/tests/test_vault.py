"""Tests for tools/vault.py: each builds a tiny vault in a temp directory and checks observable behavior."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import vault

SQL_README = """\
---
type: moc
prefix: sql
title: SQL
summary: SQL from basics to patterns.
---

# SQL

<!-- de:moc:start -->
<!-- de:moc:end -->
"""

GOOD_BODY = """\
# {title}

## TL;DR

- A fact worth remembering.

## Learning objectives

- Do a thing.

## Core concepts

One sentence here.
Another sentence here, e.g. Spark or DuckDB.

## Worked examples

```sql
SELECT 1; SELECT 2. Two statements on a line are fine in code.
```

## Pitfalls

- A pitfall.

## Interview questions

{cards}

## Further reading

- A book.
"""


def card_block(prefix: str, n: int, start: int = 0) -> str:
    return "\n\n".join(f"> [!question]- {prefix}-q{i} | Question {i}?\n> Answer {i}." for i in range(start, start + n))


def note_text(
    title: str, prereqs: str = "", status: str = "solid", cards: str | None = None, body: str | None = None
) -> str:
    meta = textwrap.dedent(f"""\
        ---
        type: concept
        track: [pipelines]
        tier: core
        status: {status}
        prereqs: [{prereqs}]
        est_hours: 2
        sources: []
        ---

        """)
    if body is None:
        body = GOOD_BODY.format(title=title, cards=cards if cards is not None else card_block("sql", 6))
    return meta + body


class VaultTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "00-Start-Here").mkdir()
        (self.root / "00-Start-Here" / "README.md").write_text("---\ntype: moc\ntitle: Start\n---\n\n# Start\n")
        (self.root / "02-SQL").mkdir()
        (self.root / "02-SQL" / "README.md").write_text(SQL_README)
        self.write("02-SQL/01-Basics.md", note_text("Basics"))
        self.write(
            "02-SQL/02-Joins.md",
            note_text("Joins", prereqs="basics", cards=card_block("sql", 6, start=10)),
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def write(self, rel: str, text: str) -> None:
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)

    def index(self) -> None:
        v = vault.load(self.root)
        for rel, content in vault.generated(v).items():
            (self.root / rel).write_text(content)

    def errors(self) -> list[str]:
        v = vault.load(self.root)
        vault.check(v)
        return v.errors

    def assert_error(self, fragment: str) -> None:
        errs = self.errors()
        self.assertTrue(any(fragment in e for e in errs), f"no error containing {fragment!r} in {errs}")


class CheckTests(VaultTestCase):
    def test_clean_vault_passes_after_index(self) -> None:
        self.index()
        self.assertEqual(self.errors(), [])

    def test_stale_index_is_reported(self) -> None:
        self.assert_error("generated content is stale")

    def test_em_dash_is_rejected(self) -> None:
        self.write("02-SQL/03-Dash.md", note_text("Dash", body="# Dash\n\n## Learning objectives\n\nA — B.\n"))
        self.assert_error("em dash")

    def test_wikilink_is_rejected(self) -> None:
        self.write(
            "02-SQL/03-Wiki.md",
            note_text("Wiki", status="seed", body="# Wiki\n\n## Learning objectives\n\nSee [[Basics]].\n"),
        )
        self.assert_error("wikilink")

    def test_broken_relative_link_is_rejected(self) -> None:
        self.write(
            "02-SQL/03-Link.md",
            note_text("Link", status="seed", body="# Link\n\n## Learning objectives\n\nSee [x](01-Nope.md).\n"),
        )
        self.assert_error("broken link '01-Nope.md'")

    def test_heading_anchor_link_is_rejected(self) -> None:
        body = "# Anchor\n\n## Learning objectives\n\nSee [x](01-Basics.md#TL;DR).\n"
        self.write("02-SQL/03-Anchor.md", note_text("Anchor", status="seed", body=body))
        self.assert_error("heading anchor")

    def test_unknown_prereq_is_rejected(self) -> None:
        self.write("02-SQL/03-Bad.md", note_text("Bad", prereqs="no-such-note", cards=card_block("sql", 6, start=20)))
        self.assert_error("prereq 'no-such-note' is not a note id")

    def test_prereq_cycle_is_rejected(self) -> None:
        self.write("02-SQL/01-Basics.md", note_text("Basics", prereqs="joins"))
        self.assert_error("cycle:")

    def test_solid_note_missing_section_is_rejected(self) -> None:
        text = note_text("Basics").replace("## Pitfalls\n\n- A pitfall.\n\n", "")
        self.write("02-SQL/01-Basics.md", text)
        self.assert_error("missing sections: ['Pitfalls']")

    def test_solid_note_needs_enough_cards(self) -> None:
        self.write("02-SQL/01-Basics.md", note_text("Basics", cards=card_block("sql", 2)))
        self.assert_error("needs at least 6 cards, has 2")

    def test_card_prefix_and_uniqueness(self) -> None:
        self.write("02-SQL/02-Joins.md", note_text("Joins", cards=card_block("sql", 6) + "\n\n" + card_block("dq", 1)))
        errs = self.errors()
        self.assertTrue(any("duplicate card id 'sql-q0'" in e for e in errs), errs)
        self.assertTrue(any("must start with 'sql-'" in e for e in errs), errs)

    def test_swallowed_card_is_rejected(self) -> None:
        cards = card_block("sql", 6).replace("\n\n> [!question]- sql-q1", "\n> [!question]- sql-q1")
        self.write("02-SQL/01-Basics.md", note_text("Basics", cards=cards))
        self.assert_error("swallowed")

    def test_malformed_card_is_rejected(self) -> None:
        self.write(
            "02-SQL/01-Basics.md", note_text("Basics", cards=card_block("sql", 6) + "\n\n> [!question] no id\n> x")
        )
        self.assert_error("question callout must be")

    def test_two_sentences_on_one_line_is_rejected(self) -> None:
        text = note_text("Basics").replace("One sentence here.", "One sentence here. Another one follows.")
        self.write("02-SQL/01-Basics.md", text)
        self.assert_error("more than one sentence on a line")

    def test_abbreviations_and_code_do_not_count_as_sentences(self) -> None:
        self.index()
        errs = [e for e in self.errors() if "sentence" in e]
        self.assertEqual(errs, [])


class SiblingLinkTests(VaultTestCase):
    URL = "https://github.com/shreejitverma/The-Quant-Prep/blob/main/"

    def link_note(self, rel: str, target: str) -> None:
        body = f"# Sib\n\n## Learning objectives\n\nSee [x]({self.URL}{target}).\n"
        self.write(rel, note_text("Sib", status="seed", body=body))

    def strict_errors(self, siblings: Path) -> list[str]:
        with mock.patch.dict(os.environ, {"DE_SIBLINGS": str(siblings)}):
            v = vault.load(self.root)
            vault.check(v, strict_siblings=True)
        return [e for e in v.errors if "generated content is stale" not in e]

    def test_missing_clone_is_reported_once_with_its_path(self) -> None:
        self.link_note("02-SQL/03-A.md", "a.md")
        self.link_note("02-SQL/04-B.md", "b.md")
        siblings = self.root / "no-siblings"
        errs = self.strict_errors(siblings)
        self.assertEqual(len(errs), 1, errs)
        self.assertIn(str(siblings / "The-Quant-Prep"), errs[0])

    def test_links_are_checked_against_the_clone_origin_main(self) -> None:
        clone = self.root / "siblings" / "The-Quant-Prep"
        (clone / "docs").mkdir(parents=True)
        (clone / "docs" / "a.md").write_text("a\n")

        def git(*args: str) -> None:
            subprocess.run(["git", "-C", str(clone), *args], check=True, capture_output=True)

        git("init", "-q")
        git("add", ".")
        git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "init")
        git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.link_note("02-SQL/03-A.md", "docs/a.md")
        self.link_note("02-SQL/04-B.md", "docs/missing.md")
        errs = self.strict_errors(self.root / "siblings")
        self.assertEqual(errs, ["02-SQL/04-B.md:15: The-Quant-Prep has no 'docs/missing.md' on origin/main"])


class GenerationTests(VaultTestCase):
    def test_moc_table_lists_notes_with_links(self) -> None:
        self.index()
        readme = (self.root / "02-SQL" / "README.md").read_text()
        self.assertIn("| 01 | [Basics](01-Basics.md) | concept | core | 2 | solid | - |", readme)
        self.assertIn("| 02 | [Joins](02-Joins.md) |", readme)
        self.assertIn("2 notes, 2 solid", readme)

    def test_learning_paths_are_prereq_ordered_and_keep_checkmarks(self) -> None:
        paths = self.root / "00-Start-Here" / "Learning-Paths.md"
        paths.write_text(
            "---\ntype: guide\nstatus: solid\n---\n\n# Paths\n\n<!-- de:paths:start -->\n<!-- de:paths:end -->\n"
        )
        self.index()
        text = paths.read_text()
        self.assertLess(text.index("[Basics]"), text.index("[Joins]"))
        paths.write_text(text.replace("- [ ] [Basics]", "- [x] [Basics]", 1))
        self.index()
        self.assertIn("- [x] [Basics](../02-SQL/01-Basics.md)", paths.read_text())

    def test_card_export_keeps_review_history(self) -> None:
        v = vault.load(self.root)
        vault.export_cards(v)
        deck = self.root / "_flashcards" / "sql.md"
        text = deck.read_text()
        self.assertTrue(text.startswith("#flashcards/sql"))
        self.assertIn("sql-q0 | Question 0?\n?\nAnswer 0.\n", text)
        deck.write_text(text.replace("Answer 0.\n", "Answer 0.\n<!--SR:!2026-12-10,3,250-->\n", 1))
        vault.export_cards(vault.load(self.root))
        self.assertIn("<!--SR:!2026-12-10,3,250-->", deck.read_text())
        self.assertEqual(deck.read_text().count("<!--SR:"), 1)


if __name__ == "__main__":
    unittest.main()
