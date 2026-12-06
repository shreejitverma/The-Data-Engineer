"""The-Data-Engineer vault tool: check conventions, regenerate indexes, export flashcards.

Usage (from the repo root):
    python3 tools/vault.py check [--strict-siblings]   # validate every note; exit 1 on any error
    python3 tools/vault.py index                       # regenerate README tables, learning paths, canvas
    python3 tools/vault.py cards                       # export question cards to _flashcards/ for Spaced Repetition
    python3 tools/vault.py stats                       # progress by section and status

Conventions are documented in 00-Start-Here/Note-Conventions.md; this file enforces the
machine-checkable parts. Standard library only.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.parse
from collections import defaultdict
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SECTION_RE = re.compile(r"^(\d\d)-[A-Za-z0-9-]+$")
NOTE_RE = re.compile(r"^(\d\d)-([A-Za-z0-9-]+)\.md$")
CARD_RE = re.compile(r"^> \[!question\]- ([a-z0-9-]+) \| (\S.*)$")
LINK_RE = re.compile(r"(?<!!)\[([^\]]*)\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
SIBLING_RE = re.compile(r"^https://github\.com/shreejitverma/([A-Za-z0-9._-]+)/(?:blob|tree)/main/(.+)$")
EMOJI_RE = re.compile("[\U0001f300-\U0001faff\U00002600-\U000027bf\U0001f000-\U0001f2ff\U0000fe0f]")
EM_DASH = "—"

TYPES = {
    "concept",
    "problem-set",
    "playbook",
    "case-study",
    "guide",
    "reference",
    "moc",
}
TOPIC_TYPES = {"concept", "problem-set", "playbook", "case-study"}
TRACKS = {"analytics", "pipelines", "platform", "streaming", "ml"}
TIERS = {"core", "advanced", "senior"}
STATUSES = {"seed", "draft", "solid", "canonical"}
DONE = {"solid", "canonical"}
TOPIC_KEYS = ("type", "track", "tier", "status", "prereqs", "est_hours", "sources")
SECTIONS_STANDARD = [
    "TL;DR",
    "Learning objectives",
    "Core concepts",
    "Worked examples",
    "Pitfalls",
    "Interview questions",
    "Further reading",
]
SECTIONS_CASE_STUDY = [
    "TL;DR",
    "Learning objectives",
    "Requirements",
    "Estimates",
    "Design",
    "Deep dives",
    "Trade-offs",
    "Failure modes",
    "Interview questions",
    "Further reading",
]
REQUIRED_SECTIONS = {
    "concept": SECTIONS_STANDARD,
    "problem-set": SECTIONS_STANDARD,
    "playbook": SECTIONS_STANDARD,
    "case-study": SECTIONS_CASE_STUDY,
    "reference": ["TL;DR"],
}
MIN_CARDS = {"concept": 6, "problem-set": 15, "playbook": 3, "case-study": 6}
SIBLING_REPOS = {"The-Distinguished-Engineer", "The-Quant-Prep", "The-Data-Scientist"}
# Abbreviations that end in a period without ending a sentence.
ABBREVIATIONS = {
    "e.g",
    "i.e",
    "vs",
    "etc",
    "approx",
    "cf",
    "fig",
    "no",
    "mr",
    "dr",
    "st",
    "inc",
    "ltd",
    "al",
    "u.s",
}
SENTENCE_BREAK_RE = re.compile(r"([A-Za-z.]+)?[.!?][\"')\]]?\s+(?=[A-Z])")

MOC_START, MOC_END = "<!-- de:moc:start -->", "<!-- de:moc:end -->"
CATALOG_START, CATALOG_END = "<!-- de:catalog:start -->", "<!-- de:catalog:end -->"
PATHS_START, PATHS_END = "<!-- de:paths:start -->", "<!-- de:paths:end -->"
TRACK_TITLES = {
    "pipelines": "Data engineer (pipelines)",
    "analytics": "Analytics engineer",
    "platform": "Data platform engineer",
    "streaming": "Streaming engineer",
    "ml": "ML and AI data engineer",
}


@dataclass
class Note:
    path: Path
    meta: dict
    body: str
    section: str
    id: str
    order: int
    offset: int = 0  # line number of the body's first line minus one, for error locations
    root: Path = ROOT

    @property
    def rel(self) -> str:
        return self.path.relative_to(self.root).as_posix()

    @property
    def title(self) -> str:
        for line in self.body.splitlines():
            if line.startswith("# "):
                return line[2:].strip()
        return self.path.stem

    @property
    def type(self) -> str:
        return str(self.meta.get("type", ""))

    @property
    def status(self) -> str:
        return str(self.meta.get("status", ""))


@dataclass
class Vault:
    root: Path
    sections: dict[str, dict] = field(default_factory=dict)  # folder -> README meta
    notes: list[Note] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def err(self, where: str, msg: str) -> None:
        self.errors.append(f"{where}: {msg}")

    @property
    def topics(self) -> list[Note]:
        return [n for n in self.notes if n.type in TOPIC_TYPES]

    def by_id(self) -> dict[str, Note]:
        return {n.id: n for n in self.notes if n.id}


# ---------- parsing ----------


def parse_scalar(raw: str):
    raw = raw.strip()
    if raw.startswith("[") and raw.endswith("]"):
        inner = raw[1:-1].strip()
        return [x.strip() for x in inner.split(",")] if inner else []
    if re.fullmatch(r"-?\d+(\.\d+)?", raw):
        return float(raw) if "." in raw else int(raw)
    return raw


def parse_frontmatter(text: str) -> tuple[dict, str, str | None]:
    """Return (meta, body, error). Frontmatter is flat: scalars and inline lists only."""
    if not text.startswith("---\n"):
        return {}, text, "missing frontmatter"
    end = text.find("\n---\n", 4)
    if end < 0:
        return {}, text, "unterminated frontmatter"
    meta: dict = {}
    for i, line in enumerate(text[4:end].splitlines(), start=2):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = re.fullmatch(r"([a-z_]+):\s*(.*)", line)
        if not m:
            return (
                meta,
                text[end + 5 :],
                f"frontmatter line {i} is not 'key: value' (frontmatter must be flat)",
            )
        meta[m.group(1)] = parse_scalar(m.group(2))
    return meta, text[end + 5 :], None


def load(root: Path = ROOT) -> Vault:
    v = Vault(root)
    for d in sorted(p for p in root.iterdir() if p.is_dir() and SECTION_RE.match(p.name)):
        if int(d.name[:2]) >= 90:
            continue
        readme = d / "README.md"
        if readme.exists():
            meta, _, error = parse_frontmatter(readme.read_text(encoding="utf-8"))
            if error:
                v.err(readme.relative_to(root).as_posix(), error)
            v.sections[d.name] = meta
        else:
            v.err(d.name, "section has no README.md")
            v.sections[d.name] = {}
        for f in sorted(d.rglob("*.md")):
            rel_parts = f.relative_to(d).parts
            if "code" in rel_parts or (f.name == "README.md" and f.parent == d):
                continue
            text = f.read_text(encoding="utf-8")
            meta, body, error = parse_frontmatter(text)
            m = NOTE_RE.match(f.name)
            note = Note(
                f,
                meta,
                body,
                d.name,
                m.group(2).lower() if m else f.stem.lower(),
                int(m.group(1)) if m else 0,
                text.count("\n", 0, len(text) - len(body)),
                root,
            )
            if error:
                v.err(note.rel, error)
            if not m and note.type in TOPIC_TYPES | {"reference"}:
                v.err(
                    note.rel,
                    "topic and reference files must be named NN-Title-Words.md",
                )
            v.notes.append(note)
    return v


# ---------- checks ----------


def iter_prose(body: str):
    """Yield (line_no, line, in_code) for body lines, tracking fenced code and display maths."""
    fence = None
    math = False
    for i, line in enumerate(body.splitlines(), start=1):
        stripped = line.lstrip("> ").strip() if line.startswith(">") else line.strip()
        if fence:
            yield i, line, True
            if stripped.startswith(fence):
                fence = None
            continue
        if stripped.startswith(("```", "~~~")):
            fence = stripped[:3]
            yield i, line, True
            continue
        if stripped == "$$":
            math = not math
            yield i, line, True
            continue
        yield i, line, math


def strip_inline(line: str) -> str:
    line = re.sub(r"`[^`]*`", "x", line)
    line = re.sub(r"\$[^$]+\$", "x", line)
    line = LINK_RE.sub(lambda m: m.group(1), line)
    return line


def sentence_breaks(line: str) -> bool:
    for m in SENTENCE_BREAK_RE.finditer(line):
        word = (m.group(1) or "").lower().rstrip(".")
        if word in ABBREVIATIONS or len(word) == 1:
            continue
        return True
    return False


def check_style(v: Vault, rel: str, body: str, offset: int) -> None:
    for i, line, in_code in iter_prose(body):
        where = f"{rel}:{i + offset}"
        if EM_DASH in line:
            v.err(where, "em dash; use a plain '-'")
        if EMOJI_RE.search(line):
            v.err(where, "emoji")
        if in_code:
            continue
        s = line.strip()
        if "[[" in strip_inline(s):
            v.err(where, "wikilink; use a relative Markdown link so GitHub renders it")
        is_quote = s.startswith(">")
        if is_quote:
            if CARD_RE.match(s) or s.startswith("> [!"):
                continue  # card prompts and callout titles may hold a question and its setup
            s = s.lstrip("> ").strip()
        if not s or s.startswith(("#", "|", "<!--", "- ", "* ", "+ ")) or re.match(r"\d+\. ", s):
            continue
        if sentence_breaks(strip_inline(s)):
            v.err(
                where,
                "more than one sentence on a line; put each sentence on its own line",
            )


def check_links(v: Vault, path: Path, body: str, offset: int, strict_siblings: bool) -> None:
    rel = path.relative_to(v.root).as_posix()
    for i, line, in_code in iter_prose(body):
        if in_code:
            continue
        for m in LINK_RE.finditer(re.sub(r"`[^`]*`", "", line)):
            target = m.group(2)
            where = f"{rel}:{i + offset}"
            sib = SIBLING_RE.match(target)
            if sib:
                repo, sub = sib.group(1), sib.group(2).split("#")[0]
                if repo not in SIBLING_REPOS:
                    continue
                if strict_siblings and not sibling_has(repo, sub):
                    v.err(where, f"{repo} has no '{sub}' on origin/main")
                continue
            if re.match(r"^[a-z][a-z0-9+.-]*:", target) or target.startswith("#"):
                continue
            file_part, _, frag = target.partition("#")
            if frag and file_part.endswith(".md"):
                v.err(
                    where,
                    f"heading anchor in '{target}'; anchors differ between Obsidian and GitHub, link the note",
                )
            dest = (path.parent / urllib.parse.unquote(file_part)).resolve()
            if not dest.exists():
                v.err(where, f"broken link '{target}'")


@cache
def sibling_tree(repo: str) -> frozenset[str] | None:
    base = Path(os.environ.get("DE_SIBLINGS", ROOT.parent)) / repo
    try:
        out = subprocess.run(
            [
                "git",
                "-C",
                str(base),
                "ls-tree",
                "-r",
                "-t",
                "--name-only",
                "origin/main",
            ],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    return frozenset(out.splitlines())


def sibling_has(repo: str, sub: str) -> bool:
    tree = sibling_tree(repo)
    if tree is None:
        return False
    return urllib.parse.unquote(sub.rstrip("/")) in tree


def headings(body: str) -> list[str]:
    out = []
    for _, line, in_code in iter_prose(body):
        if not in_code and line.startswith("## "):
            out.append(line[3:].strip())
    return out


def parse_cards(v: Vault, note: Note, offset: int) -> list[tuple[str, str, list[str]]]:
    """Return [(id, prompt, answer_lines)] and record malformed or merged cards."""
    cards: list[tuple[str, str, list[str]]] = []
    current = None
    for i, line, in_code in iter_prose(note.body):
        where = f"{note.rel}:{i + offset}"
        if in_code:
            current = None
            continue
        if line.startswith("> [!question]"):
            m = CARD_RE.match(line.rstrip())
            if not m:
                v.err(where, "question callout must be '> [!question]- <id> | <prompt>'")
                current = None
                continue
            if current is not None:
                v.err(
                    where,
                    "card swallowed into the previous card; leave a blank line between cards",
                )
            current = (m.group(1), m.group(2).strip(), [])
            cards.append(current)
        elif current is not None and line.startswith(">"):
            current[2].append(line[1:].strip())
        else:
            current = None
    for cid, _, answer in cards:
        if not any(a for a in answer):
            v.err(note.rel, f"card '{cid}' has no answer")
    return cards


def check(v: Vault, strict_siblings: bool = False) -> None:
    ids: dict[str, str] = {}
    card_ids: dict[str, str] = {}
    known = {n.id for n in v.notes if n.id}
    for folder, meta in v.sections.items():
        if meta.get("type") != "moc":
            v.err(f"{folder}/README.md", "section README needs 'type: moc'")
        if folder != "00-Start-Here" and not meta.get("prefix"):
            v.err(f"{folder}/README.md", "section README needs 'prefix' (card id prefix)")
    for note in v.notes:
        rel, meta, offset = note.rel, note.meta, note.offset
        if note.id:
            if note.id in ids:
                v.err(rel, f"duplicate id '{note.id}' (also {ids[note.id]})")
            ids[note.id] = rel
        t = note.type
        if t not in TYPES:
            v.err(rel, f"type '{t}' not in {sorted(TYPES)}")
        if t in TOPIC_TYPES or t == "reference":
            for key in TOPIC_KEYS:
                if key not in meta:
                    v.err(rel, f"missing frontmatter key '{key}'")
            tracks = meta.get("track", [])
            if not isinstance(tracks, list) or not tracks or set(tracks) - TRACKS:
                v.err(rel, f"track must be a non-empty list from {sorted(TRACKS)}")
            if meta.get("tier") not in TIERS:
                v.err(rel, f"tier must be one of {sorted(TIERS)}")
            if not isinstance(meta.get("est_hours"), (int, float)):
                v.err(rel, "est_hours must be a number")
            for p in meta.get("prereqs", []) if isinstance(meta.get("prereqs"), list) else ["<not a list>"]:
                if p not in known:
                    v.err(rel, f"prereq '{p}' is not a note id")
                if p == note.id:
                    v.err(rel, "note lists itself as a prereq")
        if meta.get("status") not in STATUSES:
            v.err(rel, f"status must be one of {sorted(STATUSES)}")
        if not note.body.lstrip().startswith("# "):
            v.err(rel, "body must start with a '# Title' heading")
        heads = headings(note.body)
        if note.status in DONE and t in REQUIRED_SECTIONS:
            req = REQUIRED_SECTIONS[t]
            missing = [h for h in req if h not in heads]
            if missing:
                v.err(rel, f"status {note.status} but missing sections: {missing}")
            elif [h for h in heads if h in req] != req:
                v.err(rel, f"required sections out of order; expected {req}")
        elif t in TOPIC_TYPES and "Learning objectives" not in heads:
            v.err(rel, "every topic needs '## Learning objectives', even as a seed")
        cards = parse_cards(v, note, offset)
        prefix = str(v.sections.get(note.section, {}).get("prefix", ""))
        for cid, _, _ in cards:
            if prefix and not cid.startswith(prefix + "-"):
                v.err(rel, f"card id '{cid}' must start with '{prefix}-'")
            if cid in card_ids:
                v.err(rel, f"duplicate card id '{cid}' (also {card_ids[cid]})")
            card_ids[cid] = rel
        if note.status in DONE and t in MIN_CARDS and len(cards) < MIN_CARDS[t]:
            v.err(
                rel,
                f"status {note.status} needs at least {MIN_CARDS[t]} cards, has {len(cards)}",
            )
        check_style(v, rel, note.body, offset)
        check_links(v, note.path, note.body, offset, strict_siblings)
    for extra in sorted(
        set(v.root.glob("*.md")) | {p for f in v.sections for p in [v.root / f / "README.md"] if p.exists()}
    ):
        text = extra.read_text(encoding="utf-8")
        _, body, _ = parse_frontmatter(text)
        if not text.startswith("---\n"):
            body = text
        offset = text.count("\n", 0, len(text) - len(body))
        rel = extra.relative_to(v.root).as_posix()
        check_style(v, rel, body, offset)
        check_links(v, extra, body, offset, strict_siblings)
    check_cycles(v)
    for rel, expected in generated(v).items():
        path = v.root / rel
        if not path.exists() or path.read_text(encoding="utf-8") != expected:
            v.err(rel, "generated content is stale; run 'python3 tools/vault.py index'")


def check_cycles(v: Vault) -> None:
    graph = {n.id: [p for p in n.meta.get("prereqs", []) if isinstance(n.meta.get("prereqs"), list)] for n in v.notes}
    state: dict[str, int] = {}

    def visit(node: str, stack: list[str]) -> None:
        state[node] = 1
        for nxt in graph.get(node, []):
            if state.get(nxt) == 1:
                v.err("prereqs", "cycle: " + " -> ".join([*stack, node, nxt]))
            elif nxt in graph and not state.get(nxt):
                visit(nxt, [*stack, node])
        state[node] = 2

    for node in graph:
        if not state.get(node):
            visit(node, [])


# ---------- generation ----------


def relpath(target: Path, start: Path) -> str:
    return Path(os.path.relpath(target, start)).as_posix()


def section_title(v: Vault, folder: str) -> str:
    return str(v.sections.get(folder, {}).get("title", folder[3:].replace("-", " ")))


def moc_table(v: Vault, folder: str) -> str:
    rows = [
        "| # | Note | Type | Tier | Hours | Status | Prerequisites |",
        "| ---: | :--- | :--- | :--- | ---: | :--- | :--- |",
    ]
    ids = v.by_id()
    here = v.root / folder
    for n in sorted((n for n in v.notes if n.section == folder), key=lambda n: n.order):
        pre = ", ".join(
            f"[{ids[p].title}]({relpath(ids[p].path, here)})" for p in n.meta.get("prereqs", []) if p in ids
        )
        hours = n.meta.get("est_hours", "")
        rows.append(
            f"| {n.order:02d} | [{n.title}]({relpath(n.path, here)}) | {n.type} | {n.meta.get('tier', '')} "
            f"| {hours} | {n.status} | {pre or '-'} |"
        )
    total = sum(float(n.meta.get("est_hours", 0) or 0) for n in v.notes if n.section == folder)
    done = sum(1 for n in v.notes if n.section == folder and n.status in DONE)
    count = sum(1 for n in v.notes if n.section == folder)
    rows.append("")
    rows.append(f"{count} notes, {done} solid, about {total:g} hours of focused study.")
    return "\n".join(rows)


def catalog(v: Vault) -> str:
    rows = [
        "| Section | Notes | Solid | Hours | What it covers |",
        "| :--- | ---: | ---: | ---: | :--- |",
    ]
    for folder in sorted(v.sections):
        if folder == "00-Start-Here":
            continue
        notes = [n for n in v.notes if n.section == folder]
        hours = sum(float(n.meta.get("est_hours", 0) or 0) for n in notes)
        done = sum(1 for n in notes if n.status in DONE)
        blurb = str(v.sections[folder].get("summary", ""))
        rows.append(
            f"| [{section_title(v, folder)}]({folder}/README.md) | {len(notes)} | {done} | {hours:g} | {blurb} |"
        )
    topics = v.topics
    rows.append("")
    rows.append(
        f"{len(topics)} topics, {sum(1 for n in topics if n.status in DONE)} solid, "
        f"{sum(1 for n in v.notes if n.type == 'reference')} references."
    )
    return "\n".join(rows)


def topo_order(v: Vault, notes: list[Note]) -> list[Note]:
    """Prerequisites first; ties broken by section then order, so paths read like the syllabus."""
    ids = {n.id for n in notes}
    by_id = v.by_id()
    key = {n.id: (n.section, n.order) for n in v.notes}
    indeg = {n.id: 0 for n in notes}
    children: dict[str, list[str]] = defaultdict(list)
    for n in notes:
        for p in n.meta.get("prereqs", []):
            if p in ids:
                indeg[n.id] += 1
                children[p].append(n.id)
    ready = sorted((i for i, d in indeg.items() if d == 0), key=lambda i: key[i])
    out: list[Note] = []
    while ready:
        cur = ready.pop(0)
        out.append(by_id[cur])
        for c in children[cur]:
            indeg[c] -= 1
            if indeg[c] == 0:
                ready.append(c)
        ready.sort(key=lambda i: key[i])
    return out


def learning_paths(v: Vault, existing: str) -> str:
    checked = set(re.findall(r"^- \[[xX]\] \[[^\]]*\]\(([^)]+)\)", existing, re.MULTILINE))
    here = v.root / "00-Start-Here"
    parts = []
    for track, title in TRACK_TITLES.items():
        notes = [n for n in v.topics if track in n.meta.get("track", [])]
        ordered = topo_order(v, notes)
        hours = sum(float(n.meta.get("est_hours", 0) or 0) for n in ordered)
        parts.append(f"### {title}")
        parts.append("")
        parts.append(f"{len(ordered)} topics, about {hours:g} hours.")
        parts.append("")
        for n in ordered:
            link = relpath(n.path, here)
            box = "x" if link in checked else " "
            parts.append(f"- [{box}] [{n.title}]({link}) - {section_title(v, n.section)}, {n.meta.get('tier', '')}")
        parts.append("")
    return "\n".join(parts).rstrip()


def canvas(v: Vault) -> str:
    """JSON Canvas map: one group per section, one file node per note, edges for prerequisites."""
    nodes, edges = [], []
    col_w, node_w, node_h, gap = 420, 360, 60, 20
    folders = [f for f in sorted(v.sections) if f != "00-Start-Here"]
    per_row = 5
    max_rows = [0] * ((len(folders) + per_row - 1) // per_row)
    for i, f in enumerate(folders):
        count = sum(1 for n in v.notes if n.section == f)
        max_rows[i // per_row] = max(max_rows[i // per_row], count)
    y_base, row_y = 0, []
    for rows in max_rows:
        row_y.append(y_base)
        y_base += rows * (node_h + gap) + 160
    for i, f in enumerate(folders):
        notes = sorted((n for n in v.notes if n.section == f), key=lambda n: n.order)
        x, y = (i % per_row) * col_w, row_y[i // per_row]
        h = max(1, len(notes)) * (node_h + gap) + 60
        nodes.append(
            {
                "id": f"g-{f}",
                "type": "group",
                "label": section_title(v, f),
                "x": x - 20,
                "y": y - 50,
                "width": node_w + 40,
                "height": h,
            }
        )
        for j, n in enumerate(notes):
            nodes.append(
                {
                    "id": n.id,
                    "type": "file",
                    "file": n.rel,
                    "x": x,
                    "y": y + j * (node_h + gap),
                    "width": node_w,
                    "height": node_h,
                }
            )
    ids = {n.id for n in v.notes}
    for n in v.notes:
        for p in n.meta.get("prereqs", []):
            if p in ids:
                edges.append(
                    {
                        "id": f"{p}--{n.id}",
                        "fromNode": p,
                        "fromSide": "right",
                        "toNode": n.id,
                        "toSide": "left",
                        "toEnd": "arrow",
                    }
                )
    return json.dumps({"nodes": nodes, "edges": edges}, indent=1) + "\n"


def replace_block(text: str, start: str, end: str, content: str) -> str:
    if start not in text or end not in text:
        return text
    head, _, rest = text.partition(start)
    _, _, tail = rest.partition(end)
    return f"{head}{start}\n{content}\n{end}{tail}"


def generated(v: Vault) -> dict[str, str]:
    out: dict[str, str] = {}
    for folder in v.sections:
        readme = v.root / folder / "README.md"
        if folder != "00-Start-Here" and readme.exists():
            text = readme.read_text(encoding="utf-8")
            out[readme.relative_to(v.root).as_posix()] = replace_block(text, MOC_START, MOC_END, moc_table(v, folder))
    root_readme = v.root / "README.md"
    if root_readme.exists():
        out["README.md"] = replace_block(
            root_readme.read_text(encoding="utf-8"),
            CATALOG_START,
            CATALOG_END,
            catalog(v),
        )
    paths = v.root / "00-Start-Here" / "Learning-Paths.md"
    if paths.exists():
        text = paths.read_text(encoding="utf-8")
        out[paths.relative_to(v.root).as_posix()] = replace_block(text, PATHS_START, PATHS_END, learning_paths(v, text))
    out["00-Start-Here/Curriculum-Map.canvas"] = canvas(v)
    return out


# ---------- flashcards ----------


def export_cards(v: Vault) -> dict[str, int]:
    """Write _flashcards/<prefix>.md in Spaced Repetition multi-line format, keeping review history."""
    deck_dir = v.root / "_flashcards"
    deck_dir.mkdir(exist_ok=True)
    counts: dict[str, int] = {}
    for folder, meta in sorted(v.sections.items()):
        prefix = meta.get("prefix")
        if not prefix:
            continue
        deck = deck_dir / f"{prefix}.md"
        history: dict[str, str] = {}
        if deck.exists():
            for block in deck.read_text(encoding="utf-8").split("\n\n"):
                m = re.match(r"([a-z0-9-]+) \| ", block)
                sr = re.search(r"<!--SR:[^>]*-->", block)
                if m and sr:
                    history[m.group(1)] = sr.group(0)
        lines = [f"#flashcards/{folder[3:].lower()}", ""]
        n_cards = 0
        for note in sorted((n for n in v.notes if n.section == folder), key=lambda n: n.order):
            scratch = Vault(v.root)
            for cid, prompt, answer in parse_cards(scratch, note, 0):
                body = [a for a in answer if a]
                src = relpath(note.path, deck_dir)
                lines += [
                    f"{cid} | {prompt}",
                    "?",
                    *body,
                    f"Source: [{note.title}]({src})",
                ]
                if cid in history:
                    lines.append(history[cid])
                lines.append("")
                n_cards += 1
        deck.write_text("\n".join(lines), encoding="utf-8")
        counts[prefix] = n_cards
    return counts


# ---------- cli ----------


def stats(v: Vault) -> None:
    by = defaultdict(lambda: defaultdict(int))
    words = 0
    for n in v.notes:
        by[n.section][n.status] += 1
        words += len(n.body.split())
    print(f"{'section':40} {'seed':>5} {'draft':>5} {'solid':>5} {'canon':>5}")
    for s in sorted(by):
        c = by[s]
        print(f"{s:40} {c['seed']:5} {c['draft']:5} {c['solid']:5} {c['canonical']:5}")
    total = defaultdict(int)
    for c in by.values():
        for k, x in c.items():
            total[k] += x
    print(f"total: {len(v.notes)} notes, {dict(total)}, {words} words")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="validate the vault")
    c.add_argument(
        "--strict-siblings",
        action="store_true",
        help="verify sibling-repo links against local clones",
    )
    c.add_argument(
        "--only",
        nargs="+",
        metavar="PATH",
        help="report only errors under these paths; skips generated-index freshness",
    )
    sub.add_parser("index", help="regenerate generated blocks and the canvas")
    sub.add_parser("cards", help="export question cards for the Spaced Repetition plugin")
    sub.add_parser("stats", help="progress summary")
    args = ap.parse_args(argv)
    v = load()
    if args.cmd == "check":
        check(v, strict_siblings=args.strict_siblings)
        if args.only:
            prefixes = tuple(p.rstrip("/") for p in args.only)
            v.errors = [e for e in v.errors if e.startswith(prefixes) and "generated content is stale" not in e]
        for e in v.errors:
            print(e)
        print(f"check: {len(v.notes)} notes, {len(v.errors)} error(s)")
        return 1 if v.errors else 0
    if args.cmd == "index":
        changed = 0
        for rel, content in generated(v).items():
            p = v.root / rel
            if not p.exists() or p.read_text(encoding="utf-8") != content:
                p.write_text(content, encoding="utf-8")
                changed += 1
                print(f"updated {rel}")
        print(f"index: {changed} file(s) updated")
        return 0
    if args.cmd == "cards":
        counts = export_cards(v)
        print(f"cards: {sum(counts.values())} cards in {len(counts)} decks under _flashcards/")
        return 0
    stats(v)
    return 0


if __name__ == "__main__":
    sys.exit(main())
