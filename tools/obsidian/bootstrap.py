"""Install the Obsidian community plugins and theme pinned in plugins.lock.json.

Plugin and theme bundles are not committed. This script downloads each release asset for the
pinned tag from GitHub, verifies it against the sha256 in the lock, and writes it into
.obsidian/plugins/<id>/ or .obsidian/themes/<name>/. It is idempotent: an entry whose installed
tag matches the lock is skipped. Obsidian rewrites installed main.js files, so installed copies
are tracked by a tag marker, never re-hashed.

Usage (from the repo root):
    python3 tools/obsidian/bootstrap.py            # install or update everything
    python3 tools/obsidian/bootstrap.py --check    # report what would change, exit 1 if anything would
    python3 tools/obsidian/bootstrap.py --only dataview Minimal
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LOCK = Path(__file__).with_name("plugins.lock.json")
MARKER = ".installed-tag"
TIMEOUT = 120


class BootstrapError(RuntimeError):
    pass


def fetch(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "the-data-engineer-bootstrap"})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
        return resp.read()


def install(entry: dict, target: Path) -> str:
    repo, tag, hashes = entry["repo"], entry["tag"], entry["sha256"]
    marker = target / MARKER
    if marker.exists() and marker.read_text().strip() == tag:
        return "up-to-date"
    files = {}
    for name, expected in hashes.items():
        data = fetch(f"https://github.com/{repo}/releases/download/{tag}/{name}")
        actual = hashlib.sha256(data).hexdigest()
        if actual != expected:
            raise BootstrapError(f"{entry['id']} {tag} {name}: sha256 {actual} does not match lock {expected}")
        files[name] = data
    target.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():  # write only after every file verified
        (target / name).write_bytes(data)
    marker.write_text(tag + "\n")
    return f"installed {tag}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--vault", type=Path, default=ROOT, help="vault root (default: repo root)")
    ap.add_argument(
        "--only",
        nargs="+",
        metavar="ID",
        help="limit to these plugin ids or theme names",
    )
    ap.add_argument(
        "--check",
        action="store_true",
        help="report pending installs without downloading",
    )
    args = ap.parse_args(argv)

    lock = json.loads(LOCK.read_text())
    obsidian = args.vault / ".obsidian"
    entries = [(p, obsidian / "plugins" / p["id"]) for p in lock["plugins"]]
    entries += [(t, obsidian / "themes" / t["id"]) for t in lock.get("themes", [])]
    if args.only:
        unknown = set(args.only) - {e["id"] for e, _ in entries}
        if unknown:
            print(f"error: not in lock: {', '.join(sorted(unknown))}", file=sys.stderr)
            return 2
        entries = [(e, t) for e, t in entries if e["id"] in args.only]

    pending, failed = 0, 0
    for entry, target in entries:
        marker = target / MARKER
        current = marker.read_text().strip() if marker.exists() else None
        if args.check:
            if current != entry["tag"]:
                pending += 1
                print(f"{entry['id']}: {current or 'missing'} -> {entry['tag']}")
            continue
        try:
            print(f"{entry['id']}: {install(entry, target)}")
        except (
            BootstrapError,
            OSError,
        ) as exc:  # keep going, report every failure, exit non-zero
            failed += 1
            print(f"{entry['id']}: FAILED {exc}", file=sys.stderr)
    if args.check:
        print(f"check: {pending} of {len(entries)} to install or update")
        return 1 if pending else 0
    print(f"bootstrap: {len(entries) - failed} ok, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
