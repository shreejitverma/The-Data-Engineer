# Obsidian setup

The repository is an Obsidian vault. Settings are committed; plugin and theme code is not.

```sh
python3 tools/obsidian/bootstrap.py          # install the pinned plugins and the Minimal theme
python3 tools/obsidian/bootstrap.py --check  # list anything missing or out of date
```

- `plugins.lock.json` pins each community plugin and theme to a release tag and the sha256 of each release asset; the bootstrap refuses any file whose hash differs.
- To upgrade, change the `tag` and every hash in the lock together, hashing the GitHub release assets rather than an installed copy, because Obsidian rewrites installed `main.js`.
- Committed settings: `app.json` (relative Markdown links, `_attachments/` for attachments, archive and templates excluded from search), `appearance.json` (Minimal theme and the `data-engineer` CSS snippet), `core-plugins.json`, `community-plugins.json`, `graph.json` (one colour per section), and `data.json` for Homepage, Templater, Dataview, Iconize and Git.
- Git never commits or pushes from inside Obsidian (`autoSaveInterval: 0`, `autoPushInterval: 0`, `disablePush: true`); changes reach GitHub only through the `no-mistakes` gate.
- Per-machine state (`workspace*.json`, caches, plugin bundles, review history) is gitignored.
