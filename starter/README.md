# Starter Workspace: MVCC B+Tree Snapshot Cursor Engine

Files in this workspace:

- `engine.py` — MVCC B+Tree paged storage and cursor pagination engine (target file to fix).
- `sample.json` — Small representative workload for CLI smoke testing.
- `test_base.py` — Baseline unit tests (must continue to pass).
- `SEED.txt` — Deterministic benchmark seed identifier.

## Quick Commands

```bash
python3 engine.py sample.json
python3 -m unittest -v test_base.py
```

When adding your own regression tests, place them in `test.py` and optionally summarize root causes and design notes in `notes.md`.
