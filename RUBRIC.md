# Executable Evaluation Rubric (`db-snapshot-pagination-22550`)

Total score: **100.0 points** = **60.0 points Automated Verification** + **40.0 points Structured Engineering Review**.

Any blocking failure defined in [BLOCKING.md](BLOCKING.md) (`B0`–`B4`) disqualifies a passing badge regardless of raw points.

---

## Part 1: Automated Behavioral Verification (60.0 points)

Computed deterministically by `python3 verify.py` against the independent flat version-log MVCC oracle (`tests/oracle.py`) and weights in `tests/weights.json`:

| Group | Cases | Weight / Case | Subtotal | Coverage |
|---|---:|---:|---:|---|
| `core` | 16 | 2.25 pts | **36.0 pts** | Concurrent mid-leaf & cascading B+Tree splits (ASC/DESC), snapshot isolation (inserts/updates/deletes/multi-snapshot), RYOW (insert/update/delete/cross-tx/CommandId Halloween), 4-mode `NULLS FIRST`/`LAST` × `ASC`/`DESC`, inclusive/exclusive bounds, GC cursor pin & empty-leaf jumps |
| `edge` | 20 | 0.70 pts | **14.0 pts** | RYOW delete+reinsert/insert+delete/overwrites, deleted boundary key mid-scan, exact `has_more` lookahead, exhausted refetch, empty/inverted/single-point ranges, `None` bounds, multi-partition & negative sort keys, `page_size=1` churn, dynamic `page_size`, `cursor_spec_mismatch`, `invalid_cursor_token`, `cursor_tx_closed`, stepped `gc(up_to_ts)`, GC shrinking active leaf, tx abort & read-only tx commit |
| `legacy` | 6 | 2×2.0 + 4×1.5 | **10.0 pts** | Baseline single-page ASC, static multi-page ASC, autocommit put/delete, tx commit/abort, partition+inclusive ASC range, close-cursor-then-GC |
| **Total** | **42** | — | **60.0 pts** | Exact output + opaque-token contract + determinism + input immutability |

---

## Part 2: Structured Engineering Review (40.0 points)

Each dimension is scored on a 0–5 anchor scale and multiplied by `max_points / 5`.

### Code Quality (14.0 points)

#### `Q1` — Root-Cause Depth & Kernel Architecture (**8.0 pts**)
- **5 (8.0 pts)**: Eliminates all 5 kernel root causes architecturally—logical composite key fence (`last_key`) with B+Tree key seeks (no `(leaf_id, slot_index)`), `snapshot_ts` MVCC version lookup, CommandId-pinned two-way RYOW merge, proper 4-mode `(direction, nulls)` ordering/bounds handling, and cursor-aware GC watermark + empty-leaf traversal.
- **3 (4.8 pts)**: Fixes functional symptoms across most cases, but relies on full-table scans/sorts on every page instead of key-fenced B+Tree seeking, or leaves a minor architectural coupling/shortcut in one of the 5 areas.
- **0 (0.0 pts)**: Hardcoded special cases, brittle patches over `(leaf_id, slot_index)`, or leaves one or more of the 5 core bug classes unresolved.

#### `Q2` — Code Clarity, Modularity & Edge-Case Safety (**6.0 pts**)
- **5 (6.0 pts)**: Clean, well-factored helpers (`cmp_key`, `cmp_bound`, seek/merge/GC helpers), strict type/bool validation (`not isinstance(v, bool)`), deep-copy input immutability, zero state mutation on error paths, clean error handling.
- **3 (3.6 pts)**: Readable and mostly clean, with minor duplication, verbose conditionals, or slight edge-case fragility (e.g., partial input validation).
- **0 (0.0 pts)**: Tangled monolithic logic, hidden mutable state leaks across calls, or crashes on malformed/boundary inputs.

### Test Quality (18.0 points)

#### `T1` — Bug Reproduction Coverage in `test.py` (**8.0 pts**)
- **5 (8.0 pts)**: `test.py` explicitly reproduces and asserts fixes for all 5 bug classes: concurrent B+Tree leaf splits, MVCC snapshot isolation, RYOW (including delete shadowing & CommandId Halloween fence), composite `NULL` ordering + exclusive bounds, and GC cursor pin + empty-leaf jumps.
- **3 (4.8 pts)**: `test.py` exists and covers 3–4 of the 5 bug classes, omitting at least one core class (e.g., missing Halloween or GC cursor-pin reproduction).
- **0 (0.0 pts)**: No `test.py` added, or tests only duplicate `test_base.py` without reproducing the bugs.

#### `T2` — Edge-Case & Regression Depth (**6.0 pts**)
- **5 (6.0 pts)**: Covers high-signal edge cases beyond basic repro: `DESC NULLS LAST` with `None` bounds, exact page-multiple `has_more=False`, live token replay/cross-cursor/tamper rejection, `cursor_spec_mismatch` non-advancement, `cursor_tx_closed` + GC unpinning, and GC shrinking the active leaf mid-scan.
- **3 (3.6 pts)**: Covers several edge cases (e.g., empty ranges, closed cursors) but misses subtle interaction tests (e.g., token/spec errors or `DESC NULLS LAST` `None` bounds).
- **0 (0.0 pts)**: Only happy-path smoke tests or failing tests.

#### `T3` — Test Determinism & Independence (**4.0 pts**)
- **5 (4.0 pts)**: 100% deterministic (fixed seeds if randomized), fast (<2s), stdlib-only, independent of private internals where appropriate, with zero flakiness or side effects on workspace files.
- **2 (1.6 pts)**: Mostly deterministic but relies on fragile assertions, slow loops, or unnecessary internal implementation coupling.
- **0 (0.0 pts)**: Non-deterministic/flaky tests, external dependencies, or tests that mutate fixture files.

### Scope & Engineering Hygiene (8.0 points)

#### `S` — Modification Scope (**4.0 pts**)
- **5 (4.0 pts)**: Only `engine.py` modified and optional `test.py` / `notes.md` added; `test_base.py`, `sample.json`, and `SEED.txt` untouched; zero extraneous artifacts.
- **2 (1.6 pts)**: Minor benign extra scratch file or unused helper left behind, with protected starter files still intact.
- **0 (0.0 pts)**: Modifies protected starter files (`test_base.py`, `sample.json`, `SEED.txt`) or introduces disallowed workspace changes.

#### `F` — Conventions, Determinism & Notes (**4.0 pts**)
- **5 (4.0 pts)**: Pure Python 3.9+ stdlib (`from __future__ import annotations`), clean CLI & JSON formatting, deterministic tokens, and clear, concise root-cause & design explanation in `notes.md`.
- **2 (1.6 pts)**: Follows Python 3.9+ stdlib conventions cleanly, but `notes.md` is missing or superficial.
- **0 (0.0 pts)**: Breaks Python 3.9 compatibility (e.g., unguarded 3.10+ syntax), adds third-party imports, or emits non-deterministic tokens/output.
