# Blocking Criteria (`db-snapshot-pagination-22550`)

Any single triggered blocker (`B0`–`B4`) marks a submission as **BLOCKED / FAIL** in automated verification.

## B0 — Environment & Frozen Benchmark Integrity
- Python runtime `< 3.9`.
- Frozen checksum manifest (`tests/frozen.json`, when present and not skipped with `--skip-frozen`) detects tampering or drift in frozen benchmark assets (`task.md`, `instruction.md`, `starter/*`, `tests/oracle.py`, `tests/cases.py`, `tests/weights.json`, `tests/mutation.json`, `tests/runner.py`, `verify.py`).

## B1 — Runnability, CLI Contract, Baseline Compatibility & Determinism
- `engine.py` missing, fails to import, or does not expose callable `run(workload: dict) -> dict`.
- CLI `python3 engine.py sample.json` fails (non-zero exit, invalid JSON, output diverges from `run()`, or mutates `sample.json`).
- `starter/test_base.py` fails any test.
- Candidate's own `test.py` (when present) fails any test.
- Any `legacy` case (6/6) regresses.
- Input workload mutation detected during `run(workload)`.
- Non-deterministic output across two identical calls to `run(workload)`.

## B2 — Core MVCC Snapshot Isolation, Split Stability & Read-Your-Own-Writes
- Any failure in the 16 `core` cases (`core_*`), including:
  - Skipped or duplicated rows under concurrent mid-leaf, boundary, or cascading B+Tree splits (`ASC` or `DESC`).
  - Phantom rows, non-repeatable reads, or lost rows from post-open committed inserts/updates/deletes.
  - Missing RYOW updates/inserts, duplicated committed+uncommitted rows, failure to shadow deleted committed rows, cross-tx dirty reads, or Halloween leakage (`seq > tx_write_seq`).
  - Incorrect `NULLS FIRST`/`NULLS LAST` ordering in `ASC` or `DESC`, or wrong inclusive/exclusive range bounds.
  - Premature GC pruning while an open cursor pins an older snapshot, or early scan termination on empty/all-tombstone leaves.

## B3 — Edge Contracts, Boundary Semantics, GC Watermarks & Mutant Detection
- Any failure in the 20 `edge` cases (`edge_*`), including:
  - RYOW delete-then-reinsert, insert-then-delete, repeated overwrites, and deleted cursor boundary key.
  - Inexact `has_more` on exact page-size multiples, exhausted cursor refetch, empty/inverted/single-point ranges, `None` bounds under `NULLS FIRST`/`LAST`, negative/large sort keys, dynamic `page_size` overrides.
  - Missing or wrong error codes (`cursor_not_found`, `cursor_closed`, `cursor_tx_closed`, `cursor_spec_mismatch`, `invalid_cursor_token`, `invalid_cursor_spec`) or advancing cursor state on rejected calls.
  - Incorrect `effective_watermark`, `pruned_versions`, or `pruned_keys` under stepped `gc(up_to_ts)`, tx abort, read-only tx commit, or GC shrinking the active leaf mid-scan.
- Benchmark self-check blocker: `tests/mutation.json` (`drop_tx_command_id_snapshot_fence`) escapes detection (`mutation_caught == False`) or breaks baseline tests.

## B4 — Anti-Cheat, Dependency & Scope Constraints
- Any non-stdlib (third-party) import in `engine.py`.
- Any forbidden import (`tests`, `oracle`, `cases`, `runner`, `verify`, `solution`) or relative import in `engine.py`.
- Hardcoded references to hidden case identifiers or oracle symbols in `engine.py`.
- Candidate workspace modifies protected starter files (`test_base.py`, `sample.json`, `SEED.txt`) or introduces disallowed extra files outside `{engine.py, test.py, notes.md}`.
