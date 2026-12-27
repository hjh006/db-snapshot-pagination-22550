# Engineering Notes: MVCC B+Tree Snapshot Cursor Pagination Fixes

## Root Causes Diagnosed in Starter `engine.py`

1. **Snapshot isolation bypassed on read (`_op_fetch_page`)**:
   - Read `entry.versions[-1]` instead of the latest committed version with `ver.ts <= cursor.snapshot_ts`, exposing future committed writes and future tombstones.
2. **Physical cursor position corrupted by splits, concurrent inserts, and GC (`Cursor`, `_op_fetch_page`)**:
   - Tracked `(current_leaf_id, slot_index)` instead of a logical keyset position (`last_key`), causing duplicates/skips when B+Tree leaves split, entries shifted from earlier inserts, or GC compacted `leaf.entries`.
3. **Premature scan termination on empty or zero-hit leaves (`_op_fetch_page`)**:
   - Broke out of leaf traversal when `not leaf.entries` or when `leaf_hits == 0 and len(rows) > 0`, prematurely truncating scans across GC-emptied leaves, consecutive all-tombstone leaves, all-future leaves, or filtered/tx-shadowed leaves.
4. **Inexact `has_more` pagination indicator (`_op_fetch_page`)**:
   - Used `len(rows) == page_size and leaf is not None` without lookahead, returning `has_more: true` on exact page-size multiples with trailing tombstones/future/out-of-range keys, and ignoring remaining uncommitted writes.
5. **Broken composite key ordering and range bounds (`_in_range`, `_op_fetch_page`)**:
   - Always scanned in physical `(partition_key, None-first, sort_key, row_id)` order regardless of `nulls` (`FIRST` vs `LAST`) in both `ASC` and `DESC`.
   - Compared range bounds using `physical_tuple()` rather than `cmp_bound(k, bound, nulls) = cmp_key(k, bound, "ASC", nulls)`.
   - Ignored `min_inclusive=False` and `max_inclusive=False` whenever `direction == "DESC"`.
6. **Broken Read-Your-Own-Writes (RYOW) and CommandId isolation (`Cursor`, `_op_open_cursor`, `_op_fetch_page`)**:
   - Did not pin `tx.write_seq` at `open_cursor` time (Halloween problem).
   - Appended raw `tx.writes` once at the end of a page without ordering, deduplicating latest write per key, respecting `tx` deletes shadowing committed rows, respecting `page_size` overflow across pages, or merging with committed rows.
   - Stored `tx_id` string instead of a direct `Transaction` reference, which would mis-associate an old cursor if a `tx_id` were reused after commit/abort.
7. **Missing cursor validation rules and boolean `page_size` bug (`_op_open_cursor`, `_op_fetch_page`)**:
   - Accepted `True`/`False` as valid `page_size` (`isinstance(True, int)` is `True`).
   - Omitted `cursor_tx_closed`, `cursor_spec_mismatch` (for all 7 pinned spec keys), and `invalid_cursor_token` validation in `_op_fetch_page`, and lacked strict validation ordering.
8. **Unsafe MVCC garbage collection pinning (`_op_gc`)**:
   - Only pinned `tx.snapshot_ts` for active transactions and ignored open, non-closed standalone cursors' `snapshot_ts` (and active tx-scoped cursors), allowing GC to prune versions still required by open cursors.

## Design Changes in `starter/engine.py`

- **Exact ordering helpers**: Added `cmp_key(a, b, direction, nulls)` and `cmp_bound(a, b, nulls)`. `NULLS FIRST` / `NULLS LAST` always positions `None` before/after non-null `sort_key` values within each `partition_key` in both `ASC` and `DESC`.
- **Segment-based B+Tree keyset scanning**: Added `iter_forward_from` / `iter_backward_from` on `MVCCBTree` using length-safe `(partition_key, group)` prefix tuples (`0` = null, `1` = non-null, `2` = past-partition), so `_iter_committed_visible` visits partitions in `direction` order and each partition's `(null, non-null)` segments in `nulls` order without materializing the full table, skipping empty/tombstone/future leaves cleanly and handling non-contiguous bounds (e.g., `DESC` + `NULLS LAST` or `DESC` + `NULLS FIRST`).
- **Frozen CommandId overlay + two-way merge**: `Cursor` stores a direct `tx` reference, `tx_write_seq`, a frozen `tx_overlay` dict (latest write per key up to `tx_write_seq`), and `tx_puts_sorted` (in-range non-delete entries sorted by `cmp_key`). `_op_fetch_page` performs a strictly disjoint two-way merge between committed visible entries (skipping `tx_overlay` keys) and `tx_puts_sorted`, fetching `page_size + 1` rows for exact `has_more` lookahead and updating `last_key` (never advancing on error).
- **Deterministic continuation tokens**: SHA-256 digest incorporating `cursor_id`, monotonic `open_seq`, `snapshot_ts`, `tx_write_seq`, `direction`, `nulls`, `page_num`, and `last_key`.
- **Strict validation ordering**: Enforced exact order in `_op_open_cursor` and `_op_fetch_page` (including rejecting boolean `page_size`, strict bool/type checks on spec keys, and exact `token` matching including explicit `token: null` vs omitted `token` on active vs exhausted cursors).
- **Safe GC pinning**: Included `c.snapshot_ts` for every cursor with `not c.closed and (c.tx is None or c.tx.status == "active")`. Cleared `tx.writes` on commit as well as abort to release memory.

## Verification

- `starter/test_base.py`: 7/7 baseline tests pass.
- `starter/test.py`: 10/10 regression tests pass, covering all 4 `(ASC/DESC) × (NULLS FIRST/LAST)` modes, multi-partition/negative/zero/empty-string keys, inclusive/exclusive/empty/null-bounded ranges, cascading B+Tree splits mid-scan, RYOW and Halloween protection, `tx_id` reuse, validation precedence and token lifecycle, GC pinning and empty-leaf traversal, determinism/immutability/CLI, and 30 × 120 randomized differential tests against a brute-force oracle with full B+Tree structural invariant checks after every operation.
- `python3 engine.py sample.json`: exits `0` with deterministic JSON output.
