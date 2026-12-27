# Root-Cause Analysis & Reference Design Notes

## Root Causes Identified in `starter/engine.py`

1. **Physical `(leaf_id, slot_index)` cursor tracking breaks under B+Tree splits and GC shifts**
   - `starter/engine.py` stored `current_leaf_id` and `slot_index` on `Cursor`.
   - Any concurrent insert that split the cursor's leaf or shifted slots before `slot_index`, or any `gc` that removed earlier entries in the same leaf, shifted physical indices—causing duplicate or skipped rows across page boundaries.
   - **Fix**: Replaced physical coordinates with a logical composite key fence (`cursor.last_key`) and B+Tree key-seeking (`seek_ge`/`seek_gt`/`seek_le`/`seek_lt`) on every `fetch_page`.

2. **Live latest version lookup instead of pinned MVCC snapshot resolution**
   - `open_cursor` recorded `snapshot_ts`, but `_op_fetch_page` read `entry.versions[-1]`, exposing post-open committed inserts, updates, and deletes (phantoms and non-repeatable reads).
   - **Fix**: Added `_resolve_committed(entry, cursor.snapshot_ts)` selecting the highest version with `ver.ts <= cursor.snapshot_ts` and suppressing tombstones.

3. **Broken Read-Your-Own-Writes (RYOW) overlay and missing CommandId isolation**
   - `starter/engine.py` naively appended `tx.writes` at the end of Page 1 without sorting/deduplicating against B+Tree rows, ignored `tx` uncommitted deletes (failing to shadow older committed versions), and did not freeze `tx.write_seq` at `open_cursor` (Halloween anomaly).
   - **Fix**: Pinned `tx_write_seq = tx.write_seq` on `open_cursor` and implemented an LSM-style two-way sorted merge (`_scan_merged`) between the B+Tree committed stream and the deduplicated `seq <= tx_write_seq` transaction overlay so own puts override, own deletes shadow, and post-open writes by the same transaction never leak.

4. **Incorrect composite ordering (`ASC`/`DESC` × `NULLS FIRST`/`NULLS LAST`), range bounds, lookahead, and validation**
   - `starter/engine.py` ignored `nulls` (walking leaves physically forward/backward), skipped `min_inclusive`/`max_inclusive` checks in `DESC`, compared bounds with fixed `NULLS FIRST`, used naive `has_more = (len(rows) == page_size)`, and omitted `cursor_tx_closed`, `cursor_spec_mismatch`, and `invalid_cursor_token` validation.
   - **Fix**: Implemented strict total order `cmp_key(a, b, direction, nulls)` and bound comparator `cmp_bound(a, b, nulls)`, partition-aware two-subrange B+Tree iteration for all 4 `(direction, nulls)` combinations (handling the non-monotonic `non-NULL -> NULL` bound boundary in `DESC NULLS LAST`), `page_size + 1` lookahead for exact `has_more`, deterministic opaque continuation tokens bound to cursor spec + page state, and full validation without mutating cursor state on error.

5. **Premature GC pruning and empty-leaf early scan termination**
   - `_op_gc` only checked `active_txs` and ignored open cursors' `snapshot_ts`, pruning versions still required by active snapshot cursors.
   - `_op_fetch_page` aborted scanning when encountering an empty leaf (`if not leaf.entries: break`) or an all-invisible leaf (`if leaf_hits == 0 and len(rows) > 0: break`).
   - **Fix**: Included all open active cursors (excluding cursors whose owning tx has already closed) in `_safe_gc_watermark()`, and made all B+Tree seek/iterators naturally traverse across arbitrarily many empty, all-tombstone, or all-future leaves.
