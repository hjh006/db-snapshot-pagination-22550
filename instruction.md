# Task: Fix Snapshot-Isolated MVCC B+Tree Cursor Pagination Bugs

## Background

You are given a starter workspace containing a pure-Python (stdlib-only, Python 3.9+) MVCC B+Tree paged storage and cursor pagination engine (`engine.py`).

While basic single-page and static multi-page ascending scans currently pass the baseline tests in `test_base.py`, the engine suffers from multiple subtle database-kernel defects under concurrent writes, B+Tree leaf splits, active transaction overlays, composite key ordering with `NULL` values, reverse pagination, exclusive range bounds, cursor validation, and MVCC garbage collection (GC).

Your goal is to diagnose and fix all defects in `engine.py` so that the engine strictly satisfies the full specification below without breaking baseline behavior.

## Workspace & Allowed Changes

Files provided in the workspace:
- `engine.py` — MVCC B+Tree storage and cursor pagination engine (**primary file to modify**).
- `test_base.py` — Baseline unit tests (must remain **unmodified** and continue to pass).
- `sample.json` — Sample workload for CLI smoke testing (must remain **unmodified**).
- `SEED.txt` — Benchmark seed identifier (must remain **unmodified**).
- `README.md` — Workspace quick reference.

Allowed file changes:
- **Required**: modify `engine.py` to fix all bugs.
- **Optional (recommended)**: add standalone unit/regression tests in `test.py` and concise root-cause/design notes in `notes.md`.
- **Forbidden**: modifying `test_base.py`, `sample.json`, or `SEED.txt`; adding third-party dependencies (must use Python 3.9+ standard library only).

## Public API & CLI Contract

### Python API
`engine.py` must expose:
```python
def run(workload: dict) -> dict:
    ...
```
- Must **not mutate** the input `workload` dictionary (at any nesting depth).
- Must be **100% deterministic**: invoking `run(workload)` twice with identical input must produce identical JSON output (including deterministic continuation tokens—do not use random UUIDs or wall-clock timestamps).

### CLI
```bash
python3 engine.py <workload.json>
```
- Reads UTF-8 JSON from `<workload.json>` without modifying the input file.
- Prints the JSON result of `run(workload)` to `stdout` and exits with code `0`.

---

## Detailed Specification

### 1. Data Model & Initial State

Input workload JSON structure:
```json
{
  "config": {
    "leaf_capacity": 4,
    "internal_capacity": 4
  },
  "initial_rows": [
    {
      "key": {"partition_key": "p1", "sort_key": 10, "row_id": "r01"},
      "value": "v1"
    }
  ],
  "ops": [ ... ]
}
```
- `config`: optional (`leaf_capacity` defaults to `4`, `internal_capacity` defaults to `4`; both integers `>= 2`).
- Every row is indexed by a composite key `(partition_key, sort_key, row_id)`:
  - `partition_key`: non-null `str`
  - `sort_key`: `int | None` (nullable integer)
  - `row_id`: non-null `str`
- `initial_rows`: optional list of `{"key": ..., "value": ...}` loaded into the B+Tree at committed version timestamp `ts = 1`. The database starts with `commit_ts = 1` (even if `initial_rows` is empty).
- Output format:
  ```json
  {
    "results": [ ... one result dict per op in ops ... ],
    "final_commit_ts": 5
  }
  ```

### 2. Composite Key Ordering & Range Bounds

For a cursor with `direction` (`"ASC"` or `"DESC"`, default `"ASC"`) and `nulls` (`"FIRST"` or `"LAST"`, default `"FIRST"`), define the strict total order `cmp_key(a, b, direction, nulls)`:

1. Compare `a.partition_key` vs `b.partition_key`:
   - If different: ascending in `"ASC"`, descending in `"DESC"`.
2. Compare `a.sort_key` vs `b.sort_key`:
   - If both are `None`: equal on `sort_key`, proceed to step 3.
   - If `a.sort_key is None`: `a < b` when `nulls == "FIRST"`, else `a > b` when `nulls == "LAST"`.
   - If `b.sort_key is None`: `a > b` when `nulls == "FIRST"`, else `a < b` when `nulls == "LAST"`.
   - If both are `int` and unequal: ascending in `"ASC"`, descending in `"DESC"`.
3. Compare `a.row_id` vs `b.row_id`:
   - If different: ascending in `"ASC"`, descending in `"DESC"`.
4. Otherwise return `0`.

Note that `NULLS FIRST` / `NULLS LAST` always determines whether `None` appears **before** or **after** non-null `sort_key` values within each `partition_key`, in **both** `"ASC"` and `"DESC"` directions (i.e., `"DESC"` + `"NULLS FIRST"` yields `None` values first with `row_id DESC`, followed by non-null `sort_key` values from highest to lowest).

#### Range Bounds (`partition_key`, `min_key`, `max_key`, `min_inclusive`, `max_inclusive`)
Define canonical bound comparison `cmp_bound(k, bound, nulls) = cmp_key(k, bound, "ASC", nulls)`:
- `min_key` is always the lower bound under `cmp_bound`; `max_key` is always the upper bound under `cmp_bound`, regardless of scan `direction`.
- A key `k` is in range iff all of the following hold:
  1. `partition_key is None` or `k.partition_key == partition_key`.
  2. `min_key is None` or (`cmp_bound(k, min_key, nulls) >= 0` if `min_inclusive` else `> 0`).
  3. `max_key is None` or (`cmp_bound(k, max_key, nulls) <= 0` if `max_inclusive` else `< 0`).
- If the bounds define an empty range (e.g. `cmp_bound(min_key, max_key, nulls) > 0`, or equal bounds where not both are inclusive), the cursor returns 0 rows cleanly.
- Matching rows are returned in `cmp_key(..., direction, nulls)` order.

### 3. MVCC Transactions & Read-Your-Own-Writes (RYOW)

- **`begin`**: `{"op": "begin", "tx": "t1"}`
  - If `tx` is already active: `{"op": "begin", "ok": false, "tx": "t1", "error": "tx_already_active"}`.
  - Otherwise starts active transaction `t1` with `snapshot_ts = commit_ts` and `write_seq = 0`.
  - Returns `{"op": "begin", "ok": true, "tx": "t1", "snapshot_ts": <int>}`.
- **`put`** / **`delete`**: `{"op": "put", "key": ..., "value": ..., "tx": optional}` / `{"op": "delete", "key": ..., "tx": optional}`
  - When `tx` is omitted or `null` (autocommit): increments `commit_ts += 1`, appends committed version `(commit_ts, is_delete, value)` into the B+Tree (a committed `delete` always records a tombstone at `commit_ts`), and returns `{"op": "put"|"delete", "ok": true, "tx": null, "commit_ts": <int>}`.
  - When `tx` is specified:
    - If `tx` is not active: returns `{"op": ..., "ok": false, "tx": tx, "error": "tx_not_active"}`.
    - Otherwise increments `tx.write_seq += 1`, buffers the uncommitted write `(tx.write_seq, key, is_delete, value)` in `tx`, and returns `{"op": ..., "ok": true, "tx": tx, "commit_ts": null}`.
- **`commit`**: `{"op": "commit", "tx": "t1"}`
  - If `tx` is not active: `{"op": "commit", "ok": false, "tx": tx, "error": "tx_not_active"}`.
  - If `tx` performed at least one buffered write: increments `commit_ts += 1` and commits the latest buffered state per key in `tx` into the B+Tree at `version_ts = commit_ts`.
  - If `tx` performed no writes (read-only): `commit_ts` is **not** incremented and response has `"commit_ts": null`.
  - Marks `tx` committed. Any open cursor bound to `tx` can no longer fetch (and no longer pins GC).
  - Returns `{"op": "commit", "ok": true, "tx": tx, "commit_ts": <int|null>}`.
- **`abort`**: `{"op": "abort", "tx": "t1"}`
  - If `tx` is not active: `{"op": "abort", "ok": false, "tx": tx, "error": "tx_not_active"}`.
  - Discards all buffered writes, marks `tx` aborted, invalidates `tx`-owned cursors (releasing their GC pin).
  - Returns `{"op": "abort", "ok": true, "tx": tx}`.

### 4. Snapshot-Isolated Cursors & Pagination

- **`open_cursor`**:
  ```json
  {
    "op": "open_cursor",
    "cursor_id": "c1",
    "tx": null,
    "partition_key": null,
    "min_key": null,
    "max_key": null,
    "min_inclusive": true,
    "max_inclusive": true,
    "direction": "ASC",
    "nulls": "FIRST",
    "page_size": 10
  }
  ```
  - Error checks:
    - `cursor_id` already open: `{"op": "open_cursor", "ok": false, "cursor_id": cid, "error": "cursor_already_open"}`.
    - `tx` provided and not active: `{"op": "open_cursor", "ok": false, "cursor_id": cid, "error": "tx_not_active"}`.
    - Invalid `direction`, invalid `nulls`, or `page_size` not a positive integer (booleans are invalid): `{"op": "open_cursor", "ok": false, "cursor_id": cid, "error": "invalid_cursor_spec"}`.
  - Snapshot pinning:
    - Standalone cursor (`tx` is `null`/omitted): pins `snapshot_ts = commit_ts`.
    - Transaction-scoped cursor (`tx` is active): pins `snapshot_ts = tx.snapshot_ts` **and** `tx_write_seq = tx.write_seq` (CommandId snapshot).
  - Visibility rule for any key `k` observed by cursor `c`:
    1. If `c` belongs to transaction `tx` and `tx` wrote key `k` at any `seq <= c.tx_write_seq`, the **latest** write with `seq <= c.tx_write_seq` is authoritative:
       - If it is a `delete`, key `k` is **not visible** (shadowing any older committed version).
       - If it is a `put`, key `k` is **visible once** with that uncommitted value (overriding any older committed version).
       - Writes made by `tx` **after** `open_cursor` (`seq > c.tx_write_seq`) must **not** be visible to `c` (preventing the Halloween problem).
    2. Otherwise, choose the latest committed version of `k` with `version_ts <= c.snapshot_ts`. Key `k` is visible iff that version exists and is not a tombstone.
  - Returns:
    `{"op": "open_cursor", "ok": true, "cursor_id": cid, "snapshot_ts": <int>, "token": "<opaque non-empty deterministic str>"}`.

- **`fetch_page`**:
  `{"op": "fetch_page", "cursor_id": "c1", ...optional overrides...}`
  - Validation (in this exact order; **must not advance cursor on error**):
    1. Unknown `cursor_id` -> `"cursor_not_found"`
    2. Cursor already closed via `close_cursor` -> `"cursor_closed"`
    3. Cursor belongs to a transaction that has committed or aborted -> `"cursor_tx_closed"`
    4. Any query-spec key present in the op (`direction`, `nulls`, `partition_key`, `min_key`, `max_key`, `min_inclusive`, `max_inclusive`) differs from the cursor's pinned spec -> `"cursor_spec_mismatch"`
    5. `"token"` is present in the op and does not match the cursor's current expected continuation token (`None` once exhausted, or the latest returned `token`/`next_token` while not exhausted) -> `"invalid_cursor_token"`
    6. `"page_size"` is present and is not a positive integer (booleans are invalid) -> `"invalid_cursor_spec"`
    - Error response: `{"op": "fetch_page", "ok": false, "cursor_id": cid, "error": "<error_code>"}`.
  - Pagination semantics:
    - Continuation across pages MUST remain exact under arbitrary concurrent inserts, deletes, cascading B+Tree leaf splits, empty/all-tombstone leaves, and GC—never skipping or duplicating rows.
    - Each subsequent page returns up to `page_size` visible rows strictly after the cursor's previously returned last key under `cmp_key(k, last_key, direction, nulls) > 0`.
    - `has_more` must be **exact** (lookahead): `true` iff at least one more visible row exists after this page in the pinned snapshot and range; `false` when exact page-size multiples exhaust the range.
    - When `has_more` is `true`, `next_token` must be a fresh non-empty deterministic string distinct from prior tokens on this cursor. When `has_more` is `false`, `next_token` must be `null`.
    - Calling `fetch_page` on an already-exhausted cursor returns `{"op": "fetch_page", "ok": true, "cursor_id": cid, "rows": [], "has_more": false, "next_token": null}`.

- **`close_cursor`**: `{"op": "close_cursor", "cursor_id": "c1"}`
  - Unknown cursor -> `{"op": "close_cursor", "ok": false, "cursor_id": cid, "error": "cursor_not_found"}`.
  - Already closed -> `{"op": "close_cursor", "ok": false, "cursor_id": cid, "error": "cursor_closed"}`.
  - Otherwise closes the cursor, releases its GC snapshot pin, and returns `{"op": "close_cursor", "ok": true, "cursor_id": cid}`.

### 5. Garbage Collection (`gc`) & Tombstones

- Input: `{"op": "gc", "up_to_ts": optional int|null}`
- Safe GC watermark:
  ```
  safe_watermark = min(
      [commit_ts]
      + [tx.snapshot_ts for active tx]
      + [c.snapshot_ts for open cursor c where c is not closed and (c.tx is None or c.tx is active)]
  )
  effective_watermark = safe_watermark if up_to_ts is None else min(up_to_ts, safe_watermark)
  ```
- Pruning rule per committed key version chain (sorted by `ts` ascending):
  - Find the latest version with `ts <= effective_watermark` (the anchor). If none exists, prune nothing for this key.
  - Prune all versions strictly older than the anchor.
  - If the anchor itself is a tombstone (`is_delete == True`), prune the anchor as well.
  - If a key has zero versions remaining after pruning, remove the key entry from storage (`pruned_keys += 1`).
- Empty leaves or consecutive all-tombstone/all-future leaves left in the B+Tree must never cause premature scan termination.
- Output:
  ```json
  {
    "op": "gc",
    "ok": true,
    "effective_watermark": 3,
    "pruned_versions": 4,
    "pruned_keys": 1
  }
  ```

## Verification Tips

Run baseline checks in your workspace:
```bash
python3 -m unittest -v test_base.py
python3 engine.py sample.json
```
Add comprehensive regression tests in `test.py` covering concurrent splits, multi-snapshot isolation, RYOW (insert/update/delete/re-insert/Halloween), all 4 `(ASC/DESC) × (NULLS FIRST/LAST)` modes, inclusive/exclusive and `None` bounds, cursor validation errors, GC pinning, and empty-leaf traversal.
