from __future__ import annotations

"""100% independent flat version-log MVCC mathematical oracle.

Does NOT use a B+Tree and does NOT import starter/ or solution/.
Computes exact expected outputs directly from the mathematical MVCC,
composite-key ordering, CommandId read-your-own-writes, and GC watermark
specifications.
"""

import copy
from functools import cmp_to_key
from typing import Any, Dict, List, Optional, Tuple


KeyTuple = Tuple[str, Optional[int], str]


def _parse_key(d: Dict[str, Any]) -> KeyTuple:
    sk = d.get("sort_key")
    if sk is not None:
        if isinstance(sk, bool) or not isinstance(sk, int):
            raise ValueError("sort_key must be int or None")
    return (str(d["partition_key"]), sk, str(d["row_id"]))


def _key_to_dict(k: KeyTuple) -> Dict[str, Any]:
    return {"partition_key": k[0], "sort_key": k[1], "row_id": k[2]}


def _cmp_key(a: KeyTuple, b: KeyTuple, direction: str, nulls: str) -> int:
    if a[0] != b[0]:
        c = -1 if a[0] < b[0] else 1
        return c if direction == "ASC" else -c
    if a[1] is None or b[1] is None:
        if a[1] is None and b[1] is None:
            pass
        elif a[1] is None:
            return -1 if nulls == "FIRST" else 1
        else:
            return 1 if nulls == "FIRST" else -1
    elif a[1] != b[1]:
        c = -1 if a[1] < b[1] else 1
        return c if direction == "ASC" else -c
    if a[2] != b[2]:
        c = -1 if a[2] < b[2] else 1
        return c if direction == "ASC" else -c
    return 0


def _cmp_bound(a: KeyTuple, b: KeyTuple, nulls: str) -> int:
    return _cmp_key(a, b, "ASC", nulls)


def _pos_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def evaluate_oracle(workload: Dict[str, Any]) -> Dict[str, Any]:
    """Reference flat-log evaluation returning exact expected results (tokens abstracted)."""
    commit_ts = 1
    # Flat version log: key -> list of (ts, is_delete, value) sorted ascending by ts
    version_log: Dict[KeyTuple, List[Tuple[int, bool, Any]]] = {}

    for row in workload.get("initial_rows") or []:
        k = _parse_key(row["key"])
        version_log[k] = [(1, False, copy.deepcopy(row["value"]))]

    txs: Dict[str, Dict[str, Any]] = {}
    cursors: Dict[str, Dict[str, Any]] = {}
    results: List[Dict[str, Any]] = []

    def visible_snapshot_rows(cur: Dict[str, Any]) -> List[Tuple[KeyTuple, Any]]:
        snap_ts = cur["snapshot_ts"]
        tx_id = cur["tx_id"]
        tx_seq = cur["tx_write_seq"]

        tx_overlay: Dict[KeyTuple, Tuple[bool, Any]] = {}
        if tx_id is not None:
            tx = txs[tx_id]
            for seq, k, is_del, val in tx["writes"]:
                if seq <= tx_seq:
                    tx_overlay[k] = (is_del, val)

        all_keys = set(version_log.keys()) | set(tx_overlay.keys())
        matched: List[Tuple[KeyTuple, Any]] = []
        for k in all_keys:
            if cur["partition_key"] is not None and k[0] != cur["partition_key"]:
                continue
            if cur["min_key"] is not None:
                c = _cmp_bound(k, cur["min_key"], cur["nulls"])
                if c < 0 or (c == 0 and not cur["min_inclusive"]):
                    continue
            if cur["max_key"] is not None:
                c = _cmp_bound(k, cur["max_key"], cur["nulls"])
                if c > 0 or (c == 0 and not cur["max_inclusive"]):
                    continue

            if k in tx_overlay:
                is_del, val = tx_overlay[k]
                if not is_del:
                    matched.append((k, copy.deepcopy(val)))
                continue

            chain = version_log.get(k)
            if not chain:
                continue
            chosen: Optional[Tuple[int, bool, Any]] = None
            for ver in chain:
                if ver[0] <= snap_ts:
                    chosen = ver
                else:
                    break
            if chosen is not None and not chosen[1]:
                matched.append((k, copy.deepcopy(chosen[2])))

        matched.sort(key=cmp_to_key(lambda a, b: _cmp_key(a[0], b[0], cur["direction"], cur["nulls"])))
        return matched

    for op in workload.get("ops") or []:
        kind = op["op"]
        if kind == "begin":
            tx_id = str(op["tx"])
            if tx_id in txs and txs[tx_id]["status"] == "active":
                results.append({"op": "begin", "ok": False, "tx": tx_id, "error": "tx_already_active"})
            else:
                txs[tx_id] = {"snapshot_ts": commit_ts, "write_seq": 0, "writes": [], "status": "active"}
                results.append({"op": "begin", "ok": True, "tx": tx_id, "snapshot_ts": commit_ts})

        elif kind in ("put", "delete"):
            is_del = kind == "delete"
            k = _parse_key(op["key"])
            val = None if is_del else copy.deepcopy(op["value"])
            tx_id = op.get("tx")
            if tx_id is None:
                commit_ts += 1
                version_log.setdefault(k, []).append((commit_ts, is_del, val))
                results.append({"op": kind, "ok": True, "tx": None, "commit_ts": commit_ts})
            else:
                tx_id = str(tx_id)
                tx = txs.get(tx_id)
                if tx is None or tx["status"] != "active":
                    results.append({"op": kind, "ok": False, "tx": tx_id, "error": "tx_not_active"})
                else:
                    tx["write_seq"] += 1
                    tx["writes"].append((tx["write_seq"], k, is_del, val))
                    results.append({"op": kind, "ok": True, "tx": tx_id, "commit_ts": None})

        elif kind == "commit":
            tx_id = str(op["tx"])
            tx = txs.get(tx_id)
            if tx is None or tx["status"] != "active":
                results.append({"op": "commit", "ok": False, "tx": tx_id, "error": "tx_not_active"})
            else:
                latest: Dict[KeyTuple, Tuple[bool, Any]] = {}
                for _, k, is_del, val in tx["writes"]:
                    latest[k] = (is_del, val)
                cts: Optional[int] = None
                if latest:
                    commit_ts += 1
                    cts = commit_ts
                    for k, (is_del, val) in latest.items():
                        version_log.setdefault(k, []).append((cts, is_del, copy.deepcopy(val)))
                tx["status"] = "committed"
                results.append({"op": "commit", "ok": True, "tx": tx_id, "commit_ts": cts})

        elif kind == "abort":
            tx_id = str(op["tx"])
            tx = txs.get(tx_id)
            if tx is None or tx["status"] != "active":
                results.append({"op": "abort", "ok": False, "tx": tx_id, "error": "tx_not_active"})
            else:
                tx["writes"].clear()
                tx["status"] = "aborted"
                results.append({"op": "abort", "ok": True, "tx": tx_id})

        elif kind == "open_cursor":
            cid = str(op["cursor_id"])
            if cid in cursors and not cursors[cid]["closed"]:
                results.append({"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "cursor_already_open"})
                continue
            tx_id = op.get("tx")
            snap_ts = commit_ts
            tx_seq = 0
            if tx_id is not None:
                tx_id = str(tx_id)
                tx = txs.get(tx_id)
                if tx is None or tx["status"] != "active":
                    results.append({"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "tx_not_active"})
                    continue
                snap_ts = tx["snapshot_ts"]
                tx_seq = tx["write_seq"]
            direction = op.get("direction", "ASC")
            nulls = op.get("nulls", "FIRST")
            page_size = op.get("page_size", 10)
            if direction not in ("ASC", "DESC") or nulls not in ("FIRST", "LAST") or not _pos_int(page_size):
                results.append({"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"})
                continue
            cur = {
                "cursor_id": cid,
                "tx_id": tx_id,
                "snapshot_ts": snap_ts,
                "tx_write_seq": tx_seq,
                "partition_key": op.get("partition_key"),
                "min_key": _parse_key(op["min_key"]) if op.get("min_key") is not None else None,
                "max_key": _parse_key(op["max_key"]) if op.get("max_key") is not None else None,
                "min_inclusive": bool(op.get("min_inclusive", True)),
                "max_inclusive": bool(op.get("max_inclusive", True)),
                "direction": direction,
                "nulls": nulls,
                "page_size": page_size,
                "last_key": None,
                "closed": False,
                "exhausted": False,
                "expect_token_present": True,
            }
            cursors[cid] = cur
            results.append(
                {
                    "op": "open_cursor",
                    "ok": True,
                    "cursor_id": cid,
                    "snapshot_ts": snap_ts,
                    "token": "<OPAQUE_NON_EMPTY_STR>",
                }
            )

        elif kind == "fetch_page":
            cid = str(op["cursor_id"])
            cur = cursors.get(cid)
            if cur is None:
                results.append({"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_not_found"})
                continue
            if cur["closed"]:
                results.append({"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_closed"})
                continue
            if cur["tx_id"] is not None and txs[cur["tx_id"]]["status"] != "active":
                results.append({"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_tx_closed"})
                continue

            spec_ok = True
            if "direction" in op and op["direction"] != cur["direction"]:
                spec_ok = False
            if "nulls" in op and op["nulls"] != cur["nulls"]:
                spec_ok = False
            if "partition_key" in op and op["partition_key"] != cur["partition_key"]:
                spec_ok = False
            if "min_key" in op:
                om = _parse_key(op["min_key"]) if op["min_key"] is not None else None
                if om != cur["min_key"]:
                    spec_ok = False
            if "max_key" in op:
                om = _parse_key(op["max_key"]) if op["max_key"] is not None else None
                if om != cur["max_key"]:
                    spec_ok = False
            if "min_inclusive" in op and bool(op["min_inclusive"]) != cur["min_inclusive"]:
                spec_ok = False
            if "max_inclusive" in op and bool(op["max_inclusive"]) != cur["max_inclusive"]:
                spec_ok = False
            if not spec_ok:
                results.append({"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_spec_mismatch"})
                continue

            if "token" in op:
                # Any literal token passed in static workloads is invalid unless exhausted & None.
                if not (cur["exhausted"] and op["token"] is None):
                    results.append({"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_token"})
                    continue

            page_size = op.get("page_size", cur["page_size"])
            if not _pos_int(page_size):
                results.append({"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"})
                continue

            if cur["exhausted"]:
                results.append(
                    {
                        "op": "fetch_page",
                        "ok": True,
                        "cursor_id": cid,
                        "rows": [],
                        "has_more": False,
                        "next_token": None,
                    }
                )
                continue

            all_rows = visible_snapshot_rows(cur)
            if cur["last_key"] is not None:
                remaining = [
                    (k, v)
                    for (k, v) in all_rows
                    if _cmp_key(k, cur["last_key"], cur["direction"], cur["nulls"]) > 0
                ]
            else:
                remaining = all_rows

            has_more = len(remaining) > page_size
            page_slice = remaining[:page_size]
            if page_slice:
                cur["last_key"] = page_slice[-1][0]
            if not has_more:
                cur["exhausted"] = True

            results.append(
                {
                    "op": "fetch_page",
                    "ok": True,
                    "cursor_id": cid,
                    "rows": [{"key": _key_to_dict(k), "value": v} for k, v in page_slice],
                    "has_more": has_more,
                    "next_token": "<OPAQUE_NON_EMPTY_STR>" if has_more else None,
                }
            )

        elif kind == "close_cursor":
            cid = str(op["cursor_id"])
            cur = cursors.get(cid)
            if cur is None:
                results.append({"op": "close_cursor", "ok": False, "cursor_id": cid, "error": "cursor_not_found"})
            elif cur["closed"]:
                results.append({"op": "close_cursor", "ok": False, "cursor_id": cid, "error": "cursor_closed"})
            else:
                cur["closed"] = True
                results.append({"op": "close_cursor", "ok": True, "cursor_id": cid})

        elif kind == "gc":
            pins = [commit_ts]
            for tx in txs.values():
                if tx["status"] == "active":
                    pins.append(tx["snapshot_ts"])
            for cur in cursors.values():
                if cur["closed"]:
                    continue
                if cur["tx_id"] is not None and txs[cur["tx_id"]]["status"] != "active":
                    continue
                pins.append(cur["snapshot_ts"])
            safe = min(pins)
            up_to = op.get("up_to_ts")
            eff = safe if up_to is None else min(int(up_to), safe)

            pruned_versions = 0
            pruned_keys = 0
            dead_keys: List[KeyTuple] = []
            for k, chain in version_log.items():
                anchor = -1
                for idx, ver in enumerate(chain):
                    if ver[0] <= eff:
                        anchor = idx
                if anchor == -1:
                    continue
                cut = anchor + 1 if chain[anchor][1] else anchor
                pruned_versions += cut
                rest = chain[cut:]
                if rest:
                    version_log[k] = rest
                else:
                    dead_keys.append(k)
                    pruned_keys += 1
            for k in dead_keys:
                del version_log[k]

            results.append(
                {
                    "op": "gc",
                    "ok": True,
                    "effective_watermark": eff,
                    "pruned_versions": pruned_versions,
                    "pruned_keys": pruned_keys,
                }
            )
        else:
            raise ValueError(f"Unsupported op: {kind}")

    return {"results": results, "final_commit_ts": commit_ts}


def _strict_eq(a: Any, b: Any) -> bool:
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        if set(a.keys()) != set(b.keys()):
            return False
        return all(_strict_eq(a[k], b[k]) for k in a)
    if isinstance(a, list):
        if len(a) != len(b):
            return False
        return all(_strict_eq(x, y) for x, y in zip(a, b))
    return a == b


def compare_with_oracle(actual: Any, expected: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Compare candidate output against oracle output, validating opaque token contracts."""
    if not isinstance(actual, dict):
        return False, f"Top-level output must be dict, got {type(actual).__name__}"
    if set(actual.keys()) != {"results", "final_commit_ts"}:
        return False, f"Top-level keys mismatch: actual={sorted(actual.keys())}, expected=['final_commit_ts', 'results']"
    if actual["final_commit_ts"] != expected["final_commit_ts"]:
        return False, f"final_commit_ts mismatch: actual={actual['final_commit_ts']!r}, expected={expected['final_commit_ts']!r}"

    a_res = actual["results"]
    e_res = expected["results"]
    if not isinstance(a_res, list):
        return False, f"results must be list, got {type(a_res).__name__}"
    if len(a_res) != len(e_res):
        return False, f"results length mismatch: actual={len(a_res)}, expected={len(e_res)}"

    seen_tokens_by_cursor: Dict[str, set] = {}

    for idx, (a_item, e_item) in enumerate(zip(a_res, e_res)):
        if not isinstance(a_item, dict):
            return False, f"results[{idx}] must be dict, got {type(a_item).__name__}"
        if set(a_item.keys()) != set(e_item.keys()):
            return False, f"results[{idx}] keys mismatch: actual={sorted(a_item.keys())}, expected={sorted(e_item.keys())}"

        for field_name, e_val in e_item.items():
            a_val = a_item[field_name]
            if e_val == "<OPAQUE_NON_EMPTY_STR>":
                if not isinstance(a_val, str) or not a_val.strip():
                    return False, f"results[{idx}].{field_name} expected non-empty opaque token str, got {a_val!r}"
                cid = str(a_item.get("cursor_id", ""))
                bucket = seen_tokens_by_cursor.setdefault(cid, set())
                if a_item.get("op") == "open_cursor":
                    bucket.clear()
                if a_val in bucket:
                    return False, f"results[{idx}].{field_name} reused previous token {a_val!r} on cursor {cid!r}"
                bucket.add(a_val)
            else:
                if not _strict_eq(a_val, e_val):
                    return False, f"results[{idx}].{field_name} mismatch: actual={a_val!r}, expected={e_val!r}"

    return True, None
