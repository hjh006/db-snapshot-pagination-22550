from __future__ import annotations

import copy
import functools
import json
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from engine import (
    CompositeKey,
    InternalNode,
    LeafNode,
    MVCCEngine,
    cmp_bound,
    cmp_key,
    run,
)


def _k(partition: str, sort_key: Optional[int], row_id: str) -> Dict[str, Any]:
    return {"partition_key": partition, "sort_key": sort_key, "row_id": row_id}


def _assert_btree_invariants(tc: unittest.TestCase, engine: MVCCEngine) -> None:
    tree = engine.tree
    seen_leaves: List[LeafNode] = []
    leaf_depths: set[int] = set()

    def walk(node: Any, depth: int, lo: Any, hi: Any) -> None:
        if isinstance(node, LeafNode):
            leaf_depths.add(depth)
            seen_leaves.append(node)
            tc.assertIs(tree.leaves.get(node.node_id), node)
            prev_pt = None
            for entry in node.entries:
                pt = entry.key.physical_tuple()
                if lo is not None:
                    tc.assertGreaterEqual(pt, lo)
                if hi is not None:
                    tc.assertLess(pt, hi)
                if prev_pt is not None:
                    tc.assertGreater(pt, prev_pt)
                prev_pt = pt
                prev_ts = None
                for ver in entry.versions:
                    if prev_ts is not None:
                        tc.assertGreaterEqual(ver.ts, prev_ts)
                    prev_ts = ver.ts
        else:
            tc.assertIsInstance(node, InternalNode)
            tc.assertEqual(len(node.children), len(node.keys) + 1)
            for i in range(len(node.keys) - 1):
                tc.assertLess(node.keys[i], node.keys[i + 1])
            for i, child in enumerate(node.children):
                child_lo = lo if i == 0 else node.keys[i - 1]
                child_hi = hi if i == len(node.keys) else node.keys[i]
                walk(child, depth + 1, child_lo, child_hi)

    walk(tree.root, 0, None, None)
    tc.assertEqual(len(leaf_depths), 1)
    tc.assertEqual(len(seen_leaves), len(tree.leaves))
    tc.assertIsNone(seen_leaves[0].prev_leaf)
    tc.assertIsNone(seen_leaves[-1].next_leaf)
    for i, leaf in enumerate(seen_leaves):
        if i > 0:
            tc.assertIs(leaf.prev_leaf, seen_leaves[i - 1])
        if i + 1 < len(seen_leaves):
            tc.assertIs(leaf.next_leaf, seen_leaves[i + 1])


class ReferenceOracle:
    """Naive, spec-direct MVCC reference engine for differential testing."""

    def __init__(self, initial_rows: List[Dict[str, Any]]) -> None:
        self.commit_ts = 1
        self.versions: Dict[CompositeKey, List[Tuple[int, bool, Any]]] = {}
        self.txs: Dict[str, Dict[str, Any]] = {}
        self.cursors: Dict[str, Dict[str, Any]] = {}
        self._tok_seq = 0
        for row in initial_rows:
            k = CompositeKey.from_dict(row["key"])
            self.versions.setdefault(k, []).append((1, False, copy.deepcopy(row["value"])))

    def _in_range(self, k: CompositeKey, c: Dict[str, Any]) -> bool:
        if c["partition_key"] is not None and k.partition_key != c["partition_key"]:
            return False
        if c["min_key"] is not None:
            d = cmp_bound(k, c["min_key"], c["nulls"])
            if d < 0 or (d == 0 and not c["min_inclusive"]):
                return False
        if c["max_key"] is not None:
            d = cmp_bound(k, c["max_key"], c["nulls"])
            if d > 0 or (d == 0 and not c["max_inclusive"]):
                return False
        return True

    def _visible_rows(self, c: Dict[str, Any]) -> List[Tuple[CompositeKey, Any]]:
        overlay: Dict[CompositeKey, Tuple[bool, Any]] = {}
        if c["tx"] is not None:
            for seq, k, is_del, val in c["tx"]["writes_snapshot"]:
                if seq <= c["tx_write_seq"]:
                    overlay[k] = (is_del, val)
        all_keys = set(self.versions.keys()) | set(overlay.keys())
        visible: List[Tuple[CompositeKey, Any]] = []
        for k in all_keys:
            if not self._in_range(k, c):
                continue
            if k in overlay:
                is_del, val = overlay[k]
                if not is_del:
                    visible.append((k, val))
            else:
                best = None
                for ts, is_del, val in self.versions.get(k, []):
                    if ts <= c["snapshot_ts"]:
                        best = (is_del, val)
                if best is not None and not best[0]:
                    visible.append((k, best[1]))
        visible.sort(
            key=functools.cmp_to_key(lambda a, b: cmp_key(a[0], b[0], c["direction"], c["nulls"]))
        )
        return visible

    def execute_op(self, op: Dict[str, Any]) -> Dict[str, Any]:
        kind = op["op"]
        if kind == "begin":
            tid = str(op["tx"])
            if tid in self.txs and self.txs[tid]["status"] == "active":
                return {"op": "begin", "ok": False, "tx": tid, "error": "tx_already_active"}
            self.txs[tid] = {"tx_id": tid, "snapshot_ts": self.commit_ts, "write_seq": 0, "writes": [], "status": "active"}
            return {"op": "begin", "ok": True, "tx": tid, "snapshot_ts": self.commit_ts}
        if kind in ("put", "delete"):
            k = CompositeKey.from_dict(op["key"])
            is_del = kind == "delete"
            val = None if is_del else copy.deepcopy(op["value"])
            tid = op.get("tx")
            if tid is None:
                self.commit_ts += 1
                self.versions.setdefault(k, []).append((self.commit_ts, is_del, val))
                return {"op": kind, "ok": True, "tx": None, "commit_ts": self.commit_ts}
            tx = self.txs.get(str(tid))
            if tx is None or tx["status"] != "active":
                return {"op": kind, "ok": False, "tx": str(tid), "error": "tx_not_active"}
            tx["write_seq"] += 1
            tx["writes"].append((tx["write_seq"], k, is_del, val))
            return {"op": kind, "ok": True, "tx": tx["tx_id"], "commit_ts": None}
        if kind == "commit":
            tid = str(op["tx"])
            tx = self.txs.get(tid)
            if tx is None or tx["status"] != "active":
                return {"op": "commit", "ok": False, "tx": tid, "error": "tx_not_active"}
            latest: Dict[CompositeKey, Tuple[bool, Any]] = {}
            for _, k, is_del, val in tx["writes"]:
                latest[k] = (is_del, val)
            cts = None
            if latest:
                self.commit_ts += 1
                cts = self.commit_ts
                for k, (is_del, val) in latest.items():
                    self.versions.setdefault(k, []).append((cts, is_del, copy.deepcopy(val)))
            tx["status"] = "committed"
            return {"op": "commit", "ok": True, "tx": tid, "commit_ts": cts}
        if kind == "abort":
            tid = str(op["tx"])
            tx = self.txs.get(tid)
            if tx is None or tx["status"] != "active":
                return {"op": "abort", "ok": False, "tx": tid, "error": "tx_not_active"}
            tx["writes"].clear()
            tx["status"] = "aborted"
            return {"op": "abort", "ok": True, "tx": tid}
        if kind == "open_cursor":
            cid = str(op["cursor_id"])
            if cid in self.cursors and not self.cursors[cid]["closed"]:
                return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "cursor_already_open"}
            tid = op.get("tx")
            tx = None
            snap = self.commit_ts
            wseq = 0
            if tid is not None:
                tx = self.txs.get(str(tid))
                if tx is None or tx["status"] != "active":
                    return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "tx_not_active"}
                snap = tx["snapshot_ts"]
                wseq = tx["write_seq"]
            direction = op.get("direction", "ASC")
            nulls = op.get("nulls", "FIRST")
            ps = op.get("page_size", 10)
            if direction not in ("ASC", "DESC") or nulls not in ("FIRST", "LAST") or isinstance(ps, bool) or not isinstance(ps, int) or ps <= 0:
                return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}
            self._tok_seq += 1
            tok = f"oracle_{self._tok_seq}"
            self.cursors[cid] = {
                "tx": None if tx is None else {"ref": tx, "writes_snapshot": list(tx["writes"])},
                "snapshot_ts": snap,
                "tx_write_seq": wseq,
                "partition_key": None if op.get("partition_key") is None else str(op["partition_key"]),
                "min_key": CompositeKey.from_dict(op["min_key"]) if op.get("min_key") is not None else None,
                "max_key": CompositeKey.from_dict(op["max_key"]) if op.get("max_key") is not None else None,
                "min_inclusive": bool(op.get("min_inclusive", True)),
                "max_inclusive": bool(op.get("max_inclusive", True)),
                "direction": direction,
                "nulls": nulls,
                "page_size": ps,
                "last_key": None,
                "closed": False,
                "exhausted": False,
                "token": tok,
            }
            return {"op": "open_cursor", "ok": True, "cursor_id": cid, "snapshot_ts": snap, "token": tok}
        if kind == "fetch_page":
            cid = str(op["cursor_id"])
            c = self.cursors.get(cid)
            if c is None:
                return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_not_found"}
            if c["closed"]:
                return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_closed"}
            if c["tx"] is not None and c["tx"]["ref"]["status"] != "active":
                return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_tx_closed"}
            ps = op.get("page_size", c["page_size"])
            if isinstance(ps, bool) or not isinstance(ps, int) or ps <= 0:
                return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}
            if c["exhausted"]:
                return {"op": "fetch_page", "ok": True, "cursor_id": cid, "rows": [], "has_more": False, "next_token": None}
            rows = self._visible_rows(c)
            if c["last_key"] is not None:
                rows = [r for r in rows if cmp_key(r[0], c["last_key"], c["direction"], c["nulls"]) > 0]
            has_more = len(rows) > ps
            page = rows[:ps]
            if page:
                c["last_key"] = page[-1][0]
            if not has_more:
                c["exhausted"] = True
                c["token"] = None
            else:
                self._tok_seq += 1
                c["token"] = f"oracle_{self._tok_seq}"
            return {
                "op": "fetch_page",
                "ok": True,
                "cursor_id": cid,
                "rows": [{"key": k.to_dict(), "value": copy.deepcopy(v)} for k, v in page],
                "has_more": has_more,
                "next_token": c["token"],
            }
        if kind == "close_cursor":
            cid = str(op["cursor_id"])
            c = self.cursors.get(cid)
            if c is None:
                return {"op": "close_cursor", "ok": False, "cursor_id": cid, "error": "cursor_not_found"}
            if c["closed"]:
                return {"op": "close_cursor", "ok": False, "cursor_id": cid, "error": "cursor_closed"}
            c["closed"] = True
            return {"op": "close_cursor", "ok": True, "cursor_id": cid}
        if kind == "gc":
            ts_list = [self.commit_ts]
            for tx in self.txs.values():
                if tx["status"] == "active":
                    ts_list.append(tx["snapshot_ts"])
            for c in self.cursors.values():
                if not c["closed"] and (c["tx"] is None or c["tx"]["ref"]["status"] == "active"):
                    ts_list.append(c["snapshot_ts"])
            safe = min(ts_list)
            up_to = op.get("up_to_ts")
            eff = safe if up_to is None else min(int(up_to), safe)
            pv = 0
            pk = 0
            for k in list(self.versions.keys()):
                vs = self.versions[k]
                anchor = -1
                for i, (ts, _, _) in enumerate(vs):
                    if ts <= eff:
                        anchor = i
                if anchor == -1:
                    continue
                cut = anchor + 1 if vs[anchor][1] else anchor
                pv += cut
                rem = vs[cut:]
                if rem:
                    self.versions[k] = rem
                else:
                    del self.versions[k]
                    pk += 1
            return {"op": "gc", "ok": True, "effective_watermark": eff, "pruned_versions": pv, "pruned_keys": pk}
        raise ValueError(kind)


class MVCCEngineRegressionTests(unittest.TestCase):
    def test_all_four_order_modes_multi_partition_with_nulls_and_negatives(self) -> None:
        initial = [
            {"key": _k("p1", None, "r1"), "value": "p1-null-1"},
            {"key": _k("p1", None, "r2"), "value": "p1-null-2"},
            {"key": _k("p1", -5, "r3"), "value": "p1-neg5"},
            {"key": _k("p1", 0, "r4"), "value": "p1-zero"},
            {"key": _k("p1", 10, "r5"), "value": "p1-10-a"},
            {"key": _k("p1", 10, "r6"), "value": "p1-10-b"},
            {"key": _k("p2", None, "r1"), "value": "p2-null-1"},
            {"key": _k("p2", 20, "r2"), "value": "p2-20"},
            {"key": _k("p2", -10, "r3"), "value": "p2-neg10"},
            {"key": _k("", None, ""), "value": "empty-pk-null"},
            {"key": _k("", 0, "a"), "value": "empty-pk-0"},
        ]
        expected = {
            ("ASC", "FIRST"): [
                "empty-pk-null", "empty-pk-0",
                "p1-null-1", "p1-null-2", "p1-neg5", "p1-zero", "p1-10-a", "p1-10-b",
                "p2-null-1", "p2-neg10", "p2-20",
            ],
            ("ASC", "LAST"): [
                "empty-pk-0", "empty-pk-null",
                "p1-neg5", "p1-zero", "p1-10-a", "p1-10-b", "p1-null-1", "p1-null-2",
                "p2-neg10", "p2-20", "p2-null-1",
            ],
            ("DESC", "FIRST"): [
                "p2-null-1", "p2-20", "p2-neg10",
                "p1-null-2", "p1-null-1", "p1-10-b", "p1-10-a", "p1-zero", "p1-neg5",
                "empty-pk-null", "empty-pk-0",
            ],
            ("DESC", "LAST"): [
                "p2-20", "p2-neg10", "p2-null-1",
                "p1-10-b", "p1-10-a", "p1-zero", "p1-neg5", "p1-null-2", "p1-null-1",
                "empty-pk-0", "empty-pk-null",
            ],
        }
        for (direction, nulls), want in expected.items():
            for ps in (1, 2, 3, 11, 20):
                ops: List[Dict[str, Any]] = [
                    {"op": "open_cursor", "cursor_id": "c1", "direction": direction, "nulls": nulls, "page_size": ps}
                ]
                ops.extend({"op": "fetch_page", "cursor_id": "c1"} for _ in range(len(want) // ps + 2))
                out = run({
                    "config": {"leaf_capacity": 2, "internal_capacity": 2},
                    "initial_rows": initial,
                    "ops": ops,
                })
                got: List[str] = []
                saw_false = False
                seen_tokens = {out["results"][0]["token"]}
                for page in out["results"][1:]:
                    self.assertTrue(page["ok"])
                    if page["has_more"]:
                        self.assertFalse(saw_false)
                        self.assertIsInstance(page["next_token"], str)
                        self.assertTrue(page["next_token"])
                        self.assertNotIn(page["next_token"], seen_tokens)
                        seen_tokens.add(page["next_token"])
                    else:
                        saw_false = True
                        self.assertIsNone(page["next_token"])
                    got.extend(r["value"] for r in page["rows"])
                self.assertEqual(got, want, msg=f"{direction}/{nulls}/ps={ps}")
                self.assertTrue(saw_false)

    def test_range_bounds_inclusive_exclusive_nulls_and_empty(self) -> None:
        initial = [
            {"key": _k("p1", None, "r1"), "value": "n1"},
            {"key": _k("p1", None, "r2"), "value": "n2"},
            {"key": _k("p1", 10, "r1"), "value": "10"},
            {"key": _k("p1", 20, "r1"), "value": "20"},
            {"key": _k("p2", 15, "r1"), "value": "p2-15"},
        ]
        cases = [
            # DESC + LAST with min=20, max=None(r1): must NOT stop at 10 and drop n1!
            {
                "spec": {
                    "partition_key": "p1", "direction": "DESC", "nulls": "LAST",
                    "min_key": _k("p1", 20, "r1"), "max_key": _k("p1", None, "r1"),
                    "min_inclusive": True, "max_inclusive": True,
                },
                "want": ["20", "n1"],
            },
            # DESC + LAST exclusive on both ends
            {
                "spec": {
                    "partition_key": "p1", "direction": "DESC", "nulls": "LAST",
                    "min_key": _k("p1", 10, "r1"), "max_key": _k("p1", None, "r2"),
                    "min_inclusive": False, "max_inclusive": False,
                },
                "want": ["20", "n1"],
            },
            # DESC + FIRST spanning NULL and non-NULL, exclusive bounds
            {
                "spec": {
                    "partition_key": "p1", "direction": "DESC", "nulls": "FIRST",
                    "min_key": _k("p1", None, "r1"), "max_key": _k("p1", 20, "r1"),
                    "min_inclusive": False, "max_inclusive": False,
                },
                "want": ["n2", "10"],
            },
            # DESC + FIRST with min=None(r2), max=10
            {
                "spec": {
                    "partition_key": "p1", "direction": "DESC", "nulls": "FIRST",
                    "min_key": _k("p1", None, "r2"), "max_key": _k("p1", 10, "r1"),
                    "min_inclusive": True, "max_inclusive": True,
                },
                "want": ["n2", "10"],
            },
            # Inverted under NULLS FIRST (10 > None) -> empty
            {
                "spec": {
                    "partition_key": "p1", "direction": "ASC", "nulls": "FIRST",
                    "min_key": _k("p1", 10, "r1"), "max_key": _k("p1", None, "r2"),
                },
                "want": [],
            },
            # Inverted under NULLS LAST (None > 10) -> empty
            {
                "spec": {
                    "partition_key": "p1", "direction": "ASC", "nulls": "LAST",
                    "min_key": _k("p1", None, "r1"), "max_key": _k("p1", 20, "r1"),
                },
                "want": [],
            },
            # Equal bounds, both inclusive -> single row
            {
                "spec": {
                    "direction": "DESC", "nulls": "FIRST",
                    "min_key": _k("p1", 10, "r1"), "max_key": _k("p1", 10, "r1"),
                    "min_inclusive": True, "max_inclusive": True,
                },
                "want": ["10"],
            },
            # Equal bounds, one exclusive -> empty
            {
                "spec": {
                    "direction": "ASC", "nulls": "FIRST",
                    "min_key": _k("p1", 10, "r1"), "max_key": _k("p1", 10, "r1"),
                    "min_inclusive": True, "max_inclusive": False,
                },
                "want": [],
            },
            {
                "spec": {
                    "direction": "DESC", "nulls": "LAST",
                    "min_key": _k("p1", 10, "r1"), "max_key": _k("p1", 10, "r1"),
                    "min_inclusive": False, "max_inclusive": True,
                },
                "want": [],
            },
            # Cross-partition range with NULLS LAST
            {
                "spec": {
                    "direction": "ASC", "nulls": "LAST",
                    "min_key": _k("p1", 20, "r1"), "max_key": _k("p2", 15, "r1"),
                    "min_inclusive": True, "max_inclusive": False,
                },
                "want": ["20", "n1", "n2"],
            },
            # partition_key disjoint from min_key/max_key -> empty
            {
                "spec": {
                    "partition_key": "p1", "min_key": _k("p2", 10, "r1"),
                },
                "want": [],
            },
        ]
        for idx, case in enumerate(cases):
            op = {"op": "open_cursor", "cursor_id": "c1", "page_size": 1}
            op.update(case["spec"])
            ops = [op] + [{"op": "fetch_page", "cursor_id": "c1"} for _ in range(len(case["want"]) + 2)]
            out = run({"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": initial, "ops": ops})
            got = [r["value"] for p in out["results"][1:] for r in p["rows"]]
            self.assertEqual(got, case["want"], msg=f"case {idx}: {case['spec']}")
            last_page = out["results"][1 + max(0, len(case["want"]) - 1)]
            self.assertFalse(last_page["has_more"], msg=f"case {idx} has_more")
            self.assertIsNone(last_page["next_token"])

    def test_concurrent_cascading_splits_and_deletes_mid_pagination(self) -> None:
        initial = [{"key": _k("p1", i * 10, f"r{i:03d}"), "value": f"v{i}"} for i in range(1, 13)]
        ops: List[Dict[str, Any]] = [
            {"op": "open_cursor", "cursor_id": "asc", "direction": "ASC", "page_size": 3},
            {"op": "open_cursor", "cursor_id": "desc", "direction": "DESC", "page_size": 3},
            {"op": "fetch_page", "cursor_id": "asc"},
            {"op": "fetch_page", "cursor_id": "desc"},
        ]
        # Trigger cascading splits before, inside, and after the cursors' last keys.
        for i in range(1, 30):
            ops.append({"op": "put", "key": _k("p1", i * 10 + 5, f"x{i:03d}"), "value": f"new{i}"})
        for i in range(1, 13):
            ops.append({"op": "delete", "key": _k("p1", i * 10, f"r{i:03d}")})
        for _ in range(5):
            ops.append({"op": "fetch_page", "cursor_id": "asc"})
            ops.append({"op": "fetch_page", "cursor_id": "desc"})
        out = run({"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": initial, "ops": ops})
        asc_rows = [r["value"] for r_op in out["results"] if r_op["op"] == "fetch_page" and r_op["cursor_id"] == "asc" for r in r_op["rows"]]
        desc_rows = [r["value"] for r_op in out["results"] if r_op["op"] == "fetch_page" and r_op["cursor_id"] == "desc" for r in r_op["rows"]]
        self.assertEqual(asc_rows, [f"v{i}" for i in range(1, 13)])
        self.assertEqual(desc_rows, [f"v{i}" for i in range(12, 0, -1)])

    def test_ryow_and_halloween_command_id(self) -> None:
        initial = [
            {"key": _k("p1", 10, "r1"), "value": "base-10"},
            {"key": _k("p1", 20, "r2"), "value": "base-20"},
            {"key": _k("p1", 30, "r3"), "value": "base-30"},
            {"key": _k("p1", 40, "r4"), "value": "base-40"},
        ]
        ops = [
            {"op": "begin", "tx": "t1"},
            {"op": "put", "tx": "t1", "key": _k("p1", 5, "r0"), "value": "ins-5"},
            {"op": "put", "tx": "t1", "key": _k("p1", 15, "r15"), "value": "ins-15"},
            {"op": "put", "tx": "t1", "key": _k("p1", 20, "r2"), "value": "upd-20"},
            {"op": "delete", "tx": "t1", "key": _k("p1", 30, "r3")},
            {"op": "delete", "tx": "t1", "key": _k("p1", 40, "r4")},
            {"op": "put", "tx": "t1", "key": _k("p1", 40, "r4"), "value": "reins-40"},
            {"op": "put", "tx": "t1", "key": _k("p1", 50, "r5"), "value": "ins-del-50"},
            {"op": "delete", "tx": "t1", "key": _k("p1", 50, "r5")},
            {"op": "open_cursor", "cursor_id": "c_early", "tx": "t1", "page_size": 2},
            # Post-open writes must NOT be visible to c_early (Halloween protection).
            {"op": "put", "tx": "t1", "key": _k("p1", 60, "r6"), "value": "post-60"},
            {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "post-upd-10"},
            {"op": "delete", "tx": "t1", "key": _k("p1", 20, "r2")},
            # Also concurrent autocommit write must NOT be visible to either tx cursor.
            {"op": "put", "key": _k("p1", 25, "r25"), "value": "auto-25"},
            {"op": "open_cursor", "cursor_id": "c_late", "tx": "t1", "page_size": 2},
            {"op": "fetch_page", "cursor_id": "c_early"},
            {"op": "fetch_page", "cursor_id": "c_early"},
            {"op": "fetch_page", "cursor_id": "c_early"},
            {"op": "fetch_page", "cursor_id": "c_late"},
            {"op": "fetch_page", "cursor_id": "c_late"},
            {"op": "fetch_page", "cursor_id": "c_late"},
            {"op": "commit", "tx": "t1"},
            {"op": "fetch_page", "cursor_id": "c_early"},
        ]
        out = run({"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": initial, "ops": ops})
        early_pages = [r for r in out["results"] if r["op"] == "fetch_page" and r["cursor_id"] == "c_early"]
        self.assertEqual(
            [r["value"] for p in early_pages[:3] for r in p["rows"]],
            ["ins-5", "base-10", "ins-15", "upd-20", "reins-40"],
        )
        self.assertTrue(early_pages[0]["has_more"])
        self.assertTrue(early_pages[1]["has_more"])
        self.assertFalse(early_pages[2]["has_more"])
        self.assertEqual(early_pages[3]["error"], "cursor_tx_closed")

        late_pages = [r for r in out["results"] if r["op"] == "fetch_page" and r["cursor_id"] == "c_late"]
        self.assertEqual(
            [r["value"] for p in late_pages for r in p["rows"]],
            ["ins-5", "post-upd-10", "ins-15", "reins-40", "post-60"],
        )

    def test_tx_id_reuse_and_readonly_commit_and_falsy_values(self) -> None:
        ops = [
            {"op": "begin", "tx": "t1"},
            {"op": "begin", "tx": "t1"},  # already active
            {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 2},
            {"op": "commit", "tx": "t1"},  # read-only: commit_ts stays 1
            {"op": "begin", "tx": "t1"},  # reuse tx id
            {"op": "put", "tx": "t1", "key": _k("p1", 1, "r1"), "value": None},
            {"op": "put", "tx": "t1", "key": _k("p1", 2, "r2"), "value": False},
            {"op": "put", "tx": "t1", "key": _k("p1", 3, "r3"), "value": 0},
            {"op": "put", "tx": "t1", "key": _k("p1", 4, "r4"), "value": ""},
            {"op": "fetch_page", "cursor_id": "c1"},  # must STILL be cursor_tx_closed!
            {"op": "open_cursor", "cursor_id": "c2", "tx": "t1", "page_size": 4},
            {"op": "fetch_page", "cursor_id": "c2"},
            {"op": "commit", "tx": "t1"},
            {"op": "delete", "key": _k("p1", 999, "missing")},  # tombstone increments commit_ts
        ]
        out = run({"ops": ops})
        self.assertEqual(out["results"][1]["error"], "tx_already_active")
        self.assertIsNone(out["results"][3]["commit_ts"])
        self.assertEqual(out["results"][9]["error"], "cursor_tx_closed")
        self.assertEqual([r["value"] for r in out["results"][11]["rows"]], [None, False, 0, ""])
        self.assertFalse(out["results"][11]["has_more"])
        self.assertEqual(out["results"][12]["commit_ts"], 2)
        self.assertEqual(out["results"][13]["commit_ts"], 3)
        self.assertEqual(out["final_commit_ts"], 3)

    def test_validation_order_tokens_and_no_advance_on_error(self) -> None:
        initial = [
            {"key": _k("p1", 10, "r1"), "value": "v1"},
            {"key": _k("p1", 20, "r2"), "value": "v2"},
        ]
        engine = MVCCEngine(leaf_capacity=2, internal_capacity=2, initial_rows=initial)
        self.assertEqual(engine.execute_op({"op": "fetch_page", "cursor_id": "missing"})["error"], "cursor_not_found")
        self.assertEqual(engine.execute_op({"op": "close_cursor", "cursor_id": "missing"})["error"], "cursor_not_found")
        self.assertEqual(engine.execute_op({"op": "open_cursor", "cursor_id": "bad", "tx": "nope", "page_size": 0})["error"], "tx_not_active")
        self.assertEqual(engine.execute_op({"op": "open_cursor", "cursor_id": "bad", "page_size": True})["error"], "invalid_cursor_spec")
        self.assertEqual(engine.execute_op({"op": "open_cursor", "cursor_id": "bad", "page_size": False})["error"], "invalid_cursor_spec")
        self.assertEqual(engine.execute_op({"op": "open_cursor", "cursor_id": "bad", "direction": "UP"})["error"], "invalid_cursor_spec")
        self.assertEqual(engine.execute_op({"op": "open_cursor", "cursor_id": "bad", "nulls": "MID"})["error"], "invalid_cursor_spec")

        # Open tx cursor and verify error precedence.
        engine.execute_op({"op": "begin", "tx": "t1"})
        opened = engine.execute_op({
            "op": "open_cursor",
            "cursor_id": "c1",
            "tx": "t1",
            "partition_key": "p1",
            "min_key": _k("p1", 10, "r1"),
            "max_key": _k("p1", 20, "r2"),
            "min_inclusive": True,
            "max_inclusive": True,
            "direction": "ASC",
            "nulls": "FIRST",
            "page_size": 1,
        })
        tok0 = opened["token"]
        self.assertEqual(engine.execute_op({"op": "open_cursor", "cursor_id": "c1", "tx": "nope"})["error"], "cursor_already_open")

        # Spec mismatch precedes token and page_size errors.
        self.assertEqual(
            engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "direction": "DESC", "token": "bad", "page_size": 0})["error"],
            "cursor_spec_mismatch",
        )
        # All 7 spec mismatch checks (including int 1 != bool True).
        for override in (
            {"direction": "DESC"},
            {"nulls": "LAST"},
            {"partition_key": "p2"},
            {"partition_key": None},
            {"min_key": _k("p1", 11, "r1")},
            {"max_key": None},
            {"min_inclusive": False},
            {"max_inclusive": 1},
        ):
            op = {"op": "fetch_page", "cursor_id": "c1"}
            op.update(override)
            self.assertEqual(engine.execute_op(op)["error"], "cursor_spec_mismatch", msg=str(override))

        # Invalid token precedes invalid page_size.
        self.assertEqual(
            engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": None, "page_size": 0})["error"],
            "invalid_cursor_token",
        )
        self.assertEqual(
            engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": "wrong"})["error"],
            "invalid_cursor_token",
        )
        self.assertEqual(
            engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": tok0, "page_size": True})["error"],
            "invalid_cursor_spec",
        )

        # Matching spec & tok0 fetches page 1 (cursor did not advance on prior errors).
        p1 = engine.execute_op({
            "op": "fetch_page",
            "cursor_id": "c1",
            "token": tok0,
            "direction": "ASC",
            "nulls": "FIRST",
            "partition_key": "p1",
            "min_key": _k("p1", 10, "r1"),
            "max_key": _k("p1", 20, "r2"),
            "min_inclusive": True,
            "max_inclusive": True,
        })
        self.assertTrue(p1["ok"])
        self.assertEqual([r["value"] for r in p1["rows"]], ["v1"])
        self.assertTrue(p1["has_more"])
        tok1 = p1["next_token"]
        self.assertNotEqual(tok0, tok1)

        # Replaying tok0 fails.
        self.assertEqual(engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": tok0})["error"], "invalid_cursor_token")

        # Page 2 exhausts cursor.
        p2 = engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": tok1})
        self.assertEqual([r["value"] for r in p2["rows"]], ["v2"])
        self.assertFalse(p2["has_more"])
        self.assertIsNone(p2["next_token"])

        # Exhausted cursor accepts omitted token or token=None, rejects old tokens.
        p3 = engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": None})
        self.assertEqual(p3, {"op": "fetch_page", "ok": True, "cursor_id": "c1", "rows": [], "has_more": False, "next_token": None})
        self.assertEqual(engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": tok1})["error"], "invalid_cursor_token")
        self.assertEqual(engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "page_size": 0})["error"], "invalid_cursor_spec")

        # cursor_tx_closed precedes cursor_spec_mismatch; cursor_closed precedes cursor_tx_closed.
        engine.execute_op({"op": "abort", "tx": "t1"})
        self.assertEqual(
            engine.execute_op({"op": "fetch_page", "cursor_id": "c1", "direction": "DESC"})["error"],
            "cursor_tx_closed",
        )
        self.assertTrue(engine.execute_op({"op": "close_cursor", "cursor_id": "c1"})["ok"])
        self.assertEqual(engine.execute_op({"op": "close_cursor", "cursor_id": "c1"})["error"], "cursor_closed")
        self.assertEqual(engine.execute_op({"op": "fetch_page", "cursor_id": "c1"})["error"], "cursor_closed")

    def test_gc_pinning_empty_leaves_and_reinsert(self) -> None:
        initial = [{"key": _k("p1", i, f"r{i:02d}"), "value": f"v{i}"} for i in range(1, 21)]
        ops: List[Dict[str, Any]] = [
            {"op": "open_cursor", "cursor_id": "c_pin", "page_size": 2},
        ]
        # Delete all rows at ts=2..21.
        for i in range(1, 21):
            ops.append({"op": "delete", "key": _k("p1", i, f"r{i:02d}")})
        # Add a future row in the middle after deletes.
        ops.append({"op": "put", "key": _k("p1", 10, "r10b"), "value": "future"})
        # Open tx cursor at ts=22, then commit tx (read-only) — pin must release.
        ops.append({"op": "begin", "tx": "t1"})
        ops.append({"op": "open_cursor", "cursor_id": "c_tx", "tx": "t1", "page_size": 5})
        # GC must be pinned at 1 by c_pin.
        ops.append({"op": "gc"})
        # c_pin must still see all 20 original rows and NOT future.
        for _ in range(10):
            ops.append({"op": "fetch_page", "cursor_id": "c_pin"})
        # Exhausted but NOT closed c_pin still pins GC at 1!
        ops.append({"op": "gc"})
        # Close c_pin; active tx t1 (snap=22) now pins GC at 22, up_to_ts=5 clamps to 5.
        ops.append({"op": "close_cursor", "cursor_id": "c_pin"})
        ops.append({"op": "gc", "up_to_ts": 5})
        # Commit t1; now GC can advance to 22 (pruning all 20 deleted keys, leaving empty leaves around r10b).
        ops.append({"op": "commit", "tx": "t1"})
        ops.append({"op": "gc"})
        # Repeated GC prunes nothing.
        ops.append({"op": "gc"})
        # Scan across empty leaves to verify r10b is still found in both directions.
        ops.append({"op": "open_cursor", "cursor_id": "c_asc", "direction": "ASC", "page_size": 5})
        ops.append({"op": "fetch_page", "cursor_id": "c_asc"})
        ops.append({"op": "open_cursor", "cursor_id": "c_desc", "direction": "DESC", "page_size": 5})
        ops.append({"op": "fetch_page", "cursor_id": "c_desc"})
        # Re-insert into emptied tree.
        ops.append({"op": "put", "key": _k("p1", 1, "r01"), "value": "reborn"})
        ops.append({"op": "open_cursor", "cursor_id": "c_after", "page_size": 5})
        ops.append({"op": "fetch_page", "cursor_id": "c_after"})

        out = run({"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": initial, "ops": ops})
        gc_ops = [r for r in out["results"] if r["op"] == "gc"]
        self.assertEqual(gc_ops[0]["effective_watermark"], 1)
        self.assertEqual(gc_ops[0]["pruned_versions"], 0)
        self.assertEqual(gc_ops[0]["pruned_keys"], 0)
        self.assertEqual(gc_ops[1]["effective_watermark"], 1)
        self.assertEqual(gc_ops[2]["effective_watermark"], 5)
        self.assertEqual(gc_ops[2]["pruned_keys"], 4)
        self.assertEqual(gc_ops[3]["effective_watermark"], 22)
        self.assertEqual(gc_ops[3]["pruned_keys"], 16)
        self.assertEqual(gc_ops[4]["pruned_versions"], 0)
        self.assertEqual(gc_ops[4]["pruned_keys"], 0)

        pin_rows = [r["value"] for res in out["results"] if res["op"] == "fetch_page" and res["cursor_id"] == "c_pin" for r in res["rows"]]
        self.assertEqual(pin_rows, [f"v{i}" for i in range(1, 21)])
        last_pin = [res for res in out["results"] if res["op"] == "fetch_page" and res["cursor_id"] == "c_pin"][-1]
        self.assertFalse(last_pin["has_more"])

        asc_res = [res for res in out["results"] if res["op"] == "fetch_page" and res["cursor_id"] == "c_asc"][0]
        desc_res = [res for res in out["results"] if res["op"] == "fetch_page" and res["cursor_id"] == "c_desc"][0]
        self.assertEqual([r["value"] for r in asc_res["rows"]], ["future"])
        self.assertEqual([r["value"] for r in desc_res["rows"]], ["future"])

        after_res = [res for res in out["results"] if res["op"] == "fetch_page" and res["cursor_id"] == "c_after"][0]
        self.assertEqual([r["value"] for r in after_res["rows"]], ["reborn", "future"])

    def test_consecutive_all_tombstone_and_future_leaves(self) -> None:
        initial = [{"key": _k("p1", i, f"r{i:03d}"), "value": f"v{i}"} for i in range(1, 31)]
        ops: List[Dict[str, Any]] = []
        # Delete rows 5..25 so many consecutive leaves are tombstones at ts=2..22.
        for i in range(5, 26):
            ops.append({"op": "delete", "key": _k("p1", i, f"r{i:03d}")})
        ops.append({"op": "open_cursor", "cursor_id": "c_now", "page_size": 2})
        # Add future rows between 5..25 that c_now must skip.
        for i in range(6, 25):
            ops.append({"op": "put", "key": _k("p1", i, f"f{i:03d}"), "value": f"f{i}"})
        for _ in range(6):
            ops.append({"op": "fetch_page", "cursor_id": "c_now"})
        ops.append({"op": "open_cursor", "cursor_id": "c_now_desc", "direction": "DESC", "page_size": 3})
        for _ in range(2):
            ops.append({"op": "fetch_page", "cursor_id": "c_now_desc"})
        out = run({"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": initial, "ops": ops})
        asc_rows = [r["value"] for res in out["results"] if res["op"] == "fetch_page" and res["cursor_id"] == "c_now" for r in res["rows"]]
        self.assertEqual(asc_rows, ["v1", "v2", "v3", "v4", "v26", "v27", "v28", "v29", "v30"])

    def test_determinism_and_immutability_and_cli(self) -> None:
        workload = {
            "config": {"leaf_capacity": 2, "internal_capacity": 2},
            "initial_rows": [
                {"key": _k("p1", 10, "r1"), "value": {"nested": [1, 2]}},
                {"key": _k("p1", None, "r0"), "value": {"nested": [0]}},
            ],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c1", "direction": "DESC", "nulls": "LAST", "page_size": 1},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "close_cursor", "cursor_id": "c1"},
                {"op": "open_cursor", "cursor_id": "c1", "direction": "DESC", "nulls": "LAST", "page_size": 1},
                {"op": "fetch_page", "cursor_id": "c1"},
            ],
        }
        snapshot = copy.deepcopy(workload)
        out1 = run(workload)
        out2 = run(workload)
        self.assertEqual(workload, snapshot)
        self.assertEqual(out1, out2)
        # Reopened cursor gets a distinct token from the first open.
        self.assertNotEqual(out1["results"][0]["token"], out1["results"][4]["token"])
        # Mutating returned row value does not affect future runs.
        out1["results"][1]["rows"][0]["value"]["nested"].append(999)
        self.assertEqual(run(workload)["results"][1]["rows"][0]["value"], {"nested": [1, 2]})

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "w.json"
            path.write_text(json.dumps(workload), encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(Path(__file__).resolve().parent / "engine.py"), str(path)],
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(json.loads(proc.stdout), out2)

    def test_randomized_differential_against_oracle(self) -> None:
        partitions = ["p0", "p1", "p2"]
        sort_keys: List[Optional[int]] = [None, -10, 0, 5, 10, 20]
        row_ids = ["a", "b", "c", "d"]

        def rand_key(rng: random.Random) -> Dict[str, Any]:
            return _k(rng.choice(partitions), rng.choice(sort_keys), rng.choice(row_ids))

        for seed in range(1, 31):
            rng = random.Random(seed)
            leaf_cap = rng.choice([2, 3, 4])
            int_cap = rng.choice([2, 3, 4])
            initial = [
                {"key": rand_key(rng), "value": f"init-{i}"}
                for i in range(rng.randint(0, 18))
            ]
            engine = MVCCEngine(leaf_capacity=leaf_cap, internal_capacity=int_cap, initial_rows=initial)
            oracle = ReferenceOracle(initial)

            tx_names = ["t1", "t2", "t3"]
            cur_names = ["c1", "c2", "c3", "c4"]

            for step in range(120):
                choice = rng.random()
                if choice < 0.08:
                    op: Dict[str, Any] = {"op": "begin", "tx": rng.choice(tx_names)}
                elif choice < 0.28:
                    op = {"op": "put", "key": rand_key(rng), "value": {"s": step, "seed": seed}}
                    if rng.random() < 0.55:
                        op["tx"] = rng.choice(tx_names)
                elif choice < 0.42:
                    op = {"op": "delete", "key": rand_key(rng)}
                    if rng.random() < 0.55:
                        op["tx"] = rng.choice(tx_names)
                elif choice < 0.50:
                    op = {"op": "commit", "tx": rng.choice(tx_names)}
                elif choice < 0.54:
                    op = {"op": "abort", "tx": rng.choice(tx_names)}
                elif choice < 0.66:
                    op = {
                        "op": "open_cursor",
                        "cursor_id": rng.choice(cur_names),
                        "direction": rng.choice(["ASC", "DESC"]),
                        "nulls": rng.choice(["FIRST", "LAST"]),
                        "page_size": rng.choice([1, 2, 3, 5]),
                        "min_inclusive": rng.choice([True, False]),
                        "max_inclusive": rng.choice([True, False]),
                    }
                    if rng.random() < 0.4:
                        op["tx"] = rng.choice(tx_names)
                    if rng.random() < 0.4:
                        op["partition_key"] = rng.choice(partitions)
                    if rng.random() < 0.5:
                        op["min_key"] = rand_key(rng)
                    if rng.random() < 0.5:
                        op["max_key"] = rand_key(rng)
                elif choice < 0.88:
                    op = {"op": "fetch_page", "cursor_id": rng.choice(cur_names)}
                    if rng.random() < 0.25:
                        op["page_size"] = rng.choice([1, 2, 4])
                elif choice < 0.94:
                    op = {"op": "close_cursor", "cursor_id": rng.choice(cur_names)}
                else:
                    op = {"op": "gc"}
                    if rng.random() < 0.4:
                        op["up_to_ts"] = rng.randint(0, engine.commit_ts + 2)

                got = engine.execute_op(op)
                want = oracle.execute_op(op)

                if op["op"] == "open_cursor" and got["ok"]:
                    self.assertTrue(want["ok"])
                    self.assertEqual(got["snapshot_ts"], want["snapshot_ts"])
                    self.assertIsInstance(got["token"], str)
                    self.assertTrue(got["token"])
                elif op["op"] == "fetch_page" and got["ok"]:
                    self.assertTrue(want["ok"])
                    self.assertEqual(got["rows"], want["rows"], msg=f"seed={seed} step={step} op={op}")
                    self.assertEqual(got["has_more"], want["has_more"], msg=f"seed={seed} step={step} op={op}")
                    if got["has_more"]:
                        self.assertIsInstance(got["next_token"], str)
                        self.assertTrue(got["next_token"])
                    else:
                        self.assertIsNone(got["next_token"])
                else:
                    self.assertEqual(got, want, msg=f"seed={seed} step={step} op={op}")

                _assert_btree_invariants(self, engine)
            self.assertEqual(engine.commit_ts, oracle.commit_ts)


if __name__ == "__main__":
    unittest.main()
