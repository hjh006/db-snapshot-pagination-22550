from __future__ import annotations

import copy
import random
import unittest
from typing import Any, Dict, List

from engine import MVCCEngine, run


def _k(partition: str, sort_key: Any, row_id: str) -> Dict[str, Any]:
    return {"partition_key": partition, "sort_key": sort_key, "row_id": row_id}


def _row(partition: str, sort_key: Any, row_id: str, value: Any) -> Dict[str, Any]:
    return {"key": _k(partition, sort_key, row_id), "value": value}


class SolutionRegressionTests(unittest.TestCase):
    def test_01_leaf_split_before_cursor_no_skips_or_dups(self) -> None:
        wl = {
            "config": {"leaf_capacity": 4, "internal_capacity": 2},
            "initial_rows": [_row("p1", i * 10, f"r{i:02d}", f"v{i}") for i in range(1, 5)],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 1},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "put", "key": _k("p1", 5, "x1"), "value": "x1"},
                {"op": "put", "key": _k("p1", 8, "x2"), "value": "x2"},
                {"op": "put", "key": _k("p1", 15, "x3"), "value": "x3"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "close_cursor", "cursor_id": "c1"},
            ],
        }
        out = run(wl)
        pages = [out["results"][i]["rows"] for i in (1, 5, 6, 7)]
        values = [r["value"] for page in pages for r in page]
        self.assertEqual(values, ["v1", "v2", "v3", "v4"])
        self.assertFalse(out["results"][7]["has_more"])
        self.assertIsNone(out["results"][7]["next_token"])

    def test_02_cascading_splits_multi_level_asc_and_desc(self) -> None:
        init = [_row("p1", i * 10, f"r{i:02d}", f"v{i}") for i in range(1, 13)]
        ops: List[Dict[str, Any]] = [
            {"op": "open_cursor", "cursor_id": "ca", "direction": "ASC", "page_size": 3},
            {"op": "open_cursor", "cursor_id": "cd", "direction": "DESC", "page_size": 3},
        ]
        for step in range(4):
            ops.append({"op": "fetch_page", "cursor_id": "ca"})
            ops.append({"op": "fetch_page", "cursor_id": "cd"})
            for j in range(3):
                sk = step * 25 + j * 3 + 2
                ops.append({"op": "put", "key": _k("p1", sk, f"ins_{step}_{j}"), "value": f"new_{sk}"})
        out = run({"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": init, "ops": ops})
        asc_vals = [r["value"] for r_op in out["results"] if r_op["op"] == "fetch_page" and r_op["cursor_id"] == "ca" for r in r_op["rows"]]
        desc_vals = [r["value"] for r_op in out["results"] if r_op["op"] == "fetch_page" and r_op["cursor_id"] == "cd" for r in r_op["rows"]]
        expected = [f"v{i}" for i in range(1, 13)]
        self.assertEqual(asc_vals, expected)
        self.assertEqual(desc_vals, list(reversed(expected)))

    def test_03_snapshot_isolation_blocks_phantoms_updates_and_deletes(self) -> None:
        wl = {
            "initial_rows": [
                _row("p1", 10, "r1", "v1"),
                _row("p1", 20, "r2", "v2"),
                _row("p1", 30, "r3", "v3"),
            ],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 1},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "put", "key": _k("p1", 15, "r15"), "value": "phantom"},
                {"op": "put", "key": _k("p1", 20, "r2"), "value": "v2-mut"},
                {"op": "delete", "key": _k("p1", 30, "r3")},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "open_cursor", "cursor_id": "c2", "page_size": 10},
                {"op": "fetch_page", "cursor_id": "c2"},
            ],
        }
        out = run(wl)
        c1_vals = [r["value"] for i in (1, 5, 6) for r in out["results"][i]["rows"]]
        self.assertEqual(c1_vals, ["v1", "v2", "v3"])
        c2_vals = [r["value"] for r in out["results"][8]["rows"]]
        self.assertEqual(c2_vals, ["v1", "phantom", "v2-mut"])

    def test_04_ryow_insert_update_delete_no_duplicates(self) -> None:
        wl = {
            "initial_rows": [
                _row("p1", 10, "r1", "old1"),
                _row("p1", 20, "r2", "old2"),
                _row("p1", 30, "r3", "old3"),
            ],
            "ops": [
                {"op": "begin", "tx": "t1"},
                {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "new1"},
                {"op": "delete", "tx": "t1", "key": _k("p1", 20, "r2")},
                {"op": "put", "tx": "t1", "key": _k("p1", 25, "r25"), "value": "new25"},
                {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "commit", "tx": "t1"},
            ],
        }
        out = run(wl)
        vals = [r["value"] for i in (5, 6) for r in out["results"][i]["rows"]]
        self.assertEqual(vals, ["new1", "new25", "old3"])
        self.assertTrue(out["results"][5]["has_more"])
        self.assertFalse(out["results"][6]["has_more"])

    def test_05_ryow_delete_then_reinsert_and_insert_then_delete(self) -> None:
        wl = {
            "initial_rows": [_row("p1", 10, "r1", "orig")],
            "ops": [
                {"op": "begin", "tx": "t1"},
                {"op": "delete", "tx": "t1", "key": _k("p1", 10, "r1")},
                {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "reborn"},
                {"op": "put", "tx": "t1", "key": _k("p1", 15, "r15"), "value": "temp"},
                {"op": "delete", "tx": "t1", "key": _k("p1", 15, "r15")},
                {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 5},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "commit", "tx": "t1"},
            ],
        }
        out = run(wl)
        rows = out["results"][6]["rows"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["value"], "reborn")

    def test_06_ryow_halloween_command_id_fence(self) -> None:
        wl = {
            "initial_rows": [
                _row("p1", 10, "r1", "v1"),
                _row("p1", 20, "r2", "v2"),
                _row("p1", 30, "r3", "v3"),
            ],
            "ops": [
                {"op": "begin", "tx": "t1"},
                {"op": "put", "tx": "t1", "key": _k("p1", 15, "r15"), "value": "pre-open"},
                {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "put", "tx": "t1", "key": _k("p1", 25, "r25"), "value": "post-open"},
                {"op": "delete", "tx": "t1", "key": _k("p1", 30, "r3")},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "open_cursor", "cursor_id": "c2", "tx": "t1", "page_size": 10},
                {"op": "fetch_page", "cursor_id": "c2"},
            ],
        }
        out = run(wl)
        c1_vals = [r["value"] for i in (3, 6) for r in out["results"][i]["rows"]]
        c2_vals = [r["value"] for r in out["results"][8]["rows"]]
        self.assertEqual(c1_vals, ["v1", "pre-open", "v2", "v3"])
        self.assertEqual(c2_vals, ["v1", "pre-open", "v2", "post-open"])

    def test_07_ryow_uncommitted_partition_absent_in_tree(self) -> None:
        wl = {
            "initial_rows": [
                _row("p1", 10, "r1", "p1-10"),
                _row("p3", 10, "r3", "p3-10"),
            ],
            "ops": [
                {"op": "begin", "tx": "t1"},
                {"op": "put", "tx": "t1", "key": _k("p2", None, "r2n"), "value": "p2-null"},
                {"op": "put", "tx": "t1", "key": _k("p2", 5, "r2v"), "value": "p2-5"},
                {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "direction": "ASC", "nulls": "LAST", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "open_cursor", "cursor_id": "c2", "tx": "t1", "direction": "DESC", "nulls": "FIRST", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "c2"},
                {"op": "fetch_page", "cursor_id": "c2"},
            ],
        }
        out = run(wl)
        asc_last = [r["value"] for i in (4, 5) for r in out["results"][i]["rows"]]
        desc_first = [r["value"] for i in (7, 8) for r in out["results"][i]["rows"]]
        self.assertEqual(asc_last, ["p1-10", "p2-5", "p2-null", "p3-10"])
        self.assertEqual(desc_first, ["p3-10", "p2-null", "p2-5", "p1-10"])

    def test_08_nulls_first_and_last_in_asc_and_desc(self) -> None:
        init = [
            _row("a", None, "r1", "a-n1"),
            _row("a", None, "r2", "a-n2"),
            _row("a", 1, "r3", "a-1"),
            _row("a", 2, "r4", "a-2"),
            _row("b", None, "r1", "b-n1"),
            _row("b", 10, "r2", "b-10"),
        ]
        expected_map = {
            ("ASC", "FIRST"): ["a-n1", "a-n2", "a-1", "a-2", "b-n1", "b-10"],
            ("ASC", "LAST"): ["a-1", "a-2", "a-n1", "a-n2", "b-10", "b-n1"],
            ("DESC", "FIRST"): ["b-n1", "b-10", "a-n2", "a-n1", "a-2", "a-1"],
            ("DESC", "LAST"): ["b-10", "b-n1", "a-2", "a-1", "a-n2", "a-n1"],
        }
        for (direction, nulls), exp in expected_map.items():
            out = run(
                {
                    "config": {"leaf_capacity": 2, "internal_capacity": 2},
                    "initial_rows": init,
                    "ops": [
                        {"op": "open_cursor", "cursor_id": "c", "direction": direction, "nulls": nulls, "page_size": 2},
                        {"op": "fetch_page", "cursor_id": "c"},
                        {"op": "fetch_page", "cursor_id": "c"},
                        {"op": "fetch_page", "cursor_id": "c"},
                    ],
                }
            )
            got = [r["value"] for i in (1, 2, 3) for r in out["results"][i]["rows"]]
            self.assertEqual(got, exp, f"Failed for {direction} NULLS {nulls}")
            self.assertFalse(out["results"][3]["has_more"])

    def test_09_inclusive_exclusive_bounds_and_null_bounds(self) -> None:
        init = [
            _row("p1", None, "r1", "n1"),
            _row("p1", None, "r2", "n2"),
            _row("p1", 10, "r3", "v10"),
            _row("p1", 20, "r4", "v20"),
            _row("p1", 30, "r5", "v30"),
        ]
        # DESC NULLS LAST with min_key=20(inclusive) and max_key=None(r2, exclusive)
        # In ASC NULLS LAST: 10 < 20 < 30 < n1 < n2 => matching set is {20, 30, n1}
        # In DESC NULLS LAST order: [30, 20, n1]
        out = run(
            {
                "initial_rows": init,
                "ops": [
                    {
                        "op": "open_cursor",
                        "cursor_id": "c1",
                        "min_key": _k("p1", 20, "r4"),
                        "max_key": _k("p1", None, "r2"),
                        "min_inclusive": True,
                        "max_inclusive": False,
                        "direction": "DESC",
                        "nulls": "LAST",
                        "page_size": 2,
                    },
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                ],
            }
        )
        got = [r["value"] for i in (1, 2) for r in out["results"][i]["rows"]]
        self.assertEqual(got, ["v30", "v20", "n1"])

    def test_10_gc_watermark_pins_open_cursors_and_active_txs(self) -> None:
        wl = {
            "initial_rows": [_row("p1", 10, "r1", "v1"), _row("p1", 20, "r2", "v2")],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c_pin", "page_size": 1},
                {"op": "fetch_page", "cursor_id": "c_pin"},
                {"op": "delete", "key": _k("p1", 20, "r2")},
                {"op": "gc"},
                {"op": "fetch_page", "cursor_id": "c_pin"},
                {"op": "close_cursor", "cursor_id": "c_pin"},
                {"op": "gc"},
            ],
        }
        out = run(wl)
        self.assertEqual(out["results"][3]["effective_watermark"], 1)
        self.assertEqual(out["results"][3]["pruned_versions"], 0)
        self.assertEqual([r["value"] for r in out["results"][4]["rows"]], ["v2"])
        self.assertEqual(out["results"][6]["effective_watermark"], 2)
        self.assertEqual(out["results"][6]["pruned_versions"], 2)
        self.assertEqual(out["results"][6]["pruned_keys"], 1)

    def test_11_empty_and_tombstone_leaves_skip_both_directions(self) -> None:
        init = [_row("p1", i * 10, f"r{i:02d}", f"v{i}") for i in range(1, 11)]
        ops: List[Dict[str, Any]] = [
            {"op": "delete", "key": _k("p1", i * 10, f"r{i:02d}")} for i in range(3, 9)
        ]
        ops.extend(
            [
                {"op": "gc"},
                {"op": "open_cursor", "cursor_id": "ca", "direction": "ASC", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "ca"},
                {"op": "fetch_page", "cursor_id": "ca"},
                {"op": "open_cursor", "cursor_id": "cd", "direction": "DESC", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "cd"},
                {"op": "fetch_page", "cursor_id": "cd"},
            ]
        )
        out = run({"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": init, "ops": ops})
        asc_vals = [r["value"] for op_r in out["results"] if op_r["op"] == "fetch_page" and op_r["cursor_id"] == "ca" for r in op_r["rows"]]
        desc_vals = [r["value"] for op_r in out["results"] if op_r["op"] == "fetch_page" and op_r["cursor_id"] == "cd" for r in op_r["rows"]]
        self.assertEqual(asc_vals, ["v1", "v2", "v9", "v10"])
        self.assertEqual(desc_vals, ["v10", "v9", "v2", "v1"])

    def test_12_gc_shrinks_active_leaf_mid_scan(self) -> None:
        wl = {
            "config": {"leaf_capacity": 6, "internal_capacity": 4},
            "initial_rows": [_row("p1", i * 10, f"r{i}", f"v{i}") for i in range(1, 6)],
            "ops": [
                {"op": "delete", "key": _k("p1", 10, "r1")},
                {"op": "delete", "key": _k("p1", 20, "r2")},
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 1},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "gc"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
            ],
        }
        out = run(wl)
        vals = [r["value"] for i in (3, 5, 6) for r in out["results"][i]["rows"]]
        self.assertEqual(vals, ["v3", "v4", "v5"])

    def test_13_exact_has_more_on_page_multiple_and_refetch(self) -> None:
        wl = {
            "initial_rows": [_row("p1", i * 10, f"r{i}", f"v{i}") for i in range(1, 5)],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
            ],
        }
        out = run(wl)
        self.assertTrue(out["results"][1]["has_more"])
        self.assertFalse(out["results"][2]["has_more"])
        self.assertIsNone(out["results"][2]["next_token"])
        self.assertEqual(out["results"][3]["rows"], [])
        self.assertFalse(out["results"][3]["has_more"])

    def test_14_live_token_roundtrip_stale_and_cross_cursor_rejection(self) -> None:
        eng = MVCCEngine(
            leaf_capacity=2,
            internal_capacity=2,
            initial_rows=[_row("p1", i * 10, f"r{i}", f"v{i}") for i in range(1, 5)],
        )
        o1 = eng.execute_op({"op": "open_cursor", "cursor_id": "c1", "page_size": 1})
        o2 = eng.execute_op({"op": "open_cursor", "cursor_id": "c2", "page_size": 1})
        tok0 = o1["token"]
        tok_other = o2["token"]

        # Cross-cursor token must be rejected without advancing c1
        bad_cross = eng.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": tok_other})
        self.assertFalse(bad_cross["ok"])
        self.assertEqual(bad_cross["error"], "invalid_cursor_token")

        # Valid token succeeds
        p1 = eng.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": tok0})
        self.assertTrue(p1["ok"])
        self.assertEqual([r["value"] for r in p1["rows"]], ["v1"])

        # Replaying stale tok0 must fail
        stale = eng.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": tok0})
        self.assertFalse(stale["ok"])
        self.assertEqual(stale["error"], "invalid_cursor_token")

        # Valid next_token succeeds
        p2 = eng.execute_op({"op": "fetch_page", "cursor_id": "c1", "token": p1["next_token"]})
        self.assertTrue(p2["ok"])
        self.assertEqual([r["value"] for r in p2["rows"]], ["v2"])

    def test_15_spec_mismatch_does_not_advance_cursor(self) -> None:
        wl = {
            "initial_rows": [_row("p1", 10, "r1", "v1"), _row("p1", 20, "r2", "v2")],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c1", "direction": "ASC", "nulls": "FIRST", "page_size": 1},
                {"op": "fetch_page", "cursor_id": "c1", "direction": "DESC"},
                {"op": "fetch_page", "cursor_id": "c1", "nulls": "LAST"},
                {"op": "fetch_page", "cursor_id": "c1", "partition_key": "p1"},
                {"op": "fetch_page", "cursor_id": "c1"},
            ],
        }
        out = run(wl)
        for idx in (1, 2, 3):
            self.assertFalse(out["results"][idx]["ok"])
            self.assertEqual(out["results"][idx]["error"], "cursor_spec_mismatch")
        self.assertTrue(out["results"][4]["ok"])
        self.assertEqual([r["value"] for r in out["results"][4]["rows"]], ["v1"])

    def test_16_tx_closed_cursor_error_and_gc_unpin(self) -> None:
        wl = {
            "initial_rows": [_row("p1", 10, "r1", "v1"), _row("p1", 20, "r2", "v2")],
            "ops": [
                {"op": "begin", "tx": "t1"},
                {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 1},
                {"op": "delete", "key": _k("p1", 20, "r2")},
                {"op": "commit", "tx": "t1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "gc"},
            ],
        }
        out = run(wl)
        self.assertFalse(out["results"][4]["ok"])
        self.assertEqual(out["results"][4]["error"], "cursor_tx_closed")
        self.assertEqual(out["results"][5]["effective_watermark"], 2)
        self.assertEqual(out["results"][5]["pruned_keys"], 1)

    def test_17_error_code_validation_and_bool_page_size(self) -> None:
        wl = {
            "initial_rows": [],
            "ops": [
                {"op": "open_cursor", "cursor_id": "bad_bool", "page_size": True},
                {"op": "open_cursor", "cursor_id": "bad_dir", "direction": "UP"},
                {"op": "open_cursor", "cursor_id": "bad_nulls", "nulls": "MIDDLE"},
                {"op": "fetch_page", "cursor_id": "missing"},
                {"op": "close_cursor", "cursor_id": "missing"},
            ],
        }
        out = run(wl)
        self.assertEqual(out["results"][0]["error"], "invalid_cursor_spec")
        self.assertEqual(out["results"][1]["error"], "invalid_cursor_spec")
        self.assertEqual(out["results"][2]["error"], "invalid_cursor_spec")
        self.assertEqual(out["results"][3]["error"], "cursor_not_found")
        self.assertEqual(out["results"][4]["error"], "cursor_not_found")

    def test_18_deterministic_randomized_pagination_invariants(self) -> None:
        rng = random.Random(22550)
        parts = ["pa", "pb", "pc"]
        keys = [
            _k(rng.choice(parts), rng.choice([None, -10, -1, 0, 5, 10, 25]), f"r{i:02d}")
            for i in range(25)
        ]
        init = [{"key": k, "value": f"init-{idx}"} for idx, k in enumerate(keys)]
        ops: List[Dict[str, Any]] = []
        for idx, (direction, nulls) in enumerate(
            [("ASC", "FIRST"), ("ASC", "LAST"), ("DESC", "FIRST"), ("DESC", "LAST")]
        ):
            cid = f"c{idx}"
            ops.append({"op": "open_cursor", "cursor_id": cid, "direction": direction, "nulls": nulls, "page_size": 4})
        for step in range(8):
            k = _k(rng.choice(parts), rng.choice([None, -5, 3, 12, 30]), f"dyn{step}")
            ops.append({"op": "put", "key": k, "value": f"dyn-{step}"})
            if step % 2 == 0:
                ops.append({"op": "delete", "key": keys[step]})
                ops.append({"op": "gc"})
            for idx in range(4):
                ops.append({"op": "fetch_page", "cursor_id": f"c{idx}"})
        wl = {"config": {"leaf_capacity": 2, "internal_capacity": 2}, "initial_rows": init, "ops": ops}
        before = copy.deepcopy(wl)
        out1 = run(wl)
        out2 = run(wl)
        self.assertEqual(wl, before)
        self.assertEqual(out1, out2)
        # Every cursor must observe all 25 unique initial rows with zero duplicates and zero post-open dyn rows
        for idx in range(4):
            cid = f"c{idx}"
            seen = [r["value"] for r_op in out1["results"] if r_op["op"] == "fetch_page" and r_op["cursor_id"] == cid for r in r_op["rows"]]
            self.assertEqual(len(seen), 25)
            self.assertEqual(set(seen), {f"init-{i}" for i in range(25)})


if __name__ == "__main__":
    unittest.main()
