from __future__ import annotations

import copy
import json
import subprocess
import sys
import unittest
from pathlib import Path

from engine import run


def _k(partition: str, sort_key, row_id: str) -> dict:
    return {"partition_key": partition, "sort_key": sort_key, "row_id": row_id}


class BaseEngineTests(unittest.TestCase):
    def test_single_page_asc(self) -> None:
        workload = {
            "config": {"leaf_capacity": 4, "internal_capacity": 4},
            "initial_rows": [
                {"key": _k("p1", 20, "r2"), "value": "b"},
                {"key": _k("p1", 10, "r1"), "value": "a"},
                {"key": _k("p1", 30, "r3"), "value": "c"},
            ],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 5},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "close_cursor", "cursor_id": "c1"},
            ],
        }
        out = run(workload)
        self.assertEqual(out["final_commit_ts"], 1)
        page = out["results"][1]
        self.assertTrue(page["ok"])
        self.assertEqual([r["value"] for r in page["rows"]], ["a", "b", "c"])
        self.assertFalse(page["has_more"])
        self.assertIsNone(page["next_token"])

    def test_multi_page_static_asc(self) -> None:
        workload = {
            "config": {"leaf_capacity": 3, "internal_capacity": 3},
            "initial_rows": [
                {"key": _k("p1", i * 10, f"r{i:02d}"), "value": f"v{i}"}
                for i in range(1, 6)
            ],
            "ops": [
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "close_cursor", "cursor_id": "c1"},
            ],
        }
        out = run(workload)
        p1, p2, p3 = out["results"][1], out["results"][2], out["results"][3]
        self.assertEqual([r["value"] for r in p1["rows"]], ["v1", "v2"])
        self.assertTrue(p1["has_more"])
        self.assertIsInstance(p1["next_token"], str)
        self.assertEqual([r["value"] for r in p2["rows"]], ["v3", "v4"])
        self.assertTrue(p2["has_more"])
        self.assertEqual([r["value"] for r in p3["rows"]], ["v5"])
        self.assertFalse(p3["has_more"])
        self.assertIsNone(p3["next_token"])

    def test_autocommit_put_and_delete(self) -> None:
        workload = {
            "initial_rows": [
                {"key": _k("p1", 10, "r1"), "value": "v1"},
                {"key": _k("p1", 20, "r2"), "value": "v2"},
            ],
            "ops": [
                {"op": "put", "key": _k("p1", 30, "r3"), "value": "v3"},
                {"op": "delete", "key": _k("p1", 20, "r2")},
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 5},
                {"op": "fetch_page", "cursor_id": "c1"},
            ],
        }
        out = run(workload)
        self.assertEqual(out["final_commit_ts"], 3)
        rows = out["results"][3]["rows"]
        self.assertEqual([r["value"] for r in rows], ["v1", "v3"])

    def test_tx_commit_and_abort(self) -> None:
        workload = {
            "initial_rows": [
                {"key": _k("p1", 10, "r1"), "value": "v1"},
            ],
            "ops": [
                {"op": "begin", "tx": "t1"},
                {"op": "put", "tx": "t1", "key": _k("p1", 20, "r2"), "value": "committed"},
                {"op": "commit", "tx": "t1"},
                {"op": "begin", "tx": "t2"},
                {"op": "put", "tx": "t2", "key": _k("p1", 30, "r3"), "value": "aborted"},
                {"op": "abort", "tx": "t2"},
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 5},
                {"op": "fetch_page", "cursor_id": "c1"},
            ],
        }
        out = run(workload)
        self.assertEqual(out["results"][2]["commit_ts"], 2)
        rows = out["results"][7]["rows"]
        self.assertEqual([r["value"] for r in rows], ["v1", "committed"])

    def test_partition_filter_and_inclusive_range_asc(self) -> None:
        workload = {
            "initial_rows": [
                {"key": _k("p1", 10, "r1"), "value": "p1-10"},
                {"key": _k("p1", 20, "r2"), "value": "p1-20"},
                {"key": _k("p1", 30, "r3"), "value": "p1-30"},
                {"key": _k("p2", 20, "r4"), "value": "p2-20"},
            ],
            "ops": [
                {
                    "op": "open_cursor",
                    "cursor_id": "c1",
                    "partition_key": "p1",
                    "min_key": _k("p1", 10, "r1"),
                    "max_key": _k("p1", 20, "r2"),
                    "min_inclusive": True,
                    "max_inclusive": True,
                    "page_size": 5,
                },
                {"op": "fetch_page", "cursor_id": "c1"},
            ],
        }
        out = run(workload)
        rows = out["results"][1]["rows"]
        self.assertEqual([r["value"] for r in rows], ["p1-10", "p1-20"])

    def test_gc_after_cursor_close(self) -> None:
        workload = {
            "initial_rows": [
                {"key": _k("p1", 10, "r1"), "value": "v1"},
                {"key": _k("p1", 20, "r2"), "value": "v2"},
            ],
            "ops": [
                {"op": "put", "key": _k("p1", 10, "r1"), "value": "v1b"},
                {"op": "delete", "key": _k("p1", 20, "r2")},
                {"op": "open_cursor", "cursor_id": "c1", "page_size": 5},
                {"op": "fetch_page", "cursor_id": "c1"},
                {"op": "close_cursor", "cursor_id": "c1"},
                {"op": "gc"},
                {"op": "open_cursor", "cursor_id": "c2", "page_size": 5},
                {"op": "fetch_page", "cursor_id": "c2"},
            ],
        }
        out = run(workload)
        gc_res = out["results"][5]
        self.assertEqual(gc_res["effective_watermark"], 3)
        self.assertEqual(gc_res["pruned_versions"], 3)
        self.assertEqual(gc_res["pruned_keys"], 1)
        rows = out["results"][7]["rows"]
        self.assertEqual([r["value"] for r in rows], ["v1b"])

    def test_input_immutability_and_cli_smoke(self) -> None:
        sample_path = Path(__file__).resolve().parent / "sample.json"
        workload = json.loads(sample_path.read_text(encoding="utf-8"))
        before = copy.deepcopy(workload)
        out = run(workload)
        self.assertEqual(workload, before)

        proc = subprocess.run(
            [sys.executable, str(Path(__file__).resolve().parent / "engine.py"), str(sample_path)],
            capture_output=True,
            text=True,
            check=True,
        )
        cli_out = json.loads(proc.stdout)
        self.assertEqual(cli_out, out)


if __name__ == "__main__":
    unittest.main()
