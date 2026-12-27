from __future__ import annotations

"""42 deterministic hidden evaluation cases across core (16), edge (20), and legacy (6)."""

from dataclasses import dataclass
from typing import Any, Dict, List


def _k(partition: str, sort_key: Any, row_id: str) -> Dict[str, Any]:
    return {"partition_key": partition, "sort_key": sort_key, "row_id": row_id}


def _row(partition: str, sort_key: Any, row_id: str, value: Any) -> Dict[str, Any]:
    return {"key": _k(partition, sort_key, row_id), "value": value}


@dataclass(frozen=True)
class CaseSpec:
    case_id: str
    group: str  # "core" | "edge" | "legacy"
    title: str
    bug_class: str
    workload: Dict[str, Any]


def build_cases() -> List[CaseSpec]:
    cases: List[CaseSpec] = []

    # =========================================================================
    # CORE CASES (16 cases -> 36.0 pts, 2.25 pts each)
    # =========================================================================

    # 1. Leaf split triggered by inserts BEFORE cursor position (mid-leaf!)
    cases.append(
        CaseSpec(
            case_id="core_split_insert_before_cursor",
            group="core",
            title="ASC cursor survives leaf split triggered by inserts before cursor slot",
            bug_class="split_stability",
            workload={
                "config": {"leaf_capacity": 4, "internal_capacity": 2},
                "initial_rows": [
                    _row("p1", 10, "r10", "v10"),
                    _row("p1", 20, "r20", "v20"),
                    _row("p1", 30, "r30", "v30"),
                    _row("p1", 40, "r40", "v40"),
                ],
                "ops": [
                    # All 4 initial rows live in leaf 1; page 1 parks cursor mid-leaf at slot 1
                    {"op": "open_cursor", "cursor_id": "c1", "partition_key": "p1", "page_size": 1},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    # Insert keys < 10 and between 10 and 20, forcing leaf 1 to split mid-cursor
                    {"op": "put", "key": _k("p1", 5, "r05"), "value": "v05"},
                    {"op": "put", "key": _k("p1", 7, "r07"), "value": "v07"},
                    {"op": "put", "key": _k("p1", 15, "r15"), "value": "v15"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 2. Leaf split right at the cursor's last returned boundary key
    cases.append(
        CaseSpec(
            case_id="core_split_insert_at_boundary",
            group="core",
            title="Split right across cursor fence key causes neither skips nor duplicates",
            bug_class="split_stability",
            workload={
                "config": {"leaf_capacity": 4, "internal_capacity": 2},
                "initial_rows": [
                    _row("p1", 10, "r10", "v10"),
                    _row("p1", 20, "r20", "v20"),
                    _row("p1", 30, "r30", "v30"),
                    _row("p1", 40, "r40", "v40"),
                ],
                "ops": [
                    # Page 1 reads [10, 20], parking cursor at slot 2 inside leaf 1
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    # Insert keys around 20..30 to split leaf 1 right across the fence boundary
                    {"op": "put", "key": _k("p1", 21, "r21"), "value": "v21"},
                    {"op": "put", "key": _k("p1", 25, "r25"), "value": "v25"},
                    {"op": "put", "key": _k("p1", 28, "r28"), "value": "v28"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 3. Cascading multi-level internal+leaf splits between every page
    cases.append(
        CaseSpec(
            case_id="core_cascading_splits_multi_page",
            group="core",
            title="Multi-level cascading B+Tree splits between every page fetch",
            bug_class="split_stability",
            workload={
                "config": {"leaf_capacity": 2, "internal_capacity": 2},
                "initial_rows": [
                    _row("p1", i * 10, f"r{i:02d}", f"init-{i}") for i in range(1, 12)
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "put", "key": _k("p1", 12, "x1"), "value": "n1"},
                    {"op": "put", "key": _k("p1", 14, "x2"), "value": "n2"},
                    {"op": "put", "key": _k("p1", 16, "x3"), "value": "n3"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "put", "key": _k("p1", 32, "x4"), "value": "n4"},
                    {"op": "put", "key": _k("p1", 35, "x5"), "value": "n5"},
                    {"op": "put", "key": _k("p1", 38, "x6"), "value": "n6"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "put", "key": _k("p1", 51, "x7"), "value": "n7"},
                    {"op": "put", "key": _k("p1", 55, "x8"), "value": "n8"},
                    {"op": "put", "key": _k("p1", 75, "x9"), "value": "n9"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "put", "key": _k("p1", 85, "x10"), "value": "n10"},
                    {"op": "put", "key": _k("p1", 95, "x11"), "value": "n11"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 4. Reverse (DESC) pagination under concurrent inserts & leaf splits
    cases.append(
        CaseSpec(
            case_id="core_concurrent_split_desc",
            group="core",
            title="DESC cursor pagination stays exact under concurrent leaf splits",
            bug_class="split_stability",
            workload={
                "config": {"leaf_capacity": 2, "internal_capacity": 2},
                "initial_rows": [
                    _row("p1", i * 10, f"r{i:02d}", f"v{i}") for i in range(1, 9)
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c_desc", "direction": "DESC", "nulls": "LAST", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_desc"},
                    {"op": "put", "key": _k("p1", 65, "n1"), "value": "new1"},
                    {"op": "put", "key": _k("p1", 68, "n2"), "value": "new2"},
                    {"op": "put", "key": _k("p1", 75, "n3"), "value": "new3"},
                    {"op": "fetch_page", "cursor_id": "c_desc"},
                    {"op": "put", "key": _k("p1", 35, "n4"), "value": "new4"},
                    {"op": "put", "key": _k("p1", 38, "n5"), "value": "new5"},
                    {"op": "fetch_page", "cursor_id": "c_desc"},
                    {"op": "fetch_page", "cursor_id": "c_desc"},
                    {"op": "close_cursor", "cursor_id": "c_desc"},
                ],
            },
        )
    )

    # 5. Snapshot isolation prevents post-open committed inserts (phantom reads)
    cases.append(
        CaseSpec(
            case_id="core_snapshot_isolation_inserts",
            group="core",
            title="Post-open committed inserts do not appear as phantom rows",
            bug_class="snapshot_isolation",
            workload={
                "config": {"leaf_capacity": 4, "internal_capacity": 4},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 30, "r3", "v3"),
                    _row("p1", 50, "r5", "v5"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "put", "key": _k("p1", 20, "r2"), "value": "phantom-autocommit"},
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 40, "r4"), "value": "phantom-tx"},
                    {"op": "commit", "tx": "t1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    # Fresh cursor opened now MUST see the committed rows
                    {"op": "open_cursor", "cursor_id": "c2", "page_size": 10},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c2"},
                ],
            },
        )
    )

    # 6. Snapshot isolation protects against concurrent updates and deletes
    cases.append(
        CaseSpec(
            case_id="core_snapshot_isolation_updates_deletes",
            group="core",
            title="Post-open committed updates and deletes do not mutate pinned snapshot",
            bug_class="snapshot_isolation",
            workload={
                "config": {"leaf_capacity": 4, "internal_capacity": 4},
                "initial_rows": [
                    _row("p1", 10, "r1", "orig-1"),
                    _row("p1", 20, "r2", "orig-2"),
                    _row("p1", 30, "r3", "orig-3"),
                    _row("p1", 40, "r4", "orig-4"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "put", "key": _k("p1", 30, "r3"), "value": "updated-3"},
                    {"op": "delete", "key": _k("p1", 40, "r4")},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "open_cursor", "cursor_id": "c2", "page_size": 10},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c2"},
                ],
            },
        )
    )

    # 7. Multiple concurrent cursors pinned to different snapshot timestamps
    cases.append(
        CaseSpec(
            case_id="core_multiple_concurrent_snapshots",
            group="core",
            title="Interleaved cursors at ts=1 and ts=3 see distinct consistent snapshots",
            bug_class="snapshot_isolation",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1@1"),
                    _row("p1", 20, "r2", "v2@1"),
                    _row("p1", 30, "r3", "v3@1"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c_ts1", "page_size": 2},
                    {"op": "put", "key": _k("p1", 20, "r2"), "value": "v2@2"},
                    {"op": "put", "key": _k("p1", 40, "r4"), "value": "v4@3"},
                    {"op": "open_cursor", "cursor_id": "c_ts3", "page_size": 2},
                    {"op": "delete", "key": _k("p1", 10, "r1")},
                    {"op": "put", "key": _k("p1", 30, "r3"), "value": "v3@5"},
                    {"op": "fetch_page", "cursor_id": "c_ts1"},
                    {"op": "fetch_page", "cursor_id": "c_ts3"},
                    {"op": "fetch_page", "cursor_id": "c_ts1"},
                    {"op": "fetch_page", "cursor_id": "c_ts3"},
                    {"op": "close_cursor", "cursor_id": "c_ts1"},
                    {"op": "close_cursor", "cursor_id": "c_ts3"},
                ],
            },
        )
    )

    # 8. Read-Your-Own-Writes: insert + overwrite merged without duplicates across pages
    cases.append(
        CaseSpec(
            case_id="core_ryow_insert_and_update",
            group="core",
            title="RYOW merges uncommitted inserts and updates in exact sort order without duplicates",
            bug_class="ryow",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "old-10"),
                    _row("p1", 30, "r3", "old-30"),
                    _row("p1", 50, "r5", "old-50"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 20, "r2"), "value": "new-20"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 30, "r3"), "value": "updated-30"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 60, "r6"), "value": "new-60"},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "commit", "tx": "t1"},
                ],
            },
        )
    )

    # 9. Read-Your-Own-Writes: uncommitted deletes shadow committed rows across pages
    cases.append(
        CaseSpec(
            case_id="core_ryow_delete_shadowing",
            group="core",
            title="RYOW uncommitted deletes hide older committed rows across multi-page scan",
            bug_class="ryow",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                    _row("p1", 30, "r3", "v3"),
                    _row("p1", 40, "r4", "v4"),
                    _row("p1", 50, "r5", "v5"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "delete", "tx": "t1", "key": _k("p1", 20, "r2")},
                    {"op": "delete", "tx": "t1", "key": _k("p1", 40, "r4")},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    # Concurrent standalone cursor must still see v2 and v4!
                    {"op": "open_cursor", "cursor_id": "c_pub", "page_size": 10},
                    {"op": "fetch_page", "cursor_id": "c_pub"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c_pub"},
                    {"op": "abort", "tx": "t1"},
                ],
            },
        )
    )

    # 10. Two concurrent transactions each isolate their own uncommitted writes
    cases.append(
        CaseSpec(
            case_id="core_ryow_isolation_across_txs",
            group="core",
            title="Concurrent transactions see only their own uncommitted writes and committed snapshot",
            bug_class="ryow",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "base-10"),
                    _row("p1", 20, "r2", "base-20"),
                    _row("p1", 30, "r3", "base-30"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "begin", "tx": "t2"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "t1-10"},
                    {"op": "delete", "tx": "t1", "key": _k("p1", 30, "r3")},
                    {"op": "put", "tx": "t2", "key": _k("p1", 20, "r2"), "value": "t2-20"},
                    {"op": "put", "tx": "t2", "key": _k("p1", 25, "r25"), "value": "t2-25"},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 2},
                    {"op": "open_cursor", "cursor_id": "c2", "tx": "t2", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c2"},
                    {"op": "commit", "tx": "t1"},
                    {"op": "commit", "tx": "t2"},
                ],
            },
        )
    )

    # 11. CommandId / Halloween isolation inside a single transaction
    cases.append(
        CaseSpec(
            case_id="core_ryow_halloween_command_id",
            group="core",
            title="Cursor pins tx write_seq at open_cursor, preventing Halloween leakage of later tx writes",
            bug_class="ryow",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                    _row("p1", 30, "r3", "v3"),
                    _row("p1", 40, "r4", "v4"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 15, "r15"), "value": "before-open"},
                    {"op": "open_cursor", "cursor_id": "c_early", "tx": "t1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_early"},
                    # Writes by t1 AFTER c_early opened must NOT affect c_early
                    {"op": "put", "tx": "t1", "key": _k("p1", 35, "r35"), "value": "after-open-insert"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 30, "r3"), "value": "after-open-update"},
                    {"op": "delete", "tx": "t1", "key": _k("p1", 40, "r4")},
                    {"op": "fetch_page", "cursor_id": "c_early"},
                    {"op": "fetch_page", "cursor_id": "c_early"},
                    # Fresh cursor c_late opened inside t1 MUST see the later writes
                    {"op": "open_cursor", "cursor_id": "c_late", "tx": "t1", "page_size": 10},
                    {"op": "fetch_page", "cursor_id": "c_late"},
                    {"op": "close_cursor", "cursor_id": "c_early"},
                    {"op": "close_cursor", "cursor_id": "c_late"},
                    {"op": "commit", "tx": "t1"},
                ],
            },
        )
    )

    # 12. ASC NULLS FIRST vs NULLS LAST across multiple pages and partitions
    cases.append(
        CaseSpec(
            case_id="core_nulls_first_vs_last_asc",
            group="core",
            title="ASC pagination honors both NULLS FIRST and NULLS LAST across partitions",
            bug_class="ordering_bounds",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", None, "r_na", "p1-null-a"),
                    _row("p1", None, "r_nb", "p1-null-b"),
                    _row("p1", 10, "r1", "p1-10"),
                    _row("p1", 20, "r2", "p1-20"),
                    _row("p2", None, "r_nc", "p2-null-c"),
                    _row("p2", 5, "r3", "p2-5"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c_first", "direction": "ASC", "nulls": "FIRST", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_first"},
                    {"op": "fetch_page", "cursor_id": "c_first"},
                    {"op": "fetch_page", "cursor_id": "c_first"},
                    {"op": "open_cursor", "cursor_id": "c_last", "direction": "ASC", "nulls": "LAST", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_last"},
                    {"op": "fetch_page", "cursor_id": "c_last"},
                    {"op": "fetch_page", "cursor_id": "c_last"},
                    {"op": "close_cursor", "cursor_id": "c_first"},
                    {"op": "close_cursor", "cursor_id": "c_last"},
                ],
            },
        )
    )

    # 13. DESC NULLS FIRST vs NULLS LAST across multiple pages and partitions
    cases.append(
        CaseSpec(
            case_id="core_nulls_first_vs_last_desc",
            group="core",
            title="DESC pagination honors NULLS FIRST and NULLS LAST independently of reverse leaf order",
            bug_class="ordering_bounds",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", None, "r_na", "p1-null-a"),
                    _row("p1", None, "r_nb", "p1-null-b"),
                    _row("p1", 10, "r1", "p1-10"),
                    _row("p1", 20, "r2", "p1-20"),
                    _row("p2", None, "r_nc", "p2-null-c"),
                    _row("p2", 5, "r3", "p2-5"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c_df", "direction": "DESC", "nulls": "FIRST", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_df"},
                    {"op": "fetch_page", "cursor_id": "c_df"},
                    {"op": "fetch_page", "cursor_id": "c_df"},
                    {"op": "open_cursor", "cursor_id": "c_dl", "direction": "DESC", "nulls": "LAST", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_dl"},
                    {"op": "fetch_page", "cursor_id": "c_dl"},
                    {"op": "fetch_page", "cursor_id": "c_dl"},
                    {"op": "close_cursor", "cursor_id": "c_df"},
                    {"op": "close_cursor", "cursor_id": "c_dl"},
                ],
            },
        )
    )

    # 14. Inclusive vs exclusive range bounds in both ASC and DESC
    cases.append(
        CaseSpec(
            case_id="core_range_bounds_inclusive_exclusive",
            group="core",
            title="min_inclusive and max_inclusive flags work identically in ASC and DESC",
            bug_class="ordering_bounds",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "v10"),
                    _row("p1", 20, "r2", "v20"),
                    _row("p1", 30, "r3", "v30"),
                    _row("p1", 40, "r4", "v40"),
                    _row("p1", 50, "r5", "v50"),
                ],
                "ops": [
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_asc_excl",
                        "min_key": _k("p1", 10, "r1"),
                        "max_key": _k("p1", 50, "r5"),
                        "min_inclusive": False,
                        "max_inclusive": False,
                        "direction": "ASC",
                        "page_size": 2,
                    },
                    {"op": "fetch_page", "cursor_id": "c_asc_excl"},
                    {"op": "fetch_page", "cursor_id": "c_asc_excl"},
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_desc_excl",
                        "min_key": _k("p1", 10, "r1"),
                        "max_key": _k("p1", 50, "r5"),
                        "min_inclusive": False,
                        "max_inclusive": True,
                        "direction": "DESC",
                        "page_size": 2,
                    },
                    {"op": "fetch_page", "cursor_id": "c_desc_excl"},
                    {"op": "fetch_page", "cursor_id": "c_desc_excl"},
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_desc_min_incl_max_excl",
                        "min_key": _k("p1", 10, "r1"),
                        "max_key": _k("p1", 40, "r4"),
                        "min_inclusive": True,
                        "max_inclusive": False,
                        "direction": "DESC",
                        "page_size": 5,
                    },
                    {"op": "fetch_page", "cursor_id": "c_desc_min_incl_max_excl"},
                ],
            },
        )
    )

    # 15. GC respects open cursor snapshot pin, then reclaims once cursor closes
    cases.append(
        CaseSpec(
            case_id="core_gc_respects_open_cursor_pin",
            group="core",
            title="GC clamps watermark to open cursor snapshot_ts and reclaims only after close_cursor",
            bug_class="gc_tombstones",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1@1"),
                    _row("p1", 20, "r2", "v2@1"),
                    _row("p1", 30, "r3", "v3@1"),
                    _row("p1", 40, "r4", "v4@1"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c_pin", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_pin"},
                    # Mutate and delete remaining rows at ts=2,3,4
                    {"op": "put", "key": _k("p1", 30, "r3"), "value": "v3@2"},
                    {"op": "delete", "key": _k("p1", 30, "r3")},
                    {"op": "delete", "key": _k("p1", 40, "r4")},
                    # GC while c_pin is still open must NOT advance watermark past 1
                    {"op": "gc"},
                    # c_pin must still read v3@1 and v4@1!
                    {"op": "fetch_page", "cursor_id": "c_pin"},
                    {"op": "close_cursor", "cursor_id": "c_pin"},
                    # Now GC advances to commit_ts=4 and reclaims old versions + tombstones
                    {"op": "gc"},
                    {"op": "open_cursor", "cursor_id": "c_after", "page_size": 10},
                    {"op": "fetch_page", "cursor_id": "c_after"},
                ],
            },
        )
    )

    # 16. Jumping over consecutive all-tombstone / all-future / GC-emptied leaves
    cases.append(
        CaseSpec(
            case_id="core_empty_and_tombstone_leaves_jump",
            group="core",
            title="ASC and DESC scans skip consecutive empty, all-tombstone, and all-future leaves",
            bug_class="gc_tombstones",
            workload={
                "config": {"leaf_capacity": 2, "internal_capacity": 2},
                "initial_rows": [
                    _row("p1", i * 10, f"r{i:02d}", f"v{i}") for i in range(1, 11)
                ],
                "ops": [
                    # Delete entire middle leaves (r03..r08) so leaves are all tombstones
                    {"op": "delete", "key": _k("p1", 30, "r03")},
                    {"op": "delete", "key": _k("p1", 40, "r04")},
                    {"op": "delete", "key": _k("p1", 50, "r05")},
                    {"op": "delete", "key": _k("p1", 60, "r06")},
                    {"op": "delete", "key": _k("p1", 70, "r07")},
                    {"op": "delete", "key": _k("p1", 80, "r08")},
                    # Scan across tombstone leaves BEFORE GC
                    {"op": "open_cursor", "cursor_id": "c_tomb_asc", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_tomb_asc"},
                    {"op": "fetch_page", "cursor_id": "c_tomb_asc"},
                    {"op": "close_cursor", "cursor_id": "c_tomb_asc"},
                    # Now GC empties the middle leaves physically
                    {"op": "gc"},
                    # Scan ASC and DESC across physically empty leaves
                    {"op": "open_cursor", "cursor_id": "c_empty_asc", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_empty_asc"},
                    {"op": "fetch_page", "cursor_id": "c_empty_asc"},
                    {"op": "close_cursor", "cursor_id": "c_empty_asc"},
                    {"op": "open_cursor", "cursor_id": "c_empty_desc", "direction": "DESC", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c_empty_desc"},
                    {"op": "fetch_page", "cursor_id": "c_empty_desc"},
                    {"op": "close_cursor", "cursor_id": "c_empty_desc"},
                ],
            },
        )
    )

    # =========================================================================
    # EDGE CASES (20 cases -> 14.0 pts, 0.70 pts each)
    # =========================================================================

    # 17. RYOW delete then re-insert same key in one tx
    cases.append(
        CaseSpec(
            case_id="edge_ryow_delete_then_reinsert",
            group="edge",
            title="RYOW delete followed by re-insert of same key shows re-inserted value once",
            bug_class="ryow",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "orig"),
                    _row("p1", 20, "r2", "keep"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "delete", "tx": "t1", "key": _k("p1", 10, "r1")},
                    {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "reborn"},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "commit", "tx": "t1"},
                ],
            },
        )
    )

    # 18. RYOW insert then delete brand-new key
    cases.append(
        CaseSpec(
            case_id="edge_ryow_insert_then_delete",
            group="edge",
            title="RYOW insert followed by delete of new key produces no visible row",
            bug_class="ryow",
            workload={
                "initial_rows": [_row("p1", 10, "r1", "base")],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 15, "r15"), "value": "ephemeral"},
                    {"op": "delete", "tx": "t1", "key": _k("p1", 15, "r15")},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "commit", "tx": "t1"},
                ],
            },
        )
    )

    # 19. RYOW multiple overwrites before and after open_cursor
    cases.append(
        CaseSpec(
            case_id="edge_ryow_multiple_overwrites",
            group="edge",
            title="Repeated RYOW overwrites resolve to latest seq <= cursor.tx_write_seq",
            bug_class="ryow",
            workload={
                "initial_rows": [_row("p1", 10, "r1", "v0")],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "v1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "v2"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "v3"},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 5},
                    {"op": "put", "tx": "t1", "key": _k("p1", 10, "r1"), "value": "v4"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "open_cursor", "cursor_id": "c2", "tx": "t1", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "commit", "tx": "t1"},
                ],
            },
        )
    )

    # 20. Last returned boundary key is deleted by another writer mid-scan
    cases.append(
        CaseSpec(
            case_id="edge_ryow_boundary_key_deleted_by_other",
            group="edge",
            title="Cursor continues cleanly when its last_key is concurrently deleted and neighbors inserted",
            bug_class="split_stability",
            workload={
                "config": {"leaf_capacity": 2, "internal_capacity": 2},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                    _row("p1", 30, "r3", "v3"),
                    _row("p1", 40, "r4", "v4"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 25, "r25"), "value": "t1-25"},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    # Concurrent writer deletes r2 (last_key!) and inserts r22, r28, runs GC
                    {"op": "delete", "key": _k("p1", 20, "r2")},
                    {"op": "put", "key": _k("p1", 22, "r22"), "value": "other-22"},
                    {"op": "put", "key": _k("p1", 28, "r28"), "value": "other-28"},
                    {"op": "gc"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "commit", "tx": "t1"},
                ],
            },
        )
    )

    # 21. Exact page_size multiple -> exact has_more=False on final page
    cases.append(
        CaseSpec(
            case_id="edge_exact_page_size_multiple",
            group="edge",
            title="Exact lookahead reports has_more=False when total rows is a multiple of page_size",
            bug_class="cursor_contract",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                    _row("p1", 30, "r3", "v3"),
                    _row("p1", 40, "r4", "v4"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 22. Re-fetching an exhausted cursor cleanly returns empty page
    cases.append(
        CaseSpec(
            case_id="edge_exhausted_cursor_refetch",
            group="edge",
            title="Repeated fetch_page on exhausted cursor returns empty rows and has_more=False",
            bug_class="cursor_contract",
            workload={
                "initial_rows": [_row("p1", 10, "r1", "only")],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1", "token": None},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 23. Empty table, non-matching partition, and inverted/degenerate empty range
    cases.append(
        CaseSpec(
            case_id="edge_empty_table_and_empty_range",
            group="edge",
            title="Empty table, missing partition, and min_key > max_key return empty pages cleanly",
            bug_class="ordering_bounds",
            workload={
                "initial_rows": [],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c_empty", "page_size": 3},
                    {"op": "fetch_page", "cursor_id": "c_empty"},
                    {"op": "put", "key": _k("p1", 20, "r2"), "value": "v2"},
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_inv",
                        "min_key": _k("p1", 30, "r3"),
                        "max_key": _k("p1", 10, "r1"),
                        "page_size": 3,
                    },
                    {"op": "fetch_page", "cursor_id": "c_inv"},
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_excl_eq",
                        "min_key": _k("p1", 20, "r2"),
                        "max_key": _k("p1", 20, "r2"),
                        "min_inclusive": False,
                        "max_inclusive": True,
                        "page_size": 3,
                    },
                    {"op": "fetch_page", "cursor_id": "c_excl_eq"},
                    {"op": "open_cursor", "cursor_id": "c_no_part", "partition_key": "missing", "page_size": 3},
                    {"op": "fetch_page", "cursor_id": "c_no_part"},
                ],
            },
        )
    )

    # 24. Single-point inclusive range in both ASC and DESC
    cases.append(
        CaseSpec(
            case_id="edge_single_point_range",
            group="edge",
            title="Single-point inclusive range min_key == max_key returns exact 1 row in ASC and DESC",
            bug_class="ordering_bounds",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                    _row("p1", 30, "r3", "v3"),
                ],
                "ops": [
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_asc",
                        "min_key": _k("p1", 20, "r2"),
                        "max_key": _k("p1", 20, "r2"),
                        "min_inclusive": True,
                        "max_inclusive": True,
                        "direction": "ASC",
                        "page_size": 1,
                    },
                    {"op": "fetch_page", "cursor_id": "c_asc"},
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_desc",
                        "min_key": _k("p1", 20, "r2"),
                        "max_key": _k("p1", 20, "r2"),
                        "min_inclusive": True,
                        "max_inclusive": True,
                        "direction": "DESC",
                        "page_size": 1,
                    },
                    {"op": "fetch_page", "cursor_id": "c_desc"},
                ],
            },
        )
    )

    # 25. Range bounds where min_key or max_key itself has sort_key=None
    cases.append(
        CaseSpec(
            case_id="edge_null_bounds_with_nulls_first_and_last",
            group="edge",
            title="Bounds containing sort_key=None obey NULLS FIRST and NULLS LAST semantics",
            bug_class="ordering_bounds",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", None, "r1", "null-1"),
                    _row("p1", None, "r2", "null-2"),
                    _row("p1", 10, "r3", "int-10"),
                    _row("p1", 20, "r4", "int-20"),
                ],
                "ops": [
                    # NULLS FIRST: None(r1) < None(r2) < 10(r3) < 20(r4)
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_nf",
                        "min_key": _k("p1", None, "r1"),
                        "max_key": _k("p1", 10, "r3"),
                        "min_inclusive": False,
                        "max_inclusive": True,
                        "direction": "ASC",
                        "nulls": "FIRST",
                        "page_size": 5,
                    },
                    {"op": "fetch_page", "cursor_id": "c_nf"},
                    # NULLS LAST: 10(r3) < 20(r4) < None(r1) < None(r2)
                    {
                        "op": "open_cursor",
                        "cursor_id": "c_nl",
                        "min_key": _k("p1", 20, "r4"),
                        "max_key": _k("p1", None, "r2"),
                        "min_inclusive": True,
                        "max_inclusive": False,
                        "direction": "DESC",
                        "nulls": "LAST",
                        "page_size": 5,
                    },
                    {"op": "fetch_page", "cursor_id": "c_nl"},
                ],
            },
        )
    )

    # 26. Multi-partition NULL ordering across all 4 (ASC/DESC x FIRST/LAST) modes
    cases.append(
        CaseSpec(
            case_id="edge_multi_partition_null_ordering_boundaries",
            group="edge",
            title="All 4 (ASC/DESC x NULLS FIRST/LAST) modes paginate accurately across 3 partitions",
            bug_class="ordering_bounds",
            workload={
                "config": {"leaf_capacity": 2, "internal_capacity": 2},
                "initial_rows": [
                    _row("a", None, "r1", "a-n1"),
                    _row("a", None, "r2", "a-n2"),
                    _row("a", -5, "r3", "a--5"),
                    _row("a", 0, "r4", "a-0"),
                    _row("b", None, "r1", "b-n1"),
                    _row("c", 10, "r1", "c-10"),
                    _row("c", None, "r2", "c-n2"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c_af", "direction": "ASC", "nulls": "FIRST", "page_size": 3},
                    {"op": "fetch_page", "cursor_id": "c_af"},
                    {"op": "fetch_page", "cursor_id": "c_af"},
                    {"op": "fetch_page", "cursor_id": "c_af"},
                    {"op": "open_cursor", "cursor_id": "c_al", "direction": "ASC", "nulls": "LAST", "page_size": 3},
                    {"op": "fetch_page", "cursor_id": "c_al"},
                    {"op": "fetch_page", "cursor_id": "c_al"},
                    {"op": "fetch_page", "cursor_id": "c_al"},
                    {"op": "open_cursor", "cursor_id": "c_df", "direction": "DESC", "nulls": "FIRST", "page_size": 3},
                    {"op": "fetch_page", "cursor_id": "c_df"},
                    {"op": "fetch_page", "cursor_id": "c_df"},
                    {"op": "fetch_page", "cursor_id": "c_df"},
                    {"op": "open_cursor", "cursor_id": "c_dl", "direction": "DESC", "nulls": "LAST", "page_size": 3},
                    {"op": "fetch_page", "cursor_id": "c_dl"},
                    {"op": "fetch_page", "cursor_id": "c_dl"},
                    {"op": "fetch_page", "cursor_id": "c_dl"},
                ],
            },
        )
    )

    # 27. Negative, zero, large integers and None sort_keys
    cases.append(
        CaseSpec(
            case_id="edge_negative_and_large_sort_keys",
            group="edge",
            title="Negative, zero, and large sort_keys order correctly alongside None",
            bug_class="ordering_bounds",
            workload={
                "config": {"leaf_capacity": 2, "internal_capacity": 2},
                "initial_rows": [
                    _row("p1", -1000000, "r1", "neg-big"),
                    _row("p1", -1, "r2", "neg-1"),
                    _row("p1", 0, "r3", "zero"),
                    _row("p1", 1000000, "r4", "pos-big"),
                    _row("p1", None, "r5", "null"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "direction": "ASC", "nulls": "LAST", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "open_cursor", "cursor_id": "c2", "direction": "DESC", "nulls": "FIRST", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "fetch_page", "cursor_id": "c2"},
                ],
            },
        )
    )

    # 28. page_size=1 under continuous concurrent churn (inserts, deletes, splits, GC)
    churn_ops: List[Dict[str, Any]] = [
        {"op": "open_cursor", "cursor_id": "c1", "page_size": 1},
    ]
    for i in range(1, 9):
        churn_ops.append({"op": "fetch_page", "cursor_id": "c1"})
        churn_ops.append({"op": "put", "key": _k("p1", i * 10 + 5, f"n{i}"), "value": f"new-{i}"})
        if i % 2 == 0:
            churn_ops.append({"op": "delete", "key": _k("p1", i * 10, f"r{i:02d}")})
            churn_ops.append({"op": "gc"})
    churn_ops.append({"op": "close_cursor", "cursor_id": "c1"})
    churn_ops.append({"op": "gc"})
    cases.append(
        CaseSpec(
            case_id="edge_page_size_one_under_churn",
            group="edge",
            title="page_size=1 stays 100% consistent under per-page inserts, deletes, splits, and GC",
            bug_class="split_stability",
            workload={
                "config": {"leaf_capacity": 2, "internal_capacity": 2},
                "initial_rows": [_row("p1", i * 10, f"r{i:02d}", f"orig-{i}") for i in range(1, 9)],
                "ops": churn_ops,
            },
        )
    )

    # 29. Dynamic page_size override on fetch_page
    cases.append(
        CaseSpec(
            case_id="edge_dynamic_page_size_override",
            group="edge",
            title="fetch_page page_size override works with exact continuation and has_more",
            bug_class="cursor_contract",
            workload={
                "initial_rows": [_row("p1", i * 10, f"r{i:02d}", f"v{i}") for i in range(1, 7)],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1", "page_size": 1},
                    {"op": "fetch_page", "cursor_id": "c1", "page_size": 3},
                    {"op": "fetch_page", "cursor_id": "c1", "page_size": 2},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 30. Cursor spec mismatch rejection without advancing cursor
    cases.append(
        CaseSpec(
            case_id="edge_cursor_spec_mismatch_rejection",
            group="edge",
            title="Mismatched spec fields on fetch_page return cursor_spec_mismatch without advancing cursor",
            bug_class="cursor_contract",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                    _row("p1", 30, "r3", "v3"),
                ],
                "ops": [
                    {
                        "op": "open_cursor",
                        "cursor_id": "c1",
                        "partition_key": "p1",
                        "min_key": _k("p1", 10, "r1"),
                        "max_key": _k("p1", 30, "r3"),
                        "min_inclusive": True,
                        "max_inclusive": True,
                        "direction": "ASC",
                        "nulls": "FIRST",
                        "page_size": 1,
                    },
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1", "direction": "DESC"},
                    {"op": "fetch_page", "cursor_id": "c1", "nulls": "LAST"},
                    {"op": "fetch_page", "cursor_id": "c1", "partition_key": "p2"},
                    {"op": "fetch_page", "cursor_id": "c1", "min_inclusive": False},
                    {"op": "fetch_page", "cursor_id": "c1", "max_key": _k("p1", 20, "r2")},
                    # Valid fetch must return v2 (cursor was NOT advanced by failed calls)
                    {"op": "fetch_page", "cursor_id": "c1", "direction": "ASC", "nulls": "FIRST"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 31. Tampered token, unknown cursor, closed cursor, invalid page_size
    cases.append(
        CaseSpec(
            case_id="edge_invalid_token_and_closed_cursor_errors",
            group="edge",
            title="Invalid token, missing/closed cursor, and bad page_size return exact error codes",
            bug_class="cursor_contract",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                ],
                "ops": [
                    {"op": "fetch_page", "cursor_id": "ghost"},
                    {"op": "open_cursor", "cursor_id": "bad_ps", "page_size": 0},
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 1},
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 1},
                    {"op": "fetch_page", "cursor_id": "c1", "token": "tampered-token-123"},
                    {"op": "fetch_page", "cursor_id": "c1", "page_size": -2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1", "token": None},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 32. Cursor opened in tx returns cursor_tx_closed after commit/abort & unpins GC
    cases.append(
        CaseSpec(
            case_id="edge_cursor_tx_closed_after_commit_and_abort",
            group="edge",
            title="Tx-scoped cursors fail with cursor_tx_closed after tx commit/abort and release GC pin",
            bug_class="cursor_contract",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "open_cursor", "cursor_id": "c1", "tx": "t1", "page_size": 1},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "delete", "key": _k("p1", 20, "r2")},
                    {"op": "commit", "tx": "t1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    # Unclosed c1 belongs to committed t1, so GC must NOT be pinned at ts=1
                    {"op": "gc"},
                    {"op": "begin", "tx": "t2"},
                    {"op": "open_cursor", "cursor_id": "c2", "tx": "t2", "page_size": 1},
                    {"op": "abort", "tx": "t2"},
                    {"op": "fetch_page", "cursor_id": "c2"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c2"},
                ],
            },
        )
    )

    # 33. GC up_to_ts clamping and multi-version chain pruning
    cases.append(
        CaseSpec(
            case_id="edge_gc_up_to_ts_clamping_and_multi_version_chain",
            group="edge",
            title="Multi-version chains prune accurately under stepped up_to_ts watermarks",
            bug_class="gc_tombstones",
            workload={
                "initial_rows": [_row("p1", 10, "r1", "v1")],
                "ops": [
                    {"op": "put", "key": _k("p1", 10, "r1"), "value": "v2"},      # ts=2
                    {"op": "delete", "key": _k("p1", 10, "r1")},                  # ts=3
                    {"op": "put", "key": _k("p1", 10, "r1"), "value": "v4"},      # ts=4
                    {"op": "open_cursor", "cursor_id": "c_ts4", "page_size": 5},
                    {"op": "delete", "key": _k("p1", 10, "r1")},                  # ts=5
                    # Clamp to up_to_ts=2 (below pin=4)
                    {"op": "gc", "up_to_ts": 2},
                    # Attempt up_to_ts=5 -> clamped to pin=4
                    {"op": "gc", "up_to_ts": 5},
                    # c_ts4 still sees v4!
                    {"op": "fetch_page", "cursor_id": "c_ts4"},
                    {"op": "close_cursor", "cursor_id": "c_ts4"},
                    # Now full GC at ts=5 prunes v4 and ts=5 tombstone + removes key
                    {"op": "gc"},
                    {"op": "gc"},
                ],
            },
        )
    )

    # 34. GC shrinks the exact leaf a cursor is currently scanning mid-page
    cases.append(
        CaseSpec(
            case_id="edge_gc_shrinks_same_leaf_mid_scan",
            group="edge",
            title="GC deleting earlier keys in the same leaf mid-scan does not skip subsequent keys",
            bug_class="split_stability",
            workload={
                "config": {"leaf_capacity": 6, "internal_capacity": 4},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                    _row("p1", 30, "r3", "v3"),
                    _row("p1", 40, "r4", "v4"),
                    _row("p1", 50, "r5", "v5"),
                ],
                "ops": [
                    # Delete r1 and r2 at ts=2,3 BEFORE cursor opens at ts=3
                    {"op": "delete", "key": _k("p1", 10, "r1")},
                    {"op": "delete", "key": _k("p1", 20, "r2")},
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 1},
                    # Fetch page 1 -> gets r3 (all 5 keys still in same leaf before GC!)
                    {"op": "fetch_page", "cursor_id": "c1"},
                    # Now GC at watermark=3 physically removes r1 and r2 from the SAME leaf!
                    {"op": "gc"},
                    # Next fetches MUST return r4 then r5 (not skip r4 due to slot shift!)
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 35. Aborted transaction with many writes leaves zero trace and releases GC pin
    cases.append(
        CaseSpec(
            case_id="edge_tx_abort_leaves_no_trace_and_unpins_gc",
            group="edge",
            title="Aborted tx writes/deletes disappear completely and release GC watermark pin",
            bug_class="ryow",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                ],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 15, "r15"), "value": "tmp"},
                    {"op": "delete", "tx": "t1", "key": _k("p1", 10, "r1")},
                    {"op": "open_cursor", "cursor_id": "c_t1", "tx": "t1", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c_t1"},
                    {"op": "delete", "key": _k("p1", 20, "r2")},  # autocommit at ts=2
                    {"op": "gc"},  # pinned at ts=1 by active t1
                    {"op": "abort", "tx": "t1"},
                    {"op": "gc"},  # now unpinned -> watermark=2, prunes r2
                    {"op": "open_cursor", "cursor_id": "c_after", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c_after"},
                ],
            },
        )
    )

    # 36. Read-only transaction holds GC pin and commits without incrementing commit_ts
    cases.append(
        CaseSpec(
            case_id="edge_read_only_tx_commit_and_gc_pin",
            group="edge",
            title="Read-only transaction pins GC watermark and commits with commit_ts=None",
            bug_class="gc_tombstones",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                ],
                "ops": [
                    {"op": "begin", "tx": "ro"},
                    {"op": "delete", "key": _k("p1", 10, "r1")},  # ts=2
                    {"op": "put", "key": _k("p1", 20, "r2"), "value": "v2b"},  # ts=3
                    {"op": "gc"},  # pinned at ts=1 by ro
                    {"op": "open_cursor", "cursor_id": "c_ro", "tx": "ro", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c_ro"},
                    {"op": "close_cursor", "cursor_id": "c_ro"},
                    {"op": "commit", "tx": "ro"},  # commit_ts must be None, final_commit_ts stays 3
                    {"op": "gc"},  # watermark=3, reclaims dead versions & r1
                ],
            },
        )
    )

    # =========================================================================
    # LEGACY CASES (6 cases -> 10.0 pts: 2x2.0 + 4x1.5)
    # =========================================================================

    # 37. Legacy single-page ASC scan
    cases.append(
        CaseSpec(
            case_id="legacy_single_page_asc",
            group="legacy",
            title="Basic single-page ASC scan over initial rows",
            bug_class="legacy",
            workload={
                "config": {"leaf_capacity": 4, "internal_capacity": 4},
                "initial_rows": [
                    _row("p1", 30, "r3", "c"),
                    _row("p1", 10, "r1", "a"),
                    _row("p1", 20, "r2", "b"),
                ],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 38. Legacy multi-page static ASC scan
    cases.append(
        CaseSpec(
            case_id="legacy_multi_page_static_asc",
            group="legacy",
            title="Static multi-page ASC scan without concurrent writes",
            bug_class="legacy",
            workload={
                "config": {"leaf_capacity": 3, "internal_capacity": 3},
                "initial_rows": [_row("p1", i * 10, f"r{i:02d}", f"v{i}") for i in range(1, 6)],
                "ops": [
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 2},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 39. Legacy autocommit put and delete
    cases.append(
        CaseSpec(
            case_id="legacy_autocommit_put_and_delete",
            group="legacy",
            title="Autocommit put and delete reflected in subsequent ASC cursor",
            bug_class="legacy",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
                ],
                "ops": [
                    {"op": "put", "key": _k("p1", 30, "r3"), "value": "v3"},
                    {"op": "delete", "key": _k("p1", 20, "r2")},
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 40. Legacy explicit tx commit and abort
    cases.append(
        CaseSpec(
            case_id="legacy_tx_commit_and_abort",
            group="legacy",
            title="Committed tx writes persist and aborted tx writes are discarded",
            bug_class="legacy",
            workload={
                "initial_rows": [_row("p1", 10, "r1", "v1")],
                "ops": [
                    {"op": "begin", "tx": "t1"},
                    {"op": "put", "tx": "t1", "key": _k("p1", 20, "r2"), "value": "ok"},
                    {"op": "commit", "tx": "t1"},
                    {"op": "begin", "tx": "t2"},
                    {"op": "put", "tx": "t2", "key": _k("p1", 30, "r3"), "value": "nope"},
                    {"op": "abort", "tx": "t2"},
                    {"op": "open_cursor", "cursor_id": "c1", "page_size": 5},
                    {"op": "fetch_page", "cursor_id": "c1"},
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 41. Legacy partition filter and inclusive range ASC
    cases.append(
        CaseSpec(
            case_id="legacy_partition_and_inclusive_range_asc",
            group="legacy",
            title="Partition filter with inclusive ASC bounds without NULLs",
            bug_class="legacy",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "p1-10"),
                    _row("p1", 20, "r2", "p1-20"),
                    _row("p1", 30, "r3", "p1-30"),
                    _row("p2", 20, "r4", "p2-20"),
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
                    {"op": "close_cursor", "cursor_id": "c1"},
                ],
            },
        )
    )

    # 42. Legacy close cursor then GC
    cases.append(
        CaseSpec(
            case_id="legacy_close_cursor_then_gc",
            group="legacy",
            title="GC after closing cursors reclaims obsolete versions and preserves live rows",
            bug_class="legacy",
            workload={
                "initial_rows": [
                    _row("p1", 10, "r1", "v1"),
                    _row("p1", 20, "r2", "v2"),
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
                    {"op": "close_cursor", "cursor_id": "c2"},
                ],
            },
        )
    )

    return cases
