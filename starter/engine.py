from __future__ import annotations

import copy
import hashlib
import json
import sys
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class CompositeKey:
    partition_key: str
    sort_key: Optional[int]
    row_id: str

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "CompositeKey":
        return cls(
            partition_key=str(data["partition_key"]),
            sort_key=None if data.get("sort_key") is None else int(data["sort_key"]),
            row_id=str(data["row_id"]),
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "partition_key": self.partition_key,
            "sort_key": self.sort_key,
            "row_id": self.row_id,
        }

    def physical_tuple(self) -> Tuple[str, int, int, str]:
        if self.sort_key is None:
            return (self.partition_key, 0, 0, self.row_id)
        return (self.partition_key, 1, self.sort_key, self.row_id)


@dataclass
class Version:
    ts: int
    is_delete: bool
    value: Any = None


@dataclass
class LeafEntry:
    key: CompositeKey
    versions: List[Version] = field(default_factory=list)


class LeafNode:
    def __init__(self, node_id: int) -> None:
        self.node_id = node_id
        self.entries: List[LeafEntry] = []
        self.prev_leaf: Optional["LeafNode"] = None
        self.next_leaf: Optional["LeafNode"] = None


class InternalNode:
    def __init__(self, node_id: int) -> None:
        self.node_id = node_id
        self.keys: List[Tuple[str, int, int, str]] = []
        self.children: List[Any] = []


class MVCCBTree:
    """Paged B+Tree storing MVCC version chains in physical leaf order."""

    def __init__(self, leaf_capacity: int = 4, internal_capacity: int = 4) -> None:
        if leaf_capacity < 2 or internal_capacity < 2:
            raise ValueError("B+Tree capacities must be >= 2")
        self.leaf_capacity = leaf_capacity
        self.internal_capacity = internal_capacity
        self._next_node_id = 1
        self.root: Any = self._new_leaf()
        self.leaves: Dict[int, LeafNode] = {self.root.node_id: self.root}

    def _new_leaf(self) -> LeafNode:
        node = LeafNode(self._next_node_id)
        self._next_node_id += 1
        return node

    def _new_internal(self) -> InternalNode:
        node = InternalNode(self._next_node_id)
        self._next_node_id += 1
        return node

    def first_leaf(self) -> LeafNode:
        node = self.root
        while isinstance(node, InternalNode):
            node = node.children[0]
        return node

    def last_leaf(self) -> LeafNode:
        node = self.root
        while isinstance(node, InternalNode):
            node = node.children[-1]
        return node

    def find_leaf(self, target: Tuple[str, int, int, str]) -> LeafNode:
        node = self.root
        while isinstance(node, InternalNode):
            idx = 0
            while idx < len(node.keys) and target >= node.keys[idx]:
                idx += 1
            node = node.children[idx]
        return node

    def upsert_version(self, key: CompositeKey, version: Version) -> None:
        target = key.physical_tuple()
        path: List[Tuple[InternalNode, int]] = []
        node = self.root
        while isinstance(node, InternalNode):
            idx = 0
            while idx < len(node.keys) and target >= node.keys[idx]:
                idx += 1
            path.append((node, idx))
            node = node.children[idx]

        leaf: LeafNode = node
        pos = 0
        while pos < len(leaf.entries) and leaf.entries[pos].key.physical_tuple() < target:
            pos += 1

        if pos < len(leaf.entries) and leaf.entries[pos].key == key:
            leaf.entries[pos].versions.append(version)
            return

        leaf.entries.insert(pos, LeafEntry(key=key, versions=[version]))
        if len(leaf.entries) > self.leaf_capacity:
            self._split_leaf(leaf, path)

    def _split_leaf(self, leaf: LeafNode, path: List[Tuple[InternalNode, int]]) -> None:
        mid = len(leaf.entries) // 2
        right = self._new_leaf()
        self.leaves[right.node_id] = right
        right.entries = leaf.entries[mid:]
        leaf.entries = leaf.entries[:mid]

        right.next_leaf = leaf.next_leaf
        right.prev_leaf = leaf
        if leaf.next_leaf is not None:
            leaf.next_leaf.prev_leaf = right
        leaf.next_leaf = right

        sep_key = right.entries[0].key.physical_tuple()
        self._insert_into_parent(leaf, sep_key, right, path)

    def _insert_into_parent(
        self,
        left: Any,
        sep_key: Tuple[str, int, int, str],
        right: Any,
        path: List[Tuple[InternalNode, int]],
    ) -> None:
        if not path:
            new_root = self._new_internal()
            new_root.keys = [sep_key]
            new_root.children = [left, right]
            self.root = new_root
            return

        parent, child_idx = path.pop()
        parent.keys.insert(child_idx, sep_key)
        parent.children.insert(child_idx + 1, right)

        if len(parent.keys) > self.internal_capacity:
            mid = len(parent.keys) // 2
            promote_key = parent.keys[mid]
            right_internal = self._new_internal()
            right_internal.keys = parent.keys[mid + 1 :]
            right_internal.children = parent.children[mid + 1 :]
            parent.keys = parent.keys[:mid]
            parent.children = parent.children[: mid + 1]
            self._insert_into_parent(parent, promote_key, right_internal, path)

    def gc_prune(self, watermark: int) -> Tuple[int, int]:
        pruned_versions = 0
        pruned_keys = 0
        leaf: Optional[LeafNode] = self.first_leaf()
        while leaf is not None:
            kept_entries: List[LeafEntry] = []
            for entry in leaf.entries:
                anchor_idx = -1
                for idx, ver in enumerate(entry.versions):
                    if ver.ts <= watermark:
                        anchor_idx = idx
                if anchor_idx == -1:
                    kept_entries.append(entry)
                    continue
                if entry.versions[anchor_idx].is_delete:
                    cut = anchor_idx + 1
                else:
                    cut = anchor_idx
                pruned_versions += cut
                remaining = entry.versions[cut:]
                if remaining:
                    entry.versions = remaining
                    kept_entries.append(entry)
                else:
                    pruned_keys += 1
            leaf.entries = kept_entries
            leaf = leaf.next_leaf
        return pruned_versions, pruned_keys


@dataclass
class Transaction:
    tx_id: str
    snapshot_ts: int
    write_seq: int = 0
    writes: List[Tuple[int, CompositeKey, bool, Any]] = field(default_factory=list)
    status: str = "active"


@dataclass
class Cursor:
    cursor_id: str
    tx_id: Optional[str]
    snapshot_ts: int
    partition_key: Optional[str]
    min_key: Optional[CompositeKey]
    max_key: Optional[CompositeKey]
    min_inclusive: bool
    max_inclusive: bool
    direction: str
    nulls: str
    page_size: int
    current_leaf_id: Optional[int]
    slot_index: int
    page_num: int = 0
    closed: bool = False
    exhausted: bool = False
    tx_writes_emitted: bool = False


class MVCCEngine:
    """Snapshot-isolated MVCC B+Tree cursor pagination engine."""

    def __init__(
        self,
        leaf_capacity: int = 4,
        internal_capacity: int = 4,
        initial_rows: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        self.tree = MVCCBTree(leaf_capacity=leaf_capacity, internal_capacity=internal_capacity)
        self.commit_ts = 1
        self.txs: Dict[str, Transaction] = {}
        self.cursors: Dict[str, Cursor] = {}

        for row in initial_rows or []:
            key = CompositeKey.from_dict(row["key"])
            self.tree.upsert_version(
                key, Version(ts=1, is_delete=False, value=copy.deepcopy(row["value"]))
            )

    def _make_token(self, cursor: Cursor) -> str:
        raw = f"{cursor.cursor_id}:{cursor.snapshot_ts}:{cursor.page_num}:{cursor.current_leaf_id}:{cursor.slot_index}"
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
        return f"cur_{cursor.cursor_id}_{cursor.page_num}_{digest}"

    def _in_range(self, key: CompositeKey, cursor: Cursor) -> bool:
        if cursor.partition_key is not None and key.partition_key != cursor.partition_key:
            return False
        pt = key.physical_tuple()
        if cursor.min_key is not None:
            min_pt = cursor.min_key.physical_tuple()
            if pt < min_pt:
                return False
            if pt == min_pt and not cursor.min_inclusive and cursor.direction == "ASC":
                return False
        if cursor.max_key is not None:
            max_pt = cursor.max_key.physical_tuple()
            if pt > max_pt:
                return False
            if pt == max_pt and not cursor.max_inclusive and cursor.direction == "ASC":
                return False
        return True

    def execute_op(self, op: Dict[str, Any]) -> Dict[str, Any]:
        kind = op["op"]
        if kind == "begin":
            return self._op_begin(op)
        if kind == "put":
            return self._op_put(op)
        if kind == "delete":
            return self._op_delete(op)
        if kind == "commit":
            return self._op_commit(op)
        if kind == "abort":
            return self._op_abort(op)
        if kind == "open_cursor":
            return self._op_open_cursor(op)
        if kind == "fetch_page":
            return self._op_fetch_page(op)
        if kind == "close_cursor":
            return self._op_close_cursor(op)
        if kind == "gc":
            return self._op_gc(op)
        raise ValueError(f"Unsupported op: {kind}")

    def _op_begin(self, op: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = str(op["tx"])
        existing = self.txs.get(tx_id)
        if existing is not None and existing.status == "active":
            return {"op": "begin", "ok": False, "tx": tx_id, "error": "tx_already_active"}
        tx = Transaction(tx_id=tx_id, snapshot_ts=self.commit_ts)
        self.txs[tx_id] = tx
        return {"op": "begin", "ok": True, "tx": tx_id, "snapshot_ts": tx.snapshot_ts}

    def _op_put(self, op: Dict[str, Any]) -> Dict[str, Any]:
        key = CompositeKey.from_dict(op["key"])
        value = copy.deepcopy(op["value"])
        tx_id = op.get("tx")
        if tx_id is None:
            self.commit_ts += 1
            self.tree.upsert_version(key, Version(ts=self.commit_ts, is_delete=False, value=value))
            return {"op": "put", "ok": True, "tx": None, "commit_ts": self.commit_ts}
        tx = self.txs.get(str(tx_id))
        if tx is None or tx.status != "active":
            return {"op": "put", "ok": False, "tx": str(tx_id), "error": "tx_not_active"}
        tx.write_seq += 1
        tx.writes.append((tx.write_seq, key, False, value))
        return {"op": "put", "ok": True, "tx": tx.tx_id, "commit_ts": None}

    def _op_delete(self, op: Dict[str, Any]) -> Dict[str, Any]:
        key = CompositeKey.from_dict(op["key"])
        tx_id = op.get("tx")
        if tx_id is None:
            self.commit_ts += 1
            self.tree.upsert_version(key, Version(ts=self.commit_ts, is_delete=True, value=None))
            return {"op": "delete", "ok": True, "tx": None, "commit_ts": self.commit_ts}
        tx = self.txs.get(str(tx_id))
        if tx is None or tx.status != "active":
            return {"op": "delete", "ok": False, "tx": str(tx_id), "error": "tx_not_active"}
        tx.write_seq += 1
        tx.writes.append((tx.write_seq, key, True, None))
        return {"op": "delete", "ok": True, "tx": tx.tx_id, "commit_ts": None}

    def _op_commit(self, op: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = str(op["tx"])
        tx = self.txs.get(tx_id)
        if tx is None or tx.status != "active":
            return {"op": "commit", "ok": False, "tx": tx_id, "error": "tx_not_active"}
        latest_by_key: Dict[CompositeKey, Tuple[bool, Any]] = {}
        for _, key, is_del, val in tx.writes:
            latest_by_key[key] = (is_del, val)
        commit_ts: Optional[int] = None
        if latest_by_key:
            self.commit_ts += 1
            commit_ts = self.commit_ts
            for key, (is_del, val) in latest_by_key.items():
                self.tree.upsert_version(
                    key, Version(ts=commit_ts, is_delete=is_del, value=copy.deepcopy(val))
                )
        tx.status = "committed"
        return {"op": "commit", "ok": True, "tx": tx_id, "commit_ts": commit_ts}

    def _op_abort(self, op: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = str(op["tx"])
        tx = self.txs.get(tx_id)
        if tx is None or tx.status != "active":
            return {"op": "abort", "ok": False, "tx": tx_id, "error": "tx_not_active"}
        tx.writes.clear()
        tx.status = "aborted"
        return {"op": "abort", "ok": True, "tx": tx_id}

    def _op_open_cursor(self, op: Dict[str, Any]) -> Dict[str, Any]:
        cid = str(op["cursor_id"])
        existing = self.cursors.get(cid)
        if existing is not None and not existing.closed:
            return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "cursor_already_open"}

        tx_id = op.get("tx")
        snapshot_ts = self.commit_ts
        if tx_id is not None:
            tx = self.txs.get(str(tx_id))
            if tx is None or tx.status != "active":
                return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "tx_not_active"}
            snapshot_ts = tx.snapshot_ts

        direction = op.get("direction", "ASC")
        nulls = op.get("nulls", "FIRST")
        page_size = op.get("page_size", 10)
        if direction not in ("ASC", "DESC") or nulls not in ("FIRST", "LAST") or not isinstance(page_size, int) or page_size <= 0:
            return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}

        min_key = CompositeKey.from_dict(op["min_key"]) if op.get("min_key") is not None else None
        max_key = CompositeKey.from_dict(op["max_key"]) if op.get("max_key") is not None else None

        if direction == "ASC":
            start_leaf = self.tree.first_leaf()
            start_slot = 0
        else:
            start_leaf = self.tree.last_leaf()
            start_slot = len(start_leaf.entries) - 1

        cursor = Cursor(
            cursor_id=cid,
            tx_id=None if tx_id is None else str(tx_id),
            snapshot_ts=snapshot_ts,
            partition_key=op.get("partition_key"),
            min_key=min_key,
            max_key=max_key,
            min_inclusive=bool(op.get("min_inclusive", True)),
            max_inclusive=bool(op.get("max_inclusive", True)),
            direction=direction,
            nulls=nulls,
            page_size=page_size,
            current_leaf_id=start_leaf.node_id,
            slot_index=start_slot,
        )
        self.cursors[cid] = cursor
        return {
            "op": "open_cursor",
            "ok": True,
            "cursor_id": cid,
            "snapshot_ts": snapshot_ts,
            "token": self._make_token(cursor),
        }

    def _op_fetch_page(self, op: Dict[str, Any]) -> Dict[str, Any]:
        cid = str(op["cursor_id"])
        cursor = self.cursors.get(cid)
        if cursor is None:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_not_found"}
        if cursor.closed:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_closed"}

        page_size = op.get("page_size", cursor.page_size)
        if not isinstance(page_size, int) or page_size <= 0:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}

        if cursor.exhausted or cursor.current_leaf_id is None:
            return {
                "op": "fetch_page",
                "ok": True,
                "cursor_id": cid,
                "rows": [],
                "has_more": False,
                "next_token": None,
            }

        rows: List[Dict[str, Any]] = []
        leaf = self.tree.leaves.get(cursor.current_leaf_id)
        slot = cursor.slot_index

        while leaf is not None and len(rows) < page_size:
            if not leaf.entries:
                leaf = None
                break
            leaf_hits = 0
            if cursor.direction == "ASC":
                while slot < len(leaf.entries) and len(rows) < page_size:
                    entry = leaf.entries[slot]
                    slot += 1
                    if not self._in_range(entry.key, cursor):
                        continue
                    latest = entry.versions[-1]
                    if not latest.is_delete:
                        rows.append({"key": entry.key.to_dict(), "value": copy.deepcopy(latest.value)})
                        leaf_hits += 1
                if slot >= len(leaf.entries):
                    if leaf_hits == 0 and len(rows) > 0:
                        leaf = None
                        break
                    leaf = leaf.next_leaf
                    slot = 0
            else:
                while slot >= 0 and len(rows) < page_size:
                    entry = leaf.entries[slot]
                    slot -= 1
                    if not self._in_range(entry.key, cursor):
                        continue
                    latest = entry.versions[-1]
                    if not latest.is_delete:
                        rows.append({"key": entry.key.to_dict(), "value": copy.deepcopy(latest.value)})
                        leaf_hits += 1
                if slot < 0:
                    if leaf_hits == 0 and len(rows) > 0:
                        leaf = None
                        break
                    leaf = leaf.prev_leaf
                    slot = (len(leaf.entries) - 1) if leaf is not None else -1

        if cursor.tx_id is not None and not cursor.tx_writes_emitted:
            tx = self.txs.get(cursor.tx_id)
            if tx is not None:
                for _, key, is_del, val in tx.writes:
                    if not is_del and self._in_range(key, cursor) and len(rows) < page_size:
                        rows.append({"key": key.to_dict(), "value": copy.deepcopy(val)})
                cursor.tx_writes_emitted = True

        cursor.current_leaf_id = leaf.node_id if leaf is not None else None
        cursor.slot_index = slot
        cursor.page_num += 1

        has_more = len(rows) == page_size and leaf is not None
        if not has_more:
            cursor.exhausted = True
            next_token = None
        else:
            next_token = self._make_token(cursor)

        return {
            "op": "fetch_page",
            "ok": True,
            "cursor_id": cid,
            "rows": rows,
            "has_more": has_more,
            "next_token": next_token,
        }

    def _op_close_cursor(self, op: Dict[str, Any]) -> Dict[str, Any]:
        cid = str(op["cursor_id"])
        cursor = self.cursors.get(cid)
        if cursor is None:
            return {"op": "close_cursor", "ok": False, "cursor_id": cid, "error": "cursor_not_found"}
        if cursor.closed:
            return {"op": "close_cursor", "ok": False, "cursor_id": cid, "error": "cursor_closed"}
        cursor.closed = True
        return {"op": "close_cursor", "ok": True, "cursor_id": cid}

    def _op_gc(self, op: Dict[str, Any]) -> Dict[str, Any]:
        active_ts = [self.commit_ts]
        for tx in self.txs.values():
            if tx.status == "active":
                active_ts.append(tx.snapshot_ts)
        safe_watermark = min(active_ts)
        up_to_ts = op.get("up_to_ts")
        effective = safe_watermark if up_to_ts is None else min(int(up_to_ts), safe_watermark)
        pruned_versions, pruned_keys = self.tree.gc_prune(effective)
        return {
            "op": "gc",
            "ok": True,
            "effective_watermark": effective,
            "pruned_versions": pruned_versions,
            "pruned_keys": pruned_keys,
        }


def run(workload: Dict[str, Any]) -> Dict[str, Any]:
    cfg = workload.get("config") or {}
    engine = MVCCEngine(
        leaf_capacity=int(cfg.get("leaf_capacity", 4)),
        internal_capacity=int(cfg.get("internal_capacity", 4)),
        initial_rows=workload.get("initial_rows") or [],
    )
    results = [engine.execute_op(op) for op in (workload.get("ops") or [])]
    return {
        "results": results,
        "final_commit_ts": engine.commit_ts,
    }


def main(argv: Optional[List[str]] = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        sys.stderr.write("Usage: python3 engine.py <workload.json>\n")
        return 2
    with open(args[0], "r", encoding="utf-8") as fh:
        workload = json.load(fh)
    output = run(workload)
    sys.stdout.write(json.dumps(output, indent=2, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
