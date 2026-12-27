from __future__ import annotations

import copy
import functools
import hashlib
import json
import sys
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Optional, Tuple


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


def cmp_key(a: CompositeKey, b: CompositeKey, direction: str = "ASC", nulls: str = "FIRST") -> int:
    sign = 1 if direction == "ASC" else -1
    if a.partition_key != b.partition_key:
        return (-1 if a.partition_key < b.partition_key else 1) * sign
    if a.sort_key != b.sort_key:
        if a.sort_key is None:
            return -1 if nulls == "FIRST" else 1
        if b.sort_key is None:
            return 1 if nulls == "FIRST" else -1
        return (-1 if a.sort_key < b.sort_key else 1) * sign
    if a.row_id != b.row_id:
        return (-1 if a.row_id < b.row_id else 1) * sign
    return 0


def cmp_bound(a: CompositeKey, b: CompositeKey, nulls: str) -> int:
    return cmp_key(a, b, "ASC", nulls)


def _is_positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _raw_key_matches(raw: Any, pinned: Optional[CompositeKey]) -> bool:
    if raw is None:
        return pinned is None
    if pinned is None or not isinstance(raw, dict):
        return False
    if "partition_key" not in raw or "row_id" not in raw:
        return False
    raw_pk = raw["partition_key"]
    raw_sk = raw.get("sort_key")
    raw_rid = raw["row_id"]
    if not isinstance(raw_pk, str) or not isinstance(raw_rid, str):
        return False
    if raw_sk is not None and (isinstance(raw_sk, bool) or not isinstance(raw_sk, int)):
        return False
    return (
        raw_pk == pinned.partition_key
        and raw_sk == pinned.sort_key
        and raw_rid == pinned.row_id
    )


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

    def find_leaf(self, target: Tuple[Any, ...]) -> LeafNode:
        node = self.root
        while isinstance(node, InternalNode):
            idx = 0
            while idx < len(node.keys) and target >= node.keys[idx]:
                idx += 1
            node = node.children[idx]
        return node

    def iter_forward_from(self, start_target: Optional[Tuple[Any, ...]]) -> Iterator[LeafEntry]:
        if start_target is None:
            leaf: Optional[LeafNode] = self.first_leaf()
            idx = 0
        else:
            leaf = self.find_leaf(start_target)
            idx = 0
            while idx < len(leaf.entries) and leaf.entries[idx].key.physical_tuple() < start_target:
                idx += 1
        while leaf is not None:
            while idx < len(leaf.entries):
                yield leaf.entries[idx]
                idx += 1
            leaf = leaf.next_leaf
            idx = 0

    def iter_backward_from(self, start_target: Optional[Tuple[Any, ...]]) -> Iterator[LeafEntry]:
        if start_target is None:
            leaf: Optional[LeafNode] = self.last_leaf()
            idx = len(leaf.entries) - 1
        else:
            leaf = self.find_leaf(start_target)
            idx = len(leaf.entries) - 1
            while idx >= 0 and leaf.entries[idx].key.physical_tuple() > start_target:
                idx -= 1
        while leaf is not None:
            while idx >= 0:
                yield leaf.entries[idx]
                idx -= 1
            leaf = leaf.prev_leaf
            idx = (len(leaf.entries) - 1) if leaf is not None else -1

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
    open_seq: int
    tx: Optional[Transaction]
    snapshot_ts: int
    tx_write_seq: int
    partition_key: Optional[str]
    min_key: Optional[CompositeKey]
    max_key: Optional[CompositeKey]
    min_inclusive: bool
    max_inclusive: bool
    direction: str
    nulls: str
    page_size: int
    tx_overlay: Dict[CompositeKey, Tuple[bool, Any]] = field(default_factory=dict)
    tx_puts_sorted: List[Tuple[CompositeKey, Any]] = field(default_factory=list)
    tx_put_idx: int = 0
    last_key: Optional[CompositeKey] = None
    page_num: int = 0
    current_token: Optional[str] = None
    closed: bool = False
    exhausted: bool = False


_CURSOR_SPEC_KEYS = (
    "direction",
    "nulls",
    "partition_key",
    "min_key",
    "max_key",
    "min_inclusive",
    "max_inclusive",
)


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
        self._next_cursor_seq = 1
        self.txs: Dict[str, Transaction] = {}
        self.cursors: Dict[str, Cursor] = {}

        for row in initial_rows or []:
            key = CompositeKey.from_dict(row["key"])
            self.tree.upsert_version(
                key, Version(ts=1, is_delete=False, value=copy.deepcopy(row["value"]))
            )

    def _make_token(self, cursor: Cursor) -> str:
        last_repr = "" if cursor.last_key is None else repr(cursor.last_key.physical_tuple())
        raw = (
            f"{cursor.cursor_id}:{cursor.open_seq}:{cursor.snapshot_ts}:{cursor.tx_write_seq}:"
            f"{cursor.direction}:{cursor.nulls}:{cursor.page_num}:{last_repr}"
        )
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
        return f"cur_{cursor.cursor_id}_{cursor.page_num}_{digest}"

    def _in_range(self, key: CompositeKey, cursor: Cursor) -> bool:
        if cursor.partition_key is not None and key.partition_key != cursor.partition_key:
            return False
        if cursor.min_key is not None:
            c = cmp_bound(key, cursor.min_key, cursor.nulls)
            if c < 0 or (c == 0 and not cursor.min_inclusive):
                return False
        if cursor.max_key is not None:
            c = cmp_bound(key, cursor.max_key, cursor.nulls)
            if c > 0 or (c == 0 and not cursor.max_inclusive):
                return False
        return True

    def _is_empty_range(self, cursor: Cursor) -> bool:
        if cursor.min_key is not None and cursor.max_key is not None:
            c = cmp_bound(cursor.min_key, cursor.max_key, cursor.nulls)
            if c > 0 or (c == 0 and not (cursor.min_inclusive and cursor.max_inclusive)):
                return True
        if cursor.partition_key is not None:
            if cursor.min_key is not None and cursor.min_key.partition_key > cursor.partition_key:
                return True
            if cursor.max_key is not None and cursor.max_key.partition_key < cursor.partition_key:
                return True
        return False

    def _visible_committed_version(self, entry: LeafEntry, snapshot_ts: int) -> Optional[Version]:
        for ver in reversed(entry.versions):
            if ver.ts <= snapshot_ts:
                return None if ver.is_delete else ver
        return None

    def _next_partition_ge(self, pk: Optional[str]) -> Optional[str]:
        target: Optional[Tuple[Any, ...]] = None if pk is None else (pk, 0)
        entry = next(self.tree.iter_forward_from(target), None)
        return None if entry is None else entry.key.partition_key

    def _prev_partition_le(self, pk: Optional[str]) -> Optional[str]:
        target: Optional[Tuple[Any, ...]] = None if pk is None else (pk, 2)
        entry = next(self.tree.iter_backward_from(target), None)
        return None if entry is None else entry.key.partition_key

    def _iter_committed_visible(self, cursor: Cursor) -> Iterator[Tuple[CompositeKey, Any]]:
        if self._is_empty_range(cursor):
            return

        direction = cursor.direction
        nulls = cursor.nulls
        after = cursor.last_key
        min_key = cursor.min_key
        max_key = cursor.max_key
        seg_order = (0, 1) if nulls == "FIRST" else (1, 0)
        seg_index = {seg: idx for idx, seg in enumerate(seg_order)}

        lower_pk = cursor.partition_key
        if lower_pk is None and min_key is not None:
            lower_pk = min_key.partition_key
        upper_pk = cursor.partition_key
        if upper_pk is None and max_key is not None:
            upper_pk = max_key.partition_key

        if lower_pk is not None and upper_pk is not None and lower_pk > upper_pk:
            return

        def _emit_segment(pk: str, seg: int) -> Iterator[Tuple[CompositeKey, Any]]:
            if direction == "ASC":
                start: Tuple[Any, ...] = (pk, seg)
                if (
                    after is not None
                    and after.partition_key == pk
                    and (0 if after.sort_key is None else 1) == seg
                ):
                    pt = after.physical_tuple()
                    if pt > start:
                        start = pt
                if (
                    min_key is not None
                    and min_key.partition_key == pk
                    and (0 if min_key.sort_key is None else 1) == seg
                ):
                    pt = min_key.physical_tuple()
                    if pt > start:
                        start = pt
                stop_pt = (
                    max_key.physical_tuple()
                    if (
                        max_key is not None
                        and max_key.partition_key == pk
                        and (0 if max_key.sort_key is None else 1) == seg
                    )
                    else None
                )
                for entry in self.tree.iter_forward_from(start):
                    ek = entry.key
                    if ek.partition_key != pk or (0 if ek.sort_key is None else 1) != seg:
                        break
                    if stop_pt is not None and ek.physical_tuple() > stop_pt:
                        break
                    if not self._in_range(ek, cursor):
                        continue
                    if after is not None and cmp_key(ek, after, direction, nulls) <= 0:
                        continue
                    if ek in cursor.tx_overlay:
                        continue
                    ver = self._visible_committed_version(entry, cursor.snapshot_ts)
                    if ver is not None:
                        yield (ek, ver.value)
            else:
                start = (pk, seg + 1)
                if (
                    after is not None
                    and after.partition_key == pk
                    and (0 if after.sort_key is None else 1) == seg
                ):
                    pt = after.physical_tuple()
                    if pt < start:
                        start = pt
                if (
                    max_key is not None
                    and max_key.partition_key == pk
                    and (0 if max_key.sort_key is None else 1) == seg
                ):
                    pt = max_key.physical_tuple()
                    if pt < start:
                        start = pt
                stop_pt = (
                    min_key.physical_tuple()
                    if (
                        min_key is not None
                        and min_key.partition_key == pk
                        and (0 if min_key.sort_key is None else 1) == seg
                    )
                    else None
                )
                for entry in self.tree.iter_backward_from(start):
                    ek = entry.key
                    if ek.partition_key != pk or (0 if ek.sort_key is None else 1) != seg:
                        break
                    if stop_pt is not None and ek.physical_tuple() < stop_pt:
                        break
                    if not self._in_range(ek, cursor):
                        continue
                    if after is not None and cmp_key(ek, after, direction, nulls) <= 0:
                        continue
                    if ek in cursor.tx_overlay:
                        continue
                    ver = self._visible_committed_version(entry, cursor.snapshot_ts)
                    if ver is not None:
                        yield (ek, ver.value)

        def _scan_partition(pk: str) -> Iterator[Tuple[CompositeKey, Any]]:
            for seg_pos, seg in enumerate(seg_order):
                if min_key is not None and min_key.partition_key == pk:
                    min_seg = 0 if min_key.sort_key is None else 1
                    if seg_pos < seg_index[min_seg]:
                        continue
                if max_key is not None and max_key.partition_key == pk:
                    max_seg = 0 if max_key.sort_key is None else 1
                    if seg_pos > seg_index[max_seg]:
                        continue
                if after is not None and after.partition_key == pk:
                    after_seg = 0 if after.sort_key is None else 1
                    if seg_pos < seg_index[after_seg]:
                        continue
                yield from _emit_segment(pk, seg)

        if direction == "ASC":
            seek_pk = lower_pk
            if after is not None and (seek_pk is None or after.partition_key > seek_pk):
                seek_pk = after.partition_key
            pk = self._next_partition_ge(seek_pk)
            while pk is not None and (upper_pk is None or pk <= upper_pk):
                yield from _scan_partition(pk)
                next_entry = next(self.tree.iter_forward_from((pk, 2)), None)
                pk = None if next_entry is None else next_entry.key.partition_key
        else:
            seek_pk = upper_pk
            if after is not None and (seek_pk is None or after.partition_key < seek_pk):
                seek_pk = after.partition_key
            pk = self._prev_partition_le(seek_pk)
            while pk is not None and (lower_pk is None or pk >= lower_pk):
                yield from _scan_partition(pk)
                prev_entry = next(self.tree.iter_backward_from((pk, 0)), None)
                pk = None if prev_entry is None else prev_entry.key.partition_key

    def _spec_matches(self, op: Dict[str, Any], cursor: Cursor) -> bool:
        for field_name in _CURSOR_SPEC_KEYS:
            if field_name not in op:
                continue
            val = op[field_name]
            if field_name == "direction":
                if not isinstance(val, str) or val != cursor.direction:
                    return False
            elif field_name == "nulls":
                if not isinstance(val, str) or val != cursor.nulls:
                    return False
            elif field_name == "partition_key":
                if val is None:
                    if cursor.partition_key is not None:
                        return False
                elif not isinstance(val, str) or val != cursor.partition_key:
                    return False
            elif field_name == "min_key":
                if not _raw_key_matches(val, cursor.min_key):
                    return False
            elif field_name == "max_key":
                if not _raw_key_matches(val, cursor.max_key):
                    return False
            elif field_name == "min_inclusive":
                if not isinstance(val, bool) or val != cursor.min_inclusive:
                    return False
            elif field_name == "max_inclusive":
                if not isinstance(val, bool) or val != cursor.max_inclusive:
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
        tx.writes.clear()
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
        tx_obj: Optional[Transaction] = None
        snapshot_ts = self.commit_ts
        tx_write_seq = 0
        if tx_id is not None:
            tx_obj = self.txs.get(str(tx_id))
            if tx_obj is None or tx_obj.status != "active":
                return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "tx_not_active"}
            snapshot_ts = tx_obj.snapshot_ts
            tx_write_seq = tx_obj.write_seq

        direction = op.get("direction", "ASC")
        nulls = op.get("nulls", "FIRST")
        page_size = op.get("page_size", 10)
        if direction not in ("ASC", "DESC") or nulls not in ("FIRST", "LAST") or not _is_positive_int(page_size):
            return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}

        min_key = CompositeKey.from_dict(op["min_key"]) if op.get("min_key") is not None else None
        max_key = CompositeKey.from_dict(op["max_key"]) if op.get("max_key") is not None else None
        partition_key = None if op.get("partition_key") is None else str(op["partition_key"])

        open_seq = self._next_cursor_seq
        self._next_cursor_seq += 1

        cursor = Cursor(
            cursor_id=cid,
            open_seq=open_seq,
            tx=tx_obj,
            snapshot_ts=snapshot_ts,
            tx_write_seq=tx_write_seq,
            partition_key=partition_key,
            min_key=min_key,
            max_key=max_key,
            min_inclusive=bool(op.get("min_inclusive", True)),
            max_inclusive=bool(op.get("max_inclusive", True)),
            direction=direction,
            nulls=nulls,
            page_size=page_size,
        )

        if tx_obj is not None:
            tx_overlay: Dict[CompositeKey, Tuple[bool, Any]] = {}
            for _, wkey, is_del, wval in tx_obj.writes:
                tx_overlay[wkey] = (is_del, wval)
            cursor.tx_overlay = tx_overlay
            if not self._is_empty_range(cursor):
                tx_puts = [
                    (k, val)
                    for k, (is_del, val) in tx_overlay.items()
                    if not is_del and self._in_range(k, cursor)
                ]
                tx_puts.sort(
                    key=functools.cmp_to_key(lambda a, b: cmp_key(a[0], b[0], direction, nulls))
                )
                cursor.tx_puts_sorted = tx_puts

        cursor.current_token = self._make_token(cursor)
        self.cursors[cid] = cursor
        return {
            "op": "open_cursor",
            "ok": True,
            "cursor_id": cid,
            "snapshot_ts": snapshot_ts,
            "token": cursor.current_token,
        }

    def _op_fetch_page(self, op: Dict[str, Any]) -> Dict[str, Any]:
        cid = str(op["cursor_id"])
        cursor = self.cursors.get(cid)
        if cursor is None:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_not_found"}
        if cursor.closed:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_closed"}
        if cursor.tx is not None and cursor.tx.status != "active":
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_tx_closed"}
        if not self._spec_matches(op, cursor):
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_spec_mismatch"}
        if "token" in op and op["token"] != cursor.current_token:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_token"}

        if "page_size" in op:
            page_size = op["page_size"]
            if not _is_positive_int(page_size):
                return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}
        else:
            page_size = cursor.page_size

        if cursor.exhausted:
            return {
                "op": "fetch_page",
                "ok": True,
                "cursor_id": cid,
                "rows": [],
                "has_more": False,
                "next_token": None,
            }

        committed_iter = self._iter_committed_visible(cursor)

        def _iter_tx_puts() -> Iterator[Tuple[CompositeKey, Any]]:
            idx = cursor.tx_put_idx
            puts = cursor.tx_puts_sorted
            while idx < len(puts):
                item = puts[idx]
                idx += 1
                if (
                    cursor.last_key is not None
                    and cmp_key(item[0], cursor.last_key, cursor.direction, cursor.nulls) <= 0
                ):
                    continue
                yield item

        tx_iter = _iter_tx_puts()
        fetched: List[Tuple[CompositeKey, Any]] = []
        next_c = next(committed_iter, None)
        next_t = next(tx_iter, None)
        target = page_size + 1

        while len(fetched) < target and (next_c is not None or next_t is not None):
            if next_t is None or (
                next_c is not None
                and cmp_key(next_c[0], next_t[0], cursor.direction, cursor.nulls) < 0
            ):
                fetched.append(next_c)
                next_c = next(committed_iter, None)
            else:
                fetched.append(next_t)
                next_t = next(tx_iter, None)

        has_more = len(fetched) > page_size
        page_items = fetched[:page_size]
        rows = [{"key": k.to_dict(), "value": copy.deepcopy(v)} for k, v in page_items]

        if page_items:
            cursor.last_key = page_items[-1][0]
            while (
                cursor.tx_put_idx < len(cursor.tx_puts_sorted)
                and cmp_key(
                    cursor.tx_puts_sorted[cursor.tx_put_idx][0],
                    cursor.last_key,
                    cursor.direction,
                    cursor.nulls,
                )
                <= 0
            ):
                cursor.tx_put_idx += 1

        cursor.page_num += 1
        if not has_more:
            cursor.exhausted = True
            cursor.current_token = None
            next_token: Optional[str] = None
        else:
            next_token = self._make_token(cursor)
            cursor.current_token = next_token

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
        for cursor in self.cursors.values():
            if not cursor.closed and (cursor.tx is None or cursor.tx.status == "active"):
                active_ts.append(cursor.snapshot_ts)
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
