from __future__ import annotations

import copy
import hashlib
import json
import sys
from dataclasses import dataclass, field
from functools import cmp_to_key
from typing import Any, Dict, Iterator, List, Optional, Tuple


class _NegInf:
    def __lt__(self, other: Any) -> bool:
        return not isinstance(other, _NegInf)

    def __le__(self, other: Any) -> bool:
        return True

    def __gt__(self, other: Any) -> bool:
        return False

    def __ge__(self, other: Any) -> bool:
        return isinstance(other, _NegInf)

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, _NegInf)


_NEG_INF = _NegInf()


@dataclass(frozen=True)
class CompositeKey:
    partition_key: str
    sort_key: Optional[int]
    row_id: str

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "CompositeKey":
        sort_val = data.get("sort_key")
        if sort_val is not None:
            if isinstance(sort_val, bool) or not isinstance(sort_val, int):
                raise ValueError("sort_key must be int or None")
        return cls(
            partition_key=str(data["partition_key"]),
            sort_key=sort_val,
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


def cmp_key(a: CompositeKey, b: CompositeKey, direction: str, nulls: str) -> int:
    """Strict total order on CompositeKey for the given (direction, nulls) specification."""
    if a.partition_key != b.partition_key:
        c = -1 if a.partition_key < b.partition_key else 1
        return c if direction == "ASC" else -c

    if a.sort_key is None or b.sort_key is None:
        if a.sort_key is None and b.sort_key is None:
            pass
        elif a.sort_key is None:
            return -1 if nulls == "FIRST" else 1
        else:
            return 1 if nulls == "FIRST" else -1
    elif a.sort_key != b.sort_key:
        c = -1 if a.sort_key < b.sort_key else 1
        return c if direction == "ASC" else -c

    if a.row_id != b.row_id:
        c = -1 if a.row_id < b.row_id else 1
        return c if direction == "ASC" else -c
    return 0


def cmp_bound(a: CompositeKey, b: CompositeKey, nulls: str) -> int:
    """Canonical ascending comparison with the query's NULLS FIRST/LAST ordering for range bounds."""
    return cmp_key(a, b, "ASC", nulls)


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
    """Paged B+Tree storing MVCC version chains in canonical physical leaf order."""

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

    def seek_first(self) -> Tuple[Optional[LeafNode], int]:
        leaf: Optional[LeafNode] = self.first_leaf()
        while leaf is not None:
            if leaf.entries:
                return (leaf, 0)
            leaf = leaf.next_leaf
        return (None, 0)

    def seek_last(self) -> Tuple[Optional[LeafNode], int]:
        leaf: Optional[LeafNode] = self.last_leaf()
        while leaf is not None:
            if leaf.entries:
                return (leaf, len(leaf.entries) - 1)
            leaf = leaf.prev_leaf
        return (None, -1)

    def seek_ge(self, target: Tuple[Any, ...]) -> Tuple[Optional[LeafNode], int]:
        leaf: Optional[LeafNode] = self.find_leaf(target)
        while leaf is not None:
            for idx, entry in enumerate(leaf.entries):
                if entry.key.physical_tuple() >= target:
                    return (leaf, idx)
            leaf = leaf.next_leaf
        return (None, 0)

    def seek_gt(self, target: Tuple[Any, ...]) -> Tuple[Optional[LeafNode], int]:
        leaf: Optional[LeafNode] = self.find_leaf(target)
        while leaf is not None:
            for idx, entry in enumerate(leaf.entries):
                if entry.key.physical_tuple() > target:
                    return (leaf, idx)
            leaf = leaf.next_leaf
        return (None, 0)

    def seek_le(self, target: Tuple[Any, ...]) -> Tuple[Optional[LeafNode], int]:
        leaf: Optional[LeafNode] = self.find_leaf(target)
        while leaf is not None:
            for idx in range(len(leaf.entries) - 1, -1, -1):
                if leaf.entries[idx].key.physical_tuple() <= target:
                    return (leaf, idx)
            leaf = leaf.prev_leaf
        return (None, -1)

    def seek_lt(self, target: Tuple[Any, ...]) -> Tuple[Optional[LeafNode], int]:
        leaf: Optional[LeafNode] = self.find_leaf(target)
        while leaf is not None:
            for idx in range(len(leaf.entries) - 1, -1, -1):
                if leaf.entries[idx].key.physical_tuple() < target:
                    return (leaf, idx)
            leaf = leaf.prev_leaf
        return (None, -1)

    def iter_forward(self, leaf: Optional[LeafNode], slot: int) -> Iterator[LeafEntry]:
        while leaf is not None:
            while slot < len(leaf.entries):
                yield leaf.entries[slot]
                slot += 1
            leaf = leaf.next_leaf
            slot = 0

    def iter_backward(self, leaf: Optional[LeafNode], slot: int) -> Iterator[LeafEntry]:
        while leaf is not None:
            while slot >= 0:
                yield leaf.entries[slot]
                slot -= 1
            leaf = leaf.prev_leaf
            slot = (len(leaf.entries) - 1) if leaf is not None else -1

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
            versions = leaf.entries[pos].versions
            if versions and versions[-1].ts == version.ts:
                versions[-1] = version
            else:
                versions.append(version)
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
                cut = anchor_idx + 1 if entry.versions[anchor_idx].is_delete else anchor_idx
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
    tx_write_seq: int
    partition_key: Optional[str]
    min_key: Optional[CompositeKey]
    max_key: Optional[CompositeKey]
    min_inclusive: bool
    max_inclusive: bool
    direction: str
    nulls: str
    page_size: int
    last_key: Optional[CompositeKey] = None
    page_num: int = 0
    expected_token: Optional[str] = None
    closed: bool = False
    exhausted: bool = False


def _is_valid_positive_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val > 0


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
        payload = {
            "cid": cursor.cursor_id,
            "tx": cursor.tx_id,
            "snap": cursor.snapshot_ts,
            "seq": cursor.tx_write_seq,
            "page": cursor.page_num,
            "dir": cursor.direction,
            "nulls": cursor.nulls,
            "part": cursor.partition_key,
            "min": cursor.min_key.to_dict() if cursor.min_key else None,
            "max": cursor.max_key.to_dict() if cursor.max_key else None,
            "mini": cursor.min_inclusive,
            "maxi": cursor.max_inclusive,
            "last": cursor.last_key.to_dict() if cursor.last_key else None,
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:20]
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

    def _range_is_empty(self, cursor: Cursor) -> bool:
        if cursor.min_key is not None and cursor.max_key is not None:
            c = cmp_bound(cursor.min_key, cursor.max_key, cursor.nulls)
            if c > 0 or (c == 0 and not (cursor.min_inclusive and cursor.max_inclusive)):
                return True
        if cursor.partition_key is not None:
            if cursor.min_key is not None and cursor.partition_key < cursor.min_key.partition_key:
                return True
            if cursor.max_key is not None and cursor.partition_key > cursor.max_key.partition_key:
                return True
        return False

    def _resolve_committed(self, entry: LeafEntry, snapshot_ts: int) -> Optional[Version]:
        chosen: Optional[Version] = None
        for ver in entry.versions:
            if ver.ts <= snapshot_ts:
                chosen = ver
            else:
                break
        if chosen is None or chosen.is_delete:
            return None
        return chosen

    def _iter_tree_ordered(self, cursor: Cursor) -> Iterator[LeafEntry]:
        """Yield B+Tree LeafEntries strictly after cursor.last_key in exact (direction, nulls) order."""
        if self._range_is_empty(cursor):
            return

        direction = cursor.direction
        nulls = cursor.nulls
        last_key = cursor.last_key

        if direction == "ASC" and nulls == "FIRST":
            if last_key is not None:
                leaf, slot = self.tree.seek_gt(last_key.physical_tuple())
            elif cursor.partition_key is not None:
                start_t: Tuple[Any, ...] = (cursor.partition_key, 0, _NEG_INF, "")
                if cursor.min_key is not None and cursor.min_key.partition_key == cursor.partition_key:
                    min_t = cursor.min_key.physical_tuple()
                    leaf, slot = (
                        self.tree.seek_ge(min_t) if cursor.min_inclusive else self.tree.seek_gt(min_t)
                    )
                else:
                    leaf, slot = self.tree.seek_ge(start_t)
            elif cursor.min_key is not None:
                min_t = cursor.min_key.physical_tuple()
                leaf, slot = (
                    self.tree.seek_ge(min_t) if cursor.min_inclusive else self.tree.seek_gt(min_t)
                )
            else:
                leaf, slot = self.tree.seek_first()

            for entry in self.tree.iter_forward(leaf, slot):
                if cursor.partition_key is not None and entry.key.partition_key > cursor.partition_key:
                    break
                if cursor.max_key is not None:
                    c = cmp_bound(entry.key, cursor.max_key, nulls)
                    if c > 0 or (c == 0 and not cursor.max_inclusive):
                        break
                if self._in_range(entry.key, cursor):
                    yield entry
            return

        if direction == "DESC" and nulls == "LAST":
            if last_key is not None:
                leaf, slot = self.tree.seek_lt(last_key.physical_tuple())
            elif cursor.partition_key is not None:
                leaf, slot = self.tree.seek_lt((cursor.partition_key, 2, _NEG_INF, ""))
            elif cursor.max_key is not None:
                leaf, slot = self.tree.seek_lt((cursor.max_key.partition_key, 2, _NEG_INF, ""))
            else:
                leaf, slot = self.tree.seek_last()

            for entry in self.tree.iter_backward(leaf, slot):
                if cursor.partition_key is not None and entry.key.partition_key < cursor.partition_key:
                    break
                if cursor.min_key is not None and entry.key.partition_key < cursor.min_key.partition_key:
                    break
                if self._in_range(entry.key, cursor):
                    yield entry
            return

        if direction == "ASC" and nulls == "LAST":
            if cursor.partition_key is not None:
                part: Optional[str] = cursor.partition_key
            else:
                lower_p: Optional[str] = None
                if last_key is not None:
                    lower_p = last_key.partition_key
                elif cursor.min_key is not None:
                    lower_p = cursor.min_key.partition_key
                if lower_p is not None:
                    leaf, slot = self.tree.seek_ge((lower_p, 0, _NEG_INF, ""))
                else:
                    leaf, slot = self.tree.seek_first()
                part = leaf.entries[slot].key.partition_key if leaf is not None else None

            while part is not None:
                if cursor.max_key is not None and part > cursor.max_key.partition_key:
                    break
                in_last_part = last_key is not None and last_key.partition_key == part

                # Sub-range 1: non-NULL sort_key ascending
                if not (in_last_part and last_key is not None and last_key.sort_key is None):
                    if in_last_part and last_key is not None:
                        l1, s1 = self.tree.seek_gt(last_key.physical_tuple())
                    else:
                        l1, s1 = self.tree.seek_ge((part, 1, _NEG_INF, ""))
                    for entry in self.tree.iter_forward(l1, s1):
                        if entry.key.partition_key != part or entry.key.sort_key is None:
                            break
                        if self._in_range(entry.key, cursor):
                            yield entry

                # Sub-range 2: NULL sort_key ascending
                if in_last_part and last_key is not None and last_key.sort_key is None:
                    l2, s2 = self.tree.seek_gt(last_key.physical_tuple())
                else:
                    l2, s2 = self.tree.seek_ge((part, 0, _NEG_INF, ""))
                for entry in self.tree.iter_forward(l2, s2):
                    if entry.key.partition_key != part or entry.key.sort_key is not None:
                        break
                    if self._in_range(entry.key, cursor):
                        yield entry

                if cursor.partition_key is not None:
                    break
                nl, ns = self.tree.seek_ge((part, 2, _NEG_INF, ""))
                part = nl.entries[ns].key.partition_key if nl is not None else None
            return

        # direction == "DESC" and nulls == "FIRST"
        if cursor.partition_key is not None:
            part = cursor.partition_key
        else:
            upper_p: Optional[str] = None
            if last_key is not None:
                upper_p = last_key.partition_key
            elif cursor.max_key is not None:
                upper_p = cursor.max_key.partition_key
            if upper_p is not None:
                leaf, slot = self.tree.seek_lt((upper_p, 2, _NEG_INF, ""))
            else:
                leaf, slot = self.tree.seek_last()
            part = leaf.entries[slot].key.partition_key if leaf is not None else None

        while part is not None:
            if cursor.min_key is not None and part < cursor.min_key.partition_key:
                break
            in_last_part = last_key is not None and last_key.partition_key == part

            # Sub-range 1: NULL sort_key descending
            if not (in_last_part and last_key is not None and last_key.sort_key is not None):
                if in_last_part and last_key is not None:
                    l1, s1 = self.tree.seek_lt(last_key.physical_tuple())
                else:
                    l1, s1 = self.tree.seek_lt((part, 1, _NEG_INF, ""))
                for entry in self.tree.iter_backward(l1, s1):
                    if entry.key.partition_key != part or entry.key.sort_key is not None:
                        break
                    if self._in_range(entry.key, cursor):
                        yield entry

            # Sub-range 2: non-NULL sort_key descending
            if in_last_part and last_key is not None and last_key.sort_key is not None:
                l2, s2 = self.tree.seek_lt(last_key.physical_tuple())
            else:
                l2, s2 = self.tree.seek_lt((part, 2, _NEG_INF, ""))
            for entry in self.tree.iter_backward(l2, s2):
                if entry.key.partition_key != part or entry.key.sort_key is None:
                    break
                if self._in_range(entry.key, cursor):
                    yield entry

            if cursor.partition_key is not None:
                break
            pl, ps = self.tree.seek_lt((part, 0, _NEG_INF, ""))
            part = pl.entries[ps].key.partition_key if pl is not None else None

    def _get_tx_overlay_ordered(self, cursor: Cursor) -> List[Tuple[CompositeKey, bool, Any]]:
        """Return deduplicated tx writes with seq <= cursor.tx_write_seq in cursor scan order."""
        if cursor.tx_id is None:
            return []
        tx = self.txs.get(cursor.tx_id)
        if tx is None:
            return []

        latest: Dict[CompositeKey, Tuple[bool, Any]] = {}
        for seq, key, is_del, val in tx.writes:
            if seq <= cursor.tx_write_seq:
                latest[key] = (is_del, val)

        filtered: List[Tuple[CompositeKey, bool, Any]] = []
        for key, (is_del, val) in latest.items():
            if not self._in_range(key, cursor):
                continue
            if cursor.last_key is not None and cmp_key(key, cursor.last_key, cursor.direction, cursor.nulls) <= 0:
                continue
            filtered.append((key, is_del, val))

        filtered.sort(
            key=cmp_to_key(lambda a, b: cmp_key(a[0], b[0], cursor.direction, cursor.nulls))
        )
        return filtered

    def _scan_merged(self, cursor: Cursor, limit: int) -> List[Dict[str, Any]]:
        """Two-way merge of B+Tree committed stream and transaction CommandId write overlay."""
        tree_iter = self._iter_tree_ordered(cursor)
        tx_list = self._get_tx_overlay_ordered(cursor)
        tx_idx = 0

        tree_item: Optional[LeafEntry] = next(tree_iter, None)
        out: List[Dict[str, Any]] = []

        while len(out) < limit and (tree_item is not None or tx_idx < len(tx_list)):
            if tree_item is None:
                tx_key, is_del, tx_val = tx_list[tx_idx]
                tx_idx += 1
                if not is_del:
                    out.append({"key": tx_key.to_dict(), "value": copy.deepcopy(tx_val)})
                continue

            if tx_idx >= len(tx_list):
                ver = self._resolve_committed(tree_item, cursor.snapshot_ts)
                if ver is not None:
                    out.append({"key": tree_item.key.to_dict(), "value": copy.deepcopy(ver.value)})
                tree_item = next(tree_iter, None)
                continue

            tx_key, is_del, tx_val = tx_list[tx_idx]
            c = cmp_key(tx_key, tree_item.key, cursor.direction, cursor.nulls)
            if c == 0:
                # Own transaction write shadows committed B+Tree entry (put overrides, delete hides).
                tx_idx += 1
                tree_item = next(tree_iter, None)
                if not is_del:
                    out.append({"key": tx_key.to_dict(), "value": copy.deepcopy(tx_val)})
            elif c < 0:
                tx_idx += 1
                if not is_del:
                    out.append({"key": tx_key.to_dict(), "value": copy.deepcopy(tx_val)})
            else:
                ver = self._resolve_committed(tree_item, cursor.snapshot_ts)
                if ver is not None:
                    out.append({"key": tree_item.key.to_dict(), "value": copy.deepcopy(ver.value)})
                tree_item = next(tree_iter, None)

        return out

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
        tx_write_seq = 0
        if tx_id is not None:
            tx = self.txs.get(str(tx_id))
            if tx is None or tx.status != "active":
                return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "tx_not_active"}
            snapshot_ts = tx.snapshot_ts
            tx_write_seq = tx.write_seq

        direction = op.get("direction", "ASC")
        nulls = op.get("nulls", "FIRST")
        page_size = op.get("page_size", 10)
        if direction not in ("ASC", "DESC") or nulls not in ("FIRST", "LAST") or not _is_valid_positive_int(page_size):
            return {"op": "open_cursor", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}

        min_key = CompositeKey.from_dict(op["min_key"]) if op.get("min_key") is not None else None
        max_key = CompositeKey.from_dict(op["max_key"]) if op.get("max_key") is not None else None

        cursor = Cursor(
            cursor_id=cid,
            tx_id=None if tx_id is None else str(tx_id),
            snapshot_ts=snapshot_ts,
            tx_write_seq=tx_write_seq,
            partition_key=op.get("partition_key"),
            min_key=min_key,
            max_key=max_key,
            min_inclusive=bool(op.get("min_inclusive", True)),
            max_inclusive=bool(op.get("max_inclusive", True)),
            direction=direction,
            nulls=nulls,
            page_size=page_size,
        )
        initial_token = self._make_token(cursor)
        cursor.expected_token = initial_token
        self.cursors[cid] = cursor
        return {
            "op": "open_cursor",
            "ok": True,
            "cursor_id": cid,
            "snapshot_ts": snapshot_ts,
            "token": initial_token,
        }

    def _validate_spec_overrides(self, op: Dict[str, Any], cursor: Cursor) -> bool:
        if "direction" in op and op["direction"] != cursor.direction:
            return False
        if "nulls" in op and op["nulls"] != cursor.nulls:
            return False
        if "partition_key" in op and op["partition_key"] != cursor.partition_key:
            return False
        if "min_key" in op:
            other_min = CompositeKey.from_dict(op["min_key"]) if op["min_key"] is not None else None
            if other_min != cursor.min_key:
                return False
        if "max_key" in op:
            other_max = CompositeKey.from_dict(op["max_key"]) if op["max_key"] is not None else None
            if other_max != cursor.max_key:
                return False
        if "min_inclusive" in op and bool(op["min_inclusive"]) != cursor.min_inclusive:
            return False
        if "max_inclusive" in op and bool(op["max_inclusive"]) != cursor.max_inclusive:
            return False
        return True

    def _op_fetch_page(self, op: Dict[str, Any]) -> Dict[str, Any]:
        cid = str(op["cursor_id"])
        cursor = self.cursors.get(cid)
        if cursor is None:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_not_found"}
        if cursor.closed:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_closed"}
        if cursor.tx_id is not None:
            tx = self.txs.get(cursor.tx_id)
            if tx is None or tx.status != "active":
                return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_tx_closed"}

        if not self._validate_spec_overrides(op, cursor):
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "cursor_spec_mismatch"}

        if "token" in op and op["token"] != cursor.expected_token:
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_token"}

        page_size = op.get("page_size", cursor.page_size)
        if not _is_valid_positive_int(page_size):
            return {"op": "fetch_page", "ok": False, "cursor_id": cid, "error": "invalid_cursor_spec"}

        if cursor.exhausted:
            return {
                "op": "fetch_page",
                "ok": True,
                "cursor_id": cid,
                "rows": [],
                "has_more": False,
                "next_token": None,
            }

        fetched = self._scan_merged(cursor, limit=page_size + 1)
        has_more = len(fetched) > page_size
        page_rows = fetched[:page_size]

        if page_rows:
            cursor.last_key = CompositeKey.from_dict(page_rows[-1]["key"])
        cursor.page_num += 1

        if has_more:
            next_token = self._make_token(cursor)
            cursor.expected_token = next_token
        else:
            cursor.exhausted = True
            cursor.expected_token = None
            next_token = None

        return {
            "op": "fetch_page",
            "ok": True,
            "cursor_id": cid,
            "rows": page_rows,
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
        cursor.expected_token = None
        return {"op": "close_cursor", "ok": True, "cursor_id": cid}

    def _safe_gc_watermark(self) -> int:
        active_ts = [self.commit_ts]
        for tx in self.txs.values():
            if tx.status == "active":
                active_ts.append(tx.snapshot_ts)
        for cursor in self.cursors.values():
            if cursor.closed:
                continue
            if cursor.tx_id is not None:
                tx = self.txs.get(cursor.tx_id)
                if tx is None or tx.status != "active":
                    continue
            active_ts.append(cursor.snapshot_ts)
        return min(active_ts)

    def _op_gc(self, op: Dict[str, Any]) -> Dict[str, Any]:
        safe_watermark = self._safe_gc_watermark()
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
