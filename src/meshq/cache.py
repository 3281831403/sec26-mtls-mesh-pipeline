"""Store in front of the index.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``, evicting the least recently used entry past ``capacity``.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries, sorted by ``(kind, value)``.
``dump() -> bytes``
    Encoding of :meth:`entries`.

``capacity=0`` disables the store entirely; ``capacity=1`` keeps only the
most recently used entry.
"""

from __future__ import annotations

import zlib
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 40
HEADER = b"MTC1"
KIND_ORDER = ('workload', 'method', 'trust', 'rttb')


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        if self._capacity <= 0:
            bump(meter, "cache_misses")
            return None
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        return slot

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        key = (kind, value)
        # Keep our own copy so later index changes cannot alias the entry.
        self._items[key] = {"n": int(stat["n"]), "top": list(stat.get("top", []))}
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else {"n": slot["n"], "top": list(slot["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in sorted(self._items.items())]

    def body(self):
        """Deterministic text of the live entries."""
        return "\n".join("%s|%s|%d|%s" % (kind, value, n, ",".join(top))
                         for kind, value, n, top in self.entries())

    def dump(self, meter=None):
        return HEADER + zlib.compress(self.body().encode("utf-8"), 9)
