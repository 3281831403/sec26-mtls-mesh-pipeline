"""Counters per family and value.

Contract
--------
``KINDS``
    Ordered tuple of the queryable families: ``('workload', 'method', 'trust', 'rttb')``.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the whole stored state.

The stored state is only the counters: no raw handshake is kept, so the
encoding is small and identical whatever order the rows arrived in.
"""

from __future__ import annotations

import zlib

from .ingest import ID_FIELD, bump

KINDS = ('workload', 'method', 'trust', 'rttb')
TOP = 5
HEADER = b"MTI1"


def classify_trust(spiffe):
    """Trust tier of one peer identity."""
    rest = str(spiffe).split("spiffe://mesh/", 1)[-1]
    if rest.startswith("ns/"):
        return "t_ns"
    if rest.startswith("svc/"):
        return "t_svc"
    if rest.startswith("job/"):
        return "t_job"
    return "t_other"


def classify_rtt(rtt):
    """Round trip band of one handshake."""
    value = int(rtt)
    if value < 5:
        return "m0"
    if value < 20:
        return "m1"
    if value < 100:
        return "m2"
    if value < 500:
        return "m3"
    return "m4"


DERIVE = {"trust": ("spiffe", classify_trust), "rttb": ("rtt", classify_rtt)}


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = DERIVE.get(kind)
    if rule is not None:
        source, classify = rule
        return classify(record[source])
    return record[kind]


def _offer(top, rid):
    """Keep the leading identifiers, ascending."""
    if rid not in top:
        top.append(rid)
        top.sort()
        del top[TOP:]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        return self.peek(kind, value)

    def peek(self, kind, value):
        """Counters for one key without touching the read counters."""
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def body(self):
        """Deterministic text of the counters, independent of insertion order."""
        lines = []
        for kind, value in sorted(self._stats):
            n, top = self._stats[(kind, value)]
            lines.append("%s|%s|%d|%s" % (kind, value, n, ",".join(top)))
        return "\n".join(lines)

    def dump(self, meter=None):
        return HEADER + zlib.compress(self.body().encode("utf-8"), 9)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        text = zlib.decompress(data[len(HEADER):]).decode("utf-8")
        instance = cls()
        if text:
            for line in text.split("\n"):
                kind, value, n, top = line.split("|")
                instance._stats[(kind, value)] = [
                    int(n), [rid for rid in top.split(",") if rid]]
        return instance
