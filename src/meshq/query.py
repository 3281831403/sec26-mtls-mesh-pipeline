"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per valid probe, in input order; invalid or repeated probes
    are refused and left out of the result.

Cost model
----------
Reading a key from the store costs one ``query_ops`` unit; when the store
misses, reading it from the index costs one more.  No raw handshake is
scanned, so the work depends on the number of probes and distinct keys, not
on the size of the table.
"""

from __future__ import annotations

from . import ingest
from .ingest import bump


def _stat(index, cache, facet, key, meter=None):
    """Counters for one ``(facet, key)``, reading through the store."""
    stat = cache.lookup(facet, key, meter)
    if stat is not None:
        return stat
    bump(meter, "query_ops")
    stat = index.examine(facet, key, meter)
    cache.store(facet, key, stat, meter)
    return stat


def answer(index, cache, request, meter=None):
    """Answer one probe from the counters, not from the raw records."""
    facet = request["facet"]
    key = request["key"]
    stat = _stat(index, cache, facet, key, meter)
    total = int(stat["n"])
    want = int(request["want"])
    return {"rid": request["rid"], "total": total, "head": list(stat["top"][:want])}


def answer_all(index, cache, requests, meter=None):
    """Answer every valid probe in input order, refusing bad or repeated ones."""
    answers = []
    seen = set()
    for raw in requests:
        try:
            request = ingest.normalize_request(raw, meter)
            if request["rid"] in seen:
                raise ingest.Rejected("rid:duplicate")
            seen.add(request["rid"])
        except ingest.Rejected:
            bump(meter, "refused")
            continue
        answers.append(answer(index, cache, request, meter))
    return answers
