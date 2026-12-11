"""Pipeline: the entry point wiring intake, index, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Canonicalises one batch and folds the accepted records into the index.
    Refused rows are counted per rule and never reach the counters.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per valid probe, in input order; refused probes are
    left out and counted.
``Pipeline.snapshot() -> bytes``
    One byte string for the whole model state, independent of input order.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import hashlib
import zlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"MTS1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._refused_rules = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        if batch["accepted"]:
            # Counters moved, so no cached reading can vouch for the index
            # any more.  Clearing keeps the store and the index in step.
            self._cache.clear()
        for refusal in batch["rejected"]:
            rule = _rule_of(refusal["reason"])
            self._refused_rules[rule] = self._refused_rules.get(rule, 0) + 1
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(batch["rejected"]))
        return {"accepted": len(batch["accepted"]), "rejected": len(batch["rejected"])}

    def query(self, requests):
        requests = list(requests)
        self._answers = query_module.answer_all(
            self._index, self._cache, requests, self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(self._answers))
        return self._answers

    def metrics(self):
        values = dict(self._meter)
        values["keys"] = self._index.entries()
        return values

    def refused_by_rule(self):
        return dict(self._refused_rules)

    def _body(self):
        return b"\n".join((self._index.dump(), self._cache.dump()))

    def snapshot(self):
        body = self._body()
        return HEADER + zlib.compress(body, 9)

    def report(self, truth=None):
        return report_module.build(self._answers, truth, self.metrics(),
                                   refused=self._refused_rules,
                                   keys=self._index.entries(),
                                   snapshot=self.snapshot())


def _rule_of(reason):
    """Group one refusal reason under a stable rule name."""
    head = reason.split(":", 1)[0]
    if head == "missing":
        return "missing_field"
    if head in ingest.SCHEMA:
        return head
    if head in ("record", "request"):
        return "shape"
    return head or "other"


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(answers, truth, pipe.metrics(),
                                 refused=pipe.refused_by_rule(),
                                 keys=pipe.index.entries(),
                                 snapshot=snapshot)
    return {"answers": answers, "report": summary, "snapshot": snapshot,
            "bytes": len(snapshot)}
