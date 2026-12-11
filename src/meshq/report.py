"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary normally carries.
``build(answers, truth=None, metrics=None, refused=None, keys=None,
snapshot=None) -> dict``
    Build the full summary for ``answers``.  ``truth`` maps ``rid`` to
    ``(total, head)`` and is used only to grade the answers.
"""

from __future__ import annotations

import hashlib

FIELDS = ('sessions', 'trusted', 'untrusted', 'untrusted_by_rule', 'probes',
          'answered', 'refused', 'matched', 'match_share', 'intake_cost',
          'index_cost', 'probe_cost', 'reads', 'warm', 'cold', 'identities',
          'digest', 'bytes')

RULE_ORDER = ('missing_field', 'tid', 'workload', 'spiffe', 'method', 'rtt',
              'shape', 'other')


def _truth_value(wanted, answer):
    total = int(answer["total"])
    head = list(answer["head"])
    if isinstance(wanted, dict):
        return total == int(wanted.get("total", -1)) and head == list(wanted.get("head", ()))
    return total == int(wanted[0]) and head == list(wanted[1])


def build(answers, truth=None, metrics=None, refused=None, keys=None, snapshot=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    refused = dict(refused or {})
    answers = list(answers or [])

    matched = 0
    seen = 0
    if truth:
        for answer in answers:
            wanted = truth.get(answer["rid"])
            if wanted is None:
                continue
            seen += 1
            if _truth_value(wanted, answer):
                matched += 1
    share = (float(matched) / seen) if seen else 0.0

    digest = ""
    if snapshot is not None:
        digest = hashlib.sha256(snapshot).hexdigest()
        nbytes = len(snapshot)
    else:
        nbytes = 0

    by_rule = {}
    for rule in RULE_ORDER:
        if refused.get(rule):
            by_rule[rule] = int(refused[rule])
    for rule in sorted(refused):
        if rule not in by_rule and refused[rule]:
            by_rule[rule] = int(refused[rule])

    untrusted = sum(by_rule.values())
    sessions = int(metrics.get("rows_seen", 0))
    return {
        "sessions": sessions,
        "trusted": sessions - untrusted,
        "untrusted": untrusted,
        "untrusted_by_rule": by_rule,
        "probes": int(metrics.get("requests_seen", 0)),
        "answered": len(answers),
        "refused": int(metrics.get("refused", 0)),
        "matched": matched,
        "match_share": round(share, 4),
        "intake_cost": int(metrics.get("ingest_ops", 0)),
        "index_cost": int(metrics.get("index_ops", 0)),
        "probe_cost": int(metrics.get("query_ops", 0)),
        "reads": int(metrics.get("index_reads", 0)),
        "warm": int(metrics.get("cache_hits", 0)),
        "cold": int(metrics.get("cache_misses", 0)),
        "identities": int(metrics.get("keys", keys if keys is not None else 0)),
        "digest": digest,
        "bytes": int(nbytes),
    }
