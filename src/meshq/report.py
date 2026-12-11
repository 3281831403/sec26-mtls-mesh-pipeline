"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary normally carries.
``build(answers, truth=None, metrics=None) -> dict``
    Build a short summary for ``answers``.
"""

from __future__ import annotations

import hashlib

FIELDS = ('sessions', 'trusted', 'untrusted', 'untrusted_by_rule', 'probes', 'answered', 'refused', 'matched', 'match_share', 'intake_cost', 'index_cost', 'probe_cost', 'reads', 'warm', 'cold', 'identities', 'digest', 'bytes')


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    return {
        "sessions": len(answers),
        "trusted": int(metrics.get("accepted", 0)),
        "warm": int(metrics.get("cache_hits", 0)),
        "cold": int(metrics.get("cache_misses", 0)),
        "digest": "",
        "bytes": 0,
    }
