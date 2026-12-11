"""Intake: read raw rows and raw probes field by field.

Contract
--------
``SCHEMA``
    Record fields, in order: ``('tid', 'workload', 'spiffe', 'method', 'rtt')``.
``FACETS``
    The queryable families: ``('workload', 'method', 'trust', 'rttb')``.
``normalize_record(raw, meter=None) -> dict``
    Copied record with the keys in :data:`SCHEMA`, or :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Copied probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the rows that carry every valid field and the ones
    that do not, keeping the position of every refusal.

Cost model
----------
A field costs one ``ingest_ops`` unit.  Refused rows stop where the first
bad field is found, so they cannot dominate the intake budget.
"""

from __future__ import annotations

import string

SCHEMA = ('tid', 'workload', 'spiffe', 'method', 'rtt')
FACETS = ('workload', 'method', 'trust', 'rttb')
MAX_ID = 24
ID_FIELD = 'tid'

METHODS = frozenset(('get', 'post', 'put', 'delete', 'head'))
TRUSTS = frozenset(('t_ns', 't_svc', 't_job', 't_other'))
BANDS = frozenset(('m0', 'm1', 'm2', 'm3', 'm4'))

SPIFFE_PREFIX = "spiffe://mesh/"

RTT_MIN = 0
RTT_MAX = 60000

WANT_MIN = 1
WANT_MAX = 5

TOKEN_CHARS = frozenset(string.ascii_letters + string.digits + "_-")
SPIFFE_CHARS = frozenset(string.ascii_letters + string.digits + "_-./")


class Rejected(ValueError):
    """Raised when a raw row or a raw probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _is_token(value):
    return bool(value) and len(value) <= MAX_ID and all(ch in TOKEN_CHARS for ch in value)


def _normalize_text(name, value):
    """Strip and fold one text field, refusing an empty or malformed value."""
    if not isinstance(value, str):
        raise Rejected(name + ":type")
    value = value.strip()
    if name != ID_FIELD:
        value = value.lower()
    if not value:
        raise Rejected(name + ":empty")
    if name == 'spiffe':
        if not value.startswith(SPIFFE_PREFIX):
            raise Rejected("spiffe:scheme")
        rest = value[len(SPIFFE_PREFIX):]
        if not rest:
            raise Rejected("spiffe:empty")
        if any(ch not in SPIFFE_CHARS for ch in rest):
            raise Rejected("spiffe:token")
        return value
    if name == 'method':
        if value not in METHODS:
            raise Rejected("method:unknown")
        return value
    if name == ID_FIELD:
        if not _is_token(value):
            raise Rejected("tid:token")
        return value
    # workload
    if not _is_token(value):
        raise Rejected("workload:token")
    return value


def normalize_record(raw, meter=None):
    """Copy one raw row field by field, validating as it goes."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("record:shape")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == 'rtt':
            if isinstance(value, bool) or not isinstance(value, int):
                raise Rejected("rtt:type")
            if value < RTT_MIN or value > RTT_MAX:
                raise Rejected("rtt:range")
        else:
            value = _normalize_text(name, value)
        out[name] = value
    return out


def normalize_request(raw, meter=None):
    """Copy one raw probe field by field, validating as it goes."""
    if not isinstance(raw, dict):
        raise Rejected("request:shape")
    for name in ('rid', 'facet', 'key', 'want'):
        if name not in raw:
            raise Rejected("missing:" + name)
    rid = raw['rid']
    facet = raw['facet']
    key = raw['key']
    want = raw['want']

    if not isinstance(rid, str):
        raise Rejected("rid:type")
    rid = rid.strip()
    if not _is_token(rid):
        raise Rejected("rid:token")

    if not isinstance(facet, str):
        raise Rejected("facet:type")
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected("facet:unknown")

    if not isinstance(key, str):
        raise Rejected("key:type")
    key = key.strip().lower()
    if not key:
        raise Rejected("key:empty")
    if facet == 'trust':
        if key not in TRUSTS:
            raise Rejected("key:unknown")
    elif facet == 'rttb':
        if key not in BANDS:
            raise Rejected("key:unknown")
    elif not _is_token(key):
        raise Rejected("key:token")

    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("want:type")
    if want < WANT_MIN or want > WANT_MAX:
        raise Rejected("want:range")

    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of rows, keeping the ones that carry every valid field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the valid, first occurrence of every id."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(requests):
        try:
            request = normalize_request(raw, meter)
            if request["rid"] in seen:
                raise Rejected("rid:duplicate")
            seen.add(request["rid"])
            accepted.append(request)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
