"""Deterministic handshake batch for the public checks and the bench.

Everything is generated from one seed, so a check that names the same seed and
sizes sees exactly the same rows and probes.
"""

import random

WORKLOADS = ("gateway", "checkout", "ledger", "search", "profile",
             "media", "auth", "audit", "notify", "batch")
IDENTITIES = ("spiffe://mesh/ns/core/gw", "spiffe://mesh/svc/api",
              "spiffe://mesh/job/nightly", "spiffe://mesh/legacy/old",
              "spiffe://mesh/svc/pay", "spiffe://mesh/ns/edge/proxy")
METHODS = ("get", "post", "put", "delete", "head")
RTTS = (1, 3, 8, 19, 120, 400, 900)
TRUSTS = ("t_ns", "t_svc", "t_job", "t_other")
BANDS = ("m0", "m1", "m2", "m3", "m4")

FACETS = ("workload", "method", "trust", "rttb")
FACET_POOLS = {"workload": WORKLOADS, "method": METHODS,
               "trust": TRUSTS, "rttb": BANDS}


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


def canonical(row):
    """Canonical form of one row, independent of the package under test."""
    return {
        "tid": row["tid"].strip(),
        "workload": row["workload"].strip().lower(),
        "spiffe": row["spiffe"].strip().lower(),
        "method": row["method"].strip().lower(),
        "rtt": int(row["rtt"]),
    }


def key_of(facet, record):
    """Value a canonical record contributes to one family."""
    if facet == "trust":
        return classify_trust(record["spiffe"])
    if facet == "rttb":
        return classify_rtt(record["rtt"])
    return record[facet]


def identity_count(rows):
    """Distinct ``(family, value)`` cells a batch produces."""
    cells = set()
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            cells.add((facet, key_of(facet, record)))
    return len(cells)


def request_canonical(request):
    """Canonical form of one probe."""
    return {
        "rid": request["rid"].strip(),
        "facet": request["facet"].strip().lower(),
        "key": request["key"].strip().lower(),
        "want": int(request["want"]),
    }


def _buckets(rows):
    buckets = {facet: {} for facet in FACETS}
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            buckets[facet].setdefault(key_of(facet, record), []).append(record["tid"])
    for facet in FACETS:
        for key in buckets[facet]:
            buckets[facet][key].sort()
    return buckets


def mesh_answers(rows, requests):
    """Exact answer for every probe: ``rid -> (total, head)``."""
    buckets = _buckets(rows)
    out = {}
    for raw in requests:
        request = request_canonical(raw)
        ids = buckets[request["facet"]].get(request["key"], ())
        out[request["rid"]] = (len(ids), tuple(ids[:request["want"]]))
    return out


def quality(answers, truth):
    """Return ``(correct, accuracy)`` over the answers that carry a truth."""
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer["rid"])
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def make_sessions(seed, rows, requests, dirty=0.35, probe_dirty=0.25, focus=None):
    """Return ``(rows, probes)`` for one seed."""
    rnd = random.Random(seed)
    pools = dict(FACET_POOLS)
    if focus is not None:
        width = max(1, focus)
        pools["workload"] = WORKLOADS[:width]
        pools["method"] = METHODS[:width]
    sessions = []
    for position in range(rows):
        row = {
            "tid": "t%05d" % position,
            "workload": WORKLOADS[rnd.randrange(len(WORKLOADS))],
            "spiffe": IDENTITIES[rnd.randrange(len(IDENTITIES))],
            "method": METHODS[rnd.randrange(len(METHODS))],
            "rtt": RTTS[rnd.randrange(len(RTTS))],
        }
        if rnd.random() < dirty:
            shape = rnd.randrange(3)
            if shape == 0:
                row["workload"] = row["workload"].upper()
            elif shape == 1:
                row["spiffe"] = " " + row["spiffe"].upper() + " "
            else:
                row["method"] = row["method"].upper()
        sessions.append(row)
    probes = []
    for position in range(requests):
        facet = FACETS[position % len(FACETS)]
        choices = pools[facet]
        key = choices[rnd.randrange(len(choices))]
        if rnd.random() < probe_dirty:
            key = " " + key.upper() + " "
        probes.append({
            "rid": "r%04d" % position,
            "facet": facet,
            "key": key,
            "want": 1 + position % 5,
        })
    return sessions, probes


def broken_rows(count):
    """Rows a strict reader must refuse."""
    shapes = (
        lambda row: {name: value for name, value in row.items() if name != "method"},
        lambda row: dict(row, workload="bad workload!"),
        lambda row: dict(row, spiffe="spiffe://other/svc/api"),
        lambda row: dict(row, spiffe="spiffe://mesh/"),
        lambda row: dict(row, method="patch"),
        lambda row: dict(row, rtt=-1),
        lambda row: dict(row, rtt=60001),
        lambda row: dict(row, rtt="9"),
    )
    out = []
    for position in range(count):
        base = {"tid": "u%05d" % position, "workload": WORKLOADS[0],
                "spiffe": IDENTITIES[1], "method": METHODS[0], "rtt": 4}
        out.append(shapes[position % len(shapes)](base))
    return out


def broken_requests(count):
    """Probes a strict reader must refuse."""
    shapes = (
        lambda req: {name: value for name, value in req.items() if name != "facet"},
        lambda req: dict(req, facet="rtt"),
        lambda req: dict(req, want=0),
        lambda req: dict(req, want=6),
        lambda req: dict(req, want="3"),
        lambda req: dict(req, key=11),
        lambda req: {name: value for name, value in req.items() if name != "rid"},
        lambda req: dict(req, facet="trust", key="t_root"),
    )
    out = []
    for position in range(count):
        base = {"rid": "z%04d" % position, "facet": "workload",
                "key": WORKLOADS[position % len(WORKLOADS)], "want": 3}
        out.append(shapes[position % len(shapes)](base))
    return out
