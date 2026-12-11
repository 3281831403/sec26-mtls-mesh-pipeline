"""Print the current value of every goal next to its budget.

Run from the repository root::

    python tools/bench.py
    python tools/bench.py --scale large
    python tools/bench.py --scale tenfold

The batch is generated here, so a number moves only when the implementation
moves.
"""

import argparse
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import (broken_requests, broken_rows, identity_count, make_sessions, mesh_answers,  # noqa: E402
                   quality)

import meshq  # noqa: E402
import meshq.index as index_module  # noqa: E402

ACC_MIN = 0.98
CACHE_CAPACITY = 40
BYTES_FIELD = 'bytes'
KEYS_FIELD = 'identities'
COUNTER_MAP = {'sessions': 'rows_seen', 'trusted': 'accepted', 'untrusted': 'rejected', 'probes': 'requests_seen', 'answered': 'answered', 'refused': 'refused', 'intake_cost': 'ingest_ops', 'index_cost': 'index_ops', 'probe_cost': 'query_ops', 'reads': 'index_reads', 'warm': 'cache_hits', 'cold': 'cache_misses'}
PROFILES = {
    "small": {"rows": 240, "probes": 120,
              "probe_cost": 202, "bytes": 924},
    "large": {"rows": 720, "probes": 360,
              "probe_cost": 454, "reads": 26,
              "intake": 4536, "index": 3024,
              "bytes": 958},
    "tenfold": {"rows": 7200, "probes": 1800,
                "probe_cost": 1966, "reads": 26,
                "intake": 45360, "index": 30240,
                "bytes": 975, "peak": 3233},
}
DEFAULT_SCALES = ("small", "large")


def count_examine():
    calls = {"n": 0}
    original = index_module.Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return original(self, kind, value, meter)

    index_module.Index.examine = counted
    return calls, original


def disagreements(pipe):
    gaps = 0
    for kind, value, n, top in pipe.cache.entries():
        stat = pipe.index.examine(kind, value)
        if (n, list(top)) != (stat["n"], list(stat["top"])):
            gaps += 1
    return gaps


def safe(call, default=None):
    try:
        return call()
    except Exception as error:  # noqa: BLE001 - the bench reports, it does not judge
        return "error:%s" % type(error).__name__


def verdict(value, ceiling):
    return isinstance(value, int) and value <= ceiling


def run(scale):
    profile = PROFILES[scale]
    feed, probes = make_sessions(7301, profile["rows"], profile["probes"])
    wanted = mesh_answers(feed, probes)
    calls, original = count_examine()
    tracemalloc.start()
    try:
        out = safe(lambda: meshq.run(feed, probes, wanted), {})
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        index_module.Index.examine = original
    if not out:
        out = {"answers": [], "snapshot": b"", "report": {}}
    _correct, accuracy = quality(out["answers"], wanted)
    summary = out["report"]

    pipe = meshq.Pipeline()
    safe(lambda: pipe.ingest(feed))
    safe(lambda: pipe.query(probes))
    cached = safe(lambda: pipe.cache.entries(), []) or []
    gaps = safe(lambda: disagreements(pipe), "error")
    counters = safe(lambda: pipe.metrics(), {})
    if not isinstance(counters, dict):
        counters = {}

    def metric(name):
        value = summary.get(name)
        if name == BYTES_FIELD:
            if not isinstance(value, int) or value <= 0:
                return len(out.get("snapshot") or b"")
            return value
        if value is not None:
            return value
        generic = COUNTER_MAP.get(name)
        if generic is not None:
            return counters.get(generic)
        if name == KEYS_FIELD:
            return counters.get("keys")
        return value

    bad = broken_rows(60)
    before_keys = safe(lambda: pipe.index.entries(), "error")
    refused = safe(lambda: pipe.ingest(bad)["rejected"], "error")
    after_keys = safe(lambda: pipe.index.entries(), "error")
    growth = 0
    if isinstance(before_keys, int) and isinstance(after_keys, int):
        growth = after_keys - before_keys

    bad_probes = broken_requests(24)
    answered_before = safe(lambda: len(pipe.query(probes)), "error")
    answered_after = safe(
        lambda: len(pipe.query(probes[:40] + bad_probes + probes[40:])), "error")
    refused_probes = "error"
    if isinstance(answered_after, int):
        refused_probes = len(probes) + len(bad_probes) - answered_after

    probe = meshq.Pipeline()
    safe(lambda: probe.ingest(feed))
    safe(lambda: probe.query(probes))
    first_pass = probe.metrics().get("query_ops", 0)
    safe(lambda: probe.query(probes))
    second_pass = probe.metrics().get("query_ops", 0) - first_pass

    import random
    shuffled = list(feed)
    random.Random(4242).shuffle(shuffled)
    mixed = safe(lambda: meshq.run(shuffled, probes, wanted), {})
    stable = bool(mixed) and out["snapshot"] == mixed["snapshot"]

    second_rows, _ = make_sessions(7379, profile["rows"] // 2, 0)
    second_rows = [dict(row, **{"tid": "b" + row["tid"].strip()}) for row in second_rows]
    growth_pipe = meshq.Pipeline()
    safe(lambda: growth_pipe.ingest(feed))
    safe(lambda: growth_pipe.query(probes))
    safe(lambda: growth_pipe.ingest(second_rows))
    safe(lambda: growth_pipe.query(probes))
    second_bytes = safe(lambda: len(growth_pipe.snapshot()), "error")

    print("scale=%s rows=%d probes=%d" % (scale, profile["rows"], profile["probes"]))
    print("  match_share        current %-8s floor %.2f   ok=%s"
          % ("%.4f" % accuracy, ACC_MIN, accuracy >= ACC_MIN))
    print("  probe_cost        current %-8s ceil %-6d ok=%s"
          % (metric("probe_cost"), profile["probe_cost"],
             verdict(metric("probe_cost"), profile["probe_cost"])))
    if "reads" in profile:
        print("  reads     current %-8s ceil %-6d ok=%s (calls %d)"
              % (metric("reads"), profile["reads"],
                 verdict(metric("reads"), profile["reads"]), calls["n"]))
    print("  bytes          current %-8s ceil %-6d ok=%s"
          % (metric("bytes"), profile["bytes"],
             verdict(metric("bytes"), profile["bytes"])))
    print("  bytes#2        current %-8s ceil %-6d ok=%s"
          % (second_bytes, 961, verdict(second_bytes, 961)))
    if "intake" in profile:
        print("  intake_cost       current %-8s ceil %-6d ok=%s"
              % (metric("intake_cost"), profile["intake"],
                 verdict(metric("intake_cost"), profile["intake"])))
        print("  index_cost        current %-8s ceil %-6d ok=%s"
              % (metric("index_cost"), profile["index"],
                 verdict(metric("index_cost"), profile["index"])))
    if "peak" in profile:
        peak_kib = peak / 1024.0
        print("  peak_memory        current %-8.0f KiB ceil %-6d ok=%s"
              % (peak_kib, profile["peak"], peak_kib <= profile["peak"]))
    print("  cache_gaps         current %-8s ceil 0      ok=%s"
          % (gaps, gaps == 0 and bool(cached)))
    print("  cached_entries     current %-8d ceil %-6d ok=%s"
          % (len(cached), CACHE_CAPACITY, 0 < len(cached) <= CACHE_CAPACITY))
    print("  identities            current %-8s need %-6s ok=%s"
          % (safe(lambda: pipe.index.entries(), "error"), identity_count(feed),
             safe(lambda: pipe.index.entries(), -1) == identity_count(feed)))
    print("  refused_rows       current %-8s need %-6d ok=%s"
          % (refused, len(bad), refused == len(bad)))
    print("  refused_probes     current %-8s need %-6d ok=%s (answers %s then %s)"
          % (refused_probes, len(bad_probes),
             refused_probes == len(bad_probes) and answered_after == len(probes),
             answered_before, answered_after))
    print("  entries_growth     current %-8d need 0      ok=%s" % (growth, growth == 0))
    print("  second_pass_ops    current %-8s below %-6s ok=%s"
          % (second_pass, first_pass,
             isinstance(second_pass, int) and isinstance(first_pass, int)
             and second_pass < first_pass))
    print("  order_stable       current %-8s need yes    ok=%s" % (stable, stable))
    print("  summary_fields     current %-8s need %d    ok=%s"
          % (len([name for name in meshq.report.FIELDS if name in summary]),
             len(meshq.report.FIELDS),
             all(name in summary for name in meshq.report.FIELDS)))
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=sorted(PROFILES), default=None)
    args = parser.parse_args()
    for scale in ([args.scale] if args.scale else DEFAULT_SCALES):
        run(scale)
        print()


if __name__ == "__main__":
    main()
