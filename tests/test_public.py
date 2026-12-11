"""Public acceptance checks for sec26-mtls-mesh-pipeline.

Every check builds a deterministic 握手 batch from a seed and compares the
delivered answers with the independently computed ones and with the published
budgets.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from corpus import (broken_requests, broken_rows, identity_count, make_sessions, mesh_answers,  # noqa: E402
                   quality)

import meshq  # noqa: E402

ACC_MIN = 0.98
QUERY_OPS_MAX = 202
BYTES_MAX = 924
CACHE_CAPACITY = 40


def test_batch_accepts_and_refuses():
    feed, probes = make_sessions(6101, 240, 120)
    broken = broken_rows(16)
    pipe = meshq.Pipeline()
    result = pipe.ingest(feed[:120] + broken + feed[120:])
    assert result["accepted"] == len(feed), "accepted %s of %d" % (result["accepted"], len(feed))
    assert result["rejected"] == len(broken), "refused %s of %d" % (
        result["rejected"], len(broken))
    summary = pipe.report()
    assert summary["untrusted"] == len(broken)
    assert sum(summary["untrusted_by_rule"].values()) == len(broken)
    assert summary["identities"] == identity_count(feed)
    answers = pipe.query(probes)
    assert len(answers) == len(probes), "answered %d of %d" % (len(answers), len(probes))


def test_answers_exact_and_affordable():
    feed, probes = make_sessions(6114, 240, 120)
    wanted = mesh_answers(feed, probes)
    out = meshq.run(feed, probes, wanted)
    _correct, accuracy = quality(out["answers"], wanted)
    summary = out["report"]
    assert accuracy >= ACC_MIN, "accuracy %.4f below %.2f" % (accuracy, ACC_MIN)
    assert summary["probe_cost"] <= QUERY_OPS_MAX, "probe work %s above %d" % (
        summary["probe_cost"], QUERY_OPS_MAX)


def test_snapshot_bounded_and_repeatable():
    feed, probes = make_sessions(6127, 240, 120)
    wanted = mesh_answers(feed, probes)
    first = meshq.run(feed, probes, wanted)
    second = meshq.run(list(reversed(feed)), probes, wanted)
    assert first["snapshot"] == second["snapshot"], "the stored state depends on row order"
    assert first["report"]["bytes"] <= BYTES_MAX, "stored state %d bytes above %d" % (
        first["report"]["bytes"], BYTES_MAX)
    assert first["report"]["bytes"] == len(first["snapshot"])
    assert second["report"]["bytes"] == len(second["snapshot"])


def test_cache_bounded_and_consistent():
    pipe = meshq.Pipeline()
    feed, probes = make_sessions(6140, 240, 120)
    pipe.ingest(feed)
    pipe.query(probes)
    cached = pipe.cache.entries()
    assert cached, "the probe pass cached nothing"
    assert len(cached) <= CACHE_CAPACITY, "cache holds %d entries above %d" % (
        len(cached), CACHE_CAPACITY)
    for kind, value, n, top in cached:
        stat = pipe.index.examine(kind, value)
        assert (n, list(top)) == (stat["n"], list(stat["top"])), (
            "cached counters for %s=%s disagree with the index" % (kind, value))
    for position in range(200):
        pipe.cache.store("workload", "x%03d" % position, {"n": position, "top": []})
    assert len(pipe.cache.entries()) <= CACHE_CAPACITY, "cache grew past its capacity"


def test_summary_complete_and_order_free():
    feed, probes = make_sessions(6153, 240, 120)
    wanted = mesh_answers(feed, probes)
    forward = meshq.run(feed, probes, wanted)
    backward = meshq.run(feed, list(reversed(probes)), wanted)
    summary = forward["report"]
    for field in meshq.report.FIELDS:
        assert field in summary, "summary is missing %s" % field
    assert set(summary) == set(meshq.report.FIELDS), "summary carries extra names"
    assert summary["answered"] == len(probes)
    assert summary["bytes"] == len(forward["snapshot"])
    first = {hit["rid"]: (int(hit["total"]), tuple(hit["head"])) for hit in forward["answers"]}
    second = {hit["rid"]: (int(hit["total"]), tuple(hit["head"])) for hit in backward["answers"]}
    assert first == second, "probe order changed the answers"
