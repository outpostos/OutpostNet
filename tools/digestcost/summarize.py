#!/usr/bin/env python3
"""Validate and summarize digestcost JSON; no dependencies beyond Python 3."""
import json
import statistics
import sys


def summarize(path):
    with open(path, encoding="utf-8") as handle:
        run = json.load(handle)
    assert run["schema"] == 1
    assert run["nodes"] == 4 and run["keys_per_replica"] == 200_000
    assert run["source_revision"] and run["source_revision"] != "development"
    assert run["protocol"] in ("3.0", "4.0")
    assert run["pull_seconds"] in (5, 15)
    assert run["push_seconds"] == 2
    assert run["measured_seconds"] >= 65
    byte_rounds = [r for r in run["probe_rounds"] if r["phase"] == "bytes"]
    cpu_rounds = [r for r in run["probe_rounds"] if r["phase"] == "cpu"]
    expected = {f"outpost-node{i}" for i in range(1, 5)}
    assert {r["node"] for r in byte_rounds} == expected
    assert {r["node"] for r in cpu_rounds} == expected
    assert len(byte_rounds) == len(cpu_rounds) == 4
    for r in byte_rounds:
        assert r["traffic"]["push_pages"] == 0
        assert r["traffic"]["digest_pages"] >= 3
        if run["protocol"] == "3.0":
            assert r["traffic"]["digest_pages"] > 3  # legacy full digest is paged
    for node in expected:
        assert sum(r["node"] == node for r in run["periodic_rounds"]) >= 3
    for t in [run["traffic"], *[r["traffic"] for r in byte_rounds]]:
        assert t["request_bytes"] + t["response_bytes"] == (
            t["digest_exchange_bytes"] + t["push_envelope_bytes"]
            + sum(t["push_entry_bytes"].values())
        )
        assert t["max_request_bytes"] < 768 * 1024
        assert 0 <= t["digest_json_bytes"] < t["digest_exchange_bytes"]
        if run["protocol"] == "4.0":
            assert t["digest_hash_json_bytes"] > 0
        else:
            assert t["digest_json_bytes"] > 0
    t = run["traffic"]
    assert set(t["push_entry_bytes"]) == {"link", "lease", "election"}
    assert all(run["local_writes"][k] > 0 for k in ("link", "lease", "election"))
    total = t["request_bytes"] + t["response_bytes"]
    share = t["digest_exchange_bytes"] / total
    assert abs(share - run["digest_share"]) < 1e-12
    return {
        "pull_seconds": run["pull_seconds"],
        "mean_digest_json_bytes_per_node_round": statistics.mean(r["traffic"]["digest_json_bytes"] for r in byte_rounds),
        "mean_digest_exchange_bytes_per_node_round": statistics.mean(r["traffic"]["digest_exchange_bytes"] for r in byte_rounds),
        "mean_uninstrumented_cpu_seconds_per_node_round": statistics.mean(r["process_cpu_seconds"] for r in cpu_rounds),
        "max_uninstrumented_wall_seconds_per_node_round": max(r["wall_seconds"] for r in cpu_rounds),
        "max_periodic_instrumented_wall_seconds": max(r["wall_seconds"] for r in run["periodic_rounds"]),
        "completed_periodic_node_rounds": len(run["periodic_rounds"]),
        "measurement_seconds_including_drain": run["measured_seconds"],
        "digest_json_share": t["digest_json_bytes"] / total,
        "digest_exchange_share": share,
        "digest_bytes_per_second_four_nodes": t["digest_exchange_bytes"] / run["measured_seconds"],
        "other_control_bytes_per_second_four_nodes": (total - t["digest_exchange_bytes"]) / run["measured_seconds"],
        "traffic": t,
        "merkle_trigger": share > .30 or any(r["wall_seconds"] > run["pull_seconds"] for r in cpu_rounds),
    }


if __name__ == "__main__":
    runs = [summarize(path) for path in sys.argv[1:]]
    assert sorted(run["pull_seconds"] for run in runs) == [5, 15], "provide both pull15 and pull5"
    json.dump(runs, sys.stdout, indent=2)
    print()
