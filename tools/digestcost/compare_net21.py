#!/usr/bin/env python3
"""Compare validated NET-20/NET-21 runs, enforcing issue #88 criterion 1."""
import json
import sys
sys.dont_write_bytecode = True
from summarize import summarize


def compare(baseline_paths, current_paths):
    baseline = {r["pull_seconds"]: r for r in map(summarize, baseline_paths)}
    current = {r["pull_seconds"]: r for r in map(summarize, current_paths)}
    assert set(baseline) == set(current) == {5, 15}
    result = []
    for path in current_paths:
        with open(path, encoding="utf-8") as handle:
            raw = json.load(handle)
        assert raw["protocol"] == "4.0" and raw["probe_differences"] == 9
        seconds = raw["pull_seconds"]
        old, new = baseline[seconds], current[seconds]
        reduction = (old["mean_digest_exchange_bytes_per_node_round"] /
                     new["mean_digest_exchange_bytes_per_node_round"])
        assert reduction >= 100, (seconds, reduction)
        # Include the cold byte probe as well as CPU and periodic rounds.
        max_wall = max(r["wall_seconds"] for r in
                       raw["probe_rounds"] + raw["periodic_rounds"])
        assert max_wall < 5, (seconds, max_wall)
        result.append({"pull_seconds": seconds, "exchange_reduction": reduction,
                       "max_round_wall_seconds_including_cold": max_wall,
                       "criterion_1_pass": True})
    return sorted(result, key=lambda r: r["pull_seconds"])


if __name__ == "__main__":
    assert len(sys.argv) == 5, "provide baseline pull15/pull5 then current pull15/pull5"
    json.dump(compare(sys.argv[1:3], sys.argv[3:5]), sys.stdout, indent=2)
    print()
