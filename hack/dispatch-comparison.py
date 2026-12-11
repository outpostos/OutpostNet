#!/usr/bin/env python3
"""NET-119F: retain a fixed, interleaved 50+50 dispatch comparison, no retries.

Build each revision with go test -race -trimpath -c ./pkg/peer first, then
pass the binaries. Run without other gates competing for CPU. Every attempt
is retained even on failure or invalid timing; load >= nproc invalidates timing.
"""

import argparse
import fcntl
import json
import math
import os
from pathlib import Path
import random
import re
import statistics
import subprocess
import time


def milliseconds(value):
    match = re.fullmatch(r"([0-9.]+)(ns|µs|us|ms|s)", value)
    return float(match[1]) * {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1, "s": 1000}[match[2]]


def summarize(attempts):
    result = {}
    for revision in ("main", "pr"):
        rows = [a for a in attempts if a["revision"] == revision]
        result[revision] = {"attempts": len(rows), "valid": sum(a["timing_valid"] for a in rows),
                            "failures": sum(a["exit_code"] != 0 for a in rows)}
        for metric in ("p50_ms", "p99_ms", "max_ms", "allocated_bytes", "gc_cycles"):
            values = sorted(a[metric] for a in rows if metric in a)
            if values:
                result[revision][metric] = {"min": values[0], "median": statistics.median(values),
                                            "p90": values[math.ceil(.9 * len(values)) - 1], "max": values[-1]}
        loads = [s["load_1m"] for a in rows for s in a["load_samples"]]
        result[revision]["load_1m"] = {"min": min(loads), "max": max(loads)}
    # Only valid, complete batches support an inference about a timing shift.
    if len(attempts) == 100 and all(a["timing_valid"] and "p99_ms" in a for a in attempts):
        for metric in ("p50_ms", "p99_ms"):
            differences = [next(a[metric] for a in attempts if a["pair"] == pair and a["revision"] == "pr") -
                           next(a[metric] for a in attempts if a["pair"] == pair and a["revision"] == "main")
                           for pair in range(1, 51)]
            rng = random.Random(119)
            bootstrap = sorted(statistics.median(rng.choices(differences, k=50)) for _ in range(10000))
            result["paired_" + metric] = {"median_pr_minus_main": statistics.median(differences),
                                         "bootstrap_95_percent_interval": [bootstrap[249], bootstrap[9749]],
                                         "seed": 119, "bootstrap_resamples": 10000}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--main-bin", type=Path, required=True)
    parser.add_argument("--pr-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cooldown-seconds", type=float, default=5)
    parser.add_argument("--max-start-load", type=float, default=os.cpu_count() * 0.75)
    parser.add_argument("--resume", action="store_true", help="continue an exact retained prefix without retrying any attempt")
    args = parser.parse_args()
    if args.output.exists() and any(args.output.iterdir()) and not args.resume:
        parser.error("output directory must be empty; retain previous attempts")
    if not 0 < args.max_start_load < os.cpu_count() or args.cooldown_seconds < 0:
        parser.error("start load must leave CPU headroom and cooldown must be nonnegative")
    args.output.mkdir(parents=True, exist_ok=True)
    # Coordinate local runs with the Mac qualification workflows from #123.
    with Path("/tmp/outpostos-ci-work.lock").open("a") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX)
        return run_batch(args)


def run_batch(args):
    nproc = os.cpu_count()
    attempts_file = args.output / "attempts.json"
    attempts = json.loads(attempts_file.read_text()) if args.resume else []
    order = [(pair + 1, revision) for pair in range(50)
             for revision in (["main", "pr"] if pair % 2 == 0 else ["pr", "main"])]
    completed = [(a["pair"], a["revision"]) for a in attempts]
    if completed != order[:len(completed)] or len(completed) > 100:
        raise ValueError("retained attempts must be an exact prefix of the fixed batch")
    for pair in range(50):
        # Alternate which revision goes first to counter time/order effects.
        for revision in (["main", "pr"] if pair % 2 == 0 else ["pr", "main"]):
            if (pair + 1, revision) in completed:
                continue
            # Build/load spikes and back-to-back race workloads can invalidate
            # the entire batch. Leave headroom before every attempt; never
            # discard or retry an attempt that crosses the limit afterward.
            waiting = time.monotonic()
            while os.getloadavg()[0] >= args.max_start_load:
                time.sleep(1)
            waited = time.monotonic() - waiting
            binary = args.main_bin if revision == "main" else args.pr_bin
            name = f"{pair + 1:02d}-{revision}"
            samples = []
            started = time.monotonic()

            def sample():
                samples.append({"elapsed_seconds": time.monotonic() - started,
                                "load_1m": os.getloadavg()[0]})

            sample()
            with (args.output / f"{name}.txt").open("w") as log:
                child = subprocess.Popen([str(binary.resolve()), "-test.v", "-test.count=1",
                                          "-test.run=^TestLocalSocketDispatchUnderPageLoad$",
                                          "-test.timeout=90s"], stdout=log, stderr=subprocess.STDOUT,
                                         env={**os.environ, "TMPDIR": "/tmp"})
                while child.poll() is None:
                    time.sleep(0.1)
                    sample()
            sample()
            output = (args.output / f"{name}.txt").read_text()
            match = re.search(r"local dispatch n=(\d+) p50=(\S+) p99=(\S+) max=(\S+)", output)
            valid = all(math.isfinite(s["load_1m"]) and s["load_1m"] < nproc for s in samples)
            attempt = {"pair": pair + 1, "revision": revision, "exit_code": child.returncode,
                       "timing_valid": valid, "nproc": nproc, "load_samples": samples,
                       "wait_before_seconds": waited, "max_start_load": args.max_start_load,
                       "cooldown_seconds": args.cooldown_seconds,
                       "gomaxprocs": os.environ.get("GOMAXPROCS", "default")}
            if match:
                attempt.update({"n": int(match[1]), "p50_ms": milliseconds(match[2]),
                                "p99_ms": milliseconds(match[3]), "max_ms": milliseconds(match[4])})
            memory = re.search(r"dispatch allocated_bytes=(\d+) gc_cycles=(\d+)", output)
            if memory:
                attempt.update({"allocated_bytes": int(memory[1]), "gc_cycles": int(memory[2])})
            attempts.append(attempt)
            temporary = attempts_file.with_suffix(".tmp")
            temporary.write_text(json.dumps(attempts, indent=2) + "\n")
            temporary.replace(attempts_file)
            print(f"{name}: exit={child.returncode} valid={valid} p99_ms={attempt.get('p99_ms')}", flush=True)
            time.sleep(args.cooldown_seconds)
    (args.output / "summary.json").write_text(json.dumps(summarize(attempts), indent=2) + "\n")
    return 0 if all(a["timing_valid"] and a["exit_code"] == 0 for a in attempts) else 1


if __name__ == "__main__":
    raise SystemExit(main())
