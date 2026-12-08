#!/usr/bin/env python3
"""Run an unchanged local gate; retain load throughout and distinguish invalid timing."""
import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import time


def run(command, interval=1.0):
    try:
        nproc = int(subprocess.check_output(["nproc"], text=True).strip())
    except FileNotFoundError:
        nproc = int(subprocess.check_output(["sysctl", "-n", "hw.logicalcpu"], text=True))
    samples = []

    def sample():
        try:
            load = os.getloadavg()[0]
            if not math.isfinite(load):
                load = None
        except OSError:
            load = None
        samples.append({"elapsed_seconds": time.monotonic() - start, "load_1m": load})

    start = time.monotonic()
    sample()
    child = subprocess.Popen(command)
    while True:
        try:
            code = child.wait(timeout=interval)
            break
        except subprocess.TimeoutExpired:
            sample()
    sample()
    valid = nproc > 0 and all(s["load_1m"] is not None and s["load_1m"] < nproc for s in samples)
    verdict = ("pass" if code == 0 else "fail") if valid else "invalid"
    return {"timing_verdict": verdict, "command_exit_code": code, "nproc": nproc,
            "sample_interval_seconds": interval, "load_samples": samples}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("a command is required after --")
    report = run(command)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    print("NET-3B-LAT2 local timing: " + report["timing_verdict"] +
          "; original command exit=" + str(report["command_exit_code"]), flush=True)
    # Invalid timing never becomes a pass. Original failures remain in the log/report;
    # functional failures still require investigation even when timing is invalid.
    return 2 if report["timing_verdict"] == "invalid" else (0 if report["command_exit_code"] == 0 else 1)


if __name__ == "__main__":
    raise SystemExit(main())
