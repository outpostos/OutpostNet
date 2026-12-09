#!/usr/bin/env python3
"""Run a command once, serializing heavy Mac CI work until load is below nproc."""
import math
import os
from pathlib import Path
import subprocess
import sys
import time

LOCK = Path("/tmp/outpostos-ci-work.lock")
MAX_WAIT_SECONDS = 45 * 60


def run(command):
    if sys.platform != "darwin":
        return subprocess.run(command).returncode
    import fcntl

    cpus = os.cpu_count()
    if not cpus:
        raise RuntimeError("runner CPU count is unavailable")
    deadline = time.monotonic() + MAX_WAIT_SECONDS
    last_notice = -math.inf

    def wait(reason):
        nonlocal last_notice
        now = time.monotonic()
        if now >= deadline:
            raise RuntimeError("runner capacity did not become available within 45 minutes")
        if now - last_notice >= 30:
            print("::notice::WAITING (runner capacity): " + reason, file=sys.stderr, flush=True)
            last_notice = now
        time.sleep(5)

    with LOCK.open("a") as lease:
        while True:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                wait("another Outpost CI command holds the Mac work lock")
        while True:
            try:
                load = os.getloadavg()[0]
            except OSError:
                load = math.nan
            if math.isfinite(load) and load < cpus:
                break
            wait(f"1-minute load={load}, needs < nproc={cpus}")
        print(f"Mac CI command starting once: 1-minute load={load} < nproc={cpus}", file=sys.stderr, flush=True)
        # The open descriptor holds the host lock throughout the child command.
        return subprocess.run(command).returncode


def main():
    command = sys.argv[1:]
    if command[:1] == ["--"]:
        command = command[1:]
    if not command:
        raise SystemExit("a command is required after --")
    try:
        return run(command)
    except RuntimeError as error:
        print("::error::BLOCKED (runner capacity): " + str(error), file=sys.stderr, flush=True)
        if os.environ.get("GITHUB_STEP_SUMMARY"):
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                summary.write("BLOCKED (runner capacity): " + str(error) + "\n")
        return 125


if __name__ == "__main__":
    raise SystemExit(main())
