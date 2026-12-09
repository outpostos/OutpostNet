#!/usr/bin/env python3
"""Give macOS Unix sockets a short path while retaining data in runner.temp."""
import hashlib
import os
from pathlib import Path

work_temp = Path(os.environ["RUNNER_TEMP"]).resolve()
work_temp.mkdir(parents=True, exist_ok=True)
alias = Path("/tmp") / ("oc-" + hashlib.sha256(str(work_temp).encode()).hexdigest()[:8])
if alias.is_symlink():
    if alias.resolve() != work_temp:
        raise RuntimeError(f"temporary alias points outside this runner: {alias}")
elif alias.exists():
    raise RuntimeError(f"temporary alias is already occupied: {alias}")
else:
    alias.symlink_to(work_temp, target_is_directory=True)
with open(os.environ["GITHUB_ENV"], "a") as environment:
    environment.write(f"TMPDIR={alias}\nCI_TEMP_ALIAS={alias}\n")
print(f"Short Unix socket temp path: {alias} (storage remains in runner.temp)")
