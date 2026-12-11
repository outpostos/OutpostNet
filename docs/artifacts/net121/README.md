# NET-121 evidence

See [the report](../../test-report-net121.md) for acceptance, audit and limitations.

- `handoff-red.txt`, `original-public-connect-red.txt`, `ready-empty-red.txt`: captured red results.
- `handoff-500-green.txt`, `quic-green.txt`, `membership-green.txt`, `ready-20-green.txt`: focused green results.
- `red.py`: reproduce the main lifecycle race with the identical dial seam; run `python3 docs/artifacts/net121/red.py` from the repository (nonzero/race is expected).
- `http.jsonl.gz`, `agent.jsonl.gz`: every sanitized Go test event from both complete local suites; summaries list all failures and target outcomes.
- `*-load.json`, `*-gate.txt`: complete load samples, original test exits and wrapper timing classification. Invalid timing does not waive failures.
- `service-main-baseline.txt.gz`: failing readiness probe with both tunnel files restored from main.
- `udp-*.txt.gz`: complete unsuccessful preliminary UDP setup probes; none is counted as a pass.
- Build/vet/format/Python/cross-build outputs and `ci-source.json`: remaining gate evidence.
- `manifest.json`: checksums and final Go source hashes. Machine-local paths are redacted; test outcomes and numeric measurements are retained.

Commands used Go 1.25.0 on macOS with `TMPDIR=/tmp` and existing private-module authentication. HTTP began during dial-hook refinement, with the product fix present; the final agent suite and focused tests use final source. No test threshold was raised. No VMs were accessed.
