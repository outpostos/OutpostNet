# V2-NET-20 validation

Source baseline: Net `00b2550`; only the optional lab command, its tests and
measurement documentation/evidence are added. No product sources or dependencies
change. Commands run before publication on 2026-12-04.

| Check | Result |
| --- | --- |
| Red accounting test before implementation | FAIL as expected: `account` undefined; `red.txt` |
| `go test -race -count=1 ./tools/digestcost` | PASS; `accounting-green.txt` |
| 200-key, 12s `go run -race` smoke | PASS; 91 completed node rounds, writes: links 8 / leases 4 / election 1 |
| Full 200k-key runs at pull15 and pull5 | PASS; raw reports and `summary.json` |
| Summary regenerated and byte-compared | PASS |
| Summary rejects the 200-key smoke as acceptance evidence | PASS |
| Evidence and lab-source SHA-256 manifest | PASS |
| macOS `go build ./...`, `go vet ./...`, `make fmt` | PASS |
| macOS `TMPDIR=/tmp go test -race -p 2 -count=1 ./...` | PASS; `mac-full-race.txt` |
| Linux `go build -p 4 ./...`, `go vet -p 4 ./...` | PASS |
| Linux `go test -race -p 4 -count=1 ./...` | Additional run timed out after 10m in unchanged baseline stress tests; see below |
| Linux `OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony` | PASS; `linux-chrony.txt` |
| Linux `make fmt`, `make build-agent` | PASS; `linux-fmt.txt`, `linux-build-agent.txt` |
| OutpostOS checker unit tests and `tools/check_docs.py` | PASS (recorded in the companion PR) |

The Mac's default temporary-directory prefix exceeded the Unix socket path limit
in a baseline CLI test. Using `TMPDIR=/tmp` avoids that environment limit.
Overlapping initial full test runs also reported baseline CLI/process-test failures; they were
stopped, the focused chrony watch check passed, and the complete final run uses
lower package concurrency. No product test or implementation was changed.
The clean final Mac full suite passes. The extra Linux full suite hit its 10m
package timeout in `TestRandomCrashesAndTransportFailures10000` (delivery) and
`TestHealthyStaggeredGCNeverForcesResync/two-replicas-durable` (state). No
implementation, timeout or test was changed to conceal those results. The same
packages passed the complete local Mac gate (delivery 317.776s, state 256.850s);
the earlier Mac process-crash failure also passed in isolation
(`mac-focused-crash.txt`). Linux timeouts are a validation limitation, not a
passing Linux full-suite claim; `linux-extra-timeouts.txt` preserves the timeout
headers and test names. CI must independently pass before publication is
reported complete.

Linux matches the CI platform (Go 1.26.2, chrony installed); the measurement
binary itself was cross-compiled with Go 1.26.1. Chrony integration starts its own
isolated daemons with clock adjustment disabled and does not reconfigure the host's running time service.

Reproduction (Unix; use an isolated workspace and existing private-module access):

```sh
TMPDIR=/tmp go build ./...
TMPDIR=/tmp go vet ./...
TMPDIR=/tmp go test -race -p 2 -count=1 ./...
OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony
make fmt
make build-agent
python3 tools/digestcost/summarize.py docs/artifacts/v2-net20/pull15.json docs/artifacts/v2-net20/pull5.json
```

For the OutpostOS companion, install `tools/requirements-docs.txt`, then run:

```sh
python -m unittest discover -s tests -v
python tools/check_docs.py
```

The reported measurement runs leave all guest data/configurations untouched;
see `vm-preflight.txt`. No V2-NET-19 worktree file was edited. Merkle implementation,
its replacement GC proof, protocol 4.0 re-measurement and full-product/VM traffic
measurements remain successor work.
