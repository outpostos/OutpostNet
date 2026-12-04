# NET-PERF-1 validation

Local Intel Mac, Go 1.26.1. No e5box or VM use. Source/binary/profile fingerprints:
[manifest](manifest.json). Full-method caveats and results are in the
[report](../../state-replication-performance-net-perf-1.md).

| Check | Result / command |
| --- | --- |
| Red tests on `bf872ad` | PASS as a regression reproduction: both allocation guards fail; [output](red.txt) |
| Focused regressions under race | PASS: `go test -race -count=1 -v ./pkg/state -run 'TestIntervalHashProbeAfterWriteBoundedAllocation|TestBatchMemberValidationBoundedAllocation|TestIntervalIndexSnapshotAndWireHash|TestBatchValidationIndexesFollowReplacementAndRecovery'`; [output](green.txt) |
| Complete build | PASS: `go build ./...` |
| Vet | PASS: `go vet ./...` |
| Complete uncached race suite | PASS: `TMPDIR=/tmp GOMAXPROCS=2 go test -p 2 -race -count=1 ./...` exits 0; state 247.385s, delivery 250.376s, tunnel 17.151s; [output](race.txt) |
| Updated measurement tools under race | PASS: `go test -race -count=1 ./tools/digestcost ./tools/replicost` |
| Linux agent cross-build | PASS: `GOOS=linux GOARCH=amd64 make build-agent` |
| Formatting / whitespace | `gofmt -l pkg/state tools/replicost` empty; `git diff --check` passes; final `make fmt` must leave committed source unchanged |
| Four-process comparisons | PASS: `python3 tools/replicost/compare.py docs/artifacts/net-perf-1/baseline.json docs/artifacts/net-perf-1/original.json docs/artifacts/net-perf-1/fixed.json`; [asserted result](comparison.json) |
| Exact digest bytes | PASS: `python3 tools/replicost/compare_bytes.py docs/artifacts/net-perf-1/digest-fixed-clock-original.json docs/artifacts/net-perf-1/digest-fixed-clock-fixed.json`; [asserted result](digest-comparison.json) |
| Dependency/contract scope | No go.mod/go.sum, Mesh protobuf, consumer pin or durable/wire format change; buf/generated gates do not apply |
| Real chrony/NTS | Linux-only opt-in test. Not run on this Mac; hosted CI runs `OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony` |

The original full-suite attempt used macOS's long default temporary directory;
existing Unix socket tests hit the platform's path bound and the run was stopped.
The next full run used a short `TMPDIR`, passed state (263.540s) and delivery
(259.998s), but two unchanged tunnel dial tests failed their existing 5s bounds.
The complete serial rerun uses `TMPDIR=/tmp`, no concurrent benchmarks and no
bound changes. It passes state (217.145s) and delivery (181.056s), but different
unchanged QUIC dial tests time out. An isolated complete tunnel race run passes
in 15.219s. A final complete invocation caps GOMAXPROCS at two and package
parallelism at two; all failures and retries retain the original test bounds. The initial 1ns digest measurement attempt had no periodic traffic
and the existing tool rejected its undefined 0/0 traffic share as NaN. The retained
byte runs use 6s so both versions have a nonzero denominator. Neither failed
attempt is acceptance evidence and neither prompted a product workaround.

The exact byte fixture freezes the physical fixture clock and payload timestamps
with the same optional lab flag on both revisions. Normal-clock runs are retained
separately. Only serial probes are compared exactly: periodic bytes depend on
scheduling. Fixed-fixture timings are not CPU or real-time convergence evidence.
Raw CPU profiles stay local because they embed build paths; sanitized cumulative
profiles and original raw-profile SHA-256 hashes are committed.

All local evidence concerns Net primitives. V2-RANGE-7 must confirm real products
and VMs; Mesh#118 and the remaining stopped scenarios are unqualified here.
Architect review of the updated GC representation argument remains a merge step.
