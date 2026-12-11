# NET-121: managed client cancellation and subprocess readiness

Implements [OutpostNet#121](https://github.com/outpostos/OutpostNet/issues/121),
based on main `ff145e4` (includes #113, #114, #118 and #120).
Architecture: v0.2 §2–3, D3/D6/D10; ADR-0002, ADR-0003, ADR-0004,
ADR-0008 and ADR-0010. No wire, authentication policy or layer boundary changes.

## Findings and changes

NET-115 reported the same `mc.cancel` write in `Connect` and read in `Close`
as NET-114R. The new `OnStateChange` hook regression reproduces that exact
race. Merely locking the late assignment would still lose a Close during the
initial dial. The client now publishes its cancellation function under `mu`
before callbacks/dial/auth, makes Close terminal, and guards both initial and
reconnect connection publication against Close/cancellation. Close also wakes
initial retry backoff. Authentication cancellation interrupts stream reads
instead of waiting for the ten-second authentication deadline.

Audit of every field in `pkg/tunnel/lifecycle.go`:

| Fields | Synchronization |
| --- | --- |
| `cancel`, `closed`, `conn`, `state`, latest error/time, `cfg.ServerAddr` | `mu`; initial failure clears its cancellation slot while updating state/error under the same lock |
| `closedCh` | Constructed once; closed once under `mu`; channel receive wakes retry backoff |
| `inflight`, `draining`, `drained` | Existing `streamMu`; graceful drain behavior retained |
| Logger and remaining config fields | Immutable after construction; callbacks stay outside `mu` |

The archived macOS startup failure occurred after **0.10 s**, not its ten-second
timeout ([NET-114R log](artifacts/net114r/local/agent.complete.jsonl.gz)). The parent
broke out of readiness polling on any successful read, including an empty file
created by `os.WriteFile` before its contents were written. The deterministic
empty-file regression reproduces this window. The child now renames a complete
address file into place; the parent also waits for nonempty contents. Early
child exit and timeout are reported with child output after Wait completes.
No startup timeout was increased. The two-process authenticated HTTP test still
checks the partition past retention, pre-expiry warning, exact lost value bytes,
local/forwarded counters, tombstone identity, absence from live state and no
archive replay.

## Reproduction

Use Go 1.25.0 on macOS, `TMPDIR=/tmp`, and the existing authenticated private
module setup. The deterministic cancellation test injects only the dial boundary
and uses `OnStateChange` to release Connect and Close without ordering the old
cancel read/write. Transport is unnecessary for this ownership test; separate
real QUIC tests cover auth cancellation and reconnect shutdown.

```sh
python3 docs/artifacts/net121/red.py # expected nonzero race failure on main
go test -race -count=500 ./pkg/tunnel -run '^TestManagedClientConnectCloseHandoff$'
go test -race -count=1 ./pkg/tunnel -run '^TestManagedClient.*(Close|Retry)'
go test -race -count=20 ./pkg/state -run '^Test(ResyncLossAcrossProcesses|ResyncPeerReady.*)$'
```

The red overlay restores main's lifecycle code with only the identical private
dial seam extracted (no behavior changes). `-race -count=500 -failfast` reports
the original cancel write/read race on the first execution. The original public
Connect regression also captured the exact race before implementation. The
empty-read test failed before the readiness change. Sanitized evidence and gate
results are retained in [the evidence directory](artifacts/net121/README.md).

Initial attempts to repeat real UDP connection setup 500 times encountered
handshake setup timeouts before the handoff hook. One preliminary reconnect
fixture also spun the server accept loop by closing its listener with a live
context; the final fixture drops only the client connection. These attempts are
retained as failures, not qualification passes. The final 500-run ownership
regression also asserts that Close cancelled the actual dial context and removes network setup from the cancellation interleaving; real QUIC
coverage remains in the ordinary suite. No product/test timing budget is relaxed.

## Local gates and CI

The deterministic handoff is green **500/500** under `-race`; real QUIC Close,
authentication, initial retry and reconnect tests pass. The unchanged
`TestPeerResidentMembershipRecovery` passes on the final product code. The
resync/readiness tests pass **20/20** on Go 1.25.0/macOS. Build, vet, formatting,
13 Python classification tests and the Linux/amd64 agent cross-build pass.

The HTTP full race gate completed with exit 1 and retained two functional failures:
`TestEntryReachesServiceOnDialingPeer` reports `reverse_test.go:46: host not ready`
after ~5 s during dialer restart. A baseline probe restoring **both** tunnel
source files from `ff145e4` also fails this unchanged fixture (`reverse_test.go:35`,
initial host readiness, ~5 s). This is a local host-readiness blocker on main too;
no servicehost, deadline or budget changes are folded into NET-121.
The other failure is `TestServerStreamFallbackRelay`, `server_test.go:347`: a
~5 s `no recent network activity` timeout in raw `Dial`, before authentication
or ManagedClient is involved. The full HTTP run reports **zero data races**;
all managed-client, membership-recovery and resync/readiness tests pass.

HTTP completed 24 test packages successfully and failed 2; packages without
tests also completed. Its load recorder classifies timing **invalid** (4 CPUs,
1-minute load 3.50–15.87), while preserving the actual test exit 1 and failures.
This is not a timing waiver. HTTP began while the dial test seam was being
refined; the product cancellation/readiness fix was present throughout. The
final agent run and focused regressions use the final source.

Agent-mode full testing completed with exit 1: 25 test packages pass and
`internal/servicehost` fails at `TestLogicalFailureReasonsCounted/no_candidate`,
`logical_host_test.go:134: host not ready` (~5 s). Its parent subtest also reports
failure. It reports **zero data races**; every managed-client, membership and
resync/readiness test passes. Timing is **invalid** (4 CPUs, load 4.98–26.37);
the actual command failure remains recorded. These local functional failures
remain blockers; no additional product or budget repair was made.

| Local command | Result |
| --- | --- |
| `go build ./...`, `go vet ./...`, `make fmt` / format diff check | Pass |
| `python3 -m unittest discover -s hack -p 'test_*.py' -v` | 13 pass |
| `GOOS=linux GOARCH=amd64 make build-agent` | Cross-build passes; no Linux execution locally |
| Handoff under `-race -count=500` | 500/500 pass; main overlay red |
| Real QUIC Close/auth/retry/reconnect and original membership recovery | Pass |
| Resync/readiness under `-race -count=20` | 20/20 pass; empty-ready regression red before fix |
| Full race suite, HTTP / agent selectors | Both exit 1; failures and invalid timing retained above |

[Complete sanitized test events, summaries and load records](artifacts/net121/README.md)
retain every test outcome, including the Linux-only chrony/NTS skip in each local run.

The ordinary [GitHub CI run](https://github.com/outpostos/OutpostNet/actions/runs/48330698062)
passed both HTTP and agent jobs on head `e594ba9`. The job metadata confirms
hosted `ubuntu-latest` runners and successful build, vet, format, Python,
full race, agent build and real chrony/NTS steps. Hosted jobs did execute despite
the billing block reported at task start; these are observed completed checks.
CI-MAC #123 remained open. This does not waive the Mac failures. The final
report-only head's checks are recorded on the PR after push; missing or pending
checks are never treated as passing. No additional qualification batch was requested.

No e5box or VM access, cross-repository dependency pin, or merge is performed.
