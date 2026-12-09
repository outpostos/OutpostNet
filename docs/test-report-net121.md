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
go test -race -count=500 ./pkg/tunnel -run '^TestManagedClientConnectCloseHandoff$'
go test -race -count=1 ./pkg/tunnel -run '^TestManagedClient.*(Close|Retry)'
go test -race -count=20 ./pkg/state -run '^Test(ResyncLossAcrossProcesses|ResyncPeerReady.*)$'
```

The red overlay restores main's lifecycle code with only the identical private
dial seam extracted (no behavior changes). `-race -count=500 -failfast` reports
the original cancel write/read race on the first execution. The original public
Connect regression also captured the exact race before implementation. The
empty-read test failed before the readiness change. Sanitized evidence and gate
results are recorded below after verification.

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

The HTTP full race gate is still running and has retained a functional failure:
`TestEntryReachesServiceOnDialingPeer` reports `reverse_test.go:46: host not ready`
after ~5 s during dialer restart. A baseline probe restoring **both** tunnel
source files from `ff145e4` also fails this unchanged fixture (`reverse_test.go:35`,
initial host readiness, ~5 s). This is a local host-readiness blocker on main too;
no servicehost, deadline or budget changes are folded into NET-121.

Linux-only real chrony/NTS and hosted qualification
cannot be claimed from this Mac. GitHub-hosted Actions is blocked by billing;
CI-MAC #123 is still in progress. Missing, skipped or queued checks are not passes.
No e5box or VM access, cross-repository dependency pin, or merge is performed.
