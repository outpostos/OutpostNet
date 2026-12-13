# NET-136: macOS QUIC startup timeouts

Issue: [NET-136](https://github.com/outpostos/OutpostNet/issues/136).
Baseline: `52aee094c180f1675ad8529b19671601ccc047c8` (main).
Investigation uses a local Intel Mac, Go 1.26.1 darwin/amd64, four logical CPUs,
`GOMAXPROCS=2`, `GOFLAGS=-p=1`, and `TMPDIR=/tmp`.

## Root cause

`quic-go v0.59.0`'s `DialAddr` binds `net.ListenUDP("udp", IPv4zero:0)`.
Go creates a dual-stack wildcard socket. Darwin can assign it an ephemeral
port already owned by a different IPv4 loopback socket. The tunnel server's
replies go to that other socket, so retransmission cannot finish the handshake.
This is the kernel issue documented in
[golang/go#67226](https://github.com/golang/go/issues/67226), including the
[port-allocation diagnosis and XNU references](https://github.com/golang/go/issues/67226#issuecomment-5983315048).
The dependency implementation is pinned in
[quic-go v0.59.0 client.go](https://github.com/quic-go/quic-go/blob/v0.59.0/client.go).

On unchanged main, 100 executions of `TestOldDialerAgainstNewAcceptor` retained
one five-second `timeout: no recent network activity`; a subsequent 200-attempt
cohort retained three. A separate debug-level cohort passed 200 attempts;
it does not erase those failures. The three named issue tests together passed
three repetitions, demonstrating why a short smoke run misses this defect.

The regression `TestDialIPv4WithOccupiedLoopbackPorts` reserves 512 real IPv4
loopback sockets and performs 128 actual product `Dial` calls. Before the fix,
the first dial timed out after five seconds. Reading the reserved sockets found
the **1,280-byte reply from that exact QUIC server in an unrelated IPv4 socket**.
This distinguishes misdelivery from a readiness race or slow CPU scheduling.
The system UDP full-socket-buffer drop count remained **34** before and after
the diagnosis; buffer limits were not changed.

## Change and coverage

Darwin resolves the destination first and binds `udp4` or `udp6` accordingly,
then uses `quic.Dial` on that socket. It retains the original hostname as the
default TLS verification name and SNI, honors an explicit `TLS.ServerName`,
and clones shared TLS configuration before setting a default. The single-use QUIC transport retains
its existing lifecycle; the caller-owned socket closes on dial failure and
when the connection ends, including a remote close. Other operating systems
continue using `quic.DialAddr`.

No handshake/readiness deadline, reconnect policy, authentication, scheduler
budget, or fixture retry was changed. This follows ADR-0010's transport boundary
and ADR-0008's existing authentication policy. The port-pressure regression
uses the original product handshake deadline and identifies misdirected replies
if it fails. Additional tests cover IPv4/IPv6 literals, hostname resolution,
cancelled dialing, socket cleanup on local and remote connection closure, and
trusted-certificate hostname verification/SNI (including explicit overrides and
shared-config immutability). The TLS-name regression first failed with empty
SNI; its red log and final green logs are retained separately.

Red and green commands:

```sh
TMPDIR=/tmp GOMAXPROCS=2 GOFLAGS=-p=1 go test -race -count=1 -v ./pkg/tunnel \
  -run '^TestDialIPv4WithOccupiedLoopbackPorts$'
TMPDIR=/tmp GOMAXPROCS=2 GOFLAGS=-p=1 go test -race -count=3 -v ./pkg/tunnel \
  -run '^TestDial'
```

The first command failed with the intercepted server reply before the fix.
The second passes after the fix, including 384 port-pressure dials. Original
logs and validation results are retained in [the evidence directory](artifacts/net136/).

## Full gates

| Gate | Result |
| --- | --- |
| Format, build, vet | Pass |
| Python tooling | 21 tests pass |
| Linux amd64 cross-build; standalone agent build | Pass |
| Final Mac tunnel package race suite | Pass, 17.276 s |
| Final focused dialing race regressions | Pass, three repetitions including TLS-name checks |
| Full local default race suite, source `40bfda2` | Exit **1**, 24 passing / 2 failing test packages, 1,274.30 s |
| Local timing | **INVALID**: load **8.30–248.72**, four CPUs |
| Full local HTTP/agent selectors | Not started after the default-suite blocker |
| Real chrony/NTS on Mac | Skipped: requires Linux |
| Hosted Linux HTTP and agent, source `40bfda2` | **Pass**, including real chrony/NTS and the fixed D10 recovery batch |

The hosted run is [49128091909](https://github.com/outpostos/OutpostNet/actions/runs/49128091909).
Both jobs ran on `ubuntu-latest` (GitHub Actions 1000003125/1000003126).
That run predates the TLS-name preservation correction. Final Mac build, vet,
agent build, focused dialing regressions and the complete tunnel package were
checked again after that correction. The full all-package Mac suite was not
repeated after its blocker. Current-head hosted checks are available on [PR #137](https://github.com/outpostos/OutpostNet/pull/137/checks).

The full Mac command used `TMPDIR=/tmp GOMAXPROCS=2 GOFLAGS=-p=1`:

```sh
python3 hack/local-test-gate.py --report "$TIMING_REPORT" --functional -- \
  go test -race -count=1 -p 1 -json ./...
```

The transport selector was unset: matrix fixtures retain their original in-memory
variants, while transport-specific and agent tests use their own real paths.
This is the complete default `go test ./...` suite, not either explicit HTTP/agent
qualification selector. Its record retains three failures:

- `TestChronyCLIWatchAppliesPeerAndCertificateChangesAndRetries`: watch did not
  converge within its unchanged five-second fixture limit.
- `TestPeerBackloggedPagesAtRangeCapacity`: startup/resident connections succeeded;
  later small P1 max was **1.211132093 s** against the existing one-second budget.
- `TestPeerBackloggedPagesWithSamePeerExchanges`: startup succeeded; later small
  P1 max was **1.698743649 s**, with background byte-progress timeouts.

The remaining packages, including tunnel, peer, state, delivery and Service host,
pass. No full-run startup timeout was observed. The three failures are retained
and are not waived or changed in this scope. A full local pass at **load < nproc**
is **not qualified**, and NET-136 must not be considered fully accepted on the
strength of this overloaded run. Both explicit local HTTP and agent selectors remain unrun
following the blocker. No local gate was rerun to discard a failure.

[Validation summary](artifacts/net136/validation.json),
[per-second load samples](artifacts/net136/mac-default-timing.json), and the
[complete sanitized default-suite JSON](artifacts/net136/mac-default.jsonl.gz) retain the
original results. [The manifest](artifacts/net136/manifest.json) records sizes
and SHA-256 hashes. No e5box, VM or ARC access was used.
