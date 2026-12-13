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

The final product/test source is `6f3c609`. The load rule remains every sampled
one-minute load strictly below the four logical CPUs; unknown or higher load
is INVALID. Functional success and timing qualification are reported separately.

| Gate | Result |
| --- | --- |
| Final Mac format, build, vet and standalone agent build | Pass |
| Python tooling; Linux amd64 cross-build | 21 tests pass; cross-build passes |
| Final Mac tunnel package race suite | Pass, 17.276 s |
| Final focused dialing races | Pass, three repetitions including TLS-name checks |
| Full final Mac HTTP suite, GOMAXPROCS=2 | **Pass**, 26 test packages, exit 0, 920.54 s |
| Final Mac HTTP timing | **INVALID**, load **2.10–4.23** on four CPUs |
| Final Mac agent suite, GOMAXPROCS=1 | **INCOMPLETE**, stopped after the host-load blocker; 20 packages completed passing |
| Final Mac agent timing | **INVALID**, load **2.96–241.03**, 1,086.91 s before termination |
| Full Mac suite at load < nproc | **NOT QUALIFIED**, remaining acceptance criterion |
| Real chrony/NTS on Mac | Skipped: requires Linux |
| Hosted Linux HTTP and agent on `6f3c609` | **Pass**, including real chrony/NTS and fixed D10 recovery |

The final product CI run is
[49133247058](https://github.com/outpostos/OutpostNet/actions/runs/49133247058),
verified with `gh pr checks`. Both jobs ran on `ubuntu-latest` (GitHub Actions
1000003131/1000003132). The final evidence commit changes documentation/artifacts
only; its own ordinary checks are available on
[PR #137](https://github.com/outpostos/OutpostNet/pull/137/checks).

The complete final HTTP command used:

```sh
TMPDIR=/tmp GOMAXPROCS=2 GOFLAGS=-p=1 OUTPOSTNET_TEST_TRANSPORT=http \
  python3 hack/local-test-gate.py --report "$TIMING_REPORT" --functional -- \
  go test -race -count=1 -p 1 -json ./...
```

That run passed every test package, including the fixtures that failed during
the earlier overloaded default-suite run. Its load briefly exceeded four, so
it does not qualify timing. The required agent-mode run then used the same
command with `OUTPOSTNET_TEST_TRANSPORT=agent` and `GOMAXPROCS=1` to leave CPU
headroom; no test deadline or assertion changed. Host load nevertheless rose
above 198 and reached **241.03**. Before stopping, the unchanged
`TestEgressBatchVisibilityAt200K` hit its existing deadline after **120.09 s**
(`egress_scale_test.go:34: context deadline exceeded`). The remaining Go test
processes belonging to this attempt were terminated under the user's
stop-on-blocker instruction. The wrapper retains command exit **-15** (SIGTERM),
the pre-abort test failure, and the explicit **INCOMPLETE** status. No full
agent pass is claimed, and no further local attempts were made.

No startup timeout test failure was observed in either final Mac attempt.
The remaining Mac qualification is blocked by the host environment; it has
not been waived or repaired by widening fixture limits. Hosted Linux is green.

### Retained earlier default-suite result

The initial complete Mac run belongs to source `40bfda2`, before TLS-name
preservation. Its selector was **unset**: matrix fixtures used their original
in-memory variants, while transport-specific and agent tests used their own
real paths. It is not an explicit HTTP/agent qualification run. Original
result: exit **1**, 24 passing / 2 failing test packages, **1,274.30 s**, timing
**INVALID**, load **8.30–248.72** on four CPUs. It retains three failures:

- `TestChronyCLIWatchAppliesPeerAndCertificateChangesAndRetries`: watch did not
  converge within its unchanged five-second fixture limit.
- `TestPeerBackloggedPagesAtRangeCapacity`: startup succeeded; later small P1
  max was **1.211132093 s** against the existing one-second budget.
- `TestPeerBackloggedPagesWithSamePeerExchanges`: startup succeeded; later small
  P1 max was **1.698743649 s**, with background byte-progress timeouts.

Those outcomes remain in the original sanitized default-suite log and load
report. The later HTTP pass does not erase that failed cohort. The earlier
hosted [49128091909](https://github.com/outpostos/OutpostNet/actions/runs/49128091909)
also passes on `40bfda2`; final hosted qualification is recorded separately.

### Evidence

[Validation summary](artifacts/net136/validation.json) records each source,
selector, CPU setting, original exit and outcome.
[The manifest](artifacts/net136/manifest.json) records source/file hashes and sizes.
Complete sanitized [final HTTP JSON](artifacts/net136/final-mac-http.jsonl.gz),
[partial agent JSON](artifacts/net136/final-mac-agent-partial.jsonl.gz),
[HTTP load samples](artifacts/net136/final-mac-http-timing.json),
[agent load samples](artifacts/net136/final-mac-agent-timing.json), and the
[abort record](artifacts/net136/final-mac-agent-abort.json) are retained alongside
the initial failed default-suite cohort and both red/green regressions.
No e5box, VM or ARC access was used.
