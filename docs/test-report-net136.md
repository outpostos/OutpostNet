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
then uses `quic.Dial` on that socket. The single-use QUIC transport retains
its existing lifecycle; the caller-owned socket closes on dial failure and
when the connection ends, including a remote close. Other operating systems
continue using `quic.DialAddr`.

No handshake/readiness deadline, reconnect policy, authentication, scheduler
budget, or fixture retry was changed. This follows ADR-0010's transport boundary
and ADR-0008's existing authentication policy. The port-pressure regression
uses the original product handshake deadline and identifies misdirected replies
if it fails. Additional tests cover IPv4/IPv6 literals, hostname resolution,
cancelled dialing, and socket cleanup on local and remote connection closure.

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

Build, vet, formatting, all 21 Python tooling tests, and Linux amd64 cross-build
pass locally. Full-suite load and original outcomes are retained separately:
only runs with every sample strictly below four qualify timing. Real chrony/NTS
requires Linux and is checked by ordinary hosted CI.

The first full local HTTP run encountered an unchanged chrony-watch convergence
failure while the host was overloaded. This patch does not change chrony
fixtures or waive that failure. Final full-suite and CI outcomes are recorded
with the completed validation evidence.
