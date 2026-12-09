# NET-111: local dispatch and resident peer sessions

Implements ADR-0010 D10 and the architect's comment on #111. Qualification is
in progress; this document does not claim hosted or VM acceptance yet.

The old hosted main near-450 ms trace creates the source handler at 0.240640 ms
but first runs it at 168.055040 ms. Its P0
socket write completes in under 0.25 ms. The 524.566 ms trace creates the handler
at 235.420544 ms and runs it at 257.332480 ms. The delay precedes dial/scheduling.
The near-450 trace's transitions during that window include base64 encoding,
JSON validation and whole-frame buffer copies in concurrent 768 KiB exchanges.
Transition stacks identify what runs at a transition, not sampled CPU attribution;
the causal check is the real Unix-socket dispatch regression and framing change.

`TMPDIR` set to a short temporary directory, Go 1.25.0:

```sh
go test -race -count=1 -v ./pkg/peer -run '^TestLocalSocketDispatchUnderPageLoad$'
```

The original framing fails at n=20, p50 20.168 ms, p99/max 108.634 ms. The first
raw-frame version passes that n=20 command at p99 1.481 ms, but larger runs catch
remaining tails (7.005 and 5.857 ms). Bounded 16 KiB raw payload copies with yields
and an accept-loop handoff yield remove those tails in the n=100 regression:
p50 0.497 ms, p99 2.440 ms, max 3.669 ms in the full peer package. No socket pool
or business request warmup is used. All 100 samples enter the percentile.
The initial overlong local repro hit its harness deadline; it is not latency
qualification. The original full load harness passes locally before changes.

Resident connections are driven by membership/configured routes and observed
links. They bind source/destination to inner mutual TLS credentials, multiplex
independent logical streams, retain relay priority, and reconnect in the background.
Calls wait for readiness and are never replayed. Metrics include setup/recovery
histograms, reconnect count, ready state and setup failures; Range uses the
existing metric timeline without a contract change.

The real three-process QUIC/relay test initially exposed closure of relayed
sources absent from outer peers. Live authenticated inbound sessions now supply
that reachability evidence. The unchanged kill-before/after-persistence test
passes after the repair, preserving cursor retention, remote-only confirmation
and durable delivery. The first-response smoke is 14.470101 ms. These local
measurements are not substitutes for hosted qualification.

Framing removes the redundant outer base64 layer. The first full HTTP gate
correctly fails D7's old byte predictions (about 25% too high). The documented
coefficients now follow raw framing; the ±20% acceptance tolerance, capacities,
payloads, D8 eligibility/credit, 500 ms P0 and one-second small-P1 budgets stay
unchanged. No VMs or e5box were accessed.


The first fixed twenty-job batch on `4ff0117` detects a remaining dispatch tail
(5.927110 ms p99 in agent attempt 1). Those failed jobs are retained and are not
retried. Allocation profiling attributes 450.07 MiB / 453.64 MiB to `readFrame`
across the fixed six-page ×100 workload. The agent now uses `ListenUnixProxy`,
which reuses payload storage after synchronous forwarding completes. Generic
callbacks retain owned request bytes; returned replies remain owned too.
The free-buffer cache is bounded to 8 MiB and does not depend on GC retention.

Disabling reuse at this exact forwarding seam fails the regression with
474,822,296 allocated bytes and 122 GC cycles. With reuse, the full peer package
records 7,612,560 bytes, one GC cycle, p99 1.849400 ms and max 1.852148 ms.
All sockets are fresh, all 100 timings count, and the six 768 KiB producers are
unchanged. A new 16 MiB allocation guard makes this regression deterministic
when wall-time noise happens to hide the allocation problem. A separate local
loaded measurement (9.180 ms p99) is retained as a failure. The updated fixed
hosted batches must qualify the final implementation; no local timing waiver
is claimed.


A final static-path regression shows that a configured static tunnel can learn
a certificate node ID without an explicit node-to-region route, while warmup
initially attempted only the peer-directory opener. That peer stays unready
and records 26 failed setup attempts in the red test. The opener now uses the
static tunnel whose authenticated node ID matches the target, retaining explicit
route precedence. The test becomes ready before any business call; the unchanged
real relay/kill test and physical 6 Mbit/s membership-recovery test also pass.
