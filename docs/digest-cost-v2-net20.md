# Anti-entropy digest cost and Merkle decision (V2-NET-20)

Measurement date: 2026-12-04. Issue: [OutpostNet#86](https://github.com/outpostos/OutpostNet/issues/86),
epic [OutpostOS#47](https://github.com/outpostos/OutpostOS/issues/47).
Design: [ADR-0011 D6](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0011-batch-atomic-replication.md).

**Decision: schedule Merkle / interval-hash digest as a separate ticket after the
batch primitive.** The measured digest share exceeds D6's 30% threshold at both
pull intervals. This ticket adds measurement tools and evidence; it implements no
Merkle optimization or product behavior change. The successor must replace the
complete-interval GC safety argument before changing digest coverage (ADR-0004 D2,
ADR-0006 D4, ADR-0011 D1/D2). It must retain the batch visibility rules.

## Method and denominator

Product source is Net `00b2550` (state protocol 3.0), before the parallel
V2-NET-19 worktree's batch/protocol changes. The lab command imports that repository's
actual `pkg/state` engines, built-in memory stores, HTTP syncers and handlers;
no mocked digest, responder or arithmetic-only bandwidth estimate is used.
Four identities have 200,000 fully populated Net keys **each**, the same versions
on every replica, with 50,000-ish original writes per node. Stable keys have a
Mesh published-key-length prefix; their opaque values do not change. Nine keys
are control records. Population and acknowledged initial push catch-up are outside
all measurements. Default 768 KiB digest/page and 1 MiB HTTP limits remain in use.
GC is disabled and horizons are zero; no diff payload is needed in the serial
probes. This is a converged steady-state digest cost, not backlog catch-up.

The measurement binary runs on Linux/amd64, kernel 5.15, with Go 1.26.1,
`GOMAXPROCS=4` on a 20-logical-CPU host. All four replicas share one process and
loopback TCP. The supplied VMs could not start because their management bridge
was missing; [preflight evidence](artifacts/v2-net20/vm-preflight.txt) records the
failure and unchanged guest state. Host networking was not repaired for this ticket.

Each node round calls `AntiEntropyOnce`, covering all 200k keys at all three peers
sequentially. A byte-counting probe and a separate uninstrumented CPU probe run
serially for each identity. CPU is process user+system time, including requester
and responder work; it is **not** the sender's CPU alone. A forced GC before each
probe is excluded. Periodic runs drive all four node pull loops concurrently at
15s or 5s, with independent push rounds every 2s. The 2s push cadence is held
constant to isolate pull cost (the Net library default push is 10s).

The background workload writes four link records every 5s, four leases every 10s,
and one election refresh every 10s. These are declared fixtures with Let field
shapes, fed through actual Net `Put`, merge, forwarding, push and HTTP encoding;
the full Mesh gateway and Let scheduler are **not** running. In particular the
lease fixture lacks the Mesh storage envelope; no-expiry entity-related auxiliary
keys and policy digest metadata are not included. Election refresh is deliberately
present even in a stable term. See the [command documentation](../tools/digestcost/README.md)
for the exact workload and accounting definition.

Count outbound HTTP bodies once per exchange, request plus response. Digest
exchange bytes include the full request envelope and response; digest JSON bytes
also isolate the `digest` object alone. Push totals comprise the encoded entry
bytes for links, leases and election, plus the remaining push envelope/response.
These classes partition the measured control bytes without adding received traffic
a second time or double-counting push payloads. Headers, TCP/IP/TLS, QUIC keepalives,
Let heartbeat RPCs, NTS and delivery traffic are excluded. The reported percentage
is the **measured body-traffic share for this workload**, not a packet capture of a
full deployment. Business write rate and churn can change that denominator.

## Raw results

| Quantity (one node round = three peers) | Pull 15s | Pull 5s |
| --- | ---: | ---: |
| Mean digest JSON bytes / node round | 136,272,705 | 136,332,642 |
| Mean digest exchange bytes / node round | 136,367,436 | 136,427,373 |
| Mean uninstrumented CPU seconds / node round | 9.167 | 8.693 |
| Max uninstrumented wall seconds / node round | 8.003 | 7.217 |
| Max periodic instrumented wall seconds | 13.501 | 15.456 |
| Completed periodic node rounds | 16 | 23 |
| Measured seconds including drain | 73.182 | 94.338 |
| Digest exchange share | 99.97538% | 99.98287% |
| Digest JSON alone share | 99.90495% | 99.91321% |
| Actual aggregate digest bytes/s (four nodes) | 29,814,787 | 33,261,676 |
| Actual aggregate other control bytes/s | 7,341 | 5,697 |

Serial uninstrumented probes (one sample per node per setting):

| Node | CPU s, pull15 | Wall s, pull15 | CPU s, pull5 | Wall s, pull5 |
| --- | ---: | ---: | ---: | ---: |
| node1 | 9.276 | 7.527 | 9.152 | 7.217 |
| node2 | 8.418 | 6.631 | 8.624 | 6.867 |
| node3 | 9.295 | 7.480 | 8.512 | 6.743 |
| node4 | 9.677 | 8.003 | 8.483 | 6.679 |

Aggregate measured body bytes (four nodes, including drain):

| Category | Pull 15s | Pull 5s |
| --- | ---: | ---: |
| Digest exchanges | 2,181,899,646 | 3,137,836,468 |
| Pushed link entries | 253,248 | 253,104 |
| Pushed lease entries | 138,816 | 138,816 |
| Pushed election entries | 26,568 | 26,568 |
| Push envelopes and responses | 118,624 | 119,000 |
| All push (subtotal of preceding four rows) | 537,256 | 537,488 |
| Total (digest exchanges + all push) | 2,182,436,902 | 3,138,373,956 |
| Digest pages / push pages | 2784 / 313 | 4002 / 314 |

The timed phase signals stop at 65s and joins the loops, including unfinished
rounds and any queued ticks selected before the stop signal. Elapsed time and
byte rates include that drain. The periodic wall measurements include
instrumentation and shared-process contention. Serial CPU probes bypass the
observer, so they supply the CPU-per-round numbers above. Four node rounds are
not four independently provisioned machines; timing does not certify a VM or
radio-link capacity. The 5s driver coalesces ticks while a node round is busy, so its observed byte
rate does not reach three times the 15s rate. The byte-share trigger alone is
sufficient for this decision.
Even the digest object alone crosses 30%, independently of how the small pull
envelope/response is classified.

## Reproduction, validation and limits

From this revision, run the commands in [tools/digestcost](../tools/digestcost/README.md).
The two [raw JSON reports](artifacts/v2-net20/pull15.json) and
[pull5 report](artifacts/v2-net20/pull5.json) preserve every probe, completed
periodic round, local write count and aggregate byte count. The
[validated summary](artifacts/v2-net20/summary.json) is derived solely by
`summarize.py`; it rejects small runs, absent classes, missing node probes,
unpaged/oversized requests and inconsistent byte partitions. The
[manifest](artifacts/v2-net20/manifest.json) pins the source and evidence hashes.

Accounting was tested red before implementation ([red output](artifacts/v2-net20/red.txt)):
the tests failed because `account` did not exist. They now verify mixed-class
pushes, digest-only and empty requests, conservation of bytes, and rejection of
unknown keys/malformed input. A 200-key, 12s race-instrumented smoke run exercised
both push/pull and all three background writers. Full repository gates and Linux
chrony/NTS integration are recorded in [validation](artifacts/v2-net20/validation.md).

No product Go source, protocol, default, policy, store format or dependency was
changed. The four guest disks/configurations and the supplied Net/Mesh/Let,
NTS and 600/600 baseline were untouched; all four domains remain shut off as found.

This measures 200k Net keys, rather than 200k Mesh entities plus staging,
watermark and commit keys. It does not extrapolate full-product control percentages,
flash/fsync cost, TLS overhead, weak-link round time, or post-V2-NET-19 digest
metadata. Re-measure the successor against protocol 4.0 and actual deployment
budgets; D6's observed bandwidth threshold already warrants that independent work.
