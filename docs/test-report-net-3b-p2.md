# NET-3B-P2: peer rotation and P1 share continuity

Implements [Net #105](https://github.com/outpostos/OutpostNet/issues/105), against
Net `e037769`. The input is [Range PR #160 at `2d19988`](https://github.com/outpostos/OutpostRange/tree/2d19988/docs/artifacts/v2-range-4-netfix):
P2's first exchanges close at 30 seconds, small P1 max is 1.114743s, P1 share
is 29.5123%, and full backlog readback takes 614.543111s against 600s.
The architecture basis is v0.2 D6/D7 and ADR-0010 D5/D8.

## Diagnosis and change

The original `tools/egressload -mode local -capacity 524288 -duration 45s`
passes on the baseline: both P2 workers complete six pages. A single destination
cannot expose the shared peer cursor. Two real agents also pass P2 on Mac and
Linux. These results do not contradict the four-participant Range evidence.

A two-second regression through `Scheduler.Wrap` isolates the failure: P1 to
peer a repeatedly restarts the P2 rotation through b/c/d. Peer d receives only
94,208 bytes while b/c receive about 270,336 each. The inverse case, P2 to a
and P1 to b/c/d, leaves a new 8 KiB P1 control to d unserved for a full second.
Each class now keeps its own peer cursor. Fixed runs complete the P2 transfer
in about 1.2s and the small control in about 140ms.

The four-agent socket/inner-TLS/QUIC/host regression reproduces both original
P2 producers' first EOF/closed failures at 30s on Mac and Linux. Continuously
offered P1 pages go to d, with P2 pages to b/c/d, periodic controls and a P3
stream. Aggregate P2 throughput hides the starvation of one destination.
The existing 30s exchange deadline closes the incomplete transfers; increasing
the deadline is unnecessary.

The cursor change alone clears those EOFs but still measures only 29.17% P1
on Mac / 29.26% on Linux. P1's eligibility disappears during a physical write
because the scheduler excludes that busy peer. This cleared its balance and
stopped crediting permits to other peers even with P1 chunks still queued.
Credit now recognizes queued and in-flight P1 work. While P1 is temporarily
ineligible its retained credit is capped by already admitted P1 chunk bytes,
preventing a stalled peer from banking an unbounded future burst. Unspent
credit survives brief gaps between chunks; no new credit accrues without P1
demand. A one-chunk cap and clearing earned credit at gaps were insufficient
in intermediate runs. Idle P1 borrowing still
incurs no debt; only eligible P2 competition charges it. Physical IO stays
outside the arbiter. Budgets, P0 admission, deadlines and protocol are unchanged.

## Acceptance evidence

| Issue requirement | Reproduction and verification |
| --- | --- |
| P2 EOF diagnosis and steady progress | `TestPeerBackloggedPagesAtRangeCapacity`: four real agents at C=524288 B/s, M=4096, P1=30%, P0 burst=4096 / rate=52428. Baseline P2 completions `[0,0]` at 30s; fixed `[2,2]` in the 45s window, with no failed completed exchanges. Both large P1 workers also complete twice. Acknowledgements are checked against remote callback bytes. |
| Catch-up / work-conserving diagnosis | `TestEgressP2PeerProgressWithP1OnAnotherPeer`: the same budget and continuously offered data demonstrate the destination bias and its removal. All three P2 peers now rotate independently of P1; the final transfer completes with other P2 peers within one chunk of its byte count. Existing idle-borrowing and unreachable-peer throughput regressions also run. This identifies a mechanism that reduces catch-up throughput; it does **not** remeasure the original VM's 215 MB backlog. |
| Small P1 ≤1s and ≥30% share | `TestEgressSmallP1ProgressWithP2OnAnotherPeer` is red twice on baseline and green with race enabled. The four-agent race run measures P1=30.59% / 30.96%, small P1 maxima=537ms / 548ms. It asserts the original 30% share with the existing 8192-byte packetization allowance. The cursor-only intermediate failure is retained. |
| P0 kept; idle capacity used | The same four-agent run measures P0 maxima=100ms / 65ms (≤500ms), verifies actual remote P3 receipt, keeps P3 continuously offered during congestion and requires remote completions from every P1/P2 worker. Existing low-class weights, P3 pause, idle borrowing, cancellation, queue-cap, unavailable-peer and agent-restart tests run in the full matrices. |
| Preserve budgets and scope | Product changes are confined to `pkg/peer/egress.go`. No Mesh/Let dependency pins, ADRs, persistent formats, transport protocol, configured budgets or exchange timeouts change. |

The 45s test excludes unfinished calls at its window cutoff, checking the
monotonic deadline as well as context cancellation so socket deadlines racing
with timer delivery do not masquerade as completed-call failures. First-call
30s EOFs remain failures. The callback receipt is an opaque test response;
real Store/Inbox durability and restart semantics retain their existing tests.

## Reproduction

```sh
go test -count=2 -v ./pkg/peer \
  -run '^TestEgress(P2PeerProgressWithP1OnAnotherPeer|SmallP1ProgressWithP2OnAnotherPeer)$'
go test -race -count=1 -v ./internal/agent \
  -run '^TestPeerBackloggedPagesAtRangeCapacity$'
```

Run the same tests with `pkg/peer/egress.go` from `e037769` to reproduce red;
Go's `-overlay` can substitute that one file without modifying the checkout.
The fixture uses four local agent instances with ephemeral group
credentials and protected callback sockets. It changes no VM services or data.

[Retained red/green outputs and gate record](artifacts/net-3b-p2/validation.md).
Full VM criterion-1 and 215 MB / 600s qualification remain downstream Range work.
Range PR #160's failed qualification is not superseded by these local tests.
No VM or other product repository was modified.
