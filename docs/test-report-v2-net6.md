# V2-NET-6 local validation

Issue [#99](https://github.com/outpostos/OutpostNet/issues/99), epic
[OutpostOS#57](https://github.com/outpostos/OutpostOS/issues/57),
[ADR-0010 D5/D7/D8](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md).
Base: `7edafb6` (V2-NET-5 / #100). Host: macOS/amd64, Go 1.26.1.
No VM access or rollout.

## Acceptance and scope evidence

| Requirement | Evidence |
| --- | --- |
| ADR acceptance 1: P0/P1 bounded wait under replication, delivery and tunnel load | `TestEgressConstrainedMessagesAndTunnel`: real framed message exchanges and a stream on loopback TCP; shared 524288 B/s scheduler, 4096-byte chunks/burst, concurrent 768 KiB pages and four P1 producers. Frozen response limits are 500 ms P0 / 1s P1, including a host encoding/scheduling margin. Recorded race run: P0 107 ms, P1 215 ms; P1 175136 / 572594 bytes (30.59%). The test enforces 30% of total bytes with at most two chunks of packetization error. See [bounds and admitted load](egress-scheduling.md#admission-queues-and-bounds). |
| ADR acceptance 5: unreachable peer isolation | `TestEgressStalledPeerDoesNotBlockReachablePeer`: unread pipe holds a 768 KiB write while another peer sends control data. `TestEgressUnreachablePeerPreservesThroughput`: reachable bytes in two 600 ms windows, 540672 baseline / 544768 with a stalled peer (ratio 1.008); required ratio at least 0.85. No dial/remote response occupies the shared arbiter. |
| ADR acceptance 6: D7 formula within ±20% | `TestEgressD7ControlPlaneFormula`: actual stores, gossip, complete anti-entropy rounds and both directions of scheduled peer codecs. K=0/10/20/1000/10000 and I=1/1/1/50/500. Every fixed prediction differs by less than 0.4% in the recorded run. [Formula, codec boundary and worked examples](control-plane-budget-d7.md). Counted bytes are normalized to the frozen 20-second budget window; CPU execution time is not used as a fake link rate. |
| P0 source admission and burst | `TestEgressP0AllowlistAndBurst`: an ordinary service is downgraded; the first allowlisted command is P0; the next exceeds the burst and becomes P1. Admission is node-wide, not multiplied per peer. |
| P2/P3 weights; congestion pause; bounded chunks | `TestEgressChunkLimitAndLowClassWeights`: 3:1 byte weights, physical writer never receives over the configured 4096-byte chunk; P3 stops progressing when P1 is queued. The configuration rejects chunks over 64 KiB. |
| Backpressure, cancellation and invalid configuration | `TestEgressQueueQuotaFailsWithoutAcknowledging`, `TestEgressCancellationReleasesSamePeer`, `TestEgressRejectsInvalidBudgets`. No unwritten bytes/message is counted as sent; cancellation releases a blocked peer. |
| Fixed class mapping | `TestPeerPushClassIsFixedByKeyArea`, `TestPeerDeliveryClassIsDeclaredByCategory`: ordinary entities/config P2, declared platform/critical key areas P1, declared emergency P0 and object category P3; arbitrary per-envelope P0 cannot override the table; receipts are P1. Push/delivery replies are promoted to P1 by the codec. |
| Relays and existing acknowledgement guarantees | `TestPriorityHeaderPreservesClassesAcrossRelay` covers all 16 request/reply class pairs. `TestPeerRelayAgentKillPreservesStoreCursorAndDurableDelivery` passes on actual three-agent processes with QUIC, relay, inner mTLS and SIGKILL before/after remote persistence. Class metadata remains separate from opaque encrypted payloads. |
| Observation interface | `TestEgressCountersUseObservationEvents` verifies existing MetricSample events with peer/class labels and exact byte/message/chunk values. The agent samples the shared scheduler every second. No observation schema change or new product dependency. |
| Service compatibility and repository boundaries | Existing logical service directory/failover tests pass with scheduled streams. `TestServiceDomainDoesNotDependOnTransportOrHosts` passes: shared class/budget config has no IO dependencies. |

The load harness exercises Net transport message/stream shapes with opaque
replication/delivery-sized pages; real state/delivery codecs and durable
acknowledgements are covered by the formula, adapter, full matrix and existing
agent process tests. It does not claim a Mesh/Let deployment or radio result.

## Red → green

Tests were added before their implementation in vertical slices:

- `go test ./pkg/peer -run TestEgressStalled -count=1`: undefined
  `NewScheduler` / `EgressConfig`; green after the shared chunk arbiter.
- `go test ./pkg/state -run TestPeerPushClass -count=1`: absent `KeyClasses`;
  green after fixed prefix classification and P2 default.
- `go test ./internal/observation -run TestEgressCounters -count=1`: absent
  `UpdateEgress`; green after wiring existing observation metric events.
- `go test ./pkg/tunnel -run TestPriorityHeader -count=1`: absent class header;
  green after classified route metadata and relay forwarding.

The concurrent harness caught a connection-wrapper cancellation race, fixed by
capturing the original connection. Full regression caught premature stream
closure when a logical caller cancels its setup context; legacy stream lifetime
now follows Close/agent shutdown. The dependency boundary test caught a config
import that pulled TLS into Service; pure `pkg/peerconfig` definitions preserve
the boundary while `peer.Class` remains the transport class type.

The first highly parallel local matrix attempts also hit the existing five-second
chrony CLI watch/startup bounds and exhausted the original ten-second formula fixture
context during unmeasured initial population. The formula fixture now allows
30 seconds for setup, without changing product timeouts. Final local matrices
limit package concurrency to two. Existing chrony CLI watch, direct/relay
startup and reverse-Service startup timing failures passed sequential full
reruns of `cmd/outpostnet-agent/app`, `internal/agent`, and
`internal/servicehost` (6.870 s / 13.129 s / 47.853 s).

## Gates and reproduction

```sh
make fmt
git diff --check
go build ./...
go vet ./...
GOOS=linux GOARCH=amd64 make build-agent
# Linux host/CI only (chrony with NTS installed):
OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony
TMPDIR=/tmp GOMAXPROCS=4 OUTPOSTNET_TEST_TRANSPORT=http go test -p 2 -race -count=1 ./...
TMPDIR=/tmp GOMAXPROCS=4 OUTPOSTNET_TEST_TRANSPORT=agent go test -p 2 -race -count=1 ./...
TMPDIR=/tmp go test -race -count=1 -v ./pkg/peer ./pkg/tunnel ./internal/agent ./internal/observation ./pkg/state ./pkg/delivery -run 'TestEgress|TestPriorityHeader|TestPeerPushClass|TestPeerDeliveryClass|TestPeerRelayAgentKill'
```

`TMPDIR` shortens Unix socket paths for existing Mac fixtures. Default Mac
matrix runs skip the Linux-only real chrony/NTS integration. Explicit opt-in
on Mac fails with `Linux required`; this was verified. The complete explicit
gate passed on the e5box Linux host (Go 1.26.2), in an isolated temporary source
tree using `chronyd -x`, private sockets and high loopback ports (33.719 s).
No host clock/service changes or VM access occurred; the temporary source tree
was removed. Both Linux CI jobs also run this gate. No Mesh
contract changed, so buf/generated checks do not apply.

Formatting, build, vet and Linux amd64 agent cross-build pass. Both full local
race matrices completed: HTTP state/delivery 413.122 s / 414.262 s; agent
state/delivery 419.605 s / 435.346 s. Their only failing packages were the
startup/watch timing cases listed above; complete sequential reruns of all
three packages passed. No new race or acceptance failure remains.
Focused acceptance passes under race. Linux CI status is recorded in the PR. [Retained acceptance output](artifacts/v2-net6/acceptance.txt) and
[full matrix/package-rerun results](artifacts/v2-net6/gates.txt).

## Operational limits

Upgrade all agents/relays together for the classified tunnel header flag.
Physical protocol/handshake overhead needs capacity headroom; endpoint metrics
measure plaintext application frames, relay metrics measure inner ciphertext.
P0/P1 bounds require a reachable link and the documented capacity/load/burst
inputs. Default zero capacity disables pacing until a measured link budget is
configured. Initial sync, divergent recovery and changed instances require
additional terms in the D7 formula. Mesh/Let host tables/rollout, real radios
and Range/VM product acceptance remain their downstream tickets.
