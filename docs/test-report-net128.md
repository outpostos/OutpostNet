# NET-128: replication service progress under page load

Candidate qualification is in progress. VM confirmation remains the next
OutpostRange#143 criterion-1 rerun; this change does not claim that rerun passed.

## Mechanism and controlled regression

Main `343a0a4` retains the first ready position of every bounded P2 frame across
all peers. Two large frames from the page service can therefore put a newly
submitted replication service behind their complete bodies, including on other
otherwise idle peer links. Connection readiness and queue capacity are not the
cause in the controlled regression: all resident sessions are authenticated and
ready; queued replication headers fit the unchanged 8 MiB cap.

The fix rotates ready **opaque service names** inside P2 using a chunk-sized
byte quantum, preserving bounded-frame FIFO within each service. It does not
interpret business keys, promote replication, change P0/P1 eligibility or
credit, reserve idle capacity, enlarge queues, or change class weights.
Older bounded pages retain priority over later exchanges of the same service,
including the NET-112 completion regression. Within a service, frame ordering
still governs its calls; this is not a promise of equal bytes per exchange.

`TestPeerReplicationFairShareWithPageProducers` uses real TCP, authenticated
resident TLS/yamux sessions, state codecs, three remote Stores, and both forward
and reverse resident calls. Two P1 and two P2 768 KiB page producers are queued
before five fresh 1 KiB entries are published. Capacity is 524,288 B/s, chunks
4,096 bytes, P1 minimum 30%. The focused two-second window is a deterministic
starvation detector; it does not replace or shorten Range's 30-second window.
The state page is small enough to fit at a fair P2 service share in that window.

[Red on the old selector with the final fixture and identical instrumentation](artifacts/net128/final-fixture-red.txt):
all three pushes time out, with only eight header bytes granted to node0/node4
while the page destination consumes 655,437 P2 bytes. The original focused
[red](artifacts/net128/fairness-red.txt) and [green](artifacts/net128/fairness-green.txt)
retain zero P2 bytes on two destinations versus all three fresh replicas in
192.347 ms after the fix. These are local reproductions of the selection
mechanism, not a replay of the full VM workload.

`TestPeerReplicationSustainedMixedLoadWindow` additionally publishes 4 KiB
entries at 10 Hz for 30 seconds under the same four page producers, native
byte accounting on all endpoints, and independently running push/anti-entropy.
The initial local run records 294/295/296 fresh entries at node0/node3/node4.
The final source run, local full gates and hosted results are recorded below
when complete. Late publications may still be in flight at the boundary; no
post-window drain is counted as qualification.

## Native byte evidence

`peer.WithFlowObserver` and the agent's opt-in
`OUTPOSTNET_PEER_FLOW_TRACE=1` expose submitted, queued, rejected, granted,
written and received bytes per peer/class/service/exchange/direction. Receiver
reads remain independent of grants, writer acceptance and persistence ACKs.
Flow IDs are requesting-process scoped and travel as optional metadata only
when tracing is enabled. Raw-body reads are accounted before full frame
completion, so an incomplete transfer remains observable. Callbacks execute
outside the arbiter lock. Normal runs do not emit trace records.

The [accounting regression](artifacts/net128/flow-red.txt) is red before the API
and [green](artifacts/net128/flow-green.txt) afterward. It distinguishes two
services on the same peer and correlates receiver bytes; another test retains
100 granted versus seven actually written bytes on a short write.
`hack/peer-flow-accounting.py` emits each observed flow's per-second counters,
including zero-byte seconds, and preserves independent grant/write/receive
counts. Its tests cover text/JSON logs, partial writes, empty seconds, exclusive
window ends and malformed counters. See [usage](egress-scheduling.md#per-exchange-byte-evidence-net-128).

The auxiliary load receiver also emits `stream-progress` with cumulative
received bytes each second while its bulk stream is open. Its existing final
`stream-received` record remains available. This supplies in-window tunnel
receipt evidence without depending on stream closure.

## Acceptance and validation

| NET-128 requirement | Status |
| --- | --- |
| Native per-peer/class/flow grants and receiver bytes; investigate zero progress | Implemented; controlled selection diagnosis and native evidence above. Exact VM cause awaits the authorized later rerun. |
| Deterministic regression; fair P2 replication service and in-window delivery | Red/green focused regression and 30-second sustained fixture implemented; final validation pending. |
| Hosted 20-job batch, share stress and first P0 | Pending; public repository uses GitHub-hosted runners only. |

No VM/e5box access, consumer dependency changes, architecture decisions,
remote reconfiguration, merge or baseline promotion is included.
