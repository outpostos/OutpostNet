# Priority egress scheduling (V2-NET-6)

Implements [ADR-0010 D5/D7/D8](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md).
The agent owns one `peer.Scheduler`, shared by peer messages, replies, service
streams (including legacy imports and reverse streams), and relay forwarding.
It schedules the existing transport `Class`; it owns no durable message state.
Only a remote Store/Inbox response acknowledges work.

## Budget configuration

```yaml
egress:
  bytes_per_second: 524288       # total node egress transport budget, B/s
  no_progress_timeout: 30s       # optional; zero derives from chunk/class rate
  exchange_timeout: 10m          # overall exchange cap
  chunk_bytes: 4096              # 1..65536; default 65536
  p1_percent: 30                 # percentage of TOTAL capacity, default 30
  p2_weight: 3                   # default 3
  p3_weight: 1                   # default 1
  p0_bytes_per_second: 52428     # default 10% of total capacity
  p0_burst_bytes: 4096           # default 65536
  p0_sources: [mesh.emergency]   # trusted local host service names
  queue_bytes_per_peer: 8388608  # ready queued chunks, default 8 MiB
  service_classes:
    video: 2                    # P2 tunnel, default
    artifact: 3                 # P3 tunnel
```

Capacity zero (the compatibility default) disables pacing; admission, chunking,
queues and metering still run. Set a measured budget on constrained links.
P0's refill rate must leave room for the configured P1 minimum. With no capacity
and no explicit refill, only the initial P0 burst is available. Invalid budgets
fail configuration/startup. Configuration changes require restart.

The capacity is shared across peers; it is **not** a separate allowance per
peer. Set it below sustained physical goodput, reserving room for TLS/QUIC and
link overhead. Handshakes, tunnel route headers and QUIC maintenance packets are
outside the application byte budget. This is an application egress scheduler;
it does not replace link congestion control or pace unrelated OS traffic.

## Admission, queues and bounds

P0 has strict priority after admission. A node-wide token bucket bounds its
rate and burst, across all peers. Only configured local service names can
request P0. The protected socket is the trust boundary; `Request.Source` cannot
grant admission. Non-allowlisted or excess P0 messages become P1 before opening
the routed connection. Stream writes are capped again as they arrive.

Every peer has separate queues for each class. P0, P1 and P3 select the oldest
ready chunk across eligible peers once their class receives a permit. P2 uses
weighted byte turns for each opaque service/peer pair. Services sharing a peer
have equal weights. On an uncontended peer, a service's weight is divided by its
eligible peer count, preserving its share of the node budget when a competing
service opens more destinations. Idle services reserve no capacity.

Each peer retains its relative byte balances while a physical write blocks it;
other peers can borrow capacity during that time without erasing those balances.
The byte clock is virtual scheduling state, independent of wall time. Weight
changes preserve the outstanding charged bytes. Every permit remains at most
one configured chunk, so packetization can overshoot by one chunk.

Bounded P2 request/reply frames retain first-ready FIFO within each service/peer
pair. Older frames to another peer cannot hold that link behind their full
bodies. Service names do not change class or P0 admission.
New exchanges cannot indefinitely extend an older page's transmission. A busy
physical peer is still skipped, and every permit remains at most one chunk;
P0/P1 continue to preempt large P2 pages. Cancellation drops queued chunks and
rechecks cancellation after a grant before entering physical IO.
Only a ready byte chunk enters scheduling; dialing, host retries/backoff and
waiting for remote persistence never occupy the arbiter. A blocked physical
write excludes that peer until it finishes or is cancelled. Other peers keep
using the budget. Cancellation closes blocked IO, drops queued work, and
releases the peer; queue exhaustion returns `ErrEgressFull`. Hosts retain their
outboxes/cursors and retry. Agent restart retains no queued transport work.

All writes, including a 768 KiB page, are split into chunks no larger than
64 KiB. The node serializes **permits**, and accounts the chunk's serialization
time before the next permit; it performs no network IO while holding the
arbiter. When P1 is continuously ready its byte debt earns the configured
fraction of **all** permits, including P0. This guarantees its share up to
packetization error while P0 stays inside its admission budget. P2/P3 split
unused capacity by byte weight. P3 pauses while ready P0/P1 work is queued;
this is the explicit congestion signal. Idle classes accrue no new credit.
Backlogged means P1 has a live chunk on a peer that is not busy writing.
The same eligibility snapshot under the scheduler lock controls both share
credit and dispatch attribution. Submitted messages still dialing, handshaking,
or awaiting peer readiness earn no credit; other classes' bytes then stay
outside the share window. This is ADR-0010 D8's 2026-12-08 ruling 4 definition.
The signed service balance survives brief empty-queue and physical write
gaps: positive eligible-period debt is bounded by pending demand and the queue
budget, and negative balance preserves P1 service already paid for. Erasing
that negative balance during another peer's borrowed capacity would let P1
repeatedly jump ahead of its own peer's P2 flows.
Borrowing idle capacity creates no future debt. Failed messages release their
pending demand. The LAT3 forced idle-reset regression retains that protection,
with its prelude earning genuine eligible-period debt.

Setup is constrained by the unchanged small-P1 response budget (1 s), and is
observable independently: `EgressSample.P1SubmittedIneligible` and
`P1SubmittedIneligibleMax` report cumulative and maximum episode duration.
Each peer measures the union of submitted-but-ineligible periods, including
in-flight writer blocking and ongoing episodes; overlapping messages do not
double count. A new eligible chunk closes the current episode; cancellation,
failed setup and outgoing frame completion release their demand. Stream chunks
waiting behind a busy peer are included. Process restart resets the counters.
See the [LAT4 report](test-report-net-3b-lat4.md) for qualification evidence.
Earlier [LAT](test-report-net-3b-lat.md), [LAT2](test-report-net-3b-lat2.md),
[LAT3](test-report-net-3b-lat3.md) and [VM](test-report-net-3b-vm.md) reports
retain their historical definitions and failed attempts.

For a reachable link let `C` be the budget, `M` the largest chunk, `B0` the
admitted P0 burst, `r0` its maximum byte rate, `g` the P1 fraction, and `Q1` the
P1 bytes already queued ahead of a new control message (include its own bytes
when bounding completion). Conservative serialization bounds are:

```text
P0 service: (M + B0) / (C - r0)
P1 service: (B0 + Q1 + 2 M) / (g C)
```

Add actual physical-writer blocking, connection setup/RTT, handler persistence
and local scheduling/encoding overhead to bound end-to-end response time.
An unlimited P1 producer or an unbudgeted slower physical link has no fixed
end-to-end latency bound. These formulas freeze admission and queue load,
as required by v0.1 §7; there is no zero-wait claim.

The local constrained harness freezes `C=524288 B/s`, `M=B0=4096`, a 10% P0
refill, four P1 producers with 16 KiB payloads, six 768 KiB replication/delivery
page producers and a bulk tunnel. It checks P0/P1 response times (including a
host margin), P1's share, and cancellation. Separate tests check 3:1 low-class
weights and unreachable-peer throughput. See [validation](test-report-v2-net6.md).

## Classification at host construction

Net accepts opaque keys and payloads. Embedding hosts install their fixed
key-area/type and category tables, rather than choosing arbitrary classes per
message. These tables are copied when the adapters are constructed.

```go
// The host chooses prefixes for its platform control and declared critical types.
state.PeerSyncerConfig{
    KeyClasses: map[string]peer.Class{
        "control/": peer.P1,
        "entity/critical/": peer.P1,
    },
}
delivery.PeerTransportConfig{
    CategoryClasses: map[string]peer.Class{
        "emergency": peer.P0,
        "terminal": peer.P1,
        "objects": peer.P3,
    },
}
```

State pushes default to P2. The longest declared key prefix wins; only P1/P2
are accepted. A page containing a P1 key is promoted as a whole, including a
batch manifest that names P1 members. Batch pages and acknowledgements retain
their existing semantics; the adapter never splits/reorders a committed page.
Digest and snapshot pulls remain P2. Delivery defaults to P2; declared
categories select P0–P3, and handoff receipts use P1. Envelope `Priority` remains
the Outbox ordering field and cannot override this table. Mixed delivery pages
use the highest declared class. Push/delivery acknowledgements are P1; pull
responses remain P2. Service streams default P2, with the service configuration
above selecting P1/P2/P3. Mesh/Let supply their actual business key/type tables
when switching hosts in V2-MESH-3/V2-LET-3.

## Relays and wire compatibility

The admitted request class and its reply class are carried in an extra packed
byte in the tunnel route header (flag bit 13). Relays forward that metadata
with the hop count and schedule opaque ciphertext in both directions. They do
not terminate inner mutual TLS, synthesize acknowledgements or read business
data. A relay's P0 source allowlist contains authenticated upstream **node IDs**;
the relay independently caps each forwarded chunk. Unlisted upstream P0 becomes
P1 at that relay. Apply this policy at every constrained hop.

All participating agents, including relays, must upgrade together: older
agents reject the new flag. New agents still read old unclassified headers.
State/delivery protocol 4.0 and durable formats are unchanged. NET-111 changes
host socket framing as described in [peer transport](peer-transport.md); upgrade
the callback libraries together with the agents and relays.
Reserved `outpost.peer.*` streams are scheduled at the message layer at the
endpoints, and at the opaque stream layer at intermediate relays, avoiding
double charging at an endpoint.

## Observation

NET-SVC adds `EgressSample.Services` to each peer/class row. Each entry contains
the opaque `Service`, cumulative `EligibleBacklog` duration and actual
`BytesWhileEligible`. The observation timeline emits these as
`net_egress_service_eligible_backlog_nanoseconds_total` and
`net_egress_service_bytes_while_eligible_total`, labelled `peer_node_id`,
`class=P0..P3` and `service`. Existing peer/class totals retain their labels.

A service is eligible when at least one live chunk is queued for that peer
and its physical writer is free. Pacing and competition with other services
count as eligible waiting. Setup, response/persistence waits, busy physical
writers, cancelled chunks and idle periods do not. Overlapping chunks/frames
count union time. The arbiter updates duration at enqueue, grant, write release,
cancellation and sampling under its existing lock; there is no additional
hot-path lock. Samples include ongoing intervals and do not reset these counters.
Only the peer queue high-water gauge resets on sampling.

Bytes use the same dispatch-before-dequeue boundary as D8: include the last
eligible chunk, count partial writer acceptance, and count no unperformed write
or remote acknowledgement. A write finishing after a sample can add its bytes
to the next sample; use settled boundaries or allow a chunk at window edges.
All service counters reset on agent restart. Compare deltas within one process
epoch. A service with zero eligible demand has no fairness-rate obligation;
judge its share against the peer's P2 pool and contemporaneously eligible
services during its eligible intervals. Whole-window received rates alone
cannot distinguish demand limitation from starvation. The retained 4i diagnosis
and deterministic regression are in the [NET-SVC report](test-report-net-svc.md).

NET-102 adds two peer queue gauges to the same one-second MetricSample timeline,
labelled only `peer_node_id` (no class label):

- `net_egress_queued_bytes`: current admitted chunks waiting for a scheduling
  permit, summed across all classes for that peer.
- `net_egress_queued_bytes_high_water`: maximum queued bytes since the previous
  `Scheduler.Samples()` call, including peaks that drained before sampling.

`EgressSample.QueuedBytes` and `QueuedBytesHighWater` repeat these peer totals
on each class row; do not sum them across classes. Sampling copies all rows
atomically and resets each peak to the current queue depth, which is the next
window's baseline. Even the first pending chunk is observable before any write
completes. Successful enqueue updates the peak under the existing scheduler
lock; send paths acquire no additional locks for these metrics. Quota-rejected
bytes, granted/in-flight writes, connection setup, and host outboxes are outside
this queue boundary. Cancelled chunks leave the gauge when the scheduler removes
them. Both gauges start fresh on agent restart. A diagnostic call to `Samples()`
also consumes the peak window; observation normally owns the sampling tick.

The existing local observation SSE timeline samples cumulative counters every
second, labelled `peer_node_id` and `class=P0..P3`:

- `net_egress_bytes_total`: bytes actually accepted by the transport writer,
  including framing and host codec/base64 overhead; partial writes count actual bytes.
- `net_egress_bytes_while_p1_backlogged_total`: actual bytes written by chunks
  dispatched while P1 has an eligible chunk on a non-busy peer. Eligibility
  is captured before dequeue, including the last P1 chunk; completion timing
  does not change attribution. Setup and other ineligible intervals are excluded.
- `net_egress_p1_submitted_ineligible_nanoseconds_total` and
  `net_egress_p1_submitted_ineligible_nanoseconds_max`: cumulative union time
  and longest single episode per peer, in nanoseconds (P1 rows). Ongoing episodes
  are included at sample time, so stalled setup remains visible to Range.
- `net_egress_messages_total`: complete outgoing message/reply frames or stream
  openings; chunks and retries do not masquerade as durable acknowledgements.
- `net_egress_chunks_total`, `net_egress_failures_total` and
  `net_egress_p0_downgraded_total`: dispatched writes, writer failures and P0
  admission downgrades.

For ADR-0010 D8, take start/end deltas of the backlogged counter within one
process epoch. Sum P1 across peers for the numerator and all classes/peers for
the denominator. Require a nonzero denominator and
`P1_bytes + chunk_bytes >= (P1_percent / 100) * total_bytes`; the allowance is
one configured chunk. Whole-window `net_egress_bytes_total` remains useful for
throughput and D7 accounting, but includes intervals outside the share guarantee.

Endpoint peer counters count plaintext frames/stream bytes before TLS. Relay
counters count ciphertext after inner TLS, including its handshake. Stream
openings are counted in their opening class; later admitted stream chunks may
be downgraded. Counters reset on process restart and belong to that observation
epoch. Metric samples use the existing contract and are timeline events, not
snapshot fields. Observation failures never gate the product. The byte
accounting and D7 prediction boundary are detailed in the
[control-plane formula](control-plane-budget-d7.md).


NET-111 resident sessions preserve these eligibility and credit rules. Logical
streams have independent class metadata; relay ciphertext records retain the
original stream class and are independently admitted at each relay. Endpoint
counters exclude multiplex/TLS headers. Application frame payloads are raw;
the [D7 coefficients](control-plane-budget-d7.md) reflect the removed outer
base64 layer. Capacity, chunk, burst, P0/P1 latency and share budgets are unchanged.

NET-112 reproduction, regressions and four-node validation: [report](test-report-net112.md).
Pre-rebase hosted qualification under the architect disposition: [NET-114Q](test-report-net114q.md).
Combined scheduler and resident-session qualification after rebasing onto #113:
[NET-114R](test-report-net114r.md).

Exchange expiry is based on byte progress plus an overall cap; see
[peer exchange timeouts](peer-transport.md#exchange-timeouts-net-115).

## Per-exchange byte evidence (NET-128)

Set `OUTPOSTNET_PEER_FLOW_TRACE=1` on each agent before the measurement to opt
into native `peer flow` log records. Records contain node/peer IDs, opaque
service name, class, requesting-process flow ID, direction, timestamp, event
kind and bytes. No payload, state key, address or credential is logged. Enable
this only for diagnosis: synchronous logging adds work to the traced run.
Default operation creates no trace records and adds no wire metadata.

The requesting agent assigns an optional `flow` metadata field, echoed in the
receiver's trace identity. IDs belong to that requesting process epoch; keep
process/restart boundaries separate. `request` and `reply` distinguish both
halves. `submitted` precedes dial/readiness, `queued` records accepted chunks,
`rejected` records failed chunk admission, `granted` records scheduler permits,
`written` records actual writer acceptance, and `received` counts reads at the
other endpoint. Grants and writer acceptance never prove remote persistence.
Raw-frame receivers attribute header bytes after metadata decoding and then
report each body read, including partial frames. Legacy JSON frames can only
be attributed after the full JSON metadata/payload is decoded. Tracing on an
untraced old sender cannot correlate that sender's flow IDs.

`peer.WithFlowObserver` exposes the same opt-in evidence for embedding/tests;
callbacks must be concurrent-safe and return promptly. Agent traces cover
network endpoints, excluding the local callback/socket forwarding copies.
Existing D8 observation counters remain the share authority. Aggregate all
agents' logs over one clock-aligned, single-epoch measurement window:

```sh
python3 hack/peer-flow-accounting.py --start "$WINDOW_START" --end "$WINDOW_END"   source.log receiver0.log receiver3.log receiver4.log > flow-seconds.jsonl
```

Both JSON and text slog records are supported. Rows include zero-byte seconds
for every observed flow, including flows submitted before the window. Compare
services such as state and page producers on each peer; request grants without
receiver reads distinguish local selection from downstream transport blockage.
The diagnostic report retains the exact window and source pins.
