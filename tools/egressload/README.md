# Continuously backlogged peer load

NET-3B-VIS / [Net #103](https://github.com/outpostos/OutpostNet/issues/103).
This auxiliary fixture offers two independent 768 KiB producers in **each** of
P1 and P2, four 8 KiB P1 control probes every two seconds, admitted four-byte P0 probes every
250 ms, and a P3 stream. Each page producer immediately starts its next exchange
after a remote acknowledgement. Payloads are opaque, bounded, and reusable;
there is no durable queue or business dependency in this tool.

```sh
go build -o ./build/egressload ./tools/egressload
# Self-contained loopback smoke, shared scheduler, no agent or VM changes:
./build/egressload -mode local -capacity 4194304 -duration 8s > fixture.jsonl
```

For a Range criterion-1 trial, install the Linux cross-build on the authorized
source/destination nodes. Provision `range.priority` in the destination agent's
`peer_transport.endpoints` to a protected callback Unix socket, and place that
same service name in the source agent's `egress.p0_sources`. Configure the link
capacity, chunk size, P0 admission, queue cap and physical bandwidth exactly as
the trial requires. The callback parent directory must exist and restrict access
to the trusted platform user; remove stale sockets only after their owner exits.

```sh
GOOS=linux GOARCH=amd64 go build -o ./build/egressload-linux ./tools/egressload
# Destination (protected host callback; source identity comes from the agent):
./egressload-linux -mode serve -socket "$CALLBACK_SOCKET" > received.jsonl
# Source, through the running agent and its authenticated peer route:
./egressload-linux -mode load -socket "$AGENT_SOCKET" -node "$DESTINATION_NODE" \
  -service range.priority -duration 45s -page-workers 2 > offered.jsonl
```

Run real replication and durable delivery concurrently, and collect native agent
observations for **all four** participants. ADR-0010 D8 measures P1's share only
while P1 is backlogged. On each source agent, take start/end deltas of
`net_egress_bytes_while_p1_backlogged_total`, summing every peer and class for
the denominator and only `class=P1` for the numerator. Require
`P1_bytes + chunk_bytes >= 0.30 * total_bytes` and a nonzero denominator.
Use this same counter and process epoch for both sides; the whole-window
`net_egress_bytes_total` includes correct idle lending and is not the share
denominator. Require successful remote completions from
every P1/P2 page producer and sustained activity in the measurement window;
producer summaries include zero-completion producers. `p0`, `p1`, `low-page`,
`tunnel-open` and window rows retain the Range priority fixture's field names;
`p1-page` adds explicit large-P1 completions. The callback reports cumulative `stream-progress.received_bytes` every second,
including while a stream remains open, and final `stream-received.bytes` on
closure. Use progress deltas during the measured window; do not sum cumulative
progress samples or add them to the final total. P3 pauses under continuous P1 congestion, per
ADR-0010. Cancellation at the window boundary is recorded as `window-cancelled`, outside
completed-call latency samples; retained summaries expose incomplete producers.
The actual measurement deadline determines this boundary even if the context
timer has not yet published its error. Earlier exchange failures remain failed
samples, including the unchanged 30 s deadline. Cancelled rows retain the
producer, requested class, start, duration and transport result.

Local mode emits a `p1-share` row and fails this share gate using
`EgressSample.BytesWhileP1Backlogged` (30%, one 4096-byte chunk allowance).
Agent load mode obtains its counters from the source agent's observation
stream, so its exit status does not judge share. This is an offered-load
generator; exit status does not qualify
latency, share, queue occupancy, persistence, or a VM deployment. Judge P0 ≤500 ms,
small P1 ≤1 s, the 30% backlogged share (allowing one chunk), remote
page completion, real product arrivals/consumer ACKs, and received tunnel bytes
using the Range evidence. Small controls are periodic because the large P1 pages already keep that class
backlogged; this leaves room for each page to finish inside the existing 30 s
exchange deadline at 524,288 B/s. Large P1 page completion has its own serialization
cost; it is not subject to the small-control-message 1 s response bound.
The loopback mode does not authenticate nodes and is only a local fixture.
