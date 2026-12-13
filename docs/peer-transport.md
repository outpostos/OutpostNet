# Unified peer transport (V2-NET-5)

Implements [ADR-0010 D1–D4 and D9](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md).
`pkg/peer.PeerTransport` addresses authenticated node IDs and supports messages
(request/response) and streams. Every operation carries P0–P3. `Shapes` declares
adapter capabilities; the simulated serial adapter supports messages only.
There is no Mesh/Let business dependency and no protocol 4.0 change.

The agent uses its existing QUIC tunnel connections, including reverse streams
and configured relay rules. It exports a reserved service `outpost.peer.<node_id>`.
An inner mutual TLS session runs from the source agent to the final destination
agent inside that tunnel stream. It uses the same offline group identity verifier
as the outer tunnel (ADR-0008). The final certificate must match the requested
node ID; the receiving agent supplies the original certificate source to the host.
A relay forwards opaque bytes and cannot substitute its own identity for the
original sender. ADR-0010 D10 now keeps one bidirectional authenticated resident
session per known reachable peer. The smaller node ID establishes it from
membership/configured routes and link state. Static tunnels also supply their
authenticated peer identity, including unnamed tunnels; that exact static path
is used when no explicit node-to-region route exists. Requests never initiate a dial.
The session multiplexes independent calls and service streams, with keepalives
and background reconnection. Reverse calls reuse the same authenticated session.
A live authenticated inbound routed session also establishes reachability for a
source that is not an outer QUIC peer. Explicit unreachable state closes it.

P0/P1 have no first-message budget exemption. Calls submitted before readiness
wait under their existing deadline; hosts still own durable retry/outbox state.
Only logical streams are opened on the request path. No ambiguous request is
replayed by the resident transport. Cancelling one call closes its stream and
cancels the remote host callback without closing other calls.

Frames contain an eight-byte prefix, bounded JSON metadata (at most 16 KiB) and
raw payload bytes. The former 4 MiB base64-inclusive limit remains enforced.
Readers accept legacy JSON frames. Raw payload copies are bounded to 16 KiB,
and the accept loop yields after dispatch, so large pages do not monopolize
local dispatch. Host/agent sockets are fresh per call; the dispatch regression
never warms or pools those sockets. The agent's forwarding socket borrows
bounded payload buffers until its synchronous transport call and response finish.
Its free-buffer cache is capped at 8 MiB. Generic host callbacks and returned
response slices retain owned payloads. The fixed regression also bounds transient
allocation to 16 MiB, preventing whole-page allocation churn from reappearing.
Dispatch samples use the caller's monotonic clock.

Resident sessions use pinned yamux multiplexing inside mutual TLS. A five-byte
class/length header accompanies each bounded ciphertext record on the reserved
route (`ONR1` preamble). Relays apply their existing per-class scheduler and P0
admission to these records; they do not decrypt them. Endpoint application bytes
are scheduled once before multiplexing. Session control and cryptographic
overhead require physical-link allowance, as QUIC/TLS maintenance already does.
All agents, relays and host callback libraries on a resident path must upgrade
together; there is no
fallback to unauthenticated or per-call transport. Legacy JSON writers can
be read, but raw-frame writers require updated readers. This is a coordinated
alpha transport upgrade; do not deploy just the agent against old callbacks. The standalone
`NewTunnelTransport` compatibility constructor retains per-exchange TLS.

Connection attempts have a two-second deadline. Native connection setup and
link-to-ready durations, completed reconnect counts, readiness and failures
are exposed to Range. The setup/recovery histograms on `/metrics` retain all
completed connections; see [NET-111 evidence](test-report-net111.md). The D10
bound is path availability to readiness ≤2 seconds at 6 Mbit/s: link up,
relay route selected, or restarted agent listening (process boot excluded).
Membership/link events wake the resident reconciler and path changes cancel
obsolete attempts and their backoff. Peer-enabled agent QUIC liveness uses 250 ms keepalives
and a one-second idle timeout so silent SIGKILL does not wait for the library's
30-second default; physical-link budgeting must include maintenance traffic.
Native start/ready timestamps and the hosted recovery batch are documented in
[NET-129 evidence](test-report-net129.md). A missed bound or
failed attempt is evidence of failure, not a budget exemption.

## Binary HTTP message bodies (NET-122)

State and delivery keep their existing domain JSON codecs, but their peer HTTP
bridge now supports raw bodies. A binary message is `ONH1`, uint32 big-endian
metadata length, uint32 body length, JSON metadata, then exactly that many raw
body bytes. Requests carry the path and responses carry the HTTP status. Metadata
is limited to 16 KiB. Decoders reject oversized, truncated, extra-byte and unknown
version frames before accessing the body. `MaxFrameBytes` stays 4 MiB and the
transport's existing base64-inclusive admission bound stays in place. Host HTTP
request/response limits, authentication and remote persistence acknowledgements
retain their validation paths. Application JSON byte fields remain JSON byte
fields; this removes the additional peer bridge base64 layer.

Each service learns `binary_version: 1` from authenticated responses. It sends
binary only after **every configured member**, including disconnected members,
advertises support. Old readers ignore the optional JSON field; new handlers
answer in the request's encoding. Unknown membership keeps JSON. State syncers
use their GossipEngine's complete PeerProvider automatically; direct syncer users
can set `PeerSyncerConfig.PeerProvider`. Delivery uses its existing PeerProvider.
Custom HTTP bridges can supply `NewHTTPPeerGroup` to
`HTTPClientClassifiedGroup`. Membership must include disconnected configured
peers, rather than just the currently reachable subset.

After a successful call, a bounded background sweep queries unknown/old idle
members using legacy JSON on P2, so an idle destination does not prevent upgrade
forever. At most one sweep per service group runs every 30 seconds; each peer
gets at most one second within a five-second total cap. Capability queries do not
enter the domain HTTP handler or acknowledge application data. Their actual bytes
use the ordinary scheduler and counters; budget them as an extra control term
while discovery is incomplete. No background worker persists after a sweep.
New membership or host restart requires fresh advertisements. A failed exchange
invalidates that destination's capability; there is no automatic replay of an
ambiguous call. Durable host retries then use JSON until the group qualifies
again. Rollback can therefore cause one visible failed binary exchange to a
replaced old reader. The caller's normal retry/replication logic owns recovery.

This compatibility applies to the inner HTTP bridge on the existing resident
transport. The earlier resident/outer-frame coordinated-upgrade requirement
still applies. Objects use opaque `PeerTransport.Message` blocks and already
have raw payloads; they require no HTTP bridge or object-specific Net handling.
D8 meters encoded frame bytes for either encoding, including every header.
Sizing and reproducible before/after ratios are in the
[NET-122 report](test-report-net122.md).

## Agent configuration

Use [node certificates](node-certificates.md) on every node. All participating
agents need a server tunnel, including dialers, to provide the reverse-stream
route table. Configure existing static tunnels or the peer directory as usual.

```yaml
node_id: node-a
tls:
  ca_file: credentials/group.pem
  cert_file: credentials/node-a.pem
  key_file: credentials/node-a.key
tunnels:
  - role: server
    listen_addr: 0.0.0.0:4242
peer_transport:
  socket_path: /run/outpostnet/peer.sock
  endpoints:
    mesh.state: /run/outpostmesh/state-peer.sock
    mesh.delivery: /run/outpostmesh/delivery-peer.sock
    let.state: /run/outpostlet/state-peer.sock
```

`endpoints` maps opaque service names to **local host callback Unix sockets**.
An unavailable or unknown endpoint returns failure, with no confirmation.
A direct peer is addressed by its node ID over the existing peer directory.
For relay routing, add a static client tunnel to the relay and map the final
node to that tunnel's region name:

```yaml
# On node-a, alongside its server tunnel:
tunnels:
  - role: server
    listen_addr: 0.0.0.0:4242
  - role: client
    remote_region: relay
    remote_addr: relay.example:4242
peer_transport:
  socket_path: /run/outpostnet/peer.sock
  routes:
    node-b: relay
```

On the relay, use the existing service relay mechanism, with an outgoing client
tunnel named `node-b` and a rule:

```yaml
relays:
  - service: outpost.peer.node-b
    from_region: node-a
    to_region: node-b
    max_hops: 3
```

Configure the reverse route separately for receipt traffic and bidirectional
replication. Routing requires a currently connected path; agents do not perform
multi-hop durable store-and-forward. The configured route is explicit; there is
no implicit fallback from an unreachable route to HTTP or another identity.
Peer transport configuration and TLS credentials require agent restart.

## Embedding state and delivery

Hosts select the existing HTTP constructors or the new peer constructors in
configuration. Mesh/Let host configuration and rollout are V2-MESH-3/V2-LET-3;
this ticket supplies the libraries and agent service.

```go
socket := peer.NewSocketClient(agentSocket)
syncer, err := state.NewPeerSyncer(state.PeerSyncerConfig{
    NodeID: nodeID, Service: "mesh.state", Transport: socket,
})
if err != nil { return err }
// Use syncer in GossipConfig; PeerProvider returns node IDs in this mode.
wire, err := delivery.NewPeerTransport(delivery.PeerTransportConfig{
    NodeID: nodeID, Service: "mesh.delivery", Transport: socket,
    PeerProvider: peers, // routable destination node IDs
})
if err != nil { return err }
// Supply wire to the same durable Inbox/Outbox constructors used for HTTP.
handler, err := state.NewPeerHandler(state.PeerHandlerConfig{
    NodeID: nodeID, Engine: engine,
})
if err != nil { return err }
server, err := peer.ListenUnix(ctx, stateSocket, handler, nil)
if err != nil { return err }
defer server.Close()
```

Mount `delivery.NewPeerHandler` on the delivery callback socket in the same way.
Different host stores use different service names and callback sockets; the agent
keeps no replication or delivery state. Socket parents must exist. Sockets have
mode 0600; parent directories must restrict access to the same trusted platform
user. Host callbacks trust source metadata **only on this protected local Unix
boundary**. Never expose a callback on TCP, a shared untrusted socket, or a
public HTTP listener. Local processes with the agent user's privileges are part
of that trust boundary. No source headers from the calling HTTP codec are sent
across the peer transport.

The adapters reuse the HTTP *codecs and validators* in memory; they do not open
HTTP connections. A private compatibility value bridges the codec's token API
and is not a network credential. Source declarations, envelope destinations,
receipt sources, responder IDs, protocol/policy versions and response lengths
retain their existing checks. Request headers are reconstructed from the
agent-authenticated source. Successful and 410 response node IDs must match the
transport destination before the caller can consume acknowledgements/horizons.
State pushes use configured key-area/type prefixes (default P2); delivery uses
declared category classes (default P2). Receipts and push/delivery acknowledgements
are P1; digest/snapshot pulls are P2. The agent schedules the existing class field
through [one egress scheduler](egress-scheduling.md), with P0 admission, at most
64 KiB chunks, per-peer queues and observation metering. See the
[D7 byte formula](control-plane-budget-d7.md) for steady-state sizing.

## Acknowledgements, outage and restart

Only the remote Store's push response or the remote Inbox/Outbox's committed
batch response can acknowledge an operation. The agent forwards these bytes
unchanged. An agent/socket failure, missing host, lost response or persistence
failure leaves the sending cursor unchanged and envelopes pending. Resending a
page or envelope after an ambiguous response uses the existing idempotence and
deduplication rules. Handoff receipts still originate after consumer Ack.

During an agent outage, local Store writes and durable Outbox Send continue.
The Outbox refuses new admission with `ErrOutboxFull` at quota. Cursors and
pending payloads remain owned by the hosts. The agent caches no work across
restart. Keep host data directories intact and keep retry loops running.

Install [the systemd unit](../deploy/systemd/outpostnet-agent.service) with
`/etc/outpostnet/agent.yaml`. It uses `Restart=on-failure`, creates the protected
runtime directory and removes the default stale peer socket only after systemd
has reaped the previous process. If changing the configured socket path, update
ExecStartPre as well. `ListenUnix` refuses to replace an existing socket or file;
for manual recovery, verify the old agent has exited before removing its stale
socket. Apply the same lifecycle rule to host callback sockets. Normal Close
removes the Unix socket and cancels active calls.

## Validation

On macOS, tunnel dialing binds a UDP socket in the resolved destination's IP
family. This avoids Darwin assigning a dual-stack ephemeral socket a port
already occupied by an IPv4 loopback socket, which misdirects handshake replies
and causes startup timeouts. See [NET-136 diagnosis and regression](test-report-net136.md).

```sh
# Mac users can shorten Unix socket paths for existing tests with TMPDIR=/tmp.
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 ./...
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 ./pkg/state ./pkg/delivery
# Real local processes, QUIC and relay; no VMs:
go test -race -count=1 ./internal/agent -run '^TestPeer'
go test -race -count=1 ./pkg/peer
```

The environment selector belongs to test fixtures only. It runs existing
GC/partition and interval-hash fixtures through HTTP or agent sockets, and
existing delivery lifecycle, durability, quota, expiry, handoff and restart
fixtures through both codecs. Store-only tests and HTTP-specific security tests
retain their original boundaries. The real three-process test verifies the
actual agent/QUIC/relay path, streams, source binding, SIGKILL before persistence
and after persistence with a withheld acknowledgement, cursor retention,
catch-up, task-mailbox payloads, deduplication and zero lost accepted envelopes.
Net treats task payloads as opaque; full Mesh task state machine integration is
validated after Mesh switches transport, in V2-RANGE-4.

`TestPeerSerialDurableHandoff` also runs delivery and a receipt round trip through
the message-only simulated half-duplex serial byte link. Real serial/radio device
support and VM product acceptance are separate work. The local scheduling
budget and its tested wait bounds are described in [V2-NET-6](egress-scheduling.md).

## Exchange timeouts (NET-115)

Peer state exchanges use byte-progress expiry and an overall cap. The HTTP
client inside `state.PeerSyncer` is a codec bridge and has no separate 10-second
wall-clock timeout. Direct HTTP syncers retain their existing HTTP policy.

```yaml
egress:
  bytes_per_second: 524288
  chunk_bytes: 4096
  no_progress_timeout: 30s  # optional override; zero derives the idle limit
  exchange_timeout: 10m     # optional overall cap; zero uses 10 minutes
```

The derived idle limit is `max(30s, 8 * chunk_bytes / class_rate)`. P1 uses
`C * p1_percent / 100`. P2 uses the residual after the P1 share and maximum
admitted P0 rate, weighted by `p2_weight / (p2_weight + p3_weight)`; this is
conservative when P3 is paused. P3 uses the corresponding residual weight as
an estimate: P3 has no service guarantee during congestion and may expire
while paused. P0 uses C. Unpaced adapters use 30 seconds. These are class rates,
not per-flow latency guarantees; size the configurable idle interval for the
number of competing flows and link interruptions. The cap intentionally bounds
an exchange even if it trickles bytes forever. Negative configured durations
fail startup; all durations are local elapsed time.

Successful nonzero reads/writes on **that call's connection** refresh the idle
watch. Scheduler admission, grants without writes, unrelated traffic and resident
session keepalives do not. Dialing, waiting for a resident session, receiving a
partial frame, and a silent remote callback are bounded too. A timeout closes
the logical connection, cancels downstream work and leaves the unacknowledged
state page eligible for retry. It does not close other calls on the resident
session. Caller cancellation/deadlines remain authoritative. Stream setup uses
these limits; after its final opening response, the stream retains its existing
caller-controlled lifetime.

A protected socket proxy forwards coalesced, call-specific downstream byte
progress (at most once/second, or once per quarter idle interval for short
configured limits). A progress frame is distinct from a final response and
cannot advance a replication cursor or acknowledge delivery. There is no
periodic synthetic keepalive for an exchange. Its notification worker starts
on the first downstream byte. The local proxy supplies non-default timeout
limits to socket clients; clients already hold the shared defaults, so those
limits require no extra policy frame before dispatch. Explicit `Client.Timeouts`
overrides and caller deadlines still apply. Network peers cannot negotiate a
socket client's policy. Limits at every agent must be configured consistently.

Progress frames are requested explicitly, so old callers receive only a final
response. Old agents retain their old deadlines: upgrade agents and the Net
dependency embedded by state hosts to gain the full behavior. The state protocol
remains 4.0, the on-disk format is unchanged, and acknowledgements still come
only from the remote Store/Inbox. The delivery HTTP codec retains its existing
HTTP timeout; NET-115 changes the state codec and shared peer exchange path.

[Diagnosis, regression and qualification](test-report-net115.md) include the
interaction with the NET-112 scheduler fix (#114). The [NET-119R report](test-report-net119r.md)
records validation after rebasing onto main with #114, #118 and #120.
The [NET-119F report](test-report-net119f.md) records the strengthened ≥15 s
fixture and dispatch comparison after the subsequent main merge.
