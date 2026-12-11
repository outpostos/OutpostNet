# D7 control-plane byte budget

This is the budget for [v0.2 D7](https://github.com/outpostos/OutpostOS/blob/main/docs/architecture/OutpostOS-%E6%9E%B6%E6%9E%84%E6%96%B9%E6%A1%88-v0.2.md)
and [ADR-0010 acceptance 6](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md).
It predicts **outgoing transport bytes per node per peer**, at the same boundary
as `net_egress_bytes_total`. Distinguish this from physical on-air bytes.

## Formula and inputs

Let `a` be the measured node, `b` one peer, `K` the non-instance received keys,
`I` the instance records, and `H` additional received metadata (batch manifests,
tombstones and control keys not included in K). Let `N=K+I+H`. Periods and
encoded record sizes are additional explicit inputs: key count alone cannot
predict bytes when key/value sizes, link degree or update rates vary.

```text
R(a→b; K,I) = Σj f(a,j) P(j) + Σj f(b,j) A(j)
             + Dreq(N) / Tdigest(a,b) + Dresp(N) / Tdigest(b,a)
             + λinstance P(instance) + λdelivery Bdelivery
             + Rforwarded_changes + Rdivergence + Rcapability_discovery
```

`P(j)` is one encoded control push page, including its share of the page
envelope; `A(j)` is its outgoing remote acknowledgement in the opposite
direction. `f(a,j)` is that producer's updates/second toward this peer, after
push coalescing. Account once for the envelope of a coalesced page, not once
per member. Page limits can add envelopes; unchanged values with new HLCs
still count as updates. Incoming traffic itself is excluded, but its outgoing
acknowledgements and responses are included. Forwarded changes use the same
page terms with their actual per-peer frequencies.

During a mixed-version upgrade, add the actual legacy JSON capability query/reply
bytes per service and peer (unknown/old members only, at most one sweep per 30s).
After discovery completes this term is zero.

Budget these periodic control sources explicitly:

| Source | Single-round bytes | Default/example period | Link-specific range |
| --- | --- | --- | --- |
| Node lease | one record plus page envelope/ack | 10s (ADR-0007) | host-configured `LeaseRenew`, consistent with lease TTL |
| Link metrics | one record per reported link plus envelopes/acks | 5s example | host's metrics interval and measured link degree |
| Election state | changed term/state plus envelope/ack | 10s example; zero if unchanged | host's publication policy |
| Anti-entropy | `Dreq(N)` and `Dresp(N)` per peer round | 5s or 15s examples | `GossipConfig.AntiEntropyInterval` per host/engine |

The agent's `egress.bytes_per_second` must cover this budget plus admitted
business, tunnel and bulk traffic. Periods belong to the producing host; the
agent cannot extend a round, drop control records or weaken complete-coverage
anti-entropy to meet capacity. There is currently no per-peer interval override
inside one GossipEngine: hosts needing different link-class periods must
configure their engine topology accordingly. Per-peer interval configuration
is not added by this scheduler ticket.

`λinstance=0` for unchanged ADR-0007 service instances: they are published only
when state changes, and do not each renew a lease. The periodic lease term is
one record **per registrar node**, independent of I. Digest costs can still
depend on all received records; that is separate from periodic instance writes.
For a node with multiple peers, total outgoing rate is `Σb R(a→b)`.

## Codec byte terms

For exact sizing let `b64(x)=4 ceil(x/3)`. The HTTP-compatible state body
uses JSON during mixed-version upgrades. After every configured peer advertises
NET-122 binary support, the same body travels raw after an ONH1 header:

```text
request bytes = 8 + request_metadata(node,service,class)
                  + http_message_overhead(path) + b64(x)
response bytes = 8 + response_metadata
                   + http_result_overhead(status) + b64(y)

binary request bytes = 8 + request_metadata(node,service,class)
                         + 12 + http_binary_metadata(path,version) + x
binary response bytes = 8 + response_metadata
                          + 12 + http_binary_metadata(status,version) + y
```

`x/y` include JSON envelope fields, keys, HLCs, versions, hashes and punctuation.
The eight-byte prefix contains metadata and raw-payload lengths. Plain peer
messages have no base64 layer. Metadata is bounded to 16 KiB; the former 4 MiB
base64-inclusive limit remains enforced. Endpoint counters exclude resident
multiplex/TLS record overhead; physical and relay budgets include it.

With equal replicas and a request budget at least 2048 bytes:

- `N <= 32`: a complete-record leaf digest is exchanged. Its cost is
  `Dreq(N) = F(envelope + Σ encoded_digest_record(key))`; it grows with N and
  with the key/identity lengths. Empty replies still have their envelope.
- `N > 32`: an equal-root SHA-256 exchange is sufficient. Digest bytes are
  approximately constant; only small count/digit/optional-field changes remain.
- Unequal roots descend through differing ranges and may eventually exchange
  every key. Add the measured hash probes, leaf pages and differences as
  `Rdivergence`; an equal-state constant is not a bound for recovery. A request
  budget below 2048 uses complete-record paging even at large N.

TLS/QUIC handshakes, route headers, retransmissions, maintenance packets and
link framing require an additional physical-link allowance. Relays meter
inner TLS ciphertext at their own outgoing hop; their overhead term differs.
No prediction here assumes a radio packet-loss rate or unrelated OS traffic.

## Reproducible worked example

`TestEgressD7ControlPlaneFormula` uses real stores, gossip cursors, interval
hashes, peer codecs and scheduled TCP writes in both directions. Populate and
synchronize the replicas first; exclude that initial traffic. Node a writes
three opaque control keys (lease/link/election) in one page each 10s; both nodes
perform one complete anti-entropy round each 5s. Node b produces no other
periodic writes. Instance values are unchanged. The test executes two complete
control periods and four digest periods and normalizes the counted bytes to
the resulting **20-second budget window**; it does not sleep for 20 seconds
or infer throughput from CPU execution time.

For one-character node IDs, service `state`, six-digit fixture key suffixes,
13-byte control values and this codec, the rounded worked-example coefficients
are:

```text
N = K + I + 3
R(a→b) ≈ 200 + 28.75 N B/s    when N <= 32
R(a→b) ≈ 220          B/s    when N > 32 and roots are equal
```

These are frozen sizing coefficients for this fixture, calibrated from serialized steady traces using the codec
byte boundary above; production payloads use the general formula. The test checks
the fixed predictions against actual writer counters (not counters reused as
the prediction), with the required ±20% tolerance. NET-111 updates these codec coefficients because the redundant outer base64
layer is gone; the ±20% check, configured capacities and offered payloads stay
unchanged. NET-122 recalibrates the binary-body coefficients above: large digest
body slopes fall by approximately one quarter; fixed header costs remain. JSON
upgrade traffic uses the general JSON formula rather than these binary constants.
The NET-111 report retains fresh measurements and the earlier formula
mismatch. Previous base64-frame measurements remain in git history.

```sh
go test -race -count=1 -v ./internal/agent -run '^TestEgressD7ControlPlaneFormula$'
```

Numeric encodings can vary by a few bytes across fresh runs. This local fixture
validates the Net transport formula. Mesh/Let production payload calibration,
actual configured timers and physical-link observations are measured during
their host switch and V2-RANGE-4; no VM acceptance is claimed here.
