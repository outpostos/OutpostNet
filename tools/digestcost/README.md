# Anti-entropy cost measurement (V2-NET-20)

This optional lab command runs four real `state.MemoryStore` replicas, Net gossip
engines and token-authenticated JSON/HTTP handlers over loopback. It does not
change or configure a product. The four identities are labels; it does not SSH
to the test VMs. Use an otherwise idle Linux host for CPU comparisons.

```sh
go test -race -count=1 ./tools/digestcost
go build -ldflags "-X main.buildRevision=$(git rev-parse HEAD)" -o digestcost ./tools/digestcost
GOMAXPROCS=4 ./digestcost -keys 200000 -push 2s -pull 15s -duration 65s > pull15.json
GOMAXPROCS=4 ./digestcost -keys 200000 -push 2s -pull 5s -duration 65s > pull5.json
python3 tools/digestcost/summarize.py pull15.json pull5.json > summary.json
```

For a quick plumbing check, use `-keys 200 -pull 500ms -push 200ms -duration
1200ms`. The summary validator deliberately rejects that small run as acceptance
evidence. `syscall.Getrusage` makes the measurement command Unix-only, matching
this repository's supported Linux/macOS platforms.

The key count includes nine control keys (four links, four leases, one election).
Every replica starts with the same 200,000 versions: stable keys are distributed
among four original writers, each with a Mesh-length published key and a small
opaque value. Initial population and push catch-up are excluded. The merge policy
is Net's HLC LWW policy, with no extra policy digest metadata, tombstones or GC.
It measures 200,000 **Net keys**, not 200,000 Mesh entities plus their auxiliary
keys. All engines know three peers; one node round visits all three in sequence,
matching `GossipEngine.AntiEntropyOnce` at the pinned baseline. Inbound handlers
have a separate engine over the same store, as allowed by the library API.

Background traffic is a controlled workload, not the Let scheduler or Mesh
gateway: four link records every 5s, four leases every 10s, and one election term
refresh every 10s. Values use the relevant field shapes from baseline Let; the
lease is a small no-expiry entity-shaped fixture without a gateway envelope.
All of them are real `Put` writes replicated by real `SyncOnce` rounds every 2s,
including forwarding, deduplication and actual request/response encoding.
Holding push at 2s isolates the change from pull15 to pull5. No business writes,
service churn, partitions or startup transfers occur in the measured window.

Two serial probes per node separate costs: `bytes` enables a counting
RoundTripper; `cpu` bypasses it entirely. CPU is process user+system time and
includes the requesting engine **and all three responding HTTP handlers**, not
just the requesting node. A collection is forced before each probe, outside its
clock. The timed phase runs the four node pull loops concurrently with independent
push loops and background writes. Its CPU/wall costs include byte-accounting
allocation/JSON parsing, so only the serial `cpu` probes are used as uninstrumented
round CPU measurements. Timers are external drivers of the public non-reentrant
round APIs, not a replacement replication algorithm. The phase signals stop at 65s and joins its loops, including in-flight rounds
and queued ticks selected before the stop signal; measured elapsed time includes
that drain. Every
error aborts the command and no successful JSON report is emitted.

Bytes are actual HTTP **bodies**, counted once at the client: requests plus
responses. Each byte belongs to exactly one class: digest exchange (complete pull
request plus response), pushed link/lease/election encoded entry, or push envelope
(including responses and array delimiters). `digest_json_bytes` additionally
measures just the encoded `digest` object, including braces, separately from the
whole exchange. Push is a transport total; link/lease/election are its payload
breakdown, so they must not be added to push a second time. No secrets or request
bodies are emitted. Headers, TCP/IP/TLS, NTS, QUIC keepalives, Let heartbeat RPCs,
delivery and domain-specific key/policy overhead are outside this lab denominator.

See the [measurement report](../../docs/digest-cost-v2-net20.md) for the recorded
baseline, raw evidence, decision and limits. Merkle implementation and its GC
safety proof are separate work after the batch primitive.


V2-NET-21 keeps the same four-replica workload and complete exchange accounting.
Use `-probe-differences 9` to rewrite the nine control keys before each serial
byte/CPU probe, leaving at most nine divergent keys in 200,000. The default zero
preserves the NET-20 probe workload. `probe_differences` records this setting;
`digest_hash_json_bytes` counts the encoded hash field separately from leaf
`digest_json_bytes`. Both are subsets of the complete digest exchange total.
The summary validator accepts legacy 3.0 evidence and current 4.0 hashes.

```sh
GOMAXPROCS=4 ./digestcost -keys 200000 -push 2s -pull 15s -duration 65s -probe-differences 9 > pull15.json
GOMAXPROCS=4 ./digestcost -keys 200000 -push 2s -pull 5s -duration 65s -probe-differences 9 > pull5.json
python3 tools/digestcost/summarize.py pull15.json pull5.json > summary.json
```

The [NET-21 report](../../docs/digest-cost-v2-net21.md) compares full exchange
bytes to the retained NET-20 baseline and records serial and periodic round
latencies. This remains a one-process body-traffic lab; no VM changes or
full-product traffic/SLO claim follows from it.

NET-PERF-1 adds optional `-fixture-time 2026-12-04T00:00:00Z` for exact serial
byte comparisons between implementations. It fixes only the lab stores' physical
clock and the link/election fixture timestamps; normal runs still use real time.
HLC logical components, real merges/engines, encoding and body accounting remain
active. Build this same measurement source against both revisions. Compare the
four `bytes` probe rounds; periodic totals depend on goroutine scheduling and
are not expected to match exactly. Use a positive measured phase long enough to
include traffic (for example `-duration 6s -pull 3s`) so traffic-share arithmetic
has a nonzero denominator. The fixed-clock fixture is for byte equality, not a
substitute for the real-time continuous-write CPU/convergence harness.
