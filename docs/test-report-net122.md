# NET-122: binary peer HTTP bodies

Base: `7a16198d1ca6508867934a5f9f30ba6136ef93e3` (includes NET-119F).
Scope: [OutpostNet#122](https://github.com/outpostos/OutpostNet/issues/122),
[ADR-0010](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md),
[Phase 3b epic](https://github.com/outpostos/OutpostOS/issues/57).
Development and local tests run on the Mac. No e5box, VMs, consumer dependency
pins, scheduler policy changes or merges are part of this change.

## Red before green

Before implementation, the independently constructed `ONH1` request in
`TestBinaryHTTPHandlerPreservesPayloadAndAuthentication` failed on the base:

```text
--- FAIL: TestBinaryHTTPHandlerPreservesPayloadAndAuthentication
    http_binary_test.go:40: invalid character 'O' looking for beginning of value
```

The implementation removes the HTTP bridge's request and response base64 layer.
A versioned header carries metadata/body lengths and raw body bytes. The state
and delivery domain JSON codecs, identity validation and acknowledgements still
run in their original handlers. `MaxFrameBytes`, outer frame admission and
scheduler byte counters keep their existing bounds and byte boundary.

`TestHTTPBinaryWholeGroupRollingUpgrade` exercises four-member mixed versions,
old JSON decoders, complete upgrade, downgrade failure without replay, a new
unknown/offline member and host restart. Concurrent advertisements run under
the race detector. Idle-member discovery uses legacy JSON in a bounded P2
sweep; no capability query enters a domain handler. Missing/old/failed members
prevent binary writes to every member of that service group.

The real state batch-visibility test now verifies its first push is JSON and its
second push is binary, preserving partial-batch invisibility. The serial durable
Inbox/Outbox handoff test similarly sends a second envelope in binary after the
first exchange and validates handoff receipts and forged-source rejection.

## Endpoint bytes

Reproduce with `go test -race -count=1 -v ./pkg/peer -run '^TestHTTPBinaryWireRatios$'`.
Count the complete serialized endpoint application frame: eight-byte outer
prefix, outer JSON metadata, inner header and body. Payload here means the
state/delivery HTTP body supplied to the peer bridge, or an opaque object block;
it does not mean a business value nested inside domain JSON. TLS, yamux, QUIC,
relay records, retransmissions and physical link headers are outside this
endpoint counter boundary and require their existing allowance.

| Payload | Payload bytes | Before frame bytes / ratio | Binary frame bytes / ratio |
| --- | ---: | ---: | ---: |
| State page | 786,432 | 1,048,677 / 1.333462 | 786,547 / 1.000146 |
| Delivery body | 65,536 | 87,496 / 1.335083 | 65,662 / 1.001923 |
| Object block | 1,048,576 | 1,048,644 / 1.000065 | 1,048,644 / 1.000065 |

The state/delivery rows size request frames. The binary response regression
separately verifies an unchanged raw response body and bounded overhead.
The sizing comparison omits capability advertisements in both variants to
isolate framing; live messages add the small `binary_version` field. Objects
already used raw `PeerTransport.Message`; no object semantics were added to Net.
Both encodings preserve arbitrary byte payloads. A separate scheduled-writer
regression asserts the native byte counter equals the complete encoded bytes
accepted by the writer, including headers, for JSON and binary.

## D7 formula

The unchanged ±20% formula check initially failed after binary activation:
K=10/I=1 predicted 760.50 versus measured 600.85 B/s; K=20/I=1 predicted
1,143.00 versus measured 887.05 B/s. Those original failures motivated new
binary-body coefficients, not a tolerance or workload change.

The frozen binary sizing coefficients are now `200 + 28.75*N` B/s for complete
leaf exchanges (`N<=32`), or 220 B/s for equal-root exchanges. The observed
leaf-body slope falls by approximately one quarter, while fixed header costs
remain. The general formula also includes actual capability-discovery bytes
during upgrades; discovery stops querying members once they advertise support.
The JSON sizing formula remains documented for mixed groups.

Local focused measurements after recalibration:

| K / I | Prediction B/s | Measured B/s |
| --- | ---: | ---: |
| 0 / 1 | 315.00 | 315.35 |
| 10 / 1 | 602.50 | 600.65 |
| 20 / 1 | 890.00 | 888.85 |
| 1,000 / 50 | 220.00 | 219.70 |
| 10,000 / 500 | 220.00 | 220.00 |

These are functional byte measurements. The Mac focused run exited zero but
its recorded host load invalidates timing qualification. No latency performance
claim is derived from that run.

## Validation status

Local results (single complete run per selector):

| Check | Result |
| --- | --- |
| Complete HTTP race suite | 26 test packages pass, zero failures, Go exit 0; 820.05 s |
| Complete agent race suite | 26 test packages pass, zero failures, Go exit 0; 865.18 s |
| Final build/vet, Mac agent build, Linux amd64 cross-build | Pass |
| Final codec, discovery, frame bounds, native byte counter and ratio regressions | Pass with race detector |
| Formatting and 19 Python classifier/capacity checks | Pass |
| Real Linux chrony/NTS integration | Requires Linux CI; not run on the Mac |

All local source validation is complete. HTTP timing is **INVALID** (load
2.60–5.27 on four CPUs); agent timing is **INVALID** (2.26–4.45). Their original
functional exits remain zero. These runs cannot qualify performance. Full
sanitized events, load records and hashes are retained in
[local evidence](artifacts/net122/README.md).

At publication, the separate [ARC workflow PR #125](https://github.com/outpostos/OutpostNet/pull/125)
is still open. Its original [ARC run](https://github.com/outpostos/OutpostNet/actions/runs/48844915394)
has both jobs queued since 18:13 UTC; no Linux runner result is available.
Main remains `7a16198`, so there is no merged workflow change to rebase yet.
The repository qualification selector is already `"self-hosted"`. The ordinary
main workflow still uses its earlier hosted selector pending #125. No workflow
or runner infrastructure changes are folded into NET-122.
The requested qualification sequence is one 20-job HTTP/agent batch, then
2,000 normal and 2,000 contended share attempts, then the first-P0 recovery batch.
Every original result is retained; failed or queued jobs are not passes. Budgets
remain P0 ≤500 ms, small P1 ≤1 s, eligible P1 share ≥30% with the existing
one-chunk allowance, and local dispatch p99 ≤5 ms.

The mixed-version guarantee covers the inner HTTP bridge on the already deployed
resident/outer-frame transport. Earlier versions predating that transport still
require its existing coordinated upgrade. A rollback to an old HTTP reader can
cause one visible binary exchange failure before capability invalidation;
normal durable caller retry owns recovery, with no codec-level replay.
