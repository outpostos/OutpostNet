# Interval-hash anti-entropy (V2-NET-21)

Issue [#88](https://github.com/outpostos/OutpostNet/issues/88), epic
[OutpostOS#47](https://github.com/outpostos/OutpostOS/issues/47),
[ADR-0011 D6](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0011-batch-atomic-replication.md).

The interval exchange covers the complete received keyspace every peer round,
then descends only differing ranges. Equal ranges require a SHA-256 certificate;
leaves use the existing complete-record, byte-paged digest/410 path. Hashes include
tombstones, hidden batch members and internal manifest tombstones. They neither
adopt horizons nor change ADR-0011 D1/D2 publication rules.

Wire fields `range_hash` and `range_equal` are folded into **protocol 4.0** because
NET-19's 4.0 has not shipped to VMs. There is no additional version bump. Missing
or malformed equality replies fail explicitly; mixing earlier 4.0 implementations
is unsupported. Upgrade all embedding consumers together in the downstream
rollout. This ticket makes **no VM changes**.

The [rewritten GC argument](state-tombstone-gc.md#requester-horizon-check-ticket-03d)
and [NET-19 batch composition](batch-safety-net19.md#v2-net-21-composition-with-interval-hash-digests)
are submitted together for architect review. Approval is required before merge;
this document does not approve the argument or rollout.

## Criterion 1: reproducible measurement

The existing `tools/digestcost` runs four real stores/engines and authenticated
HTTP handlers in one process. Each node has 200,000 Net keys and visits three
peers per round. Source implementation/measurement binary: `d69373c`, protocol
4.0. The only later Go change adds cache/refusal tests. Host: macOS/arm64,
Go 1.26.1, `GOMAXPROCS=4`. These final runs followed compilation,
race/fuzz work and used separate byte and uninstrumented CPU probes.

`-probe-differences 9` rewrites all nine link/lease/election fixture keys before
**each** serial probe. At most nine keys differ among 200,000; no precomputed
hashes or mocked responders are substituted. Four link writes every 5s, four
leases and one election update every 10s continue during the 65-second periodic
phase, with real push/forwarding at 2s. Initial population and push catch-up are
excluded; the first byte probe includes cold metadata/hash construction.

Compare complete request+response body bytes, including all hash/leaf probes,
envelopes and diff payloads, to the retained NET-20 full-digest baseline (~136 MB
per node round). NET-20's serial probes had zero differences, so the new serial
workload is stricter. Exact byte reduction is independent of host speed; baseline
Linux and current Mac CPU/wall numbers are not a hardware comparison.

| Pull interval | Mean exchange B/node round | Reduction vs NET-20 | Max CPU-probe wall | Max periodic wall | Max all rounds, including cold |
| --- | ---: | ---: | ---: | ---: | ---: |
| 15s | 83,564.75 | 1,631.9× | 0.696s | 1.418s | 2.037s |
| 5s | 83,566.75 | 1,632.6× | 0.785s | 1.390s | 2.325s |

Every measured round, including cold byte probes and four simultaneous periodic
node loops, finishes below 2.33s, within the 5s requirement. Full exchange traffic
drops more than **1,631×**, exceeding the required 100×. The comparison script
asserts at least 100× and **all** rounds below 5s, rather than selecting a fast
probe. [Raw pull15](artifacts/v2-net21/pull15.json),
[raw pull5](artifacts/v2-net21/pull5.json),
[validated summary](artifacts/v2-net21/summary.json),
[criterion assertions](artifacts/v2-net21/comparison.json),
[source/evidence hashes](artifacts/v2-net21/manifest.json).

```sh
go build -ldflags '-X main.buildRevision=d69373c' -o digestcost ./tools/digestcost
GOMAXPROCS=4 ./digestcost -keys 200000 -push 2s -pull 15s -duration 65s -probe-differences 9 > pull15.json
GOMAXPROCS=4 ./digestcost -keys 200000 -push 2s -pull 5s -duration 65s -probe-differences 9 > pull5.json
python3 tools/digestcost/summarize.py pull15.json pull5.json > summary.json
python3 tools/digestcost/compare_net21.py docs/artifacts/v2-net20/pull15.json docs/artifacts/v2-net20/pull5.json pull15.json pull5.json > comparison.json
```

The accounting keeps the legacy `digest_json_bytes` (leaf maps) and adds
`digest_hash_json_bytes` (encoded hash fields); both are subsets of complete
`digest_exchange_bytes`. `TestAccountIntervalHashProbe` verifies accounting for
an equality probe. The raw `decision`/summary `merkle_trigger` fields retain the
old NET-20 traffic-share trigger; they are not a new implementation decision.
The digest share can remain above 30% when the other control traffic is tiny.

## Criteria 2–3 and safety review

`TestIntervalHashConvergenceProperties` explores 48 generated histories across
memory and durable stores. Histories include divergence on existing and missing
keys, deletes, legitimate GC horizons with configured acknowledgement gates,
partial/duplicate batch receipts, missing manifests, per-key supersession,
collection and compaction. Final published content hashes and complete received
metadata must agree. `FuzzIntervalHashConvergence` extends those histories.
This is a convergence property under the existing admitted-write/GC contracts,
not an assertion that invalid standalone GC can replace a replicated peer gate.

Focused tests cover equal-range traffic, immediate cache invalidation after
writes/deletes, hidden members and manifest recovery, stale-value 410 even with
a higher requester horizon, failed descent restarting at the root, invalid
bounds/envelopes, future-horizon refusal, and equality confirming a previously
clock-refused receipt. Existing NET-19 suites retain joint publication, snapshot
splits, final-horizon completion, manifest GC, D5 archives and restart evidence.
The full replication/GC/resync/clock/paging suites run under race.

[Gate results and reproduction](artifacts/v2-net21/gates.md) include the initial
red result, full local validation and environment-related retries. Architect
review must assess both the rewritten GC argument and batch composition before
merge. The PR remains unmerged.

## Bounds

This is a four-replica loopback lab on one Mac, measuring HTTP bodies once per
exchange; it excludes headers/TLS, radios, heartbeat RPCs, NTS and complete
Mesh/Let producer overhead. It measures 200k Net keys, with no batch metadata in
the cost fixture; batch/manifests are covered by correctness tests. It certifies
neither VM timing nor full-product control percentages. VM confirmation belongs
to V2-RANGE-7.

[NET-PERF-1](state-replication-performance-net-perf-1.md) replaces revision-wide
cache rebuilding with immutable received-entry tree views. Responders visit only
the requested range; requesters still materialize O(key count) metadata once per
peer round, and root hashing reads all commitments. Derived memory remains O(key
metadata), with lazy policy/leaf hash reuse for unchanged entries. Many differences can descend
to the whole keyspace; high RTT multiplies sequential probe cost. No 100× promise
is made for a fully divergent keyspace or a request budget below 2 KiB, which
uses full-record paging. No new storage format, product dependency, VM rollout,
Mesh/Let pin or architecture decision is introduced.
