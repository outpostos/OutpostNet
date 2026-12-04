# Continuous-write replication performance (NET-PERF-1)

Issue [Net#95](https://github.com/outpostos/OutpostNet/issues/95), epic
[OutpostOS#47](https://github.com/outpostos/OutpostOS/issues/47).
Scope follows the [architect ruling](https://github.com/outpostos/OutpostNet/issues/95#issuecomment-7423029168).
The original full-product failure and sealed evidence remain in
[Range PR #102](https://github.com/outpostos/OutpostRange/pull/102).

## Diagnosis

A one-key HTTP hash probe following an unrelated commit at 10k keys allocated
2,500,808 bytes on `bf872ad`. Revalidating 100 wire member references against an
already-known 1,000-member manifest allocated 23,991,056 bytes. Both regressions
fail before the fix and pass afterwards with a generous 256 KiB ceiling.
These are allocation bounds, independent of a timing threshold.

The first exploratory four-process 200k run converged in 74.56s after publication
but incurred six push transport errors. Validation consumed 55–78% cumulative
CPU across sampled nodes. This Mac does not reproduce the VM's 600s failure;
it does reproduce push starvation/timeouts. That exploratory run used public
manual round drivers and overlapped initial gate work, so it is excluded from
the comparative timing result. Final runs use `GossipEngine.Run`, with no test
or build workload running alongside them.

The two confirmed costs are independent. Revision-keyed interval snapshots copy
all received entries and metadata arrays after every commit, even for a narrow
probe. `validateIncoming` scans the whole received map for each incoming manifest
and repeatedly hashes/validates the entire known manifest for each member,
including duplicate forwards back to the writer. Batch completion itself was
not the dominant local cost; its approved algorithm is unchanged.

## Change and safety

Built-in stores now maintain a copy-on-write ordered index alongside received
state. Taking an immutable view is O(1); a responder walks only the requested
range, O(log n + range). Each immutable entry lazily caches its metadata and leaf
hash once outside store locks. Updating/removing one receipt changes O(log n)
index nodes. Requesters still materialize an ordered view once per peer round;
root hashing still reads all commitments. This preserves the exact existing
SHA-256 concatenation, split boundaries and byte format.

Batch receipt keys are indexed by identity and verified manifest members by key.
Manifest validation still checks every referenced received key, including keys
not declared by the manifest. A member's version/identity is checked against its
known manifest in O(1). Page-local manifests are indexed once for membership
checks before atomic page commit. Validation work is proportional to request
entries/manifest members and this batch's receipts, without scanning unrelated
store entries or repeatedly validating all siblings per wire member.

Recovery, replacement, collection, resync and D5 use the shared index update
paths. Derived indexes remain memory-only and supply no completion or GC evidence.
The updated [GC representation argument](state-tombstone-gc.md#requester-horizon-check-ticket-03d)
is submitted for architect review. Received-state coverage, hidden members and
manifest tombstones, horizon/410 rules, refusal confirmation against the exact
immutable view, and ADR-0011 D1/D2 remain unchanged. No protocol, durable format,
consumer pin or deployment change is included.

## Local acceptance method

Run `tools/replicost/run.py` with binaries built from the same harness source
against `00b2550`, `bf872ad`, and this change. Four separate real engine/HTTP/store
processes share this local Intel Mac (four logical CPUs, 16 GiB RAM,
Go 1.26.1); each worker has `GOMAXPROCS=1`. No e5box or VM is used. Fixed settings:
200k entities, 100 per publication, 10ms between calls, push2s/pull3s, 10s client
timeout, 600s after publication for convergence. Per-process rusage measures
user+system CPU, without attributing other replicas' CPU to a node.

Protocol 3.0 has no Net batch API: each publication invokes 100 real ordinary
`Put`s; 4.0 invokes `PutBatch` with its real manifest. Thus the same Net harness
compares the same opaque entity values and publication grouping, while the 3.0
baseline does not reproduce Mesh v2 staging or certify its atomicity. Full
product acceptance remains V2-RANGE-7. All replicas start empty and sync during
publication. Final complete canonical key/value/version/ChangeID traversals
must have count 200k and identical hashes within each run. Convergence time
includes those traversals. Fresh HLCs make hashes differ across runs.

[Harness and reproduction](../tools/replicost/README.md). Retained JSON results,
CPU summaries, source hashes and validation commands are under
`docs/artifacts/net-perf-1/`. Raw CPU profiles remain local because they contain
build paths; sanitized summaries and hashes are retained in Git.

## Results

All four final counts/hashes agree within each run. The 600s budget and baseline
comparison apply **after the last publication**, as in the originating failure.
Total wall time is reported separately, including publication and traversals.

| Revision | Publication | Convergence after publication | Total | Push errors | Per-node CPU seconds |
| --- | ---: | ---: | ---: | ---: | --- |
| Protocol 3.0 `00b2550` | 70.26s | 8.66s | 78.92s | 0 | 56.91 / 42.89 / 43.03 / 43.03 |
| Original 4.0 `bf872ad` | 230.57s | 105.77s | 336.35s | 2 | 288.31 / 288.18 / 290.35 / 292.88 |
| Fixed 4.0 | 77.00s | **8.37s** | 85.37s | **0** | 63.61 / 64.11 / 60.10 / 60.75 |

The fixed convergence meets 600s and is no slower than the 3.0 baseline in this
run. The 0.29s margin is a single-run measurement, not a timing SLO. Total wall
including publication is 6.45s longer than the ordinary-write 3.0 primitive
baseline, which lacks batch metadata/atomic publication; no total-throughput
parity is claimed. See [raw results and assertions](artifacts/net-perf-1/comparison.json).

`validateIncoming` accounts for 50.03 / 71.90 / 81.14 / 81.15% cumulative CPU
before and 2.40 / 2.22 / 2.42 / 2.37% after. `storeCore.intervalSnapshot` has
zero sampled CPU after the fix (it only clones the index); materializing requester
metadata takes about 1% on the nodes where it appears. Range hashing remains
visible at about 2%. The original local streaming profile is dominated by
validation; the allocation regression independently proves the removed narrow-
probe whole-store rebuild. This does not claim to reproduce Range's post-stop
53% snapshot profile. [Full per-node profiles](artifacts/net-perf-1/profile-comparison.json).

The race-enabled allocation regressions measure **992 bytes** for the narrow
probe and **3,200 bytes** for 100 known-manifest member validations after the fix,
versus approximately 2.5 MB and 24 MB before. Immutable snapshot/wire-hash and
replacement/compaction/recovery tests also pass.
[Red](artifacts/net-perf-1/red.txt) / [green](artifacts/net-perf-1/green.txt).

`tools/digestcost` serial byte probes are **exactly unchanged** with nine
control-key differences in 200k keys: **81,540 / 83,747 / 84,667 / 84,667 bytes**
per node round before and after. The mean is 83,655.25 bytes. Both binaries use
the same measurement source with optional `-fixture-time` to freeze physical
fixture clocks and payload timestamps, retaining real stores/HTTP/merge/encoding.
The normal clock runs also retain the same ~83.6 KB result (334,392 versus
334,330 bytes across four probes; 0.019% variation from timestamps/HLC digits).
Only serial byte probes are compared; periodic totals are schedule-dependent.
These short byte runs do not supply the continuous-write CPU/convergence result.
[Exact byte assertion](artifacts/net-perf-1/digest-comparison.json),
[original](artifacts/net-perf-1/digest-fixed-clock-original.json),
[fixed](artifacts/net-perf-1/digest-fixed-clock-fixed.json).

```sh
# Build this tool's same source against bf872ad and the fixed state package.
go build -o digestcost "$DIGEST_HARNESS"
GOMAXPROCS=4 ./digestcost -keys 200000 -push 2s -pull 3s -duration 6s -probe-differences 9 -fixture-time 2026-12-04T00:00:00Z > digest.json
python3 tools/replicost/compare_bytes.py digest-original.json digest-fixed.json
# Separate unfrozen run: omit -fixture-time.
```

## Validation and review boundary

The new tests cover bounded narrow-probe and member-validation allocation,
immutable views with byte-identical legacy commitments, undeclared references,
replacement, compaction/restart and known-manifest identity refusal. The full
race suite covers the unchanged batch D1/D2, resurrection, horizons, clock
refusals, snapshot splits, GC, durable failures and restart cases.

Local gate commands and logs are in [validation](artifacts/net-perf-1/gates.md).
The first attempt used macOS's long temporary directory and failed existing
Unix-socket path limits; it was stopped. A subsequent complete run with short
`TMPDIR` passed state (263.540s) and delivery (259.998s), but failed two unchanged
QUIC dial tests (`TestAuthCorrectToken`, `TestNoTokenNoDeclaration`) at their
existing 5s bounds. A complete serial run then passed state (217.145s) and delivery (181.056s)
but hit two different unchanged QUIC dial timeouts. An isolated tunnel retry
passed in 15.219s. The final **complete** uncached invocation, with GOMAXPROCS
and package concurrency capped at two, exits zero: state 247.385s, delivery
250.376s, tunnel 17.151s. No test bound changed. The byte tool's new clock option is separately built,
vetted and tested under race. Real chrony/NTS requires Linux, so that gate is
reserved for hosted CI under the explicit local-only/no-VM instruction.

## Limits

This lab isolates Net memory-store replication on loopback. It excludes Mesh
publication/visibility overhead, Let, disks/fsync, radios, TLS overhead and
Range's authenticated proxy/capture. It does not qualify Mesh#118 or the stopped
VM scenarios. Index memory remains O(n); old tree paths/entries remain retained
while an in-flight immutable view needs them. Fully divergent ranges may still
walk the complete keyspace. No timeout, convergence or publication bound is
relaxed. The Linux-only real chrony/NTS integration is checked by hosted CI;
local build/vet/race and Linux cross-build run on the Mac.
