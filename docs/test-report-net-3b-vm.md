# NET-3B-VM: P2 progress fix and scale diagnosis

[OutpostNet#107](https://github.com/outpostos/OutpostNet/issues/107) remains
**unqualified**. This change fixes a reproduced P2 progress defect. The original
scale regression cannot be attributed to a part of #106 from the current
fixture; the [scope stop and evidence](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7502379606)
are recorded on the issue. No timing, share, memory, quota or referee limit was
changed. Architecture basis: v0.2 D6/D7, ADR-0010 D5/D8, ADR-0011 A1.

## P2 reproduction and implementation

When several exchanges target the same peer, rotating peers within a class
divides that peer's service among those exchanges. Other peers complete pages
while all large pages on the busy peer can expire partially sent. The previous
local fixture offered competing P2 exchanges only to other peers. Adding two
to the priority destination reproduces both 30-second page failures through
four real agents, Unix sockets, inner mutual TLS, QUIC and remote replies.

The scheduler now selects the oldest ready chunk within the selected class
across eligible peers. Each admitted chunk retains its place when several
exchanges target one peer. Per-peer/class queues, locked admission caps,
physical-write isolation, class selection, P0 admission, chunk sizes,
D8 metering and remote acknowledgement semantics retain their existing rules.
There is no new protocol, configuration or host dependency.

The regression keeps 524,288 B/s, 4 KiB chunks, two continuously backlogged
768 KiB producers per P1/P2 class, the original 45-second window and 30-second
exchange deadline, P0 <=500 ms, small P1 <=1 s, remote P3 receipt and native
backlogged P1 share >=30% with one 4 KiB allowance. Before the fix, completions
are `[2,2,0,0]`. After the fix under race they are `[2,2,2,2]`, P0 max 202.896 ms,
small P1 max 631.508 ms, and P1 share 30.15%.

```sh
TMPDIR=/tmp go test -race -count=1 -v ./internal/agent \
  -run '^TestPeerBackloggedPagesWithSamePeerExchanges$'
```

[Red](artifacts/net-3b-vm/regression-red.txt) and
[green](artifacts/net-3b-vm/regression-green.txt) logs retain the actual results.
A discarded prototype that serialized P2 frame bodies still timed out; it is
excluded from the implementation.

The initial Linux agent matrix exposed a second defect: P2 completes, but P1
measures 6,493,346 / 21,660,828 bytes, missing the 30% gate even with the original
one-chunk allowance. P3 bytes sent while provided P1 prepares its connection
enter the native denominator, but previously earned no credit without ready
P2. A controlled real-client test holds P1 dialing, sends 256 KiB P3, then
introduces P2 and releases P1. It fails at 77,828 / 524,292 bytes; the credit
correction passes at 159,748 / 524,292 (30.47%). All classes now earn credit
during known P1 demand. Idle P1 borrowing retains a zero debt floor when P2
is absent, and the existing cap still bounds credit during physical stalls.
The native counters and one-chunk tolerance are unchanged.

```sh
go test -race -count=1 -v ./pkg/peer \
  -run '^TestEgressP1ShareAfterP3DuringConnectionPreparation$'
```

[Credit red](artifacts/net-3b-vm/p3-credit-red.txt) and
[credit green](artifacts/net-3b-vm/p3-credit-green.txt) retain this reproduction
and the idle-lending, failed-setup and native-meter checks.
The [final repeated four-agent regression](artifacts/net-3b-vm/regression-final-credit.txt)
passes twice under race after both fixes: all producers complete two exchanges,
worst P0 is 379.120 ms, worst small P1 is 712.367 ms, and native P1 share is
30.12% / 30.11%.

## VM evidence and scale attribution

Only outpost-node1 through outpost-node4 were used. Physical outpost-node2 has
product ID `node0`. Mesh and Let use code-equivalent accepted pins `e6dd0e7`
and `07d15f6`, embedding Net `9216095`; agent variants isolate transport code.
The scale comparison uses Linux Go 1.26.2, matching the prior Range build.

| Diagnostic run | Result |
| --- | --- |
| 9216095, baseline stores, scale only | All 200k content hashes match in 276.114s <=600s after publication; sealed native replay passes. |
| 9216095, traced, seeded stores | Stops at 149,300: node0, `node1/182718`, 01:17:07.456Z, steady `batch_visibility_timeout`. |
| Only shared cursor restored | Stops at 120,500: node0, `node1/146816`, 01:28:57.993Z, same 2s failure. |
| Exact pre-#106 e037769 agent | Stops at 127,500: node0, `node1/153204`, 01:45:20.656Z, same 2s failure. |

Times above are UTC on 2026-12-08. The seeded trials first publish the original
7,500-record / 215 MB payload mix and verify four matching hashes. **They are
diagnostic preparation, not a rerun or qualification of the original 601-second
partition trial.** Making and resetting an inactive seed restarts Mesh. Recovery
memory can therefore contribute; this is not the exact original Range
predecessor sequence. A fixture red at both endpoints cannot isolate a #106
culprit or overturn the earlier Range e037769 pass.

The 9216095 failure window has agent queue maxima of 1–4 ms and large-frame
write maxima of 43–111 ms. Local host callbacks take up to 3.956s on node0 and
23.836s on node4. The latter is `/state/v1/push`, 785,425 request bytes. This
separates the observed delay from multi-second egress queueing.

Receiver profiles show GC work near the configured 2 GiB Mesh memory limit.
At 120,400 records in the shared-cursor trial, node1 HeapAlloc/HeapInuse are
1,918.9/1,957.5 MiB, with NextGC 1,918.5 MiB. One heap sample attributes about
225 MiB (236 MB decimal) of live entry copies to Mesh
[`hydrateEntityBatches` calling `ReplicationChangesSince(ctx, 0, 0)`](https://github.com/outpostos/OutpostMesh/blob/e6dd0e7/gateway/entities_store.go#L363),
alongside recovery allocations and projections. This suggests receiver memory
pressure; it does not prove that this allocation alone caused the original
regression. Mesh, hydration APIs, memory limits and native rules are unchanged.
Further scale attribution needs architect follow-up on the original conditions.

The initial traced 9216095 priority trial independently reproduces zero P2
completions at 30s while native backlogged share passes. P0 max is 55.588 ms,
small P1 max 554.122 ms, with 317 durable ACKs, 233,152 received tunnel bytes,
and zero replica arrivals. It shows up to eight queued P2 chunks for node3,
with 255 ms maximum grant wait. The earlier 1.15s P1 maximum did not recur.
The shared-cursor rollback also fails P2 completion. Old-credit attempts with
failed bulk opening, stale callback sockets, startup-incomplete capture and
operator overlap are retained separately and do not qualify a variant.

Repeated partial store resets also produced stale directory registrations and
native Let double-active warm-up failures. Those captures stop before offered
load and are excluded from candidate results. A fresh whole-group rollout after an audited 600/600 baseline also stops
before offered load on the same native violation (02:03:40.649Z on node4,
then 02:03:41.550Z on node0). Candidate VM qualification is **blocked**, not
passed. The native check is never filtered or relaxed. No Let implementation
or runtime workload is changed to manufacture qualification.
That last VM rollout predates the subsequent local P3 credit correction; the
final source has no VM offered-load pass. No further VM experiments follow the
final baseline restoration.

## Validation and restoration

| Ticket requirement | Status |
| --- | --- |
| Isolate a #106 scale culprit | Blocked: diagnostic fixture fails on both endpoints; original conditions need follow-up. |
| Per-peer/class tracing and wait attribution | Partial: traces and receiver profiles captured; original manifest/P1-outlier attribution unresolved. |
| Net fix with a VM-factor regression and unchanged budgets | Partial: two local regressions fixed; scale and candidate VM qualification remain open. |
| Restore original 4.0, 600/600 each | Passed on all four nodes; final audits linked below. |

Local build and vet pass. The full Mac HTTP race matrix passes. The full Mac
agent matrix reports a QUIC startup timeout in `TestCrossRegionEndToEnd`; the
isolated race recheck passes. This is retained as a failed matrix, not a full
pass. [HTTP](artifacts/net-3b-vm/mac-http-race.txt),
[agent failure](artifacts/net-3b-vm/mac-agent-initial-failure.txt),
[isolated recheck](artifacts/net-3b-vm/mac-cross-region-recheck.txt).

All final local Linux gates pass on Go 1.26.2: formatting (source hashes unchanged),
`go build ./...`, vet, real chrony/NTS integration, both full HTTP/agent
`go test -race -count=1 ./...` matrices, and the agent build. See
[gate results](artifacts/net-3b-vm/run/validation/linux-results.json) and the
[earlier failed agent matrix](artifacts/net-3b-vm/run/validation-before-p3-credit-fix/linux-agent-race.txt).
The final validated source/binary hashes are retained alongside the logs.

**Historical hosted failure (before NET-3B-LAT).** The first hosted
[agent matrix](https://github.com/outpostos/OutpostNet/actions/runs/47973011443/job/147163512208)
fails the new same-peer regression: P0 reaches 681.676 ms >500 ms and small P1
reaches 1.023885s >1s, while all four producers complete two exchanges and native
P1 share passes at 30.36%. The hosted HTTP matrix and Workers build pass.
The [failed log](artifacts/net-3b-vm/hosted-agent-attempt1.txt) is retained with
its original hash. Passing local runs do not resolve this latency failure.
Under the issue's stop rule, implementation stops with these bounds unresolved;
no limit, native check or offered load is relaxed, and no additional VM
experiment follows restoration. Later checks do not erase this failed run. The subsequent 2026-12-08 architect
ruling, per-request measurements, trace attribution and isolated hosted
qualification protocol are recorded in [NET-3B-LAT](test-report-net-3b-lat.md).

After the last VM attempt, the original protocol-4.0 baseline is restored with
fresh [600/600 on each node](artifacts/net-3b-vm/run/restoration/restored-probes.json).
The [restoration audit](artifacts/net-3b-vm/run/restoration-audit.json) verifies
original binary/configuration/certificate hashes, six active services, NTS,
2s push / 5s pull and absence of ticket rules/helpers. The Range-agent hashes
match, default qdisc is restored and disposable fixture/seed stores are removed.
The separate extra-binary audit finds none. Product node0 maps to physical
outpost-node2; all four original nodes are included.

Raw successful, failed and incomplete evidence, receiver profiles and diagnostic
operator sources are retained in a SHA-256-verified HDD archive. All native
manifest members were checked before packaging. The
[archive index and retrieval notes](artifacts/net-3b-vm/README.md) preserve access
to the raw evidence; only small sanitized text is tracked. Disposable source
trees, binaries and private backups are deleted after restoration and archive
verification; no product store or private backup is archived.

The complete six-criterion Range acceptance, original small-P1 outlier and
scale regression remain unqualified. No Mesh/Let dependency bump, architecture
change, merge or baseline promotion is part of this PR.
