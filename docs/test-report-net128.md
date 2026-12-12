> Historical old-base record. Combined NET-130R qualification is recorded in
> [the combined report](test-report-net130r.md).

# NET-128: replication service progress under page load

**Blocked on local gates and complete hosted qualification.** Product source is
`9ce9b20` (the scheduler/tracing product code is unchanged from `43bb358`; the
follow-up adds the sustained fixture's native resident-readiness barrier). VM confirmation remains the next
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
while the page destination consumes 663,629 P2 bytes. The original focused
[red](artifacts/net128/fairness-red.txt) and [green](artifacts/net128/fairness-green.txt)
retain zero P2 bytes on two destinations versus all three fresh replicas in
192.347 ms after the fix. These are local reproductions of the selection
mechanism, not a replay of the full VM workload.

`TestPeerReplicationSustainedMixedLoadWindow` additionally publishes 4 KiB
entries at 10 Hz for 30 seconds under the same four page producers, native
byte accounting on all endpoints, and independently running push/anti-entropy.
The initial local run records 294/295/296 fresh entries at node0/node3/node4.
The corrected fixture also passes locally after waiting for native resident
readiness before any workload call. Its retained [log](artifacts/net128/readiness-fixed-green.txt.gz)
includes every per-flow/per-second grant/write/receive row. Late publications may still be in flight at the boundary; no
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
| Deterministic regression; fair P2 replication service and in-window delivery | Implemented: focused red/green, remote Store ACK cursors, 30-second native-byte/arrival evidence, and NET-112 bounded-page regression. |
| Hosted 20-job batch, share stress and first P0 | **Incomplete.** Initial batches on `43bb358` were cancelled after the fixture correction; no qualification pass is claimed. Original outcomes are retained below. |

No VM/e5box access, consumer dependency changes, architecture decisions,
remote reconfiguration, merge or baseline promotion is included.

## Final local gate blocker

After fixing the fixture, source `9ce9b20` was frozen. With **Go 1.25.0**,
`GOMAXPROCS=2`, `GOFLAGS=-p=2` and `TMPDIR=/tmp`, all-package build, vet and the
agent build pass. Python tooling passes **21 tests**. The corrected focused and
30-second mixed-load regressions pass under local Go 1.26.1; Go 1.25.0 hosted
ordinary CI remains the separate full gate. Linux amd64 cross-build also passes.

The final **serial** Mac HTTP race attempt on the frozen source fails before
its relevant workloads:

- `TestPeerBackloggedPagesAtRangeCapacity`: QUIC startup timeout dialing peer b
  (`agent exited before ready`, 5.12 seconds).
- `TestPeerRelayAgentKillPreservesStoreCursorAndDurableDelivery`: agent not ready
  within the existing ten-second fixture startup bound.
- `TestNodeBoundImportUnchangedWithLogical`: Service `host not ready` at its
  existing startup bound.

The tunnel startup and these fixtures are unchanged from base `343a0a4`.
The complete [final HTTP attempt](artifacts/net128/final-http.jsonl.gz) and
[load record](artifacts/net128/final-http-timing.json.gz) are retained. Following
the stop-on-blocker instruction, the remaining HTTP process was terminated
after the failures were captured; its command exit is **-15** and timing is
**INVALID**. It is an incomplete failed attempt, not a complete suite pass.
The final serial agent full suite was not started. No unrelated tunnel,
Service, deadline, readiness-budget or lifecycle change was added.

Earlier preparation attempts are also retained: both complete Go 1.26.1
HTTP/agent runs have invalid timing. HTTP contains the corrected missing
membership barrier, an unchanged `TestListenAndDial` QUIC timeout, and a load-tool
build failure caused by adding an import after the broad run had begun; that
mixed-source run cannot validate the frozen head. Agent fails the existing
5 ms dispatch p99 gate. A separate final peer-suite attempt records p99
**10.837954 ms**, also retained. No failure is waived as a pass. The load-tool
focused suite and a local two-second run pass afterward; in-window cumulative
stream receipt is **344,064 bytes**, and native P1 share passes its unchanged
one-chunk allowance. See [all evidence](artifacts/net128/README.md).

## Superseded hosted batches (source `43bb358`)

All active jobs were `ubuntu-latest` in runner group **GitHub Actions**. Runner
variables were verified absent; no ARC, e5box or VM was used. Distinct temporary
qualification refs prevent workflow concurrency from cancelling sibling batches.
They still point to the original source, preserving provenance.

| Batch | Original result retained |
| --- | --- |
| [20-job 48946475187](https://github.com/outpostos/OutpostNet/actions/runs/48946475187) | Cancelled after the fixture correction. The first HTTP artifact retains **1,392 passing test/subtest records** and no recorded test failure before cancellation. All twenty jobs are cancelled; **0/20 qualified**. |
| [Share 48946482553](https://github.com/outpostos/OutpostNet/actions/runs/48946482553) | Cancelled. Normal mode retains **1,436 passing stress executions**, no recorded failure, and an incomplete final attempt. Contended mode never started. **Not a 2,000 × two-mode qualification.** |
| [First P0 48946490870](https://github.com/outpostos/OutpostNet/actions/runs/48946490870) | Two full shards plus a partial third retain **231 attempts per source**. Candidate: **0 failures/overruns**, max **51.141878 ms**. Legacy control: **48 failures/overruns**, max **726.724296 ms**. Both failed legacy shards and every original outcome remain retained. The batch is incomplete, **not 2,000 attempts**. |

No failed job was retried or sample excluded. The superseded batches were
cancelled explicitly; they do not qualify the corrected fixture/head. Ordinary
PR CI runs against the corrected source separately; its final live status is
recorded in the PR description/checks. The required complete hosted qualification
must be run after the local startup blocker is resolved.

Replay the controlled old-selector failure (with the corrected readiness barrier):

```sh
python3 docs/artifacts/net128/reproduce-red.py
```

The script exports pinned source into a disposable temporary directory, changes
only the selector back, and requires the actual in-window replication failure.
No local source tree, remote configuration or VM is changed.
