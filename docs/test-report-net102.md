# NET-102: per-peer egress queue observations

Current two-transport qualification and the architect's decision are recorded
in the [NET-102c report](test-report-net102c.md). The local and hosted runs
below are the original implementation evidence, including their limitations.

Implements [OutpostNet#102](https://github.com/outpostos/OutpostNet/issues/102)
on merged #108 (`0ba03eea47256e74456d6dd4710d3630597b78e0`), following
[ADR-0010](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md)
and [#107 ruling 4](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7524458269).
The authoritative eligibility definition is ADR-0010 D8; NET-102 adds gauges
without changing that predicate, P1 credit, dispatch, pacing or admission.

## Acceptance evidence

| Criterion | Implementation and automated evidence |
| --- | --- |
| Current queued bytes per peer | `EgressSample.QueuedBytes` copies the existing per-peer admitted queue byte count under the scheduler lock. `TestEgressQueueGaugesAggregateClassesAndIsolatePeers` holds a physical writer blocked, queues P1/P2 chunks totaling 300 bytes, checks every class row before any queued write completes, excludes the granted 32-byte write, rejects another 17 bytes without changing gauges, allows another peer to progress, and checks cancellation cleanup. |
| Peak since previous sample, captured at enqueue | `enqueue` raises `queuedHighWater` inside its existing lock after admission. `Samples` copies all rows before resetting each peer to its current depth. `TestEgressQueueHighWaterRetainsDrainedPeakAndResets` writes 73 then 11 bytes before sampling and requires current=0/peak=73, then peak=0, then a new 7-byte peak; a new scheduler has no inherited samples. The mixed-class test also checks a nonempty queue remains the next window baseline. |
| Observation stream exports both | `Reporter.UpdateEgress` emits `net_egress_queued_bytes` and `net_egress_queued_bytes_high_water` once per peer per call, labelled only `peer_node_id`. `TestEgressQueueGaugesUsePeerObservationEvents` reads the actual MetricSample log and checks two peers, class deduplication and explicit zero values on the next tick. The existing cumulative-counter regression is retained. |
| No extra locks on send path | The production scheduler diff adds map reads/writes within the existing `enqueue`/`Samples` lock sections; no lock acquisition, observer callback, timer or I/O is added to a send. Reporter work remains on the existing sampler path after the scheduler snapshot. |
| Preserve #108 / D8 | No changes to `pick`, `eligibleP1`, P1 wait accounting, byte attribution or budget configuration. Full HTTP/agent race suites exercise the existing share/latency regressions; hosted CI is the timing gate. |

`EgressSample` repeats aggregate peer gauges on its class rows; consumers must
not sum those values across classes. The reporter exports one pair of gauges
per peer with no class label. Queue depth excludes setup, host outboxes and
already granted physical writes. Cancelled bytes disappear when the arbiter
removes their jobs. Every `Samples()` read consumes the peak window, including
diagnostic reads. The next window starts at current depth. Agent restart
resets both gauges. See [operations](egress-scheduling.md#observation).

## Validation

[Red evidence](artifacts/net102/red.txt) retains assertion failures observed
before queue accounting and before reporter mapping. New tests use the public
Scheduler Wrap/Write/Samples interface and the existing observation event log.
The physical writer test uses an in-memory pipe and a read barrier, with no
reserved/released ports or timing assertion.

[Local results](artifacts/net102/local-gates.json) and individual logs in
`docs/artifacts/net102/` retain format, build, vet, classifier, focused race,
Linux agent cross-build and both complete race matrices. Full suites use the
unchanged command `go test -race -count=1 -p 1 ./...` for each
`OUTPOSTNET_TEST_TRANSPORT=http|agent`. The repository's load monitor records
one-minute load every second and the original command exits in
[HTTP](artifacts/net102/http-load.json) and
[agent](artifacts/net102/agent-load.json) reports. Under #107 ruling 2, a suite's
local timing counts only if load remains below nproc throughout. Invalid
timing is not qualification, regardless of the command exit code.

The non-draft PR carries hosted HTTP/agent checks and their final status.
Linux real chrony/NTS integration runs in hosted CI; the local Mac cannot run
that Linux-only gate. No e5box/VM access, deployment, dependency/contract change,
Range criterion-5 runtime qualification or merge is part of NET-102.

## Recorded outcomes

Format, build, vet, classifier tests, focused peer/observation race tests and
the Linux agent cross-build pass. Both complete local race matrices ran once:

| Transport | Original command exit | Timing verdict | Load1 range / nproc | Duration |
| --- | --- | --- | --- | --- |
| HTTP | 1 | invalid | 6.13–194.92 / 4 | 1390.74 s |
| agent | 1 | invalid | 2.30–6.13 / 4 | 809.03 s |

Both complete runs pass `pkg/peer` and `internal/observation`. They are **not**
reported as full local passes. Beyond invalid P0/P1 timing, their logs retain:

- Long macOS temporary-directory Unix socket paths rejected with `bind` or
  `connect: invalid argument` in `TestChronyCLIRendersLiveNetPeerSet`,
  `TestAgentObservationReportsTunnelPeer`,
  `TestObservationListenFailureDoesNotStopAgent` and
  `TestConnectExporterDisconnected`. The first three fail in both matrices;
  the last fails in the agent matrix. All four pass the separately recorded
  [short-temp diagnostics](artifacts/net102/short-tmp-supplement.txt) with no
  source changes. These are filesystem-path failures, not latency samples.
- HTTP's unchanged `TestProcessCrashBoundaries/send` rejects child JSON with
  `invalid character 'P' after top-level value`; it passes in the agent matrix.
  This observation is not classified as timing and no cause/fix is claimed.
- Agent's unchanged `TestRelayDirectAndRelay` hits a five-second QUIC timeout.
  The complete local timing verdict remains invalid under ruling 2.

No fixture was filtered, budget widened, or failed run replaced. The Linux-only
real chrony/NTS gate is delegated to hosted CI on this local Mac. The short-temp
checks diagnose the platform path limit; they do not qualify the full matrices.

**Historical source gate passes.** Source `12ac702` has full HTTP and agent jobs green in
[CI 48144371609](https://github.com/outpostos/OutpostNet/actions/runs/48144371609),
including real chrony/NTS, format/build/vet and agent build. Workers is green.
[Source evidence](artifacts/net102/hosted-source.json) retains all eight selected
criterion/counter test passes across the two jobs and zero full-suite failure
events. All 980 native P0/P1 samples are within budget: worst P0 229.861 ms,
small P1 571.619 ms. This is the ordinary NET-102 CI gate, not another #107
stress or VM qualification campaign. The final evidence commit changes only
documentation/artifacts; final-head check URLs are recorded in the PR.

The original evidence head `30f0280` subsequently failed HTTP CI at
[48150171833](https://github.com/outpostos/OutpostNet/actions/runs/48150171833):
one P0 sample was **503.806171 ms**, above 500 ms. CPU/wall was 3.8113 and load1
was 1.45 →1.82 on four CPUs. The process histogram does not identify the
request's critical goroutine; starvation was not established and no waiver
was accepted. That failure led to the architect's fixed main/comparison
batches in NET-102c; the historical green source pair does not override it.
