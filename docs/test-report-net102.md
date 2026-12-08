# NET-102: per-peer egress queue observations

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

[Completed local results](artifacts/net102/local-gates.json) retain format,
build, vet, classifier, focused race and Linux agent cross-build checks.
Both complete race matrices are still running on the overloaded local Mac;
their full logs and load records will be appended before final handoff.
Full suites use the unchanged command `go test -race -count=1 -p 1 ./...`
for each `OUTPOSTNET_TEST_TRANSPORT=http|agent`. Under #107 ruling 2,
local timing counts only when one-minute load stays below nproc throughout.
Invalid local timing is not qualification; hosted CI is the gate.

The non-draft PR carries hosted HTTP/agent checks and their final status.
Linux real chrony/NTS integration runs in hosted CI; the local Mac cannot run
that Linux-only gate. No e5box/VM access, deployment, dependency/contract change,
Range criterion-5 runtime qualification or merge is part of NET-102.
