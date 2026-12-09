# Durable Apply group commit (NET-117)

Concurrent remote Applies queued behind an in-progress commit are prepared
against the confirmed state under the mutation lock. Up to 64 independent keys
with compatible references share one existing `batch` log record and fsync.
There is no deliberate collection wait. Receipts, indexes, visibility,
notifications and successful returns follow durability. The idle worker exits.

Repeated keys, manifest records and full-manifest convenience adapters retain
ordered per-entry Apply, including their individual merge/validation errors.
Invalid, canceled or clock-refused requests do not block healthy siblings.
A failed group append is rolled back as one record; a failed rollback retains
the existing fail-closed behavior. Local writes, progress records, resync,
wire protocol, durable format, GC and batch-publication rules are unchanged.

## Reproduction and evidence

Hosted workflow: `.github/workflows/net117.yml` (manual dispatch or ticket branch
push). Identical test-only probes run on archived baseline `4c3caa8` and the
candidate. Product binaries contain no probes. Environment: Linux hosted runner,
`GOMEMLIMIT=2GiB GOMAXPROCS=2`. The fixture publishes sequential 100-member
batches without an artificial delay, as the RANGE-2 scale load tool does. Three
workers run real `GossipEngine.HandlePush` calls against one DurableStore. Values
pass through JSON to exercise wire references, not the full-manifest adapter.
The predecessor is 7,500 × 28 KiB; the scale stage is 120,500 × 256 B.
Canonical complete visible hashes must match, and every Apply must have a sample.

Raw per-Apply nanosecond stages and queue depths, push times, summaries, and
filesystem information are retained as workflow artifacts. `index_publish`
includes batch closure; `other` includes validation, HLC, copying and callbacks.
`lock` measures commit admission; other mutex waits are included in their enclosing
stage. Group encode/write/fsync/index times are shared waits charged to each
participating Apply; `fsync` separately counts actual Sync calls, once per group.
This avoids treating the sum of overlapping caller durations as elapsed time.

Initial Linux baseline attribution: 129,280 fsyncs, 18.749 s total fsync out of
22.006 s workload time, 38.469 s summed commit-lock wait. Push p99 142.652 ms;
Apply p99 2.845 ms. This establishes a local persistence bottleneck, without
reproducing the historical 7–16 s Mesh callback spans. A second unchanged run
is a control, not evidence of an implementation improvement.

Deterministic regression: `TestDurableConcurrentApplySharesSync`. Baseline
failed with 32 fsyncs for 32 concurrent requests ([red output](artifacts/net117/red.txt)).
The stronger final test admits 130 requests behind a held mutation lock and
requires exactly three syncs, then checks all recovered entries.
`TestDurableApplyGroupWaitsForSync` holds the actual Sync and proves no return,
visibility or notification before durability. Failure tests cover write, short
write, sync, failed rollback, individual validation and future-clock refusals.
`TestDurableApplyGroupKilledBeforeSync` kills an actual child process after a
torn write or complete write before Sync: confirmed data survives; the
unacknowledged group recovers whole or absent, never partial. This is a process
crash test, not a storage power-loss claim.

The hosted benchmark reports the Net receiver push handler. Full Mesh gateway
push-callback p99 and four-node Range qualification are not established by this
library fixture; the Mesh repository is private and the Net runner's configured
cross-repository deploy key grants access to Range only.

## Final hosted comparison (implementation 543f9b2)

[Linux run 48212577066](https://github.com/outpostos/OutpostNet/actions/runs/48212577066)
measures the final cursor/visibility-lock implementation with the updated probes.
Both sides process 129,280 Applies / 1,280 pushes, with the same canonical content
hash. The source archives are baseline `4c3caa8` and candidate `543f9b2`.

| Measurement | Baseline | Group commit |
| --- | ---: | ---: |
| Actual fsync count | 129,280 | 97,583 (−24.5%) |
| Actual fsync duration, total | 15.361 s | 9.441 s |
| Actual fsync p50 / p99 | 0.092 / 0.273 ms | 0.091 / 0.170 ms |
| Apply p99 | 2.693 ms | 1.884 ms |
| Apply p50 | 0.119 ms | 0.219 ms |
| Net receiver push p99 | 163.222 ms | 64.116 ms (−60.7%) |
| Net receiver push maximum | 1,282.324 ms | 105.521 ms |
| Commit admission wait, summed | 33.904 s | 8.708 s |
| Complete workload elapsed | 18.463 s | 13.007 s |

Summaries: [baseline](artifacts/net117/baseline-543f9b2.json),
[candidate](artifacts/net117/candidate-543f9b2.json). Raw samples remain in
`net117-48212577066`. Every group retains the original consumer-read boundary:
receipt positions are reserved under the visibility lock, which stays held
through sync and installation. A consumer cannot checkpoint a reserved cursor
from an empty page while its group is still unconfirmed.

Local Go 1.25 build and vet pass, using an isolated build cache after the shared
Go 1.26 environment reported missing standard-library/cache files. Focused group,
wire-batch and process-kill regressions pass under race. An earlier full-suite
attempt failed due to disk exhaustion; complete HTTP/agent local and hosted
results are recorded on the PR. No failure is converted to a pass by an isolated
rerun, and no unrelated fixture or latency budget is changed.

## Hosted comparison (implementation 239446e)

[Linux run 48211189806](https://github.com/outpostos/OutpostNet/actions/runs/48211189806),
Go 1.25.0 on ext4, same runner, baseline followed by candidate. Both processed
129,280 Applies and 1,280 pushes with identical complete content hashes.

| Measurement | Baseline | Group commit |
| --- | ---: | ---: |
| Actual fsync count | 129,280 | 94,801 (−26.7%) |
| Actual fsync duration, total | 23.232 s | 16.083 s |
| Actual fsync p50 / p99 | 0.137 / 0.325 ms | 0.143 / 0.315 ms |
| Apply p99 | 3.808 ms | 3.500 ms |
| Apply p50 | 0.224 ms | 0.383 ms |
| Net receiver push p99 | 209.109 ms | 71.796 ms (−65.7%) |
| Net receiver push maximum | 1,268.406 ms | 184.907 ms |
| Commit admission wait, summed | 50.746 s | 15.864 s |
| Complete workload elapsed | 28.963 s | 21.436 s |

Summaries: [baseline](artifacts/net117/baseline-239446e.json),
[candidate](artifacts/net117/candidate-239446e.json),
[runner filesystem](artifacts/net117/linux-environment.txt).
Raw Apply and push samples remain in the run artifact `net117-48211189806`.
The candidate increases median Apply latency while reducing callback tail and
queueing; it batches naturally concurrent work rather than imposing a timer.
These are one sequential pair, not a population-level SLO. The initial unchanged
control also varied (22.006 vs 17.852 s), so device/runner variation affects time
comparisons; deterministic sync counts provide the separate mechanism check.
Manifest fallback index time in this pair is included in `other`; the current
probe also separates that time. No samples or failures were discarded.

To reproduce the original red, copy `hack/net117/red_test.go.txt` into the
baseline archive as `pkg/state/durable_apply_group_test.go`, then run
`go test -count=1 ./pkg/state -run '^TestDurableConcurrentApplySharesSync$'`.
The final deterministic test additionally reads concurrently and exercises
wire-batch atomic publication.
