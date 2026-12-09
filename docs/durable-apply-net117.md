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
