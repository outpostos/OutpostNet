# ADR-0011 D3: batch safety appendix (V2-NET-19)

Status: implemented proposal submitted for architect review; approval is a
merge prerequisite. This linked appendix extends
[ADR-0011](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0011-batch-atomic-replication.md),
[ADR-0004](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0004-paged-replication-and-reliable-delivery.md),
and [ADR-0006 D4/D5](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0006-time-base.md).
It incorporates the [architect ruling on #85](https://github.com/outpostos/OutpostNet/issues/85#issuecomment-7410551707):
there is no visibility order between batches. No predecessor or reset chain is
required. This appendix does not approve a rollout or consumer migration.

## State, completion, and publication

`BatchStore.PutBatch` validates a nonempty, single-writer group of distinct keys,
then commits all members in one durable record and fsync. Each member carries a
manifest of keys and required versions/ChangeIDs, without historical payloads.
The first member's ChangeID identifies the batch. All surviving members retain
the manifest after another member is superseded or collected. Conflicting
manifests are refused. MaxEntryBytes includes the manifest; MaxBatchBytes bounds
the total encoded members (default 16 MiB), independently of replication pages.
Repeating the manifest trades additional wire/storage bytes (quadratic in member
count) for self-contained pages and no separate manifest-fetch protocol. It is
intended for bounded batches, not unbounded streams; callers must handle limits.

The received map and its key/receipt-position indexes feed push, digest, and
snapshot replication. Reads (`Get`, `ListEntries`, `ChangesSince`) use a separate
published map/index. It retains the prior visible value while a newer batch is
incomplete. These maps share immutable payloads. A pending manifest may outlive
all its payloads until D2 is satisfied; completed identities are retained only
while referenced by received or published entries.

Under the commit and visibility locks, every committed receive and purge runs
completion synchronously. Each member must have its exact version or a strictly
newer HLC LWW version in received state. An older version does not count. An
absent member covered by the **local guarded, committed** horizon is terminally
deleted: the existing admission rule forbids accepting its old value again.
Batch metadata is not an HLC restoration source. A collected deletion first
published after receipt advances the consumer floor to its publication position,
so consumers cannot skip the deletion with a later receipt-era cursor.

Completion publishes this batch's surviving versions together. In particular,
received supersession completes the original batch even if the replacing batch
is still pending: the original surviving members publish, while that other
batch's replacement stays hidden. This is D2 completion plus its companion,
without cross-batch isolation or a new visibility-order dependency. A newer version
from a different, incomplete batch remains hidden until **that** batch completes
(D2 companion); completion is never a reason to publish that batch early. These
are independent LWW changes, not cross-writer isolation. The entire publication
happens under one read lock boundary, before the accepting call returns: this is
A1's bound, measured from D2 completion, without a timer or another request.
Fresh consumption positions prevent late completion from falling behind a
consumer cursor; limited consumption reads never split one publication position.
Receipt positions remain unchanged for replication and GC acknowledgements.

`ObserveChanges` emits one `Change` per completed batch, with its identity and
surviving changes. The legacy `Observe(func(Entry))` remains a per-entry adapter;
batch-aware consumers use `ObserveChanges`. Duplicate delivery has no new
notification. Notifications run after durability/publication and outside the
visibility lock. As with legacy observers, callbacks must not reenter writes.

Recovery replays committed receipts and their completion decisions before the
constructor returns. Compaction additionally checkpoints published versions and
completed identities, preserving old visible values hidden by newer incomplete
receipts, and intentionally published survivors of a D5 purge. Torn batch/page
records cannot recover half a record. Compaction's synced rename and fail-closed
rules are unchanged. There is no new public-state exposure during recovery.

Evidence: `TestBatchArrivalPublishesOnce`, `TestBatchArbitraryArrivalAndPageSplits`,
`TestBatchD2SupersessionAndCompanion`, `TestBatchOrderCounterexample`,
`TestBatchBytesLimitAndConsumerCursor`, `FuzzBatchArrival`, `TestBatchSnapshotReadersNeverObservePartialCommit`,
`TestBatchSnapshotAndCompactionKeepPriorVisibleValues`,
`TestBatchCompactionDoesNotInventConsumptionChanges`, `TestBatchLogFailuresAreAtomic`, `TestBatchDurableCommitFailureAndTornTail`.

## Case 1: tombstone members and the collection gate

The non-refused peer acknowledgement prefix remains necessary, including for
unpublished received tombstones. Receipt is **not** proof of publication.
A tombstone may nevertheless be collected before the receiver gets the other
members: surviving manifests plus the guarded horizon retain completion
information. If the receiver holds the tombstone, it satisfies D2. If it later
collects it, local absence at/below its own horizon is terminal deletion. If it
never received it, the lower-horizon/complete-interval checks force 410 resync;
only final guarded horizon adoption supplies that evidence. It cannot wait
forever for a payload the source has legitimately collected.

Collecting an unpublished tombstone preserves any older visible value until
the batch completes. Publication then removes that value atomically with the
other members. Normal collection never publishes a partial delete batch.
The existing lower-horizon/vouching, complete-interval missing-key check, and
per-entry admission defences remain unchanged. Clock-refused member positions
continue to pin GC even though the push receipt cursor passes them. A staged
member is not publication or an exemption from clock refusal.

Evidence: `TestBatchTombstoneCollectedBeforeOtherMemberArrives`,
`TestBatchCollectedDeleteKeepsOldViewUntilCompletionAndInvalidatesCursor`,
`TestBatchClockRefusalPinsGCWithReceiptCursorAdvanced`,
`TestBatchForced410SnapshotPartitionAndRetry`. Existing `TestClockAheadPushSkipsAndGatesGC`,
`TestClockAhead03bResurrectionSuite` and the full GC/vouching suites exercise
partitioned membership, refusal persistence, and collection/resurrection defences.

## Case 2: snapshot resync splits a batch

Every snapshot page uses the same receipt and completion mechanism. A page is
one durable record/fsync; page boundaries do not define batch boundaries. A
partition, failed page or crash after page one leaves its batch hidden while
retaining any prior published values. Receiving the remaining members completes
and publishes the batch immediately, even before unrelated snapshot pages.

`held` includes received keys before admission, including clock refusals.
Recording a key in `held` does not satisfy D2. Intermediate page horizons are
never adopted as completion evidence. The final horizon is checked again and
adopted only when all pages succeed. Archive/purge persistence precedes final
purge, horizon adoption and completion, which share the visibility boundary.
Absent members above that horizon remain missing. A refused future member is
not excused by a healthy horizon. Failure leaves the horizon and publication
unchanged; earlier receipts remain available for retry.

Evidence: `TestBatchSnapshotAndCompactionKeepPriorVisibleValues` (restart between
pages), `TestBatchForced410SnapshotPartitionAndRetry` (actual 410 and failed
second page), `TestBatchArbitraryArrivalAndPageSplits` (reverse/split pages),
`TestBatchSnapshotClockRefusalIsNotCompletion`,
`TestBatchCompletedResyncHorizonEvidence`, `TestBatchFailedFinalPurgeLeavesHorizonAndVisibility`.
Existing `TestBatchFinalArchiveFailureRetainsPendingReceipt` and
`TestResyncArchiveFailureLeavesStoreUnchanged` cover archive I/O
failure before purge, and durable resync tests cover torn page records.

## Case 3: offline D5 purge

D5 explicitly permits operator data loss after correcting a bad clock. Reset
archives/counts distinct future **received and published versions**, including
hidden members and batch identities. It removes their payloads and live HLC
restoration sources, then compacts away historical records/header HLCs. A
manifest's expected versions are comparison metadata only: they never raise HLC.

An unpublished batch's healthy survivors remain hidden. Purging a future member
does not certify supersession; the old manifest still requires that version or
a newer one. A published batch may keep its healthy members visible after D5
removes future members: this is intentional post-publication deletion, not first
publication of half an incomplete batch. The visibility checkpoint preserves
this distinction through compaction and restart. No writer ordering remains to
repair, so a new local batch can commit independently after reset.

The consumer floor advances beyond the pre-reset position. Change counters stay
monotonic. Archives retain batch identities and are never replayed. Archive or
pre-rename compaction failure leaves original durable state recoverable; failures
after rename retain the existing explicit fail-closed behavior. A future GC
horizon still requires the existing full rebuild with retained identity/counters.

Evidence: `TestBatchClockResetKeepsPendingSurvivorHidden`,
`TestBatchClockResetPublishedPartialAndRollback`, `TestClockResetArchivesPurgedEntries`,
`TestClockResetArchiveFailurePreservesStore`, `TestClockResetFailureRecovery`,
`TestClockResetFutureHorizonUpgrade`, `TestClockResetRebuildFailureRetainsArchiveAndRefusesRecovery`.

## Protocol and review boundary

Protocol 4.0 carries batch manifests in every push/diff/snapshot member. HTTP
request and response validation refuses protocol 3.x; there is no mixed-cluster
fallback. Upgrade all embedding consumers together; Mesh migration/Let pins and
VM acceptance belong to their own tickets. Existing nonbatch durable entries
remain readable; downgrade of a directory containing batch records is unsupported.

Evidence: `TestBatchProtocolFourRefusesThree` and existing HTTP protocol request
and response refusal tests. The implementation PR maps each ticket criterion to
these tests and local/CI gate results. Architect approval of this appendix remains
required before merge.
