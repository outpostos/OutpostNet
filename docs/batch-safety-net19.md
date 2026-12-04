# ADR-0011 D3: batch safety appendix (V2-NET-19)

Status: NET-19 appendix approved in [PR #89](https://github.com/outpostos/OutpostNet/pull/89#issuecomment-7412892550).
The NET-21 digest composition below is submitted for architect review; its
approval is a merge prerequisite for NET-21. This linked appendix extends
[ADR-0011](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0011-batch-atomic-replication.md),
[ADR-0004](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0004-paged-replication-and-reliable-delivery.md),
and [ADR-0006 D4/D5](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0006-time-base.md).
It incorporates the [architect ruling on #85](https://github.com/outpostos/OutpostNet/issues/85#issuecomment-7410551707):
there is no visibility order between batches. No predecessor or reset chain is
required. This appendix does not approve a rollout or consumer migration.

NET-23's [local migration import API](local-import-net23.md) uses the same
single-writer manifest, receipt/publication closure and GC gates. Imported
members keep their original HLCs, and the local receive rule raises the clock
before generating the manifest HLC, so the record still follows every member.
Newer received versions supersede imported members under D2, including waiting
for an incomplete superseding batch. Live absent keys at/below the local GC
horizon are refused; already-collected tombstones remain absent. No horizon is
adopted or bypassed by import. The wire and durable formats are unchanged.

## State, completion, and publication

`BatchStore.PutBatch` validates a nonempty, single-writer group of distinct keys,
then commits all members **and one manifest record** in one durable record/fsync.
The first member's ChangeID identifies the batch. The manifest lists keys and
required versions/ChangeIDs, without historical payloads. Each encoded member
carries only the batch ID, member count, SHA-256 manifest hash, and the manifest
record's identity/HLC. The full list is encoded once in an internal tombstone
entry at `\0outpost/batch/<encoded-batch-id>`; local user writes cannot use that
reserved namespace. It is included in received-state push, interval digests and
snapshot pages, but excluded from consumer reads and notifications. Reference,
hash, identity and membership conflicts fail before the receiving commit.

Manifest bytes on the wire and in the live/compacted log are **O(N)**: one O(N)
record plus N fixed-size references. Retries resend ordinary records/pages under
the existing protocol; there is no per-member manifest resend or fetch protocol.
Compaction may additionally checkpoint one copy of a pending manifest as
comparison metadata, never one per member. `MaxBatchBytes` (default 16 MiB)
counts members plus the manifest record. `MaxEntryBytes` (default 512 KiB) applies
to each member and to the manifest record, independently of replication pages.

For 1,000 `entity/0000`-style keys and 1,024-byte values, a fixed-clock fixture
encodes **1,950,070 bytes** including entry separators: **160,286 bytes** for the
manifest record, **251,000 bytes** of added batch references (251/member), and
1,538,783 bytes for the underlying ordinary entries. Thus added batch metadata
is about **411 KB (402 KiB)** over ordinary JSON/base64 replication, rather than
about 161 MB with repeated manifests. The fixed-clock paging regression
measured 1,950,073 wire bytes and 3,840,029 compacted-log bytes (including the
published-view checkpoint). Both fit comfortably below 16 MiB, and the manifest
itself fits below 512 KiB. HLC/counter/node/key lengths affect exact byte counts;
the regression enforces <3 MiB wire and <6 MiB compacted storage.

The received map and its key/receipt-position indexes feed push, digest, and
snapshot replication. Reads (`Get`, `ListEntries`, `ChangesSince`) use a separate
published map/index. It retains the prior visible value while a newer batch is
incomplete. These maps share immutable payloads. A pending manifest may outlive
all its payloads until D2 is satisfied; completed identities are retained while
referenced by received/published entries or their uncollected manifest record.

Under the commit and visibility locks, every committed receive and purge runs
completion synchronously. Each member must have its exact version or a strictly
newer HLC LWW version in received state. An older version does not count. An
absent member covered by the **local guarded, committed** horizon is terminally
deleted: the existing admission rule forbids accepting its old value again.
Manifest expected versions and pending checkpoints are not HLC restoration
sources. The manifest record's own HLC follows ordinary live-entry rules. A collected deletion first
published after receipt advances the consumer floor to its publication position,
so consumers cannot skip the deletion with a later receipt-era cursor.

Completion computes the **transitive closure** of pending superseding batches,
using the clarified ADR-0011 D2 (OutpostOS#50). If B1 `{a,b}` has received `a@B1`
and `b@B3`, where B3 `{b,c}` still lacks `c`, B1 and B3 both stay hidden. When `c`
arrives, their surviving members publish under one visibility lock boundary and
one shared consumer position. The same rule follows B1 → B3 → B5 during repeated
publication. A batch already published needs no second publication. An older
received version never counts as supersession. Ordinary newer single-key writes
retain their existing LWW publication behavior.

The closure waits for received supersession dependencies and their manifests;
it imposes no writer/predecessor order. Publication runs synchronously before
the accepting call returns, without a timer or another request. A1's completion
point includes the closure. Fresh consumption positions prevent late completion
from falling behind a consumer cursor; limited consumption reads cannot split
the joint publication. Receipt positions remain unchanged for replication and GC
acknowledgements. Each callback in the resulting single notification sequence
reads the complete new view. There remains one `Change` per batch in the group,
including an empty survivor list if all its members were superseded.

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
`TestBatchD2SupersessionAndCompanion`, `TestBatchD2TransitiveRepublishClosure`,
`TestBatchD2RepublishChurnAcrossRestart`, `TestBatchD2HorizonClosureSharesConsumerPosition`,
`FuzzBatchSupersessionClosure`, `TestBatchOrderCounterexample`,
`TestBatchBytesLimitAndConsumerCursor`, `FuzzBatchArrival`, `TestBatchSnapshotReadersNeverObservePartialCommit`,
`TestBatchSnapshotAndCompactionKeepPriorVisibleValues`,
`TestBatchCompactionDoesNotInventConsumptionChanges`, `TestBatchLogFailuresAreAtomic`, `TestBatchDurableCommitFailureAndTornTail`.

## Case 1: tombstone members and the collection gate

The non-refused peer acknowledgement prefix remains necessary, including for
unpublished received tombstones. Receipt is **not** proof of publication.
A tombstone may nevertheless be collected before the receiver gets the other
members: the pinned manifest record plus the guarded horizon retain completion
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
hidden members, batch identities, and future manifest records. Manifest records
are included in purge/archive counts as records; the two partial-purge fixtures
now archive/count one future payload and one future manifest record. Reset
removes their payloads and live HLC restoration sources, then compacts away historical records/header HLCs. A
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

## Case 4: manifest record GC

The manifest is an internal tombstone in the same durable/indexed keyspace as
other receipts. Its HLC is generated after all member HLCs, and its ChangeID is a
separate write identity after the members. Normal GC requires the existing
retention clock, non-refused peer acknowledgement prefix, and future-HLC guard.
In addition, collection is **pinned while any received or published member
references the batch, or the batch is pending**. A batch record alone arriving
before its data is therefore retained. Collecting a member tombstone can advance
the horizon and complete a pending batch, but cannot discard its manifest in the
same pass. After all received/published references disappear and completion has
resolved, a later pass can collect the record under the ordinary gate. This may
require an extra GC pass; it does not require another user write.

Consequently a source retaining any live member includes its manifest in every
complete snapshot. Replication pages may separate record and payload; receipt
acknowledgement continues to mean durability, never publication. A refused
manifest position pins the existing safe acknowledgement prefix just as a
refused member does. A collected record raises the ordinary horizon/floor, so
lower-horizon and complete-interval checks force stale replicas through 410.

Manifest GC follows the ordinary first-horizon rule; no manifest-specific resync
exists. In a serial two-peer exchange, a requester whose horizon is still zero
performs exactly one first-horizon adoption resync after its peer first collects,
just as with an ordinary tombstone; this preserves the refusal of a wiped directory
returning under the same identity.
With an established nonzero horizon and the ordinary acknowledgement gate met,
staggered maintenance causes no 410, resync, or purge: the lagging peer retains its
receipt and horizon until its own collection pass. This is covered by
`TestStaggeredGCManifestsMatchOrdinaryTombstones` and
`TestFirstHorizonAdoptionManifestsMatchOrdinaryTombstones`, each comparing manifests
with ordinary tombstones over real HTTP push, complete-digest, and interval-hash
exchanges for memory and durable stores, with more than 32 keys to exercise hash
probes and leaf descent.

D5 can explicitly remove a future manifest even with healthy surviving members.
A pending survivor remains hidden, and its one retained manifest checkpoint is
comparison metadata only: it never restores the future HLC. Already published
healthy survivors retain the approved post-publication D5 behavior. Reset removes
all future record/header HLC sources, archives/counts the manifest itself, and
preserves monotonic positions. Normal GC never uses D5's data-loss exception.

Evidence: `TestBatchManifestGCPinnedThenCollectedResync`,
`TestBatchClockRefusalPinsGCWithReceiptCursorAdvanced`,
`TestBatchClockResetKeepsPendingSurvivorHidden`,
`TestBatchClockResetPublishedPartialAndRollback`,
`TestBatchThousandMembersLinearWireAndDisk`. The last test uses actual encoded
byte pages and a durable compaction, so repeated member manifests fail its budget.

## Case 5: manifest collected or not yet received

- **Not received, above the local horizon:** all received members remain hidden,
  even if the declared count of payloads has arrived. Count/hash is not a member
  list or completion evidence. The reference survives compaction/restart; arrival
  of the verified manifest runs completion and publishes synchronously.
- **Absent record covered by the committed local horizon:** its absence is
  terminal. A member reference cannot overwrite even an existing user key while
  waiting for a record the local admission rule can never accept. It receives
  `beyond_gc_horizon`, initiating the existing reconciliation path. An absent
  manifest tombstone itself is subject to ordinary horizon admission.
- **Record collected at the snapshot source:** source-side pinning proves that
  source has no remaining member of this batch. Its complete snapshot carries
  newer surviving values or omits the obsolete keys. Only successful final
  guarded horizon adoption can remove local stale receipts; intermediate page
  horizons supply no evidence. Once the last reference is removed and the
  manifest HLC is covered, any orphan pending identity is discarded without
  publishing invented membership or notifying hidden changes. A lower horizon
  leaves a missing record unresolved. Archive/purge failure leaves prior state
  and horizon intact, as in Cases 1–2.

Evidence: `TestBatchManifestMissingUntilReceiptAndRestart`,
`TestBatchManifestCollectedRefCannotReplaceExistingKey`,
`TestBatchManifestGCPinnedThenCollectedResync`,
`TestBatchManifestFinalHorizonRetiresMissingRecord`,
`TestBatchManifestConflictsFailBeforePageCommit`,
`FuzzBatchSupersessionClosure` (wire-encoded records, arbitrary ordering,
duplicates and pages, callback/read atomicity, all-data-delivered liveness),
plus the existing final-horizon/archive-failure and real 410 retry tests.

## Protocol and review boundary

Protocol 4.0 carries manifest records and fixed-size member references through
push/diff/snapshot replication. HTTP
request and response validation refuses protocol 3.x; there is no mixed-cluster
fallback. Upgrade all embedding consumers together; Mesh migration/Let pins and
VM acceptance belong to their own tickets. Existing nonbatch durable entries
remain readable; downgrade of a directory containing batch records is unsupported.

Evidence: `TestBatchProtocolFourRefusesThree` and existing HTTP protocol request
and response refusal tests. The implementation PR maps each ticket criterion to
these tests and local/CI gate results. Architect approval of this appendix remains
required before merge.

## V2-NET-21: composition with interval-hash digests

The [rewritten GC argument](state-tombstone-gc.md#requester-horizon-check-ticket-03d)
now covers the adaptive interval exchange together with Cases 1–5 above.
The root and every child describe **received** entries: hidden members and
manifest tombstones participate even when the published view is empty. Matching
hashes certify identical metadata; mismatches descend to complete leaf digests,
including their existing collected-live-value 410 check and byte paging. No hash
response is batch membership, publication, deletion or adopted-horizon evidence.
Only ordinary member/manifest application and successful final guarded snapshot
adoption run the approved completion rules.

Case 1 retains receipt-based acknowledgement and clock-refusal pinning. Case 2
retains held-before-apply and final-horizon-only adoption. Case 3 keeps D5's
explicit data-loss/archival rules. Cases 4–5 retain manifest reference/pending
pinning and the distinction between an unreceived record and terminal absence
below the committed horizon. Root equality cannot skip a missing retained
manifest: its ordinary received record changes the interval commitment.

NET-21's fields are folded into unshipped protocol **4.0**. Missing equality
responses fail explicitly; there is no mixed-revision fallback. Consumer pins,
VM rollout and V2-RANGE-7 acceptance remain separate work. Review must assess
this composition and the rewritten GC argument before merging NET-21.

Evidence: `TestIntervalHashIncludesHiddenMembersAndManifest`,
`TestIntervalHashConvergenceProperties`, `FuzzIntervalHashConvergence`,
`TestIntervalHashCollectedValueWithHigherRequesterHorizon`, and the unchanged
NET-19 batch suites listed in Cases 1–5.
