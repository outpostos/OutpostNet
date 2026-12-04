# ADR-0011 D3: batch safety appendix (V2-NET-19)

Status: implementation proposal submitted for architect review; approval is a
merge prerequisite. This linked appendix extends
[ADR-0011](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0011-batch-atomic-replication.md),
[ADR-0004](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0004-paged-replication-and-reliable-delivery.md),
and [ADR-0006 D4/D5](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0006-time-base.md).
It does not authorize a VM rollout, Mesh migration, or a change to per-key LWW.

**Implementation blocked:** A1/D2 completion and D1.3 writer ordering need an
architect ruling for a complete later batch whose disjoint predecessor has not
arrived. See the [executable counterexample](batch-order-blocker-net19.md).
The proposed publication argument below is conditional on resolving that case;
it is not an accepted safety proof or evidence of an implemented primitive.

## State and visibility

A batch needs a writer identity, a unique commit identity, its predecessor,
and a manifest of member keys and versions. Manifest information must survive
replacement of a member's value: a count alone cannot distinguish an absent
member from one superseded under D2. Historical payloads need not survive.
Replication must carry this information through push, complete-interval digest
diffs, and position snapshots, independently of page boundaries.

Received state and published state are distinct. Readers and subscriptions use
published state. Replication can forward durable received state before it is
published. Publication runs synchronously on every successful receive, local
commit, and completed resync; it must not depend on a timer, another write, a
subscriber, or a second anti-entropy round.

For each member, completion requires its exact version, a strictly newer LWW
version, or guarded horizon evidence that the absent version can no longer be
accepted. Older versions never satisfy completion. A replacement in a later
batch of the same writer cannot publish ahead of its predecessor: evaluate the
dependency closure and publish it under one visibility lock, processing batch
notifications in writer order. Independent writers retain normal per-key LWW.

Durable receipt must precede acknowledgement; durable publication information
must precede notification. Recovery and compaction must preserve both pending
state and the previously published values it hides. A partial log record cannot
publish part of a batch. A pending member's presence in a digest is evidence of
receipt, not of publication.

## Case 1: tombstone member and collection gate

The existing non-refused prefix remains necessary. It is insufficient if a
receiver acknowledges a tombstone page while other batch members are missing.
The batch still has to be completable after that tombstone is collected.

The implementation must either retain the manifest's completion evidence after
collection, or pin collection until publication has been acknowledged. A page
receipt must never silently stand in for a publication acknowledgement. Clock
refusals continue to pin the safe prefix even when the push cursor skips them;
neither staging nor a digest of staged state clears such a refusal.

After collection, an absent member at or below the local guarded horizon is a
terminal deleted member, rather than an indefinitely missing payload. This uses
the existing horizon admission rule, which already refuses every such absent
value. It does not resurrect a value, lower a horizon, or turn an older present
value into a newer replacement. Manifests must remain available while any
surviving member or writer-order dependency needs them.

The three existing defences remain active: lower-horizon handshake/410,
complete-interval collected-value digest checking, and per-entry horizon
refusal. Control metadata must not be mistaken for a user value deleted by a
horizon. Vouching continues to require the non-refused prefix, adopted-horizon
check, and zero-horizon guard; batch receipt cannot weaken any of them.

Required tests: tombstone received before the other page; configured peer
partitioned past retention; clock refusal with cursor advancement; collection
followed by push, digest and 410 resync; no resurrection, no stuck complete
batch, and no premature clearing of refusal evidence.

## Case 2: snapshot splits a batch across pages

Each snapshot page passes through the same receive/completion path as push and
digest. Applying the first page cannot publish its members. A crash, page
failure, or second partition retains an incomplete batch as hidden state.
Receiving the final required page publishes it without an external trigger.

Snapshot `held` records every received key before validation/admission, including
clock-refused members. The final guarded horizon is adopted only after all
pages succeed. An intermediate page's horizon cannot be used as evidence for
an absent member that may appear on a later page. Final purge and publication
must share the commit/visibility boundary so that no reader can observe an
intermediate combination.

An absent member covered by that completed resync's guarded horizon is treated
as deleted under Case 1. A member above it remains missing. A clock-refused
member does not become complete merely because its key was recorded in `held`.
Archive or purge persistence failure must leave the final purge, horizon and
publication uncommitted. Earlier received pages remain hidden or fully
published according to the ordinary completion rule.

Required tests: one member per page, reversed arrival, forced 410, restart
between pages, failed final archive/purge, held clock-refused member, and an
absent member on either side of the horizon.

## Case 3: offline D5 clock purge

D5 is an explicit operator data-loss operation, rather than normal batch
publication. It must not make surviving members of an *unpublished* batch
visible. Deleting future entries must also remove every future HLC restoration
source in batch bookkeeping, snapshot headers and log records. Counters and
positions stay monotonic and the consumer floor advances past the pre-reset
position, requiring subscriptions to snapshot.

For a batch already published before reset, D5 may remove only its future
members; retained members were already visible. This is the same deliberate
post-commit deletion allowed for ordinary keys, not first publication of half
an uncommitted batch. Count and archive actual removed entries, including their
batch identities, and separately report affected published/pending batches.
Pending survivors remain hidden unless later accepted versions complete the
batch; a reset must not label purged versions as superseded without evidence.

If bookkeeping is needed to allow the writer to commit after abandoning its
own future batches, the new chain must explicitly start after the reset;
it cannot depend on a future predecessor healthy peers never accepted. This
must not change user-entry HLC ordering or let a reset override another writer.
A future horizon still requires the existing full rebuild, preserving node
identity and counters. Reset archive/compaction failure must report failure.

Required tests: purge one member of a pending batch and one member of an
already published batch, mixed writers, subsequent local batch and replication,
restart/compaction, counters/floor/archive identities, failure rollback, and
full rebuild with a future horizon.

## Review boundary

The implementation PR must map each case above to executable tests and record
red/green evidence. Metadata layout, retention cost, notification compatibility,
and the concrete reset-chain representation must be documented with the code.
If implementation cannot satisfy one of these obligations under D1/D2 or D5,
stop and report that conflict on the issue instead of weakening the contract.
