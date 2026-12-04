# Local migration imports (NET-23)

`MemoryStore` and `DurableStore` expose `ImportLocal` through `state.Store`
(the interface used by Mesh) and `ImportLocalBatch` through `state.BatchStore`.
Custom implementations and wrappers must implement/forward these new methods
when upgrading their Net dependency.

Use this API only for one-time local storage migration, such as
[ADR-0011 D4.2](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0011-batch-atomic-replication.md).
It preserves original HLC ordering while authoring the migrated data as the
configured local node. It is not a general replication bypass. Ordinary
replication continues to use `Apply`, which preserves the source writer and
ChangeID; ordinary local writes continue to use `Put`, `Delete`, or `PutBatch`.

```go
entry, err := store.ImportLocal(ctx, key, state.Mutation{
    Value: originalValue, Deleted: originalDeleted,
}, originalHLC)

entries, err := store.ImportLocalBatch(ctx, []state.ImportMutation{
    {Key: "x", Value: xValue, HLC: xOriginalHLC},
    {Key: "y", Value: expiryWatermark, Deleted: true, HLC: yOriginalHLC},
})
```

Both wall milliseconds and the logical component are copied exactly. Values,
including tombstone payloads, are copied into store-owned memory. Net allocates
fresh local ChangeIDs and positions under its normal commit serialization; the
caller supplies no writer, counter, or old batch identity.

Every member passes the configured `ValidateApply`, reserved-key protection,
local encoded-entry size limit, HLC safety valve, and GC-horizon admission.
An import beyond the five-minute valve returns `ClockOffsetError` and records
the normal clock refusal observation. A live absent key at/below the local
horizon returns `BeyondGCHorizonError`. An already-collected tombstone is a
no-op, just as in remote admission. Imported tombstones retain their original
retention age and all normal GC acknowledgement gates.

The imported HLC participates in the configured merge policy. A newer received
version, including a hidden batch member, wins over an older import.
`ImportLocal` returns the existing winner in that case, or a zero entry for an
already-collected tombstone. A successful winning import returns its new local
identity. Retrying an import allocates new identities; migration owners must
track completion rather than treating ChangeIDs as retry tokens.

The local HLC follows the receive rule and never moves backward for an old
import. Later ordinary writes are strictly newer than imported versions and
previous local writes, even with a frozen/backward physical clock after recovery.
Durable imports use the existing append/fsync path before visibility or
notification. Log replay and compaction preserve exact imported versions,
committed counters, and batch visibility. As with ordinary failed writes,
rejected/failed imports may leave gaps in counters and advance the local HLC;
they do not publish data or notifications.

## Imported groups

`ImportLocalBatch` supports migrations that need to preserve a committed group's
atomic visibility. Each member carries its own original HLC; timestamps need
not be sorted. Empty groups, duplicate keys, invalid members, or exceeded
`MaxEntryBytes`/`MaxBatchBytes` limits fail the entire call before persistence.
Results are the authored candidates, including members already superseded by
newer versions; read `Get`/`ListEntries` for the published winning view.

The batch receives a fresh local identity and the ordinary protocol-4.0
manifest, whose HLC follows all imported member HLCs. All winning members and
the manifest commit in one record/fsync. Publication, reverse/paged replication,
notifications, and D2 supersession use the existing batch mechanism. If an
imported member is superseded by an incomplete received batch, publication waits
for that batch's completion and publishes the closure together. Members
superseded by complete versions need no historical payload. There is no wire,
durable-format, protocol-version, or dependency change.

## Acceptance evidence

The first regression failed for both stores with
`store has no supported local HLC-preserving import API`; the batch slice also
failed before `ImportMutation` and `ImportLocalBatch` existed. Run the final
regressions with:

```sh
go test -race -count=1 ./pkg/state -run '^TestImportLocal' -v
```

| Requirement | Automated evidence |
| --- | --- |
| Exact HLC, local writer, fresh ChangeID, tombstone payload | `TestImportLocalPreservesVersionAndAuthorsLocally`, `TestImportLocalBatchPreservesPerMemberHLCAndAtomicVisibility` |
| Policy/key/size/cancellation/future admission; atomic batch rejection | `TestImportLocalAdmission`, `TestImportLocalBatchAdmissionIsAtomic` |
| GC horizon and already-collected tombstones | `TestImportLocalGCHorizonAdmission` |
| Existing newer version wins; clock never regresses | `TestImportLocalExistingNewerWinsAndClockNeverRegresses` |
| Exact recovery and later Put after restart, with/without compaction | `TestImportLocalDurableRecovery` |
| Independent supersession and joint publication (D1/D2) | `TestImportLocalBatchWaitsForPendingSupersedingBatch` |
| Failed append, short write, fsync: no visibility/notification/recovery | `TestImportLocalDurableFailureDoesNotPublishOrRecover` |
| Concurrent imports and ordinary writes allocate unique local identities | `TestImportLocalConcurrentIdentityAllocation` |
| Diverged A/B, both migration orders, X@t2 wins and Y remains deleted | `TestImportLocalDivergedReplicasConverge`: memory/durable × single/batch × A→B/B→A × HTTP push/anti-entropy |

These are local deterministic store/HTTP regressions. Mesh adoption and fleet
migration remain the responsibility of V2-MESH-8 and V2-RANGE-7. No VM change is
part of NET-23.
