# V2-NET-19 validation

Scope: OutpostNet batch primitive and protocol 4.0 against amended ADR-0011
(D1.3 removed, D1.8 added) and the architect ruling on issue #85. No VM changes.
The parallel V2-NET-20 worktrees and digest measurement are outside this change.

## Red then green

Each failure below was reproduced before the corresponding implementation fix.

| Slice | Red observation | Regression |
| --- | --- | --- |
| Primitive and batch notification | `PutBatch`, `BatchMutation`, `ObserveChanges` undefined | `TestBatchArrivalPublishesOnce` |
| Incomplete replacement across snapshot/compaction | Prior visible value absent; later snapshot complete but invisible | `TestBatchSnapshotAndCompactionKeepPriorVisibleValues` |
| Hidden future receipt in D5 | Purged 1, archived 0 | `TestBatchClockResetKeepsPendingSurvivorHidden` |
| Hidden member resync purge | Reader notification for an unpublished receipt | `TestBatchResyncPurgeDoesNotNotifyHiddenMember` |
| Compaction recovery counter | Position advanced from 3 to 4 without a new change | `TestBatchCompactionDoesNotInventConsumptionChanges` |
| Idle batch replication status | Publication left an unacknowledgeable cursor gap | `TestBatchReplicationCanReportIdleCaughtUp` |
| Collected delete completed after cursor advancement | Consumer could resume and miss the later deletion | `TestBatchCollectedDeleteKeepsOldViewUntilCompletionAndInvalidatesCursor` |

## Acceptance evidence

| Criterion | Executable evidence |
| --- | --- |
| Batch primitive, per-replica atomicity, A1 | `TestBatchArrivalPublishesOnce`; `TestBatchSnapshotReadersNeverObservePartialCommit` |
| Arbitrary arrival, duplicates and page splits | `TestBatchArbitraryArrivalAndPageSplits` (96 combinations across push, digest apply and snapshot); `FuzzBatchArrival` |
| Amended order counterexample | `TestBatchOrderCounterexample`: real key-ordered digest returns B2 first with more pages outstanding, B2 visible within 1 s without more input, B1 hidden after one member |
| D2, older refusal and replacing-batch companion | `TestBatchD2SupersessionAndCompanion` (replacement from another writer); `TestBatchD2VisibleReplacementCompletesMissingMember`; `TestBatchD2MutualReplacementsPublishTogether` |
| Configured limit and multi-page batch | `TestBatchBytesLimitAndConsumerCursor`: encoded batch exceeds 768 KiB; invalid/oversized writes rejected; consumer limit does not split publication |
| One batch notification | `TestBatchArrivalPublishesOnce`; arbitrary-arrival and fuzz tests assert exactly one notice after completion, including duplicate delivery |
| D3 tombstone/gate | `TestBatchTombstoneCollectedBeforeOtherMemberArrives`; `TestBatchClockRefusalPinsGCWithReceiptCursorAdvanced`; collected-delete cursor regression; existing GC/resurrection/vouching suites |
| D3 snapshot/410 | `TestBatchForced410SnapshotPartitionAndRetry`; snapshot/compaction restart regression; horizon evidence above/below cutoff; held clock refusal; failed final purge and failed archive regressions |
| D3 D5 purge | Pending-survivor and published-partial/rollback batch tests; existing clock reset archives, failure recovery and future-horizon rebuild tests |
| Durability | `TestBatchLogFailuresAreAtomic` injects real Write/short Write/Sync failures; torn-tail recovery and compaction tests |
| Protocol 4.0 / refuse mixed versions | `TestBatchProtocolFourRefusesThree`; existing HTTP request/response major-version refusal tests |
| Revised safety argument for review | [D3 appendix](../../batch-safety-net19.md), including metadata cost and notification compatibility; architect approval remains a merge prerequisite |

## Gates

The initial implementation gates passed before the architect's two-point review.
The review-revision gates are recorded below. macOS used Go 1.26.1; Linux used Go 1.26.2. Commands run from the
ticket worktree. On macOS use a short temporary directory for `TMPDIR`: its
long system default exceeds Unix socket path limits in existing server tests.
That default-path run failed; the short-directory run is the required result.
Linux validation uses an isolated temporary source directory on the dev box.
The initial disk-backed run exceeded the default ten-minute timeout in existing
fsync-heavy churn tests. The final Linux run uses a temporary executable tmpfs
for test files; the mount is removed on exit. Mac durability tests run on disk.
Chrony uses per-process virtual clocks and loopback sockets; no services or VMs
are changed. Test parallelism is capped at two packages to share the dev box
with V2-NET-20.

- `go build ./...`
- `go vet ./...`
- `go test -race -p 2 -count=1 ./...`
- `go test ./pkg/state -run '^TestBatch|^FuzzBatch' -count=1`
- `go test ./pkg/state -run '^$' -fuzz '^FuzzBatchArrival$' -fuzztime=10s -parallel=2`
- Linux: `OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony`
- `make fmt`, format diff check, `git diff --check`
- Linux: `make build-agent`

| Final gate | Result |
| --- | --- |
| Mac build / vet / format / diff check | PASS |
| Mac complete race suite | PASS; state package 226.265 s |
| Latest batch, protocol and certificate tests under race | PASS (includes the additional ordinary/mutual D2 replacement cases) |
| Fuzz arrival/page-split exploration | PASS, 9,293 executions in the final 10-second campaign |
| Linux build / vet / complete race suite | PASS using temporary executable tmpfs; state 159.221 s, delivery 158.832 s |
| Real chrony NTS and config parsing under race | PASS, 33.292 s |
| Linux format / agent build | PASS |

Mesh protobuf contracts are unchanged; buf/check-generated gates do not apply.
Consumer dependency upgrades, v2-to-v3 Mesh migration, rollout, and Range VM
acceptance belong to the downstream tickets. The PR must remain unmerged for
architect review of D3.

## Architect review revision (OutpostOS#50)

The two design points in [PR #89's review](https://github.com/outpostos/OutpostNet/pull/89#issuecomment-7411813252)
are implemented against the pulled, clarified ADR-0011 D2. The approved receipt,
publication, horizon, GC acknowledgement, final-resync and D5 rules remain in use.
No VM, deployment, or parallel ticket worktree was changed.

| Slice | Red observation | Final regression/evidence |
| --- | --- | --- |
| Pending superseder closure | B1 visible beside pre-B1 `b`; three-batch callback sees old values | `TestBatchD2SupersessionAndCompanion`, `TestBatchD2TransitiveRepublishClosure` |
| Horizon-triggered joint cursor | Different consumer positions split the closure on final horizon adoption | `TestBatchD2HorizonClosureSharesConsumerPosition` |
| Archive JSON compatibility | Custom entry encoding dropped archive peer/position/horizon fields | Existing `TestResyncArchivesOnlyPurgedEntriesAndPersistsCounts`, `TestMemoryReplicaCanRetainResyncArchives`, `TestResyncLossAcrossProcesses`; compact encoding now belongs to `Batch`, full records/checkpoints use `BatchManifest` |
| Churn and all-delivered liveness | Original implementation fails closure tests | `TestBatchD2RepublishChurnAcrossRestart` (eight rounds, shuffled wire records, compaction/restart in every round), `FuzzBatchSupersessionClosure` |
| Linear manifest bytes | 1,000 × 1 KiB rejected: 161,168,563 > 16,777,216 bytes | `TestBatchThousandMembersLinearWireAndDisk`: 1,950,073 wire bytes, 3,840,029 compacted bytes; asserts <3 MiB wire / <6 MiB disk |
| Collected manifest admission | Missing record reference admitted over an existing key below local horizon | `TestBatchManifestCollectedRefCannotReplaceExistingKey` |
| Collected/not-received reconciliation | Final resync left a phantom pending batch | `TestBatchManifestGCPinnedThenCollectedResync`, `TestBatchManifestFinalHorizonRetiresMissingRecord` |
| Missing record across restart | Completion must wait for the manifest record | `TestBatchManifestMissingUntilReceiptAndRestart` |
| Manifest validation | Invalid record/member combinations must fail before commit | `TestBatchManifestConflictsFailBeforePageCommit` |
| Direct Apply clock refusal | Full-manifest adapter swallowed `ClockOffsetError` | `TestBatchFullMemberClockRefusalReturnsError` |

The manifest cost is one ~160 KB record plus 251-byte references/member for the
fixed fixture, ~411 KB added to the underlying ordinary JSON/base64 entries.
The record also observes `MaxEntryBytes`; its 1,000-member encoding fits 512 KiB.
Pending checkpoints can keep one extra list copy, so disk encoding remains O(N).
Appendix Cases 4–5 cover record retention/GC, record-not-received/collected,
final horizon evidence, and D5 metadata/archive/count semantics.

Final revision commands use the same complete build/vet/race/format/agent and
real-chrony gates listed above, with 20-second campaigns for **both**
`FuzzBatchArrival` and `FuzzBatchSupersessionClosure` on Mac and Linux. Linux
source is copied without Apple metadata: the first archive included `._*.go`
files, and boundary tests correctly refused them as invalid Go source. That
transport-only run was stopped and replaced by a clean full run. Mac uses a
short `TMPDIR`; Linux uses an isolated executable tmpfs removed on exit. No
system chrony service or VM is changed.

| Final review-revision gate | Result |
| --- | --- |
| Mac build / vet / format / diff checks | PASS |
| Mac complete race suite | PASS; state 213.365 s, delivery 233.196 s |
| Linux build / vet / complete race suite | PASS; state 180.273 s, delivery 174.381 s |
| Linux real chrony/NTS race gate | PASS; 33.050 s |
| Linux format / agent build | PASS |
| Mac fuzz arrival / supersession closure (`-fuzztime=20s -parallel=2` each) | PASS; 26,186 / 38,118 executions |
| Linux fuzz arrival / supersession closure (same commands) | PASS; 13,882 / 23,242 executions |
| Source/format parity | Mac and Linux state Go source fingerprints match after all gates |

The final complete race runs include the archive encoding regressions and the
horizon-triggered closure/cursor regression, with the corrected record encoding.
The four fuzz campaigns total 101,428 executions. Both platform gate scripts
exited zero. Architect review/approval of the updated D3 argument remains the
merge prerequisite; this revision does not merge or deploy the PR.
