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

All final local gates passed. macOS used Go 1.26.1; Linux used Go 1.26.2. Commands run from the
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
