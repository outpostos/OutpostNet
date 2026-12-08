# NET-3B-LAT3: P1 credit during connection setup

Scope: [architect ruling 3](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7523533882) on #107, applied to existing [PR #108](https://github.com/outpostos/OutpostNet/pull/108). **Blocked; #107 remains unqualified.** No e5box or VM access. VM A/B evidence and original Range criteria remain separate work.

## Fix and deterministic regression

`pick` uses one pending-demand snapshot under the scheduler mutex for dispatch attribution and credit accrual. However, its no-ready-work path reset credit when ready queues and physical writes were empty, ignoring provided P1 messages preparing a connection. A physical P3 write could finish before its producer queued the next chunk; an arbiter pick in that gap discarded credit while P1 demand persisted. All P3 bytes still counted in `BytesWhileP1Backlogged`.

The fix makes that idle reset use the same pending-demand snapshot under the same mutex. Credit survives while provided demand persists. Its existing pending-demand/queue bound, failed-message cleanup, dispatch measurement boundary, pacing, budgets and 4,096-byte allowance remain unchanged.

`TestEgressP1SetupCreditSurvivesEmptyReadyQueue` steps the real arbiter, queue admission and physical writes. It forces an empty-queue pick after each P3 chunk while a 768 KiB P1 frame awaits setup, then dispatches competing P1/P2 chunks. The unchanged 512 KiB denominator reproduces **77,824 / 524,288 = 14.84%** before the fix and **159,744 / 524,288 = 30.47%** afterward. Twenty race-enabled deterministic repetitions pass on final source. [Red and green logs](artifacts/net-3b-lat3/README.md) are retained.

## Stress attempts: incomplete, no qualification

The original TCP test was invoked with:

```sh
go test -race -count=2000 -timeout=120m -json ./pkg/peer \
  -run '^TestEgressP1ShareAfterP3DuringConnectionPreparation$'
```

Both baseline and fixed source also ran with `GOMAXPROCS=1` and one parallel Python CPU burner. Each contended run retains the exact launcher, every Go JSON event and one-second host load samples. Baseline is `4461c88`; the fixed source contains the idle-reset fix above. Normal and contended runs overlap on the same Mac; external workload is uncontrolled. These are functional share diagnostics, not valid local latency evidence.

At the additional blocker, all four long commands were terminated. **None completed 2,000 attempts.** Each has one additional started, interrupted attempt that is not counted as a completed pass/failure. No failed sample is excluded from the retained logs.

| Source / mode | Completed | Share failures | Rate among completed |
| --- | ---: | ---: | ---: |
| Baseline, normal CPU setting | 670 | 38 | 5.67% |
| Baseline, GOMAXPROCS=1 + burner | 594 | 2 | 0.34% |
| Fixed, normal CPU setting | 480 | 31 | 6.46% |
| Fixed, GOMAXPROCS=1 + burner | 434 | 0 | 0%, **incomplete** |

The fixed normal run's failures are preserved and remain blockers. Its load report is invalid timing (one-minute load 16.20–130.03 on four CPUs), but **no byte-ratio failure is waived as runner starvation**. Instrumented diagnostic batches also remain: abrupt-credit-drop probe 15/200 failures, dispatch-print probe 0/10, readiness/credit-summary probe 6/200. Instrumentation changes scheduling; none is a qualifying run or a retry used to claim success.

## Additional blocker: credit remains owed when the byte window ends

A failing original-test attempt in `probe-summary` records:

```text
classes=[0 31 34 64] lastP3Credit=78643.200000 firstP1Credit=119190.800000 P2Gap=34 credit=34403.600000 provided=786436
P3 during P1 setup lost share credit: P1=122884 total=524292
```

The 256 KiB of P3 earned all **78,643.2 bytes** of credit; it was not reset. All 34 P2 chunks were dispatched while P1 had no eligible chunk (33 before the first P1 grant, one during a subsequent readiness gap). At assertion, **34,403.6 bytes of credit still remain**. This failure differs from the original lost-credit interleaving.

A throwaway deterministic diagnostic forces 34 P2 chunks before P1 readiness, retaining the same pending-demand predicate, credit bound, 512 KiB measurement and allowance. It fails with **122,880 / 524,288 bytes**, while **34,406.4 bytes of credit remain**. Its exact source and output are [retained](artifacts/net-3b-lat3/README.md); the deliberately failing diagnostic is not installed in the product test suite. Temporary product instrumentation is removed.

With work conservation, the 256 KiB P3 plus 34 unavailable-P1 P2 chunks leave only:

```text
524288 - 262144 - 34 * 4096 = 122880 bytes
```

Even giving every remaining byte to P1 cannot meet `P1 + 4096 >= 0.30 * 524288`: **126,976 < 157,286.4**. Credit is preserved and bounded, but cannot be spent before the fixed byte window closes. Connection readiness and physical-writer eligibility have no bound in this fixture.

[ADR-0010 D8](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md#d8-份额与分块补充2026-12-04回答-v01-354-的未决项) requires work conservation; ruling 3 forbids changing the measurement or allowance. Resolving this remaining case would require architect guidance on readiness/window semantics or holding lower classes while provided P1 is unavailable. No such policy change is made here. This is an implementation/ticket constraint conflict, so the [implementation agreement](https://github.com/outpostos/OutpostOS/blob/main/AGENTS.md) stop rule applies: “发现票面与代码事实冲突时停下，在 issue 下评论说明证据，不自行扩大范围。”

## Criterion mapping and validation

| Ruling 3 requirement | Status / evidence |
| --- | --- |
| 1. Original test, race, 2,000 repetitions normally and under contention; record baseline rate | **Partial.** Both exact commands started; rates and every attempt retained above. Interrupted at blocker before 2,000. |
| 2. Atomic shared demand predicate and deterministic bad interleaving, red then green | **Implemented for the idle-reset race.** Same locked demand snapshot now governs reset/accrual/metering. Committed real-write regression red 14.84%, green 30.47%, twenty race repetitions. Additional readiness case remains unresolved. |
| 3. Zero failures in 2,000 contended repetitions, then ten complete hosted jobs, every sample within budget | **Not met.** Fixed contention stops at 0/434; fixed normal run still fails. No ten-job qualification dispatch, rerun, sample waiver or qualification claim. |
| Budgets, allowance, measurement | **Unchanged.** Workflow, original test and all existing deadlines/admission/chunk/share settings are unchanged. |

Formatting, five Python classifier tests, `go build ./...`, `go vet ./...` and agent build pass. The full local agent race matrix is **incomplete/invalid timing**: the monitored one-minute load is **35.62–130.03 on four CPUs**. Its retained failures include both four-agent timing fixtures and existing chrony readiness/dwell tests; it is interrupted before the remaining packages complete. The chrony failures concern existing timing/dwell tests, not the opt-in Linux NTS daemon gate. No complete local HTTP/agent matrix, Linux chrony/NTS execution or hosted ten-job result is claimed. All owned test processes and CPU burners are stopped. No unrelated fixtures, dependencies, VM services, baseline or architecture decisions are changed.

All logs, load reports, diagnostic source, original/sanitized hashes and sizes are in the [durable evidence index](artifacts/net-3b-lat3/README.md) and [manifest](artifacts/net-3b-lat3/manifest.json). Each file is at most 1 MiB. Prior LAT/LAT2 evidence remains intact. Existing PR #108 stays non-draft and unmerged; architect follow-up is required.

Refs outpostos/OutpostOS#57, outpostos/OutpostNet#107.
