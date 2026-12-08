# NET-102c diagnostic handoff: regression remains blocked

The [mandatory qualification report](test-report-net102c.md) is the decision
record: main passes 20/20 full jobs, while rebased #109 fails two of its twenty
jobs at P0 **514.879359 ms** and **510.607445 ms**. Main is clean, so the
2026-12-08 ruling assigns the regression to #109. No fix, starvation waiver,
new main-defect issue, or qualification pass is claimed. All product and
qualification test/workflow source remains unchanged in this evidence PR.

The following additional batches investigate that failure. They preserve every
result and do not replace the original failed batch. HTTP/agent labels in the
focused and startup jobs are workflow labels: the fixture always exercises the
agent/QUIC path. Only ordinary full suites exercise the transport selector.

## Completed diagnostic batches

| Batch | Exact source | Result |
| --- | --- | --- |
| [Focused #109](https://github.com/outpostos/OutpostNet/actions/runs/48166561488) | `aa8f95dc00f0` | 20 fixture executions, all pass |
| [Focused main](https://github.com/outpostos/OutpostNet/actions/runs/48167216111) | `9b8219da0fcf` | 20 fixture executions, all pass |
| [Full-package profiled #109](https://github.com/outpostos/OutpostNet/actions/runs/48168864457) | `5ccaa7125fa0` | 2 jobs × 10 complete agent-package repetitions, all pass |
| [Startup #109](https://github.com/outpostos/OutpostNet/actions/runs/48169974528) | `b5316db52a12` | 200 trials: 198 pass, 2 P0 failures (527.762160 / 533.800846 ms) |
| [Startup main](https://github.com/outpostos/OutpostNet/actions/runs/48169975950) | `9dd52c84f65b` | 200 trials, all pass |
| [Ordinary evidence head](https://github.com/outpostos/OutpostNet/actions/runs/48168081532) | `7d7d18a1e47f` | Full HTTP and agent jobs, real chrony/NTS and Workers pass |

The first two batches use `-race -count=10` on the same-peer fixture with
runtime traces and request-goroutine markers. The third restores the complete
agent package sequence, `-race -count=10`, with runtime traces and CPU/mutex
profiles. It is not twenty fresh full-repository jobs.

The startup harness is only on the diagnostic branches. It preserves setup,
offered load, the first P0 call, its elapsed measurement and the **500 ms**
assertion. Only after measuring/checking that response does it cancel load and
skip the later share/page-completion assertions. This gives a short feedback
loop for the original `sequence=0` symptom, not a qualification fixture. Each
job runs exactly 100 trials without tracing/profiling. Every P0 and P1 sample,
including intentionally cancelled P1 calls, is retained. No sample is excluded.

## Distributions

Nearest rank `ceil(p*n)`, every logged sample. P1 is the small-request probe.

| Batch / label | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| focused-comparison-agent | P0 | 1636 | 20.512861 | 129.028733 | 457.217804 |
| focused-comparison-agent | P1 | 773 | 349.735151 | 649.504374 | 732.229555 |
| focused-comparison-http | P0 | 1639 | 19.810637 | 126.225429 | 458.205353 |
| focused-comparison-http | P1 | 777 | 343.860965 | 636.881610 | 692.375330 |
| focused-baseline-agent | P0 | 1636 | 20.087118 | 150.575524 | 493.912727 |
| focused-baseline-agent | P1 | 775 | 345.764667 | 628.069670 | 730.272946 |
| focused-baseline-http | P0 | 1636 | 21.765020 | 154.499935 | 439.028769 |
| focused-baseline-http | P1 | 778 | 342.126532 | 687.057205 | 801.899792 |
| full-profiled-comparison-agent | P0 | 3333 | 18.941442 | 33.356504 | 307.985711 |
| full-profiled-comparison-agent | P1 | 1561 | 332.978124 | 564.816903 | 624.129657 |
| full-profiled-comparison-http | P0 | 3326 | 19.237584 | 38.223088 | 322.760040 |
| full-profiled-comparison-http | P1 | 1560 | 335.159785 | 554.913950 | 626.118029 |
| startup-comparison-agent | P0 | 100 | 333.358325 | 527.762160 | 533.800846 |
| startup-comparison-agent | P1 | 396 | 349.357096 | 530.582648 | 581.604380 |
| startup-comparison-http | P0 | 100 | 247.029722 | 353.241528 | 368.376715 |
| startup-comparison-http | P1 | 400 | 243.283317 | 354.880723 | 379.637874 |
| startup-baseline-agent | P0 | 100 | 260.388618 | 349.639597 | 352.519083 |
| startup-baseline-agent | P1 | 396 | 260.273680 | 351.675612 | 385.803215 |
| startup-baseline-http | P0 | 100 | 306.487168 | 435.308034 | 444.817868 |
| startup-baseline-http | P1 | 400 | 298.639625 | 454.789840 | 471.366789 |
| ordinary-evidence-head-agent | P0 | 332 | 19.778312 | 75.914020 | 296.247566 |
| ordinary-evidence-head-agent | P1 | 156 | 332.282590 | 590.392136 | 617.402265 |
| ordinary-evidence-head-http | P0 | 330 | 19.503220 | 85.819226 | 234.265630 |
| ordinary-evidence-head-http | P1 | 156 | 334.484433 | 534.934325 | 561.511962 |

## Findings and limits

1. **Periodic sampling is absent from the failing fixture's load window.** It
   does not enable observation; explicit `EgressSamples()` calls bracket the
   load goroutines. Sampling contention is not established as the cause.
2. **The unprofiled startup harness is red-capable on hosted Linux.** The #109
   agent-labelled job has two P0 overruns; the matching main jobs have none.
   This supports retaining the ruling's #109 ownership and does not establish
   which changed operation causes the tail.
3. **Profiling did not capture a failing hosted request.** All focused traced
   fixtures and both complete-package profiled jobs pass. Their green results
   do not override the unprofiled failures or establish a causal repair.
4. **A caller trace alone does not identify the remote critical path.** The
   slowest passing focused request (GoID 4087, 457.217804 ms) spends
   444.853888 ms waiting and 12.064384 ms runnable. A failing local profiled
   request (GoID 19513, 525.559355 ms) spends 521.665280 ms waiting and
   0.409024 ms runnable. These are the socket callers; the corresponding
   agent/remote handler critical path is still unattributed. Neither trace
   establishes a hosted starvation waiver.
5. **The counter-copy experiment is not a supported latency fix.** #102 grows
   `EgressSample` from 88 to 104 bytes. An isolated representation experiment
   stores a private 64-byte counter value and constructs labelled/gauged
   snapshots on read. Its public peer/observation tests pass. In a Go 1.25.0
   race microbenchmark, the median map update changes from 316.2 to 285.0 ns
   (about 31 ns/update). This quantifies a small copying cost, not the cause of
   a 10–34 ms overrun. The experiment is retained as a patch and is **not**
   shipped in #109. The enqueue probe is also retained; its nonisolated local
   timings do not establish a stable regression or qualify latency.

The diagnostic conclusion is a blocker, not a fix. A causal test or P0 stage
attribution that survives reproduction is missing. Changing scheduling or
connection/encoding behavior without that evidence would expand the fix beyond
what these findings justify. Per the requested stop-on-block instruction,
#109 remains blocked for architect follow-up. Main still has no observed
budget exceedance in either its fixed qualification or these diagnostics,
so the ruling's separate pre-existing-defect issue condition has not fired.

## Local Go 1.25.0 reproduction

Hosted logs confirm `go version go1.25.0 linux/amd64`; the initial local full
matrices used Go 1.26.1. Both additional local batches explicitly use
`GOTOOLCHAIN=go1.25.0`, short temporary paths and one-second load monitoring.

- Unprofiled startup: 100 trials, 97 passes, 3 failures: P0 506.732842 ms and
  two QUIC startup timeouts. Original Go exit 1; timing **invalid**, load up
  to 7.853516 on four CPUs.
- Profiled startup: 100 trials, 98 passes, 2 failures: P0 525.559355 ms and
  one QUIC startup timeout. Original Go exit 1; timing **invalid**, load up
  to 5.655273 on four CPUs. The profiled failure's own load1 is 5.63.

These local outcomes are diagnostic evidence, not hosted qualification or an
attribution waiver. The original full local HTTP failure and agent pass remain
in the mandatory report.

| Local batch | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| startup-local125 | P0 | 98 | 163.783804 | 506.732842 | 506.732842 |
| startup-local125 | P1 | 392 | 169.657028 | 535.167388 | 626.628509 |
| startup-local125-profile | P0 | 99 | 150.806953 | 525.559355 | 525.559355 |
| startup-local125-profile | P1 | 396 | 163.121645 | 454.098741 | 486.161501 |

## Retained evidence

[Per-batch summaries](artifacts/net102c/diagnosis/summary.json), all diagnostic
JSON logs/samples, load reports, source/run metadata, caller state timelines,
benchmark source/output and the rejected compact-counter patch are retained
under `docs/artifacts/net102c/diagnosis/`. Each summary preserves original and
sanitized hashes. Files larger than 1,000,000 bytes are split into numbered
parts: concatenate parts before decompressing. Only machine-specific paths are
sanitized; results and timing values are preserved.

Raw hosted trace and CPU/mutex profile binaries remain in the named run's
90-day Actions artifacts, with their sizes and SHA-256 hashes in the summaries.
They are not copied into git. For example:

```sh
gh run download 48168864457 -R outpostos/OutpostNet -D /tmp/net102c-full-profile
# Choose either downloaded job's cpu.pprof, mutex.pprof or egress.trace:
go tool pprof -top /tmp/net102c-full-profile/tests-agent-1-48168864457-1/cpu.pprof
go tool trace /tmp/net102c-full-profile/tests-agent-1-48168864457-1/egress.trace
```

`retain-diagnosis.py` maps the six download directories to their run IDs and
reproduces the diagnostic distributions from complete `tests.jsonl` files.
`trace-window.py` records the caller-state extraction; the local raw profiles'
identities are in `local-profiles.json`. Reproduce the rejected microbenchmark
by decompressing `compact-counter-experiment.patch.gz` and applying the patch
to diagnostic source `b5316db`, installing the
retained benchmark text as a temporary `pkg/peer/*_test.go`, and running
`GOTOOLCHAIN=go1.25.0 go test -race -run '^$' -bench '^BenchmarkNET102CounterValue$' -benchtime=1s -count=5 ./pkg/peer`.
The patch is not part of the product diff.

No e5box/VM access, deployment or merge. No new runtime dependency, contract,
budget, D8 eligibility or P1-credit change. Diagnostic branches are separate
and unmerged; PR #109 remains non-draft. Range criterion-5 runtime acceptance
remains separate.
