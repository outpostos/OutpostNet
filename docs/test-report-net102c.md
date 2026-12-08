# NET-102c: HTTP and agent qualification of queue observations

Continues steps 2–4 of the [2026-12-08 architect ruling](https://github.com/outpostos/OutpostNet/issues/102#issuecomment-7530161149)
on existing, non-draft [PR #109](https://github.com/outpostos/OutpostNet/pull/109).
The [NET-102 implementation report](test-report-net102.md) maps the queue
gauges and observation events to their red/green tests. This report records
the required baseline and comparison without changing the implementation,
eligibility, credit, budgets, fixtures, workflow, or dependencies.

**Qualification fails:** main is clean, but rebased #109 has two P0 overruns.
The ruling assigns the regression to #109. Ordinary green PR checks do not
override the failed fixed batch. No latency fix or qualification pass is claimed.

## Fixed batches

The baseline is main `fe0683b7f40796b66a0fe944132df6bc1a78ded2`, containing
#108 (`0ba03ee`) and the merged #110 workflow. Its
[20-job run](https://github.com/outpostos/OutpostNet/actions/runs/48160007919)
completed successfully before the comparison was dispatched.
The rebase preserves all 296 tracked Go/module blob identities from #109.
The rebased comparison head is `4686fbd25d6f495aa17ea0acf2d0944f30c0d459`;
the exact baseline is its merge-base with main. It was dispatched once:

```sh
gh workflow run ci.yml -R outpostos/OutpostNet \
  --ref feat/NET-102-queued-bytes -f qualification=agent-ten
gh run watch 48163889994 -R outpostos/OutpostNet --exit-status
```

[Comparison run](https://github.com/outpostos/OutpostNet/actions/runs/48163889994).
Each batch has ten complete HTTP and ten complete agent jobs, run attempt 1,
with every original result and artifact preserved. There are no retries or
sample exclusions. Both four-agent fixtures contribute every logged sample,
including failed responses and shutdown-boundary samples. P1 probes are
small requests (8 KiB); large 768 KiB producer completions are checked
separately. P50/P99 use nearest rank `ceil(p*n)` after pooling by transport
and class. A successful job alone does not replace the per-sample budget check.

## Baseline distribution

| Transport | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP | P0 | 3317 | 18.566391 | 71.828638 | 453.962431 |
| HTTP | P1 (small) | 1552 | 343.690892 | 590.937575 | 724.388763 |
| Agent | P0 | 3315 | 18.577449 | 80.954634 | 408.729500 |
| Agent | P1 (small) | 1561 | 338.367116 | 579.824694 | 748.653914 |

All **9,745** samples satisfy P0 ≤500 ms / small P1 ≤1 s. All 20 full
jobs pass, including real chrony/NTS, format, build, vet, classifiers and race
tests. All large-page producers complete. Minimum native P1 share is
**30.442384%**, above the unchanged 30% requirement even before applying the
one-chunk allowance. No starvation waiver is used.

## Comparison distribution and decision

| Transport | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP | P0 | 3311 | 18.784707 | 91.436590 | **514.879359** |
| HTTP | P1 (small) | 1558 | 339.877142 | 577.052237 | 731.455729 |
| Agent | P0 | 3311 | 19.070050 | 62.629886 | **510.607445** |
| Agent | P1 (small) | 1553 | 340.072470 | 584.336527 | 716.451271 |

All **9,733** samples are retained. Eighteen full jobs pass and two fail;
both failures are `TestPeerBackloggedPagesWithSamePeerExchanges`. Exactly
two samples exceed their budget, both first P0 requests (`sequence=0`).
Every small P1 sample is within 1 s. All large-page producers complete;
minimum native P1 share is **30.578691%**. All four NET-102 gauge/counter
tests pass in each of the twenty jobs (80 passes).

| Outlier | UTC start | Wall ms | Process CPU ms | CPU/wall | Load1 before → after / CPUs | Largest process scheduler bucket |
| --- | --- | ---: | ---: | ---: | --- | --- |
| [HTTP attempt 7](https://github.com/outpostos/OutpostNet/actions/runs/48163889994/job/147823431500) | 2026-12-08T21:21:59.66814895Z | 514.879359 | 1942.134 | 3.772018 | 0.57 →0.57 / 4 | 67.109–83.886 ms |
| [Agent attempt 8](https://github.com/outpostos/OutpostNet/actions/runs/48163889994/job/147823431911) | 2026-12-08T21:21:54.609643237Z | 510.607445 | 1944.477 | 3.808164 | 1.48 →1.48 / 4 | 16.777–20.972 ms |

Both requests receive a remote response. Full histogram deltas are retained
in the [comparison summary](artifacts/net102c/comparison-summary.json) and
sample files. These process-wide histograms do not identify the critical
goroutine, so no starvation waiver is established. Main has no budget
exceedance in its fixed batch: this does **not** meet the ruling's condition
for opening a separate pre-existing scheduler-defect issue.

The fixture does not call `EnableObservation`; `StartObservation` returns
without a sampler when its address is empty. Its explicit `EgressSamples`
calls occur before the load goroutines start and after they finish. Therefore
periodic `Samples()` contention is not established as this failure's cause.
Send-path enqueue accounting and statistics copying remain under investigation.

## Focused diagnostics

A local, focused `go test -race -count=1 -run
'^TestPeerBackloggedPagesWithSamePeerExchanges$' -trace <trace-file> -json
./internal/agent` passes with valid load (maximum 3.770508 <4), retaining
224 samples: P0 max 217.986181 ms, small P1 max 835.935837 ms. This is a
diagnostic reproduction attempt, not a replacement qualification.

Separate, unmerged diagnostic branches add request-goroutine runtime trace
markers to the test probe and retain complete traces, without changing
product code or budgets. Fixed ten-fixture jobs per label run on
[#109 plus tracing](https://github.com/outpostos/OutpostNet/actions/runs/48166561488)
and [exact main plus identical tracing](https://github.com/outpostos/OutpostNet/actions/runs/48167216111).
These focused fixtures use the agent path under both labels; they do not
qualify HTTP state/delivery or replace either twenty-job batch. The completed
[diagnostic handoff](test-report-net102c-diagnosis.md) retains all additional
batches, including two further startup P0 failures. Causal attribution remains
blocked; no latency fix is claimed.

## Local gates

Format, all five classifier tests, `go build ./...`, `go vet ./...`, and the
Linux/amd64 agent cross-build pass. Both complete local commands run once
with a short temporary directory and one-second load monitoring:

```sh
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 -p 1 -json ./...
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 -p 1 -json ./...
```

| Transport | Original Go exit | Timing verdict | Load1 min–max / CPUs |
| --- | ---: | --- | --- |
| HTTP | 1 | invalid | 2.498535–4.268555 / 4 |
| Agent | 0 | invalid | 1.932617–5.986816 / 4 |

The full agent matrix passes all 26 packages. HTTP passes 25 packages and
fails only `pkg/tunnel/TestIntegrationLargeDataTransfer`: its QUIC connection
times out after five seconds. The same unchanged test passes in the full
agent matrix. The original HTTP failure is retained, without a local full
HTTP pass or unsupported causal attribution. Both local timing verdicts are
invalid under #107 ruling 2; neither is a latency qualification. Neither
matrix has a P0/P1 budget violation.

| Local transport | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP | P0 | 298 | 29.620781 | 122.809967 | 197.746164 |
| HTTP | P1 (small) | 152 | 375.818170 | 608.043802 | 638.228615 |
| Agent | P0 | 300 | 29.568227 | 81.180511 | 147.986835 |
| Agent | P1 (small) | 153 | 371.368167 | 595.041970 | 622.037313 |

[Local summaries](artifacts/net102c/local-summary.json), complete sanitized
logs, load reports and [other gate results](artifacts/net102c/local-gates.json)
retain all outcomes. Linux real chrony/NTS passes in hosted CI; the local
Mac cannot execute that Linux-only check.

## Evidence and reproduction

[Baseline summary](artifacts/net102c/baseline-summary.json) includes all twenty
jobs, per-job distributions, test failures, outliers with complete scheduler
histograms/CPU/wall evidence, native shares and producer completions.
Individual `.tests.jsonl.gz` files preserve complete test events; corresponding
`.samples.jsonl.gz` files preserve all parsed samples. The prior retention
helper sanitizes only machine-specific filesystem paths and records original
and sanitized SHA-256 hashes. Gzip timestamps are deterministic.

```sh
gh run download 48160007919 -R outpostos/OutpostNet -D /tmp/net102c-baseline
gh run view 48160007919 -R outpostos/OutpostNet \
  --json databaseId,url,status,conclusion,headSha,attempt,jobs > /tmp/net102c-baseline-run.json
python3 docs/artifacts/net102c/retain.py /tmp/net102c-baseline \
  /tmp/net102c-baseline-run.json /tmp/net102c-reproduced baseline
```

The parser requires all twenty distinct artifacts and completed jobs for run
attempt 1, checks both classes in both four-agent fixtures, reconstructs Go
JSON Output fragments by package/test, and fails on malformed artifact JSON.
A reference percentile check (1..100 ms → p50=50, p99=99, max=100) and a split
JSON probe retaining a failed test and 503.806171 ms P0 outlier passed before
processing the baseline.

Repeat the download/view/retention commands with run `48163889994`, destination
`/tmp/net102c-comparison` and batch name `comparison` for the second batch.
[Source identities](artifacts/net102c/source-identities.json) permit checking
that the rebase and this report's evidence-only changes preserve the tested
Go/module source. The ordinary post-rebase
[PR run](https://github.com/outpostos/OutpostNet/actions/runs/48163884554)
passes HTTP, agent and real chrony/NTS; Workers also passes. The failed fixed
comparison remains the qualification verdict.

No e5box/VM access, deployment or merge. Range criterion-5 runtime acceptance
remains separate.
