# NET-130R: combined replication fairness and event-driven reconnect

Qualification source: `1b3fa35f8996786bdeed95ef4a03c74fa24d23af`.
Base: `9c31a97bbfab61abb7127796427a8394ff9035cf` (main including #131 and #133).
PR: [#130](https://github.com/outpostos/OutpostNet/pull/130); issue: [#128](https://github.com/outpostos/OutpostNet/issues/128).

## Conflict resolution

The agent keeps `NewResidentTransportWithPaths` and passes the flow-observer
context to both that constructor and `ServeResidentTunnel`. The resident
constructor retains the event channel and poll policy from #131, and the
client retains the observer context from #130. Path replacement, cancellation
of obsolete attempts, native recovery timestamps, P2 service rotation and
per-exchange accounting therefore coexist. No budgets, retry policy, class
weights or runner selectors change.

The combined-source controlled replay restores only main's old P2 selector,
with the same tracing and readiness barrier. It reproduces in-window
replication failure; the combined selector passes. Replay:

```sh
python3 docs/artifacts/net130r/reproduce-red.py
```

The [original NET-128 report](test-report-net128.md) preserves earlier evidence
and incomplete campaigns. Its old-base qualification status is historical.
This report records the combined code independently.

The old-base [completed startup batch](https://github.com/outpostos/OutpostNet/actions/runs/48949575736)
retains 2,000 candidate attempts with zero failures/overruns (maximum 59.910 ms),
and 361 legacy-control overruns (maximum 770.620 ms). The old-base
[share batch](https://github.com/outpostos/OutpostNet/actions/runs/48960434827)
is green. Those results apply to `0606ea3`, not this combined source.

## Qualification

The three fixed batches were dispatched on the same ref without changing
workflow concurrency, and began concurrently on GitHub-hosted `ubuntu-latest`.
Both runner variables were absent. Every attempt and failure is retained;
no failed cohort is retried to obtain green results.

- [20 complete suites, HTTP and agent](https://github.com/outpostos/OutpostNet/actions/runs/48989186369).
- [Share stress, 2,000 per test in each mode](https://github.com/outpostos/OutpostNet/actions/runs/48989097056).
- [Startup resident, 2,000 paired attempts per source](https://github.com/outpostos/OutpostNet/actions/runs/48989098231).
- [Ordinary CI](https://github.com/outpostos/OutpostNet/actions/runs/48989054212).

| Batch | Combined-source result |
| --- | --- |
| Full suites | PASS: 20/20 complete jobs (10 HTTP, 10 agent), all 26 test packages per job. All required regressions are present in every job, all original commands exit zero and every timing report is PASS. |
| Share stress | PASS: three tests × 2,000 attempts × two modes = 12,000 executions, zero failures. Minimum share 30.46875% in both modes. Valid timing; maximum load 1.296 normal / 1.763 contended, four CPUs. |
| Startup candidate | PASS: 2,000 first-P0 samples, zero overruns, test failures, integrity errors or failed first-P0 responses. p50 33.523 ms, p99 46.951 ms, maximum 56.268 ms against 500 ms. |
| Startup legacy control | 218/2,000 first-P0 overruns and test failures; zero missing samples or failed first-P0 responses. p50 388.934 ms, p99 608.391 ms, maximum 724.689 ms. Pinned source `fe0683b7f40796b66a0fe944132df6bc1a78ded2`. |
| Candidate link recovery | 2,000/2,000 pass; p99 34.058 ms, maximum 46.789 ms against 2 s. All 6,000 connection setup observations retained. |

The paired startup workflow is **red because of the legacy control**. No
candidate failure is hidden by that aggregate status. All twenty shards and
100 pairs per shard are present; all 4,000 original raw-log hashes verify.
The existing first-response-only diagnostic cancels page/P1 producers after
its first P0. Those cancellation results remain in every raw record; this
campaign does not qualify steady P1 or page completion. The complete suites
test those independently. No harness, assertion or budget was changed.

Across the full suites, all **9,957 P0/P1 samples** remain within budget:
P0 maximum **48.669 ms** (6,757 samples), small P1 maximum **532.235 ms**
(3,200 samples). Forty native four-agent share windows have minimum
**30.00940%**; every large-page producer completes. The maximum observed
full-suite load is **3.4234 < 4 CPUs**. See the
[full inventory and audit](artifacts/net130r/final-audit.json).

All campaigns are first attempts, on the same source/ref, and overlapped on
public hosted runners. All 44 executed jobs have `ubuntu-latest` labels and
runner group `GitHub Actions`. No cancellation, failed-cohort retry, sample
exclusion or budget relaxation is used. The only red aggregate campaign is
the paired legacy control described above. No further product fix was needed.

[Complete evidence index, original artifact IDs, source hashes and replay](artifacts/net130r/README.md).

## Local verification

Go 1.25.0; GOMAXPROCS=2; package isolation `-p 1`; short temporary socket paths.
Formatting, 21 Python tooling tests, all-package build/vet, native and Linux
amd64 agent builds pass. All 14 focused test/subtest records pass, including
both replication fixtures, accounting, event replacement, native timestamps,
relay, membership recovery and both SIGKILL/restart roles. Focused timing is
INVALID (maximum load 4.187 on four CPUs); functional exit is zero.
Both complete local HTTP and agent matrices pass all 26 packages (original
exit 0). HTTP timing is INVALID, load 2.447–4.977 on four CPUs. Agent timing
is PASS, load 2.322–3.989, strictly below four CPUs throughout.

Ordinary hosted CI passes both complete suites and real chrony/NTS.
Its additional D10 fixed batch passes 20/20 in each scenario: selected relay
(maximum 25.554 ms), restarting the dialing agent (43.797 ms), restarting the
accepting agent (1,016.399 ms), and membership recovery (33.734 ms). All retain
the 2 s bound and valid load classification. `gh pr checks 130` exits zero.
These fixed 20-attempt regressions remain separate from extended qualification.
Linux real chrony/NTS runs in hosted CI; it is skipped on the Mac.

The final evidence commit changes documentation only. All 458 recorded Go,
dependency, harness and workflow files match the qualified source; the final
PR-head ordinary checks are recorded on the PR and issue.

No e5box, VM or ARC access, baseline promotion, consumer dependency changes,
architecture changes or merge are included.
