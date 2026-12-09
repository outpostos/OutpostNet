# NET-114R: combined scheduler and resident-connection qualification

All three requested hosted qualification gates pass on the combined source.
The local full-suite gate remains blocked by the functional failures below.

PR #114 is rebased onto main `4c3caa8f234c4d3427e08eca0b9d7f26da614d85`
(merged #113 / ADR-0010 D10). The qualified combined source is
`63f0fa2aac149f837be486ee17e5539ecc21d02c`. The final evidence commit preserves
all 432 recorded Go/dependency/workflow/Makefile/harness hashes.

Only `docs/egress-scheduling.md` conflicted. The resolution retains the resident
connection explanation and scheduler report links. All six original commits
were rebased; signed P1 balance preservation, bounded P2 frame ordering,
cancellation checks, raw framing and authenticated resident sessions coexist.
`git range-diff` and source provenance are in the [integration record](artifacts/net114r/integration.json).
No additional product, test, workflow, dependency or budget changes were made.

The two original deterministic scheduler regressions fail on the exact campaign base
with its raw framing: the busy-peer test selects `p1` instead of `page`, and the
bounded page test reaches its unchanged three-second deadline. Both pass on the
combined source. The old frame-test comment refers to the former base64 framing;
raw 17 ×768 KiB frames still require at least 3.1875 seconds under chunk rotation,
above that deadline. The test itself is unchanged. The [red/green logs](artifacts/net114r/local/retention.json)
retain both executions; these functional checks are separate from timing qualification.

## Hosted full suites

[agent-ten 48215829198](https://github.com/outpostos/OutpostNet/actions/runs/48215829198)
passes **20/20 full jobs**, ten per transport, run attempt 1. All build, vet,
format, Python, agent-build and real chrony/NTS gates pass. All **9,912** emitted
P0/small-P1 samples meet the unchanged budgets; every large-page producer completes.

| Full-suite selector | Class | Samples | p50 ms | p99 ms | Max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP | P0 | 3,356 | 16.965159 | 27.507143 | 28.976057 |
| HTTP | small P1 | 1,600 | 312.512832 | 497.392196 | 536.775502 |
| agent | P0 | 3,356 | 16.989864 | 27.297589 | 33.551616 |
| agent | small P1 | 1,600 | 313.457394 | 506.082631 | 530.166265 |

Nearest-rank percentiles include every emitted sample and boundary cancellation.
Selectors cover the state/delivery transport; both latency fixtures use agent/QUIC.
P1 samples are the periodic 8 KiB controls. Large P1 pages report completion
counts rather than per-call latencies. No cancelled exchange is called a remote response.

The largest per-job fresh-socket dispatch p99 is **4.828413 ms**, below 5 ms;
all twenty n=100 regressions and allocation bounds pass. Every full-suite native
share assertion passes the original 4,096-byte allowance. The minimum across all
eligible-window assertions is **159,838/536,670 =29.783293271%** in both modes:
`159838+4096 =163934 >=0.30*536670 =161001`.
The four-agent minimum is **5,890,911/19,639,888 =29.994626242%** for HTTP and
**5,890,919/19,639,998 =29.994498981%** for agent; both also pass the same allowance.
These raw ratios are retained, without rounding them up to 30%.

## Fixed share stress

[share-stress 48215843511](https://github.com/outpostos/OutpostNet/actions/runs/48215843511)
passes **12,000/12,000 executions**, zero failures: all three original regressions
complete 2,000/2,000 in both normal mode and `GOMAXPROCS=1` with a CPU burner
pinned to the same CPU. The unchanged commands use `-race -count=2000`.
All 8,000 native share assertions pass; minimum **159,744/524,288
=30.46875000%**. Every execution and both runner records are retained.
Both modes are run attempt 1; no retry, sample exclusion, deadline, eligibility,
share-credit or 4,096-byte allowance change is used.

## First-P0 startup and connection recovery

[startup-resident 48215853411](https://github.com/outpostos/OutpostNet/actions/runs/48215853411)
runs twenty shards ×100 alternating pairs of fresh Go 1.25.0 race processes,
using the unchanged #111 first-response harness and offered load. `pr` is the
combined source; `main` is the historical legacy control `fe0683b7`, not current main.
Every combined-source attempt also runs the real 6 Mbit/s QUIC/inner-TLS recovery
fixture, charging 28 bytes of IPv4/UDP overhead per datagram.

| Source/measurement | n | Failures | p50 ms | p99 ms | Max ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Combined first P0 | 2,000 | 0 | 23.872323 | 36.586662 | 46.732052 |
| Legacy first P0 | 2,000 | 31 overruns | 307.310075 | 518.095959 | 587.064436 |
| Combined recovery → ready | 2,000 | 0 | 31.044408 | 62.478679 | 64.951596 |
| Combined native connection setup | 6,000 | 0 | 7.684527 | 12.255062 | 18.088302 |

The combined source has zero test failures, missing responses, integrity errors,
first-P0 overruns or recovery failures. All 2,000 first-P0 calls return remote
responses. The paired Actions run is **failure** because the legacy control has
31 unchanged-budget failures across six shards; these are retained as failures.
No failed job was retried. Diagnostic P1 calls cancelled at the first-P0 boundary
remain in the logs and are not used as P1 acceptance evidence. Full suites above
supply the small-P1 evidence. Every native setup/reconnect record is retained.

## Local gates and scope limit

Go 1.25.0 Mac all-package build/vet, formatting/diff, Python gates and agent
build pass. Both complete local transport race suites run once with `-p 1` and
exit 1. Timing is invalid under [#107 ruling 2](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7522365215):
HTTP load1 is **4.625–116.608** on four CPUs; agent load1 is **2.745–7.000**.
All 908 emitted local P0/small-P1 samples have zero latency overruns, but that
does not qualify local timing or turn either failed suite into a pass.

- HTTP reports a data race in `ManagedClient.Connect` writing `mc.cancel`
  (`pkg/tunnel/lifecycle.go:198`) against `Close` reading it (`:485`) during
  `TestPeerResidentMembershipRecovery`. The lifecycle and recovery-fixture
  sources are byte-identical to main. A separate 20-execution exact-main probe
  does not reproduce the race; it is not evidence that the captured race is safe.
- HTTP's fresh-socket dispatch p99 is **5.930110 ms** (max 15.258426 ms),
  with 7,633,856 allocated bytes / one GC. This overloaded timing fails its
  assertion and remains invalid timing. All twenty hosted dispatch gates pass.
- Agent reports `TestResyncLossAcrossProcesses` at
  `resync_multiprocess_test.go:50`: **child did not start**. That fixture is
  byte-identical to main and passes in every full hosted qualification job.

The race and child-start failure remain **functional failures**, with no
starvation waiver. This ticket permits repairs only when a budget fails;
no hosted budget fails, and no lifecycle/process-fixture repair is added.
**The required local full-suite gate remains blocked and needs architect
follow-up.** Hosted qualification does not claim a local full-suite pass.
Complete logs, all local load samples, red/green regressions and the negative
main race probe are retained in [local evidence](artifacts/net114r/local/retention.json).
Linux real chrony/NTS passes on hosted runners; actionlint is unavailable locally.

## Evidence and reproducibility

[Evidence and replay](artifacts/net114r/README.md) retain every full-suite event,
latency sample and scheduler/CPU attribution record, native submitted-but-ineligible
wait metric, setup/reconnect record, stress execution and startup attempt.
[Source hashes](artifacts/net114r/source-hashes.json) cover all 432 existing Go,
dependency, workflow, Makefile and harness files. The startup archive/member
hashes verify, and retained startup replay reproduces the downloaded summaries
exactly. Each evidence file is below 1 MiB; only local filesystem paths are sanitized.

The historical four-node reproduction and deterministic scheduler fix evidence
remain in [NET-112](test-report-net112.md). [NET-114Q](test-report-net114q.md)
is the historical pre-#113 qualification; its integration boundary is resolved
by this rebase. Replication zero-progress is #115. No e5box/VM access, dependency
bump, baseline promotion, unrelated-worktree edit, remote configuration change
or merge is performed. All rebased and new commits use noreply emails.

## Main advanced during the fixed campaign

After these batches started, main advanced to `dae5142a4a75e87675cc545dc8a3462c3dc28034`
through state-storage PR #118. [The merge metadata](artifacts/net114r/main-advance.json)
records its changed files. Its changes leave `pkg/peer`, `internal/agent`, the CI
qualification workflow, dependencies and startup/recovery harnesses byte-identical
to `4c3caa8`. The fixed batches retain the exact scheduler/resident combination
at `63f0fa2`; the final PR checks exercise GitHub's merge ref against updated main.
The rebase base above means main at campaign start, containing merged #113.

## Acceptance mapping

| Requirement | Status and evidence |
| --- | --- |
| Rebase #114 onto main containing #113 and preserve scheduler plus ADR-0010 D10 behavior | Complete, base `4c3caa8`, combined source `63f0fa2`; range-diff, source hashes, both original scheduler red→green regressions and twenty complete hosted suites. |
| agent-ten, ten full jobs per transport | Pass 20/20, 1,515 tests /26 packages each; all 9,912 latency samples, page completions, native shares and dispatch gates pass. |
| share-stress, 2,000 repetitions in both modes | Pass 12,000/12,000 executions, all three tests in both modes; all 8,000 share assertions pass. |
| #111 startup batch, 2,000 attempts and zero first-P0 overruns | Pass combined source 2,000/2,000; zero overruns, test failures or missing samples. All 2,000 shaped recovery measurements pass. Legacy paired failures remain red. |
| Report distributions and retain evidence | Complete tables above, machine-readable summaries, full sanitized logs, checksums, native metrics and executable retained replay. |
| Fix only failed budgets, with #107 attribution | No hosted budget fails; no additional product/test/workflow/dependency changes. Scheduler histograms, CPU/wall, nproc, GOMAXPROCS and load remain beside every latency sample. No starvation waiver. |
| Required local CI gates | Build/vet/format/Python/agent build pass; both complete race suites exit 1. Captured race and child-start failure remain unresolved functional blockers. |
| Final PR checks; no merge | Ordinary source checks pass. Final evidence-head checks are recorded on PR #114 and #112 after push; no merge or complete-local-acceptance claim. |
