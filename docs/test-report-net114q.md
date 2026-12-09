# NET-114Q: hosted qualification of PR #114

This report applies only to the [2026-12-08 architect disposition on #112](https://github.com/outpostos/OutpostNet/issues/112#issuecomment-7537052378).
**Both requested hosted gates pass.** PR #114 now has a separate integration
conflict with main after #113 merged during this campaign; see the boundary
below. This report qualifies the existing scheduler fixes on non-draft [PR #114](https://github.com/outpostos/OutpostNet/pull/114), source
`9732a8ea3f6b8902d365999c860ff581280d1d04`. Product, test harness, dependency and
workflow sources are unchanged by NET-114Q. The earlier deterministic red→green
regressions remain in the [NET-112 report](test-report-net112.md).

## Hosted full jobs

The fixed [agent-ten run 48205335678](https://github.com/outpostos/OutpostNet/actions/runs/48205335678)
passes **20/20 full jobs**, ten HTTP and ten agent, on run attempt 1. Every job
passes build, vet, formatting, Python checks, full race suite, agent build and
real Linux chrony/NTS. All **9,719** instrumented latency samples are within the
unchanged limits, including all measurement-boundary cancellations.

| Full-suite mode | Class | Samples | p50 (ms) | p99 (ms) | Max (ms) | Limit (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| HTTP | P0 | 3,313 | 19.140783 | 29.077814 | 452.677242 | 500 |
| HTTP | small P1 | 1,546 | 347.985305 | 583.278289 | 665.339286 | 1,000 |
| agent | P0 | 3,311 | 19.522145 | 27.694042 | 369.202000 | 500 |
| agent | small P1 | 1,549 | 344.610263 | 585.196554 | 660.828162 | 1,000 |

Percentiles use nearest rank: sort every emitted sample, select index
`ceil(p*n)-1`. P1's instrumented distribution covers the four periodic 8 KiB
small-P1 producers. Large P1 pages have completion counts, not per-call latency
samples, so no large-P1 percentile is inferred. The HTTP/agent labels select
the full-suite transport mode; both real agent egress fixtures use agent/QUIC
in either suite. These are separate full-suite runs, not an HTTP-versus-QUIC
wire benchmark.

Minimum native eligible-backlog share across each mode's twenty four-agent
fixture measurements:

| Full-suite mode | Minimum P1 bytes / total bytes | Share |
| --- | ---: | ---: |
| HTTP | 6,142,391 / 20,421,344 | 30.078289656% |
| agent | 5,974,451 / 19,855,950 | 30.088970812% |

Across **all** native eligible-backlog lower-bound assertions in each full-suite
mode, the minimum raw ratio is **151,560 / 507,912 = 29.839814771%**, from
`TestEgressP1ShareDuringConnectionPreparation`. It passes the original one-chunk
allowance: `151560 + 4096 = 155656 >= 0.30 * 507912 = 152373.6`. This raw minimum
is retained separately from the four-agent measurement above; no budget fails
and no sample is removed.

Every large-page producer completes at least one remote exchange. The complete
logs also retain the separate public peer fixture's producer counts and all
native submitted-but-ineligible cumulative/max timings. Share uses ADR-0010 D8's
eligible-chunk definition and the original 4,096-byte allowance. Setup bytes
remain outside this window. The failed-preparation regression's whole-window
upper-bound measurement is identified separately in the summaries.

No sample is dropped: HTTP includes fourteen boundary socket timeout samples;
agent includes fifteen boundary socket timeout samples and one closed-socket
sample. They are in the percentiles, attribution logs and original test results.
The unchanged fixtures check latency before the end-of-window condition, then
retain cancellation results without treating them as successful remote responses.
There are 4,845 HTTP and 4,844 agent `remote-response` samples; no earlier failed
exchange or latency violation is relabelled.

## Fixed share stress

The [share-stress run 48205325288](https://github.com/outpostos/OutpostNet/actions/runs/48205325288)
uses the identical source, run attempt 1. **Both modes pass, zero failures:**
each of the three share regressions completes 2,000/2,000 in each mode,
**12,000/12,000 test executions**. The 8,000 logged native share assertions all
pass; their minimum raw share is **159,744 / 524,288 = 30.46875%**.
Each runs all three existing share regressions with `-race -count=2000`; the
contended mode pins the test and a CPU burner to the same CPU with
`GOMAXPROCS=1`. Every start/pass/output and both runner metadata files are retained. No retry, changed
budget, changed timeout, sample exclusion or budget waiver is used.

## Local validation and attribution

Local all-package build, vet, formatting, agent build and Python checks pass.
The complete HTTP race suite exits 1: `TestRelayHopLimitExceeded` has a 5-second
QUIC dial timeout, `TestRunReportsEntryBindError` reports the bind error only
after a 5-second peer dial timeout, and `TestAddressChangeMovesRegistration`
reports `AcceptedPeers = [], want [node-a]` after 5.07 seconds. Its 435 emitted latency samples and all failures are
retained. Monitored one-minute load is 4.745–26.599 on four CPUs, so local timing is **invalid** under
[#107 ruling 2](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7522365215).
This is not a local full-suite pass, and the non-latency assertions remain visible.
The complete local agent suite also exits 1: `TestProcessCrashBoundaries/send`
and `/ack` fail at `process_test.go:74` with `invalid character 'P' after
top-level value`. These functional fixture failures remain failures.
Its 4-CPU load is 3.659–21.387, so timing is invalid;
all emitted samples and both failures are retained. Both local suites have zero
emitted P0/small-P1 latency violations, which does not make their timing valid. Linux real chrony/NTS runs in hosted jobs;
actionlint is unavailable locally. No local stress qualification is claimed.

[#107 ruling 1](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7520482164)
requires scheduler/CPU evidence before attributing a hosted latency violation to
runner starvation. Every hosted latency sample retains the existing Go scheduler
histogram deltas, process CPU/wall, nproc, GOMAXPROCS and before/after load.
No hosted latency violation needs attribution here. Byte-ratio failures would
remain scheduler defects under ruling 3; none occurs in either full jobs or fixed stress.

## Acceptance and evidence

| Disposition requirement | Status / evidence |
| --- | --- |
| agent-ten: ten full hosted jobs per transport, unchanged bounds | Pass, all twenty complete jobs and 9,719 samples; [run metadata](artifacts/net114q/agent-ten.json), per-job summaries and full logs. |
| share-stress: 2,000 repetitions, both modes, zero failures | Pass, 12,000/12,000 executions; 8,000 native share assertions, minimum 30.46875%; [run metadata](artifacts/net114q/share-stress.json), both complete logs and summaries. |
| Report P0/P1 p50/p99/max per transport and minimum share | Complete distributions and all native minima above; [machine-readable summary](artifacts/net114q/summary.json). |
| Fix only if a budget fails, with #107 attribution | No budget fails in either batch; no product or test changes. |
| Preserve disposition boundaries | Replication progress belongs to #115. Resident connections belong to the independent #111 run. No e5box/VM access, dependency bump, baseline promotion or merge. |

[Evidence directory and replay instructions](artifacts/net114q/README.md) retain
complete sanitized logs, every sample, original/sanitized hashes, Actions metadata,
local load records and the parser. Qualified source hashes cover all 418 Go,
dependency, workflow, Makefile and test-harness files. Final evidence commits
must preserve them. Historical NET-112 VM and local failures remain historical
evidence; this report makes no new complete-Range or replication acceptance claim.

## Integration boundary after NET-111

The architect merged PR #113 at 2026-12-09 01:43:48 UTC while these fixed
batches were running. Main is now `4c3caa8f234c4d3427e08eca0b9d7f26da614d85`.
These batches retain `9732a8e` as their source. The final evidence-only head
preserves its 418 Go/harness source hashes. GitHub reports
`mergeable=CONFLICTING`, `mergeStateStatus=DIRTY` ([snapshot](artifacts/net114q/pr114-integration.json)).
These results qualify the exact scheduler source above; they do not qualify
the combined NET-111/NET-112 source.

This run's explicit scope permits fixes only for budget failures. None failed,
so source integration is left for architect follow-up. Final evidence-head
`gh pr checks` results are recorded on PR #114 and #112; no final-head green
CI or merge-ready claim is made. Both requested hosted batches remain fully
retained and passed. No merge or rebase is performed.
