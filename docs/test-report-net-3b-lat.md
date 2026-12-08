# NET-3B-LAT: hosted latency attribution and isolation

Historical report. [Architect ruling 2 and NET-3B-LAT2](test-report-net-3b-lat2.md) accept the hosted latency results, classify the overloaded Mac run as invalid timing, and authorize the port-fixture/CI follow-up. The historical logs and original verdicts below remain preserved.

Scope: the [2026-12-08 architect ruling](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7520482164)
on existing PR #108. P0 <=500 ms, small P1 <=1 s and native backlogged
P1 share >=30% (one existing chunk allowance) remain the gates. The
[scale and VM blockers](test-report-net-3b-vm.md) remain separate work.

## Measurement and red evidence

The real four-agent tests log `NET-3B-LAT sample` JSON for every small P0/P1
exchange, including errors and measurement-window cancellation. Each sample
carries UTC start, monotonic wall duration, process user+system CPU delta and
CPU/wall ratio, runner nproc, runtime CPU count and GOMAXPROCS, load before/after,
and interval deltas of Go's `/sched/latencies:seconds`. Nonempty histogram
buckets have lower-inclusive, upper-exclusive bounds in seconds. Process
counters cover all four in-process agents. Overlapping samples share process
activity; a large histogram bucket alone does not excuse a failed assertion.
Latency assertions also run for samples interrupted at the window boundary.

The initial instrumented [diagnostic run](https://github.com/outpostos/OutpostNet/actions/runs/48085789894)
passes. The following fixed [ten-job qualification batch](https://github.com/outpostos/OutpostNet/actions/runs/48087076442)
is **red: six pass, four fail**. Same-peer P0 maxima are 775.403, 742.798,
516.330 and 580.168 ms in attempts 1, 3, 5 and 8; attempt 1 also reaches
1.064363 s for small P1. No run is discarded or manually rerun. All 4,808
P0/P1 samples from both four-agent fixtures are retained in the
[batch manifest](artifacts/net-3b-lat/batch-1/summary.json).

Those aggregate histograms did not establish request-level attribution.
Temporary Go execution traces split dialing, framing, permit waiting and
physical writes, and retain goroutine state transitions. A single
[traced diagnostic](https://github.com/outpostos/OutpostNet/actions/runs/48088681084)
passes. A fixed [traced batch](https://github.com/outpostos/OutpostNet/actions/runs/48090018895)
then captures these failing same-peer P0 requests:

| Attempt | P0 wall | CPU / wall | Outbound runnable total / response-ready delay | Permit waits | Physical writes |
| --- | --- | --- | --- | --- | --- |
| 5 | 512.348 ms | 1.938 cores | 21.543 / 19.998 ms | 10.462 ms | 0.076 ms |
| 10 | 525.708 ms | 2.691 cores | 111.977 / 35.637 ms | 1.212 ms | 0.051 ms |

Both runners report nproc=4 and GOMAXPROCS=4. Attempt 5 records process CPU
0.992953 s over 0.512348 s wall and load `1.71 0.78 0.30`, with 7/325 to
9/325 runnable/total tasks. Attempt 10 records CPU 1.414504 s over 0.525708 s
wall and load `1.89 0.78 0.30` -> `2.38 0.90 0.34`, with 6/311 -> 7/311 tasks.
The adjacent scheduler histograms remain in each sample.

In each case the response reader becomes runnable after its final network
wait, but does not run for another 19.998 / 35.637 ms; once scheduled it
finishes reading within 0.103 ms. These response-ready scheduling delays alone
cover the 12.348 / 25.708 ms overruns. Subtracting just that terminal delay
would give 492.350 / 490.071 ms. Together with the adjacent scheduler/CPU/load
evidence and short permit/physical writes, this supports runner starvation
for these captured outliers. This does not retroactively classify every
historical untraced failure.

The [trace manifest](artifacts/net-3b-lat/traced-batch/summary.json) retains all
ten attempts and original hashes, including the separate `TestColdStartFromCache`
failure in attempt 6 and the other fixture's P0 violations. The two
[attempt 5](artifacts/net-3b-lat/traced-batch/attempt-05-P0-critical-path.txt) and
[attempt 10](artifacts/net-3b-lat/traced-batch/attempt-10-P0-critical-path.txt)
event extracts retain task/region bounds and every state transition of the
outbound goroutine during the request. The terminal `Waiting->Runnable` and
`Runnable->Running` timestamps reproduce the response-ready delays directly;
summing all `Runnable` intervals reproduces the totals. Trace tasks 863 / 884 identify the respective
outbound exchanges. Temporary product trace instrumentation is removed.

## Change and qualification protocol

CI runs the complete race suite with `-p 1`, so other packages cannot compete
with the four-agent fixture. These tests have no `t.Parallel` siblings.
This is the ruling's allowed isolation remedy; GOMAXPROCS already matches
nproc and is unchanged. No `pkg/peer` runtime change remains from this step.
All producer counts, peers, requests, payloads, admission rules, deadlines,
45-second window, pacing, chunks, latency assertions and native share gates
retain their original values.

The agent matrix contains exactly ten predefined attempts, each running the
full job including chrony/NTS, formatting, vet, all race tests and agent build.
`fail-fast: false` preserves siblings when one fails. There is no retry loop.
CI uses `-json` and pipefail, retains the complete test log on success/failure
for 90 days, and names artifacts by transport, matrix attempt, run ID and
workflow attempt. All samples are tested; no latency is subtracted from the
assertions and no scheduler-based waiver is implemented. Any qualification
failure reopens attribution. The final qualification result and job links
are recorded on [PR #108](https://github.com/outpostos/OutpostNet/pull/108).

Reproduce locally (use TMPDIR=/tmp on macOS):

```sh
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 -p 1 -json ./...
```

Both complete local Mac HTTP/agent race suites, build, vet and formatting pass
with the permanent Go changes. Real chrony/NTS requires Linux and is checked
by hosted jobs; no Linux environment or chrony is available on this Mac.
The later local trace reproduction during load >23 on four CPUs is a retained
failed diagnostic, not qualification evidence. No e5box or VM access occurs
in this step. VM A/B scale attribution remains gated on OutpostLet#147.

Refs outpostos/OutpostOS#57, outpostos/OutpostNet#107.

## Final scope stop

On product/test head `da45da0`, the [isolated hosted batch](https://github.com/outpostos/OutpostNet/actions/runs/48092924143)
passes every latency/share gate in all ten attempts: **4,879 samples**, maximum
P0 **399.588 ms**, small P1 **671.042 ms**, minimum native share **30.01151%**.
The complete agent jobs finish **9/10**. Attempt 10 fails the separate
`TestObservationReportsNetAndServiceFactsThroughRangeContract` at
`observation_test.go:31`: service-entry port bind returns `address already in use`.
The [complete batch manifest](artifacts/net-3b-lat/isolated-batch/summary.json)
retains every attempt and sample, and the
[failure excerpt](artifacts/net-3b-lat/isolated-batch/attempt-10-observation-failure.txt)
retains the exact failure. HTTP and Workers pass. `gh pr checks 108` confirms
the agent failure; CI is not claimed green.

The additional local full `-p 1` agent gate also finishes red: P0 reaches
863.536 ms and small P1 1.824657 s while one-minute load reaches 92.82 on
four CPUs; `TestReconnectReplacesRegistration` also hits its existing 5s QUIC
connection timeout. All limits remain asserted. This local failure is not
waived or rerun; its [summary](artifacts/net-3b-lat/local-isolated-agent-summary.json)
and [complete sanitized log](artifacts/net-3b-lat/local-isolated-agent-failure.txt.gz)
retain all 395 emitted samples. Earlier full local HTTP/agent passes remain
separate evidence, not a replacement for this failed gate.

Under the requested scope stop, implementation stops here: the unrelated
observation/QUIC fixtures and external Mac workload are not changed. Full
qualification remains blocked pending architect follow-up. This evidence-only
commit does not erase the tested head's failed gates; any automatic subsequent
checks are not a manual retry or a claim of completed qualification. All new
commits use noreply identities. The PR remains unmerged and #107 remains open.
