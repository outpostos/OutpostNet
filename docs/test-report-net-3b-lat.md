# NET-3B-LAT: hosted latency attribution

Scope: the [2026-12-08 architect ruling](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7520482164)
on existing PR #108. P0 <=500 ms, small P1 <=1 s and native backlogged
P1 share >=30% (one existing chunk allowance) remain the gates.
The earlier hosted failure and the separate scale/VM blockers remain in
[test-report-net-3b-vm.md](test-report-net-3b-vm.md).

The real four-agent tests now log `NET-3B-LAT sample` JSON for every small
P0/P1 exchange, including errors and measurement-window cancellation. Each
sample carries UTC start, monotonic wall duration, process user+system CPU
delta and CPU/wall ratio, runner nproc, runtime CPU count and GOMAXPROCS,
load before/after, and interval deltas of Go's `/sched/latencies:seconds`.
Only nonempty histogram buckets are printed; bounds are seconds, lower
inclusive and upper exclusive. Process counters cover all four local agents.
Overlapping samples share process activity. Scheduler samples cover runnable
goroutines across the process, so a large bucket alone does not prove that
an individual request was starved. No outlier is automatically excused.
Latency assertions also run for samples interrupted at the window boundary.

CI retains complete Go JSON test logs on success and failure for 90 days,
with names containing transport, workflow run ID and attempt. Pipeline
failures propagate through tee. Attribution and qualification are pending;
a passing diagnostic run does not resolve the earlier uninstrumented failure.

Reproduce locally (use TMPDIR=/tmp on macOS):

```sh
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 -json ./...
```

Refs outpostos/OutpostOS#57, outpostos/OutpostNet#107.
