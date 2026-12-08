# NET-3B-LAT hosted evidence

See the [report](../../test-report-net-3b-lat.md) for attribution and scope.
[NET-3B-LAT2 / architect ruling 2](../../test-report-net-3b-lat2.md) supersedes the qualification blocker and overloaded Mac timing classifications below; these historical artifacts remain unchanged.

- [Final isolated batch](isolated-batch/summary.json): all 4,879 samples pass
  latency/share bounds in ten attempts; full jobs finish 9/10 because of the
  retained observation-fixture port collision. Qualification remains blocked.
- [Additional local isolated gate](local-isolated-agent-summary.json): failed
  latency assertions under load up to 92.82 on four CPUs, plus a QUIC timeout;
  complete sanitized log retained without rerun or relaxed bounds.
- [First fixed ten-job batch](batch-1/summary.json): all 4,808 P0/P1 samples,
  six passing and four failed jobs; qualification failed and attribution reopened.
- [Traced diagnostic batch](traced-batch/summary.json): all ten attempts,
  all samples and failures, original log/trace sizes and SHA-256 hashes.
  This batch is diagnostic, not qualification.
- Each `*.samples.jsonl.gz` contains every P0/P1 sample from both real-agent
  fixtures, including interval scheduler histograms. `gzip -dc` reads it.
  Each manifest records the compressed file hash and the original complete
  `tests.jsonl` hash. Samples add the test name for disambiguation.
- [Local race logs](local-agent-race.txt) and [HTTP logs](local-http-race.txt)
  retain the successful complete local gates. The separate
  [local trace failure](local-trace-summary.json) retains its samples and hash.
- The critical-path text files contain original trace event headers, without
  source stacks or local paths. They preserve task/region boundaries and all
  state transitions of the outbound goroutine inside each traced request.

Full Go JSON logs and execution traces are retained as GitHub Actions artifacts
for 90 days. For a manifest's `run_id`, download them with:

```sh
gh run download <run_id> -R outpostos/OutpostNet -D evidence
```

Artifact names are `tests-agent-<matrix-attempt>-<run_id>-<workflow-attempt>`.
Each contains `tests.jsonl`; traced runs also contain `same-peer.trace`.
`go tool trace -d=parsed same-peer.trace` (Go 1.26) reproduces event headers.
Go JSON may split one output line across events: concatenate `Output` fields
per test before parsing sample lines. Machine-specific test filesystem paths are replaced with `<test-path>`.
No sample selection or budget adjustment
is applied to the stored evidence.

The final isolated qualification batch is linked from
[PR #108](https://github.com/outpostos/OutpostNet/pull/108). CI retains every
attempt, including failures, without fail-fast cancellation or manual reruns.
No evidence was written to or retrieved from e5box or its VMs for this step.
