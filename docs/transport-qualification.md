# HTTP and agent qualification (NET-102b)

Runner selection and timing validity now follow [CI runners and gates](ci.md).
References below to hosted job counts describe matrix size; self-hosted jobs
use the same counts sequentially, and overloaded timing cannot qualify.

The [2026-12-08 architect ruling on #102](https://github.com/outpostos/OutpostNet/issues/102#issuecomment-7530161149)
requires both transports in the fixed qualification batch. The CI workflow's
historical input name `agent-ten` now means **HTTP × 10 and agent × 10**.
The nightly schedule uses the same 20-job matrix. Ordinary pull requests and
main pushes run one full HTTP job and one full agent job. Manual `share-stress`
still runs only its two fixed stress jobs.

Every full job retains its complete race-test JSON, including failed samples,
under `tests-<transport>-<attempt>-<run_id>-<run_attempt>` for 90 days. The matrix
has `fail-fast: false`; preserve all attempts and do not retry failures to
obtain qualification. P0 ≤500 ms, small P1 ≤1 s, D8 share ≥30%, and the existing
one-chunk allowance remain the acceptance limits.

## Baseline and comparison sequence

1. The architect merges the separate workflow PR after ordinary checks pass.
2. Verify main contains `0ba03ee` plus that workflow change; record its exact SHA.
   Dispatch once:

   ```sh
   gh workflow run ci.yml -R outpostos/OutpostNet --ref main -f qualification=agent-ten
   ```

3. Wait for all 20 jobs and retain every job's original result and JSON artifact.
   Report P0 and P1 p50/p99/max separately for HTTP and agent, with sample
   counts, failures and run/head identifiers. Also report the small-P1 subset
   separately for its latency gate. Record the percentile method.
4. Rebase #109 onto that exact main revision, push it while leaving it unmerged,
   and dispatch the same batch against its branch. Complete the main batch
   before starting the comparison. Preserve both distributions and all outliers.
5. If main is clean and #109 fails, repair the regression on #109. If main also
   exceeds the budget, open a separate Net issue and PR for the existing tail
   defect, with each outlier's scheduler histogram, CPU/wall and critical
   goroutine evidence from existing trace hooks. #109 must match main's
   distribution before the architect can merge it.

This workflow change alone does not qualify #109 or diagnose its 503.806171 ms
outlier. The main baseline and comparison depend on the architect's workflow
merge. VM qualification belongs to V2-RANGE-4f; these batches use hosted runners.

## Matrix verification

Before the change, expansion of the actual workflow expressions produced two
ordinary jobs but only ten agent jobs for manual/nightly qualification (red).
After the change, it produces two ordinary jobs and twenty qualification jobs
(green). The input name stays compatible with existing dispatch commands.

Reproduce expansion from the repository root with Ruby and Node:

```sh
ruby -ryaml -rjson -e 'puts JSON.generate(YAML.load_file(ARGV[0]))' .github/workflows/ci.yml > /tmp/net102b-ci.json
node - <<'JS'
const fs = require('fs');
const {jobs} = JSON.parse(fs.readFileSync('/tmp/net102b-ci.json'));
function evaluate(value, event, qualification) {
  if (Array.isArray(value)) return value;
  const github = {event_name: event}, inputs = {qualification};
  const fromJSON = JSON.parse;
  return eval(value.slice(3, -2));
}
for (const [event, qualification, expected] of [
  ['pull_request', undefined, 2], ['push', undefined, 2],
  ['workflow_dispatch', 'agent-ten', 20], ['schedule', undefined, 20]
]) {
  const matrix = jobs.ci.strategy.matrix;
  const transports = evaluate(matrix.transport, event, qualification);
  const attempts = evaluate(matrix.attempt, event, qualification);
  const actual = transports.length * attempts.length;
  console.log(event, qualification || '-', transports, attempts.length, actual);
  if (actual !== expected || JSON.stringify(transports) !== '["http","agent"]')
    throw new Error('transport qualification matrix mismatch');
}
if (jobs.ci.strategy['fail-fast'] !== false) throw new Error('fail-fast enabled');
JS
```

## NET-102 ruling 2: interleaved first-response experiment

This supersedes the earlier defect-ownership inference for #109. Dispatch the
`startup-interleaved` option on #109's branch. It builds race binaries from pinned
main `fe0683b7` and #109 `46930c4`, applying the **same** retained startup patch to
each. Product sources and the ordinary full suites are unchanged. The fixture
always exercises agent/QUIC; HTTP/agent workflow labels are not transport variants
for this fixture.

Twenty hosted jobs each execute 100 pairs in fresh test processes, alternating
main/PR and PR/main order by pair and shard. Thus each source has exactly 2,000
attempts; no attempts overlap within a runner. The existing first P0 measurement,
500 ms assertion, connection setup and offered load are preserved. Only after
that response is measured does the harness cancel load and skip later completion
and share assertions. This diagnostic experiment does not replace full suites.
Every failure continues to the next scheduled attempt, and makes its job fail.
Nothing is retried. Each artifact retains per-attempt complete test JSON, all
samples, exits, pair/order, source SHAs, binary hashes and runner CPU/Go metadata.

```sh
gh workflow run ci.yml -R outpostos/OutpostNet --ref feat/NET-102-queued-bytes -f qualification=startup-interleaved
# Record run ID, download every startup artifact, then:
python3 hack/startup-qualification.py summarize <download-directory> --expected 2000
```

Percentiles use nearest rank. Both two-sided and directional (PR worse) Fisher
exact p-values are reported; the architect's earlier p≈0.25 for 0/200 versus
2/200 is directional (two-sided p≈0.499). The predeclared ablation trigger is PR
having more >500 ms first-P0 responses with directional p<0.01. Missing samples,
nonresponse errors and all non-latency test failures are retained separately;
missing or duplicate attempts invalidate the experiment. If triggered, run each
of the three exact single-change reverts 2,000 times before choosing a fix.
Otherwise open the architect's requested cold-start tail issue with stage trace
attribution. The architect decides merging; the implementer leaves #109 unmerged.

`qualification=startup-trace` is a separate, fixed diagnostic batch: four hosted
runners × 25 alternating pairs (100 per source), with the same pinned sources
and startup patch plus `hack/startup/stages.patch.gz`. Each attempt writes its
own Go runtime trace. The patch marks local dial, routed stream opening, inner
TLS handshake, scheduled frame write, each P0 enqueue/grant, decoded remote
request, handler entry/exit and response completion. Caller markers retain the
original UTC/sequence and elapsed time. Stage instrumentation exists only in
these extracted diagnostic builds; it is excluded from the 2,000-attempt batch
and from product source. Traced timing is reported separately and cannot replace
the original unprofiled distribution. Retain all traces in the Actions artifacts
and their hashes/stage timelines in the report.


## NET-111 resident-session qualification

`qualification=startup-resident` runs the same twenty-shard, 100-pair hosted
experiment against pinned legacy main and the exact dispatched revision. Both
sources use Go 1.25.0 race binaries in fresh processes with the same offered
payloads and original 500 ms first-P0 assertion. The resident revision contains
the first-response-only switch directly; the legacy source receives the retained
patch. Each source contributes 2,000 first P0 samples, with every original failure
retained and no retries or exclusions. This fixture always uses agent/QUIC.
Both full-suite selectors are qualified separately by `agent-ten` (twenty jobs).
Native per-peer setup/recovery samples are logged before load starts. The local
socket dispatch test independently uses fresh sockets and six concurrent 768 KiB
pages, requiring nearest-rank p99 ≤5 ms. `TestResidentLifecycleAndReverseCalls`
measures restoration with a 6 Mbit/s byte link and requires readiness within two
seconds; it verifies background setup before the first business call, reverse
calls without new dials, membership loss, queued requests and native reconnect
metrics. The physical socket remains real; serialization rate is simulated.


NET-111's 5 ms local-dispatch gate uses fixed concurrent page load. `make test`
runs packages sequentially (`-p 1`) so other packages' bulk/stress fixtures do
not add an unspecified second workload to that measurement. All tests, the
within-fixture concurrency, offered bytes, deadlines and twenty hosted jobs
remain in place. This aligns the local Makefile with the existing hosted CI command; no failed job
is rerun or filtered to obtain qualification.


`qualification=startup-recovery` is a separate fixed batch: twenty hosted jobs,
one hundred fresh race-test processes each. The real-agent membership recovery
fixture limits every UDP datagram in both directions to 6 Mbit/s, charging
IPv4/UDP headers as well as payload. It includes outer QUIC and inner TLS setup,
retransmissions, keepalives, and the queued first P0. All 2,000 attempts, results
and native setup/recovery records are retained; readiness is stamped before the
queued P0 is released. Both first P0 and queued P0 retain their 500 ms gates,
and recovery retains its two-second gate. This adds physical-link qualification
to the earlier unshaped recovery distribution without replacing any sample.
