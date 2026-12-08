# NET-3B-LAT2: architect ruling 2

Scope: [architect ruling 2 (2026-12-08)](https://github.com/outpostos/OutpostNet/issues/107#issuecomment-7522365215) on #107, applied to existing [PR #108](https://github.com/outpostos/OutpostNet/pull/108). The prior ten hosted latency batches are accepted. Original VM/scale qualification is separate architect work, outside NET-3B-LAT2. No e5box or VM access occurs in this work.

## Ports: red, fix and audit

`TestEntryFixtureDoesNotReleasePortBeforeStartup` deterministically claims the address selected by the old fixture before starting the real service host. Before the fix it fails with `bind: address already in use`. Afterward both the competing listener and service host bind their own `127.0.0.1:0`; callers use the service host's actual `EntryAddrs`. The observation test exercises the same fixture and compares its actual entry address to the Range snapshot/events.

The repository-wide audit includes every Go test and benchmark, build-tagged integration tests and the nested archived module. Searches for `net.Listen`, `ListenPacket`, `ListenUDP`, address/port helpers and early closes found these release-before-use sites:

| Area | Change |
| --- | --- |
| All Service host tests sharing `freeAddr` | Remove the picker; use port zero and read `EntryAddrs` after startup, including logical/reverse/directory/observation tests. Normal shutdown still checks rebinding the actual address. Startup failures check that entry goroutines do not survive; failed startup does not publish entry addresses. |
| Legacy agent import test | Bind port zero and read the existing `TunnelManager.ImportAddrs`; remove the startup sleep. |
| TCP/UDP sidecar unit and end-to-end tests | Bind port zero. A synchronized `Sidecar.ImportAddrs` snapshot exposes actual bound addresses, and end-to-end callers wait for that address. |
| Opt-in real Mesh process tests | All three Mesh endpoints bind port zero; read the REST address from its existing startup log while the child retains its listener. |
| Negative backend/directory fixtures | Keep an established loopback connection's source port allocated until cleanup. New dials to that port fail with connection refused on Linux/macOS. No closed-port picker remains. A regression checks refusal and that new ephemeral listeners do not reuse the held port. |
| Opt-in real chrony/NTS process test | Keep TCP/UDP port allocations bound on control IP `127.0.0.1` until daemon cleanup. Pass those resolved port numbers to the daemons on distinct test IPs `.2/.3/.4`. chronyd cannot inherit these sockets, and port zero disables its servers. No selected port is released before daemon startup. |

Other listener closes belong to real server shutdown/reconnect, deliberate occupied-address tests or cleanup. They do not select a port for a later listener. No release-before-use picker was found in the archived module. The external Mesh test still requires an independently supplied gateway binary; Linux chrony/NTS remains an explicit hosted gate.

## Local timing validity

Per ruling 2, the previous Mac run with load up to 92.82 on four CPUs is **invalid timing evidence**, including its QUIC 5s timeout; it is neither a timing pass nor a product failure. The previous [logs and samples](artifacts/net-3b-lat/local-isolated-agent-summary.json) remain intact.

Use the monitored local command for future timing gates (on macOS set `TMPDIR=/tmp`):

```sh
python3 hack/local-test-gate.py --report local-load.json -- \
  env OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 -p 1 -json ./...
```

The wrapper samples one-minute load before, every second during, and after the complete command. Every sample must be strictly below `nproc`; missing/nonfinite load also invalidates timing. Exit 2 means invalid timing, exit 0 valid/pass, exit 1 valid/fail. The report always retains the original command exit code and every load sample; the complete command log retains every assertion, sample and failure. Functional failures still need investigation. No test assertion is skipped or relaxed, no retry occurs, and hosted CI always asserts all existing budgets. Classifier tests cover transient mid-run overload, equality with CPU count, missing load and preservation of command failure.

## CI shape and qualification

The existing CI workflow retains `-p 1` and `fail-fast: false`. PR/main runs have one HTTP and one agent attempt. `workflow_dispatch` and nightly (08:17 UTC) runs have exactly ten full agent attempts. Every full job includes real chrony/NTS, formatting, Python gate tests, all-package build, vet, the complete race suite and agent build. Complete Go JSON logs are retained for 90 days even on failure, named by transport, attempt, run ID and workflow attempt. Nightly activation follows merge; this branch can be dispatched with:

```sh
gh workflow run ci.yml -R outpostos/OutpostNet --ref fix/NET-3B-VM-egress
```

Qualification requires ten complete green jobs and every original latency/share assertion within budget: P0 <=500ms, small P1 <=1s, native backlogged P1 share >=30% with the existing one-chunk allowance. All samples from both four-agent tests count, including window-end cancellations. There are no retries, excluded samples or changes to scheduler/admission/chunk/payload/deadline/window budgets. Any failure reopens attribution rather than producing another qualification batch.

The one post-fix manual batch is [run 48101932902](https://github.com/outpostos/OutpostNet/actions/runs/48101932902), source `b42c62260e82dea9a9b789365e146b9ad04abc94`. The ordinary PR run is [48101825499](https://github.com/outpostos/OutpostNet/actions/runs/48101825499). **Full-job qualification is blocked: 9/10 pass.** No rerun is performed.

Refs outpostos/OutpostOS#57, outpostos/OutpostNet#107.

## Post-fix qualification: blocked at 9/10

All **4,887** retained P0/P1 samples in the ten jobs pass: worst P0 **379.796ms**, small P1 **692.639ms**, minimum native four-agent P1 share **30.03512%**. All large-page producers complete; the port/observation fixtures and real chrony/NTS pass. The ordinary two-job [PR workflow](https://github.com/outpostos/OutpostNet/actions/runs/48101825499) passes.

However, [attempt 1](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291330) fails the separate existing `pkg/peer` regression `TestEgressP1ShareAfterP3DuringConnectionPreparation`, at `egress_progress_test.go:357`:

```text
P3 during P1 setup lost share credit: P1=77828 total=524292
```

That is **14.8444%** P1; including the 4,096-byte allowance gives 81,924 bytes versus 157,287.6 required. This is a native share assertion failure, not a P0/P1 latency outlier. All ten complete logs and every small-message sample are in the [qualification manifest](artifacts/net-3b-lat2/qualification/summary.json), with the [exact failure](artifacts/net-3b-lat2/qualification/attempt-01-share-failure.txt) retained separately. No scheduler-starvation attribution is claimed for this share failure. The status endpoint initially omitted the failed step; the retained Go JSON artifact contains the exact failing test and assertion.

| Attempt | Full job | P0 max ms | Small P1 max ms | Minimum four-agent P1 share | Samples |
| --- | --- | ---: | ---: | ---: | ---: |
| [1](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291330) | failure | 235.412 | 561.456 | 30.13289% | 484 |
| [2](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291109) | success | 305.399 | 561.462 | 30.11767% | 489 |
| [3](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291452) | success | 290.637 | 560.041 | 30.03512% | 489 |
| [4](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603290734) | success | 243.196 | 531.134 | 30.06571% | 494 |
| [5](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291304) | success | 345.130 | 692.639 | 30.16595% | 488 |
| [6](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291447) | success | 379.796 | 535.794 | 30.11639% | 487 |
| [7](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291607) | success | 234.476 | 548.324 | 30.06093% | 486 |
| [8](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291303) | success | 261.649 | 534.213 | 30.10467% | 491 |
| [9](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291270) | success | 196.014 | 534.525 | 30.11242% | 494 |
| [10](https://github.com/outpostos/OutpostNet/actions/runs/48101932902/job/147603291373) | success | 326.209 | 549.941 | 30.13999% | 485 |

Ruling 2 items 1–3 and the CI layout in item 4 are implemented. Item 4's ten-full-green requirement is **not met**. Under the explicit scope/stop rule, implementation stops without modifying `pkg/peer`, weakening the share assertion, widening a budget, retrying a failed job, excluding a sample, or running a second batch. Architect follow-up is required for this existing share regression. The PR stays non-draft, open and unmerged; #107 stays unqualified. VM/scale work is separate.

## Final local validation and stop

Local build, vet, formatting, agent build, workflow lint, all five Python gate tests and compilation of the opt-in Mesh tests pass ([commands](artifacts/net-3b-lat2/validation.md)). The complete agent race suite finishes with its original exit 1: only the two four-agent latency tests fail (P0 937.287ms, small P1 1.728675s). Every other package passes. The load monitor records **6.41–83.26 on four CPUs** throughout, so the entire local timing gate is **invalid**, neither timing pass nor timing fail, under ruling 2. All 418 small-message samples, raw assertions, complete sanitized Go JSON log and load samples are retained in the [local summary](artifacts/net-3b-lat2/local-agent.summary.json) and [load report](artifacts/net-3b-lat2/local-agent.load.json).

The local HTTP matrix had started sequentially after the agent matrix. On the hosted share failure, the explicit stop rule applies: the owned HTTP command is interrupted and its [partial log/summary](artifacts/net-3b-lat2/local-http-incomplete.summary.json) and [load report](artifacts/net-3b-lat2/local-http-incomplete.load.json) are retained as incomplete/invalid. A complete local HTTP pass is not claimed. Both full ordinary hosted HTTP/agent jobs pass; that does not replace the required ten-full-green qualification. No pending local test process is left running. No external Mesh gateway run or local Linux chrony/NTS run is claimed; the real chrony/NTS hosted gate passes.

The final documentation/evidence commit preserves the tested Go/workflow/Python gate source byte-for-byte ([source hashes](artifacts/net-3b-lat2/source-hashes.json)). Any automatic ordinary PR run on that commit does not erase the failed manual qualification batch.
