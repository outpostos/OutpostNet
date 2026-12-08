# NET-102d: interleaved first-P0 cold-start qualification

Architect ruling 2's larger-sample decision is complete. Main has **39/2,000**
first-P0 overruns; #109 has **46/2,000**. Directional Fisher exact
**p=0.2554436074** (two-sided **p=0.5108872147**) does not meet the architect's
p<0.01 ablation trigger. No ablation or metric/scheduler repair is justified by
this experiment. Per ruling 3, the pre-existing tail is tracked in
[Net #111](https://github.com/outpostos/OutpostNet/issues/111), with hosted
stage traces. #109 remains non-draft and **unmerged** for the architect.

This supersedes the earlier ownership inference in the NET-102c reports; it
does not erase their failures or turn either new batch's latency assertions
green. P0 ≤500 ms, small P1 ≤1 s, D8 eligibility, share and credit are unchanged.
No starvation waiver is claimed.

## Fixed unprofiled experiment

[Run 48178554105](https://github.com/outpostos/OutpostNet/actions/runs/48178554105),
controller `cf985011d717f56d75b4e5657d9b2e2981ac4de1`, run attempt 1. All
20 original shards complete. Seven jobs fail P0 assertions; the other thirteen
pass. Every scheduled attempt runs and is retained.

| Source | Exact product revision | n | P0 >500 ms | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| main | `fe0683b7f40796b66a0fe944132df6bc1a78ded2` | 2,000 | 39 | 315.971900 | 523.440093 | 603.876724 |
| #109 | `46930c421b7cd428a8b8ddea58ce9c0069b79f4d` | 2,000 | 46 | 317.919576 | 537.591752 | 624.322197 |

Each hosted four-CPU runner builds both pinned binaries using Go 1.25.0 and
`-race`, applying the identical previously exercised startup harness patch.
It runs exactly 100 pairs, alternating main/PR and PR/main by pair and shard.
Every attempt is a fresh test process; no measured attempts overlap within a
runner. This differs from the earlier diagnostic `-count=100` process lifetime
and is applied equally to both sources. The fixture always uses agent/QUIC;
old HTTP/agent workflow labels for this fixture do not indicate different
transports. Both full-suite transport selectors remain unchanged.

The patch preserves setup, offered load, first P0 elapsed measurement and its
500 ms assertion. After that response, it cancels load and skips the later
page-completion/share assertions. It is a first-response diagnostic, not a
replacement for those full-suite assertions. The product Go/module blobs are
identical to the pinned #109 revision throughout NET-102d.

All **4,000** first-P0 calls receive remote responses. There are zero missing or
duplicate samples, response errors or non-latency test failures. All **85**
test failures correspond to retained >500 ms first-P0 samples. The significance
test uses those failures and all attempts, with no exclusions or failed-job
retries. The directional test matches the architect's earlier p≈0.25 for
0/200 versus 2/200. This is a threshold decision under the ruling, not a proof
that the distributions are identical. [Per-shard results](artifacts/net102d/unprofiled/by-shard.json)
retain the variation between hosted runners.

Small P1 samples are all retained too. Most end in intentional cancellation
when the first P0 returns, so these are diagnostic distributions, not a P1
completion qualification. No P1 sample exceeds 1 s.

| Batch / source | Class | n | p50 ms | p99 ms | max ms | Cancelled/error responses |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Unprofiled main | P1 | 8,000 | 312.960197 | 523.943320 | 659.680049 | 7,473 |
| Unprofiled #109 | P1 | 8,000 | 313.947901 | 530.712434 | 678.507641 | 7,471 |

All percentiles use nearest rank `ceil(p*n)`. Complete summaries retain P0/P1
counts, every response result and both Fisher tests.

## Independent hosted stage traces

[Run 48179088158](https://github.com/outpostos/OutpostNet/actions/runs/48179088158),
controller `21206220e96e27d3dcbb1d4e69eb1419df9751a9`, run attempt 1: four
runners × 25 alternating pairs, exactly 100 attempts per source. Two jobs fail
and two pass. Every original trace/log is retained. This batch adds the
separately retained stage patch and Go runtime tracing; none of its samples
enters the unprofiled significance test.

| Source | Class | n | >500 ms P0 | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| main | P0 | 100 | 2 | 315.607289 | 514.203271 | 524.566057 |
| #109 | P0 | 100 | 3 | 300.613462 | 514.371802 | 533.445265 |
| main | P1 | 400 | — | 298.110933 | 525.230559 | 540.983548 |
| #109 | P1 | 400 | — | 303.312536 | 490.353119 | 543.876605 |

There are no missing first-P0 samples or P0 response errors. P1 has 369/380
intentional cancelled/error responses on main/#109 respectively. All five test
failures are P0 overruns. Trace hashes, full logs and all sample results are in
the [trace manifest](artifacts/net102d/traced/manifest.json).

The following spans partition measured wall time; the first scheduler grant
wait is included in the scheduled-frame span. Local socket/framing/dispatch
and remote callback spans include OS/Go scheduling and I/O, not just handler
CPU. Residuals include instrumentation and transitions between boundaries.

| Stage, ms | Main near 450 | Main overrun | #109 overrun |
| --- | ---: | ---: | ---: |
| Caller start → source agent starts its dial | 168.264512 | 257.470464 | 1.153088 |
| Routed stream open | 0.196224 | 0.058240 | 2.241984 |
| Inner TLS handshake | 54.309952 | 56.125888 | 288.749632 |
| Scheduled P0 frame write | 21.425984 | 0.539072 | 23.024832 |
| Frame → remote request decode | 33.447424 | 109.229184 | 59.545216 |
| Remote agent's host callback round trip | 50.456768 | 52.113664 | 45.219968 |
| Remote handler return → source response decode | 118.829248 | 26.629760 | 25.382848 |
| Source agent return → caller response decode | 2.751424 | 21.895424 | 87.771520 |
| Remaining transitions/measurement | 0.418212 | 0.504361 | 0.356177 |
| **Total** | **450.099748** | **524.566057** | **533.445265** |
| First P0 enqueue→grant (included above) | 21.054272 | 0.251584 | 22.617920 |

The [450 ms main timeline](artifacts/net102d/traces/main-near450.json),
[main overrun](artifacts/net102d/traces/main-slowest.json),
[#109 overrun](artifacts/net102d/traces/pr-slowest.json) and
[near-450 ms #109 timeline](artifacts/net102d/traces/pr-near450.json) identify
caller, source agent, remote agent and host goroutine IDs and retain their
state transitions. For the 450 ms main request, caller waiting/runnable time
is 390.635/58.827 ms; source agent waiting/runnable time is 431.324/8.891 ms.
These concurrent durations overlap and must not be summed across goroutines.
A large process CPU/wall ratio or runnable interval alone is not a starvation
waiver. The spans establish that the tail crosses several stages; they do not
establish a single causal repair. That investigation belongs to #111.

## Verification and retained evidence

Red: importing the driver tests before implementation fails because
`startup-qualification.py` does not exist. Green: ten classifier/driver tests
pass. Tests cover missing/duplicate first samples, split `test2json` output,
nonresponse failures, balanced source order and exact Fisher probabilities.
A real two-source smoke run validates binary invocation and parsing. Both
patches apply and compile on each pinned source. A separate trace smoke check
validates stage extraction; its local timing is invalid and excluded. All eight
local startup smoke attempts are retained under `local/smoke-*`: initial driver
main 1/2 and PR 0/2 pass; corrected parser main/PR both 1/1 pass; traced main 0/1
and PR 1/1 pass. Their load evidence invalidates timing; they verify harness and
parser behavior and never enter the hosted significance test.

Actionlint 1.7.12, format/whitespace, all-package Go build/vet and Linux agent
cross-build pass. Complete local HTTP/agent matrix results and load verdicts
are recorded with their raw logs under `artifacts/net102d/local/`. Local timing
never substitutes for the hosted experiment.

Both complete local commands use `TMPDIR` set to a short temporary directory,
`GOTOOLCHAIN=go1.25.0` and `OUTPOSTNET_TEST_TRANSPORT=http|agent`:
`python3 hack/local-test-gate.py --report LOAD_JSON -- go test -race -count=1 -p 1 -json ./...`.

| Transport | Original Go exit / result | Timing verdict | Monitored load1 / CPUs |
| --- | --- | --- | --- |
| http | 0 / 26 packages pass | invalid | 2.134277–72.423828 / 4 |
| agent | 0 / 26 packages pass | invalid | 2.134277–5.145996 / 4 |

The wrapper returns 2 for invalid timing while preserving each original Go
exit 0. Both matrices have zero P0/P1 overruns and pass all four queue/counter
checks. The HTTP load includes cold compilation and the small harness smoke
checks; none of these local runs qualifies latency. Real Linux chrony/NTS is
verified in the hosted full jobs, since this implementer runs on macOS.


The [unprofiled manifest](artifacts/net102d/unprofiled/manifest.json) indexes
20 archives containing all 4,000 complete per-attempt JSON logs and sample
records, including failures. The traced manifest similarly retains all 200
attempts. Each preserves source/controller/binary identities and original and
sanitized hashes. Trace binaries stay in the named 90-day Actions artifacts;
the manifest hashes every trace. Archive contents use relative paths and
contain no credentials or workstation paths. Every file is below 1 MB.

Reproduce the unprofiled summary from committed archives:

```sh
mkdir replay
for archive in docs/artifacts/net102d/unprofiled/shard-*.tar.gz; do
  tar -xzf "$archive" -C replay
done
python3 hack/startup-qualification.py summarize replay --expected 2000
```

`retain.py DOWNLOAD OUTPUT RUN_ID EXPECTED` recreates complete archives and
manifests from a downloaded batch. `stages.py TRACE` decodes a selected trace
with Go 1.25.0 (`go tool trace -d=parsed`) and emits stage/goroutine timelines.
The committed archives replay to the exact stored summary. Dispatch and
patch semantics are documented in [transport qualification](transport-qualification.md).

The [original implementation](test-report-net102.md),
[NET-102c qualification](test-report-net102c.md) and
[diagnostic handoff](test-report-net102c-diagnosis.md) preserve the earlier
failed samples and investigations. Both ordinary workflow-source runs
[48178562253](https://github.com/outpostos/OutpostNet/actions/runs/48178562253)
and [48179096049](https://github.com/outpostos/OutpostNet/actions/runs/48179096049)
pass HTTP/agent and real chrony/NTS. The latter's complete logs and
[summary](artifacts/net102d/ordinary-source/summary.json) are retained:

| Transport | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP | P0 | 332 | 20.559383 | 78.181866 | 279.627292 |
| HTTP | P1 | 156 | 331.197798 | 575.530260 | 581.462292 |
| Agent | P0 | 328 | 19.162789 | 81.322933 | 310.669749 |
| Agent | P1 | 155 | 346.902404 | 556.714538 | 569.151973 |

No e5box/VM access, deployment, merge, contract/dependency change or product
scheduler change. Range criterion-5 runtime acceptance remains separate.
