# NET-130R combined-source evidence

[Acceptance report](../../test-report-net130r.md).
Qualification source: `1b3fa35f8996786bdeed95ef4a03c74fa24d23af`.
Main base: `9c31a97bbfab61abb7127796427a8394ff9035cf` (#131 and #133).
The final documentation commit preserves the exact qualified Go, dependency,
harness and workflow source hashes in `source-hashes.json.gz`.

| Campaign | Original hosted run | Retained evidence |
| --- | --- | --- |
| Ordinary HTTP/agent CI, fixed D10 regressions | [48989054212](https://github.com/outpostos/OutpostNet/actions/runs/48989054212) | `ordinary/`, `ordinary-summary.json`, `d10-summary.json` |
| Twenty complete HTTP/agent jobs | [48989186369](https://github.com/outpostos/OutpostNet/actions/runs/48989186369) | `agent-ten/`, `agent-ten-summary.json` |
| Normal and contended share stress | [48989097056](https://github.com/outpostos/OutpostNet/actions/runs/48989097056) | `share-stress/`, `share-stress-summary.json` |
| Paired first P0 and candidate recovery | [48989098231](https://github.com/outpostos/OutpostNet/actions/runs/48989098231) | `startup/`, `startup-final-summary.json`, `startup-audit.json` |

Each campaign directory retains GitHub's run/job/artifact metadata with the
original artifact IDs, attempt numbers, source revisions, runner labels and
start/end times. Original hosted artifacts have 90-day retention. Every test
outcome, timing report and startup raw log is also retained here. All evidence
files are below 1 MiB; no external host archive is needed.

## Startup shards

Each of twenty shards contains exactly 100 alternating main/PR pairs, with
both sources preserved. The existing record key `main` means the pinned legacy
control `fe0683b7`, not current main; `pr` means the combined source.
`shard-NN-attempts.jsonl.gz` contains every parsed
outcome and runtime sample. `shard-NN-metadata.json.gz` records both source
pins, controller, compiler, CPUs and binary hashes. `shard-NN-timing.json.gz`
contains the complete load trace and original command exit.

`shard-NN-logs.tar.gz` contains all 200 original test2json streams, decompressed
and with home/workspace paths sanitized. `raw-log-index.json` inside each tar
records both original and sanitized SHA-256 values. Every original stream's
hash was verified against its attempt record before sanitization; all 4,000
are accounted for in `startup-audit.json`. The archives preserve all native
samples, assertions and failures, including the legacy control's 218 first-P0
overruns. The candidate has zero overruns in 2,000 first-P0 samples.

The startup-only harness intentionally stops its page/P1 producers after the
first P0. Its cancellation records are retained; steady P1 and large-page
completion are checked by the complete suites.

Recompute the aggregate after expanding each attempts file into a separate
shard directory named `attempts.jsonl`:

```sh
python3 hack/startup-qualification.py summarize <expanded-shards> --expected 2000
```

## Local and controlled evidence

- `gates.log.gz`: Go 1.25.0 format, tooling, build/vet, native/Linux agent builds.
- `focused.jsonl.gz` and its timing report: all 14 focused records pass;
  local timing invalid under #107 ruling 2.
- `http.jsonl.gz` and its timing report: all 26 packages pass, timing invalid.
- `agent.jsonl.gz` and its timing report: all 26 packages pass, valid timing.
- `combined-red.txt.gz`: the combined-base fixture with only the old selector
  restored reproduces starvation. Replay with `python3 docs/artifacts/net130r/reproduce-red.py`.
- `rebase-range-diff.txt.gz`: only the two intended conflict resolutions differ;
  the follow-up fixture and earlier evidence commits replay unchanged.
- `prior-startup-summary.json.gz`: old-base results remain historical.

`local-manifest.json` and `batch-manifest.json` record original and sanitized
file hashes. `manifest.json` covers every retained file other than itself.
Workspace paths are sanitized; no credentials or product payloads are retained.
