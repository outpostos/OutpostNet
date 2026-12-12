# NET-128 evidence

Product source: `9ce9b20539657d41393a6daf6500330f8873f018`; scheduler/tracing
product code is identical to `43bb3586bb20659249c613ad680768fe3d413b59`.
[Acceptance report](../../test-report-net128.md).

- `fairness-red.txt` / `fairness-green.txt`: original controlled failure before
  the selection fix and success afterward; three actual remote Stores.
- `final-fixture-red.txt` / `reproduce-red.py`: old selector with native tracing
  and the real resident/state fixture. The script now also retains the corrected
  native-readiness barrier; it must fail on in-window replication, not setup.
- `flow-red.txt` / `flow-green.txt`: accounting API red/green.
- `focused.txt`: five repetitions of the original bounded-page and flow tests.
- `mixed-green.txt.gz` and `readiness-fixed-green.txt.gz`: original and corrected
  30-second native byte/arrival evidence. Missing seconds in these sparse test
  rows mean zero for that counter; the production log aggregator emits explicit
  zero rows. Receiver reads are measured independently from grants/writes.
- `http*` / `agent*`: complete preparation race logs and timing; edits were in
  progress, so these are not frozen-source qualification. Original failures stay.
- `final-http*`: frozen Go 1.25.0 serial attempt, stopped after unchanged startup
  fixtures failed. Exit -15; incomplete. Final serial agent was not started.
- `final-peer.txt.gz`: retained dispatch p99 failure from a separate peer attempt.
- `final-python.txt.gz`: 21 tooling tests pass.
- `egressload.jsonl.gz`: local receiver progress while its stream remains open.
- `preparation-full.jsonl.gz`, `preparation-share.jsonl.gz`,
  `preparation-startup-attempts.jsonl.gz`: every downloaded original test or
  attempt outcome from the cancelled hosted qualification. Partial runs never
  count as complete qualifications. All 462 startup outcomes, including every
  legacy failure, are retained. Original per-attempt raw log hashes/filenames
  point to the hosted artifacts below.
- `source-hashes.json`: pinned Go/dependency/workflow source hashes.
- `manifest.json`: checksums and sizes of every retained file except itself.

Original GitHub artifacts (90-day workflow retention):

| Run | Artifact IDs |
| --- | --- |
| 48946475187 (20-job, partial) | 16605233206 |
| 48946482553 (share, partial) | 16605043645 |
| 48946490870 (first-P0, partial) | 16604669148, 16605281822, 16605112327 |

Retrieve original full raw artifacts without touching a VM:

```sh
gh run download 48946475187 -R outpostos/OutpostNet -D full
gh run download 48946482553 -R outpostos/OutpostNet -D share
gh run download 48946490870 -R outpostos/OutpostNet -D startup
```

Logs in this directory sanitize machine-local user paths; qualification
outcomes, timestamps and all measured values are preserved. Decompress text
with `gzip -dc <file.gz>`. Final ordinary CI is recorded in PR #130; no merge or
complete NET-128 qualification is claimed.
