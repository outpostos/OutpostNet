# NET-SVC evidence

[Implementation and acceptance report](../../test-report-net-svc.md).
Implementation source: `fedeeb0183bedba517872b9bf001f30d8030cbe1`.
The final documentation commit preserves its Go, dependency, test, deployment,
harness and workflow hashes in `source-hashes.json`.

| Campaign | Fixed hosted run | Retained records |
| --- | --- | --- |
| Twenty complete suites | [49043354448](https://github.com/outpostos/OutpostNet/actions/runs/49043354448) | `hosted/agent-ten/`, `agent-ten-audit.json` |
| Normal and contended share stress | [49043360702](https://github.com/outpostos/OutpostNet/actions/runs/49043360702) | `hosted/share-stress/`, `share-audit.json` |
| Paired startup and candidate recovery | [49043369245](https://github.com/outpostos/OutpostNet/actions/runs/49043369245) | `hosted/startup-resident/`, `startup-summary.json`, `startup-audit.json` |
| Ordinary implementation CI | [49043212552](https://github.com/outpostos/OutpostNet/actions/runs/49043212552) | Original run; final-head CI is linked from the PR |

Each campaign retains GitHub run/job/artifact metadata: source revision,
original artifact IDs, attempts, runner labels and start/end times. Each full
suite and stress mode retains every test2json outcome and its original load
classification. No failed attempt is removed or retried on the same source.

The startup record key `main` is the pinned legacy control `fe0683b7`, not current
main; `pr` is the implementation. Each shard retains 100 alternating pairs in
`attempts.jsonl.gz`, source/compiler/binary metadata and the complete load trace.
`raw-logs.tar.gz` contains every original test2json stream after sanitization.
Its `raw-log-index.json` maps filenames to original and sanitized SHA-256 values.
All original raw hashes are verified against the attempts before sanitization.
The audit covers all 4,000 logs; source pins are checked on all twenty shards.

The startup-only fixture deliberately stops page/P1 producers after the first
P0. Those terminal cancellation records are preserved; this fixture qualifies
first-P0 and recovery behavior. The complete suites test steady P1, page
completion and replication independently. The paired workflow is red when the
legacy control exceeds its old first-P0 budget; report candidate and control
results separately.

To recompute the startup aggregate, expand each attempts file to a separate
shard directory named `attempts.jsonl`, then run:

```sh
python3 hack/startup-qualification.py summarize <expanded-shards> --expected 2000
```

`local/` preserves complete Mac runs, focused validation, every earlier failure
and each original timing verdict. `local-validation.json` explicitly records
complete-suite failures. Linux-only real chrony/NTS is unavailable on the Mac;
its hosted steps are retained in the job metadata. No Mac timing exception is
used to turn a failed command into a passing command.

`superseded-9a/` and `superseded-55/` preserve uploaded completed/partial records
and cancellation metadata from insufficient selectors. They do not qualify the
weighted implementation. Unuploaded files from cancelled attempts are not
reconstructed and have no invented verdict. Every available startup raw log,
including any orphan without an attempts row, is retained and indexed.

`retained-4i.json` contains sanitized per-second grants/writes and per-exchange
activity from the original retained source trace. `analyze-4i.py` checks its
published SHA-256 before replay. The raw archive was copied read-only; no VM or
product process was run. `reproduce-red.py` restores four insufficient selectors
in disposable local checkouts and requires the public regressions to fail with
the expected symptoms. These are controlled red replays, not passing product
qualification runs.

`privacy-audit.json` records scanning of plain, gzip and archived evidence.
`manifest.json` hashes every retained file other than itself. Home, workspace
and temporary paths are sanitized; no credentials or product payloads are
retained. Original hosted artifacts have 90-day retention; the sanitized
records here remain available with the PR history.
