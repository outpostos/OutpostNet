# NET-114R combined-source qualification evidence

Source: `63f0fa2aac149f837be486ee17e5539ecc21d02c`, PR #114 rebased onto
`4c3caa8f234c4d3427e08eca0b9d7f26da614d85` (merged #113 / ADR-0010 D10).
`integration.json` records the rebase and preserved intents. `source-hashes.json`
pins every Go source, dependency, workflow, Makefile and `hack/` fixture.
The final evidence commit must preserve these hashes.

Fixed batches, all run attempt 1:

- `agent-ten`: 48215829198, ten full jobs per transport.
- `share-stress`: 48215843511, three tests × 2,000 × two modes.
- `startup-resident`: 48215853411, twenty shards × 100 pairs of fresh race processes.
  The `pr` source is the combined source; `main` is the historical legacy control
  `fe0683b7f40796b66a0fe944132df6bc1a78ded2`, as in #111. Its failed assertions
  remain failures; judge the combined source separately without exclusions.

P0 ≤500 ms, small P1 ≤1 s, eligible P1 share ≥30% with one 4,096-byte allowance,
fresh-socket dispatch p99 ≤5 ms and recovery-to-ready ≤2 s remain unchanged.
No failed job is retried. Full-suite environment labels select the state/delivery
transport; the latency fixtures always use agent/QUIC. P1 samples cover the four
periodic 8 KiB controls; large-page producers report completion counts.
The startup harness retains its original P1 route probes and P3 prelude; cancelled
P1 calls there are diagnostic samples, not small-P1 acceptance evidence.

Replay downloaded full-suite/stress artifacts with their complete run metadata:

```sh
python3 docs/artifacts/net114r/qualify.py <download> <metadata> <replay-output>
```

The download directory contains `agent-ten/` and `share-stress/`; metadata contains
`agent-ten.json` and `share-stress.json`. Reconstruct downloads after artifact
expiration by reading each `*.summary.json` retained file list, concatenating
parts in order and decompressing into the original artifact directory/name.
No sample or Go event is omitted. Percentiles use nearest rank, `ceil(p*n)-1`.

Startup retention uses the unchanged `docs/artifacts/net111/retain.py`; each
shard archive includes metadata, every attempt record and every complete log.
Concatenate ordered parts before extracting. Replay all extracted shards with:

```sh
python3 hack/startup-qualification.py summarize <extracted-startup> --expected 2000
```

Original, sanitized and packed hashes are retained. Only local filesystem paths
are sanitized. Files are split below 1 MiB; the top-level manifest covers every
retained artifact. Local results and load samples are separate from hosted
qualification. A captured race is a functional failure, regardless of host load.
No e5box/VM access, dependency bump, baseline promotion or merge is performed.
Replication zero-progress remains #115.

After all retained files are present, one command verifies the complete manifest,
reconstructs the artifact layouts, validates startup archive members and compares
every recomputed verdict/distribution with the recorded summaries (Python 3.12+):

```sh
python3 docs/artifacts/net114r/replay.py <scratch-directory>
```

`local-attribution.json` records unchanged lifecycle/process fixture blobs and the
negative exact-main race probe. Local failures remain failures, regardless of
successful hosted results.
