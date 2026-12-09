# NET-114Q hosted qualification evidence

Scope: only the [2026-12-08 disposition on #112](https://github.com/outpostos/OutpostNet/issues/112#issuecomment-7537052378), on existing non-draft PR #114.
Qualified source: `9732a8ea3f6b8902d365999c860ff581280d1d04`.

The fixed dispatches are `share-stress` run **48205325288** and `agent-ten`
run **48205335678**, each run attempt 1. They were dispatched once on
`fix/NET-112-p2-page-starvation`. Neither batch is retried.

`qualify.py` parses the complete Go JSON artifacts, retaining all test events,
failures, native shares, producer completion counts and latency samples. It
computes percentiles by nearest rank (`sorted[ceil(p*n)-1]`) over all emitted
samples, including calls cancelled at the measurement boundary. P1 latency
samples are the instrumented small-P1 calls. Large P1 pages report completion
counts rather than individual latency samples. HTTP/agent labels identify
full-suite transport modes; the agent egress fixtures use agent/QUIC in both.

The limits remain P0 ≤500 ms, small P1 ≤1 s, and native eligible-backlog P1
share ≥30%, allowing the original single 4,096-byte chunk. Submitted-but-ineligible
time and native scheduler rows remain in the full logs. The separate failed-setup
regression measures a whole-window upper bound, not an eligible-backlog minimum.

Complete logs are deterministically gzipped, with original, sanitized and gzip
SHA-256 hashes in each summary. Only machine-specific filesystem paths are
sanitized. Files over 1,000,000 compressed bytes are split into ordered parts;
concatenate before decompression. `manifest.json` records every retained file's
size and hash. `source-hashes.json` pins all Go, dependency, workflow, Makefile
and test-harness sources; evidence-only changes must preserve these hashes.

Reproduce after downloading both runs and retaining `gh run view --json
status,conclusion,headSha,attempt,jobs,url` as `agent-ten.json` and
`share-stress.json` in a metadata directory:

```sh
gh run download 48205335678 -R outpostos/OutpostNet -D <download>/agent-ten
gh run download 48205325288 -R outpostos/OutpostNet -D <download>/share-stress
python3 docs/artifacts/net114q/qualify.py <download> <metadata> <replay-output>
```

Historical NET-112 VM evidence remains under `../net112/`. This qualification
uses hosted runners and local checks only. The replication progress question
belongs to #115; resident connections belong to #111. No e5box/VM access,
dependency change, budget change, baseline promotion or merge is part of NET-114Q.

For replay after Actions artifacts expire, reconstruct the downloaded layout
from the retained complete logs (pass the evidence and scratch directories):

```sh
python3 - <evidence-directory> <scratch-directory> <<'PY'
import gzip, json, sys
from pathlib import Path
src, scratch = map(Path, sys.argv[1:])
for transport in ['http', 'agent']:
    for attempt in range(1, 11):
        meta = json.loads((src / f'{transport}-{attempt:02}.summary.json').read_text())
        target = scratch / 'agent-ten' / f'tests-{transport}-{attempt}-48205335678-1'
        target.mkdir(parents=True, exist_ok=True)
        packed = b''.join((src / f).read_bytes() for f in meta['retained']['files'])
        (target / 'tests.jsonl').write_bytes(gzip.decompress(packed))
for mode in ['normal', 'contended']:
    meta = json.loads((src / f'stress-{mode}.summary.json').read_text())
    target = scratch / 'share-stress' / f'share-stress-{mode}-48205325288-1'
    target.mkdir(parents=True, exist_ok=True)
    for key, name in [('retained', 'stress.jsonl'), ('runner', 'runner.txt')]:
        packed = b''.join((src / f).read_bytes() for f in meta[key]['files'])
        (target / name).write_bytes(gzip.decompress(packed))
PY
python3 docs/artifacts/net114q/qualify.py <scratch-directory> <evidence-directory> <replay-output>
```

This replays every sanitized event. Metrics and verdicts match the original
artifact replay; original-byte hashes differ only where paths were sanitized.
