# NET-119R local evidence

See the [report](../../test-report-net119r.md) for criteria, failures and limits.
These are Mac results; the historical hosted batch is linked separately.

- `source-manifest.json`: SHA-256 hashes of all 441 tracked Go, dependency,
  Makefile, workflow and harness files on tested implementation `98297d3`.
- `rebase-range-diff.txt`: comparison of the original and rebased timeout commits, with
  tabs expanded for readable text.
- `red-current-main.txt`: unchanged regression on main `ff145e4`, before the fix.
- `regression.txt`, `focused-peer.txt`, `focused-config.txt`: focused green results.
- `http.complete.jsonl.gz`, `agent.complete.jsonl.gz`: complete suite output,
  including every failure.
  Logs are sanitized before compression; decompression restores the full stream.
- `http.timing.json`, `agent.timing.json`: complete per-second load samples and
  original Go exits; both timing verdicts are invalid.
- `summary.json`: package counts, failed tests and their output, #115 regression
  outcomes and whether a data race was reported.
- `gates.json` and adjacent text logs: commands, environment overrides, elapsed
  times and original exits for all local checks.
- `manifest.json`: evidence byte sizes and SHA-256 hashes, including the source
  manifest and every retained full-suite log.

Source verification from the repository root:

```sh
python3 - <<'PY'
import hashlib, json
from pathlib import Path
manifest = json.loads(Path('docs/artifacts/net119r/source-manifest.json').read_text())
for name, expected in manifest['sha256'].items():
    assert hashlib.sha256(Path(name).read_bytes()).hexdigest() == expected, name
print('verified', len(manifest['sha256']), 'source/check hashes')
PY
```

Read a complete suite without extracting files:

```sh
gzip -dc docs/artifacts/net119r/http.complete.jsonl.gz
```

No failed attempt was replaced by a retry. Timing classifications retain the
original Go exit; invalid timing never turns a functional failure into a pass.
