# NET-107-AB evidence

[Report and criterion mapping](../../test-report-net107-ab.md). Nine fixed trials pass; C is `83ebada`, the PR head at build time. Later LAT3/LAT4 product changes mean current-head VM qualification remains pending. The historical failure was not reproduced or causally attributed.

- `trials.json`: all nine outcomes, four content hashes per trial, load/steal summaries, sample coverage and NVMe await maxima.
- `native-seals-verified.json`: all 36 original sealed members verified by SHA-256.
- `runNN-{a,b,c}/scale/native/manifest.json`, `scenario.yaml` and `native-verdict.txt`: original native seals, rules and replay verdicts. Large event/view members are archived.
- `head-divergence.json`: exact runtime-file hashes showing that later head `51333c0` differs from the tested C revision.
- `restored-probes.json`, `restoration-audit.json`, `range-agent-restoration.json`: original baseline hashes and fresh 600/600 on every VM.
- `linux-nts-result.json`: real Linux chrony/NTS check on the tested C source.
- `archive-index.json`: verified archive hash, size and each original member's relative path/hash/size.
- `runtime-hygiene.json`: final six-service checks and safe removal of unreferenced inactive candidate sockets.
- `cleanup.json`: deletion of private backups, candidate binaries/stores and disposable source/build work after verified restoration and archival.

The archive is on e5box under `/data/outpost-archive/net107-ab/`; its exact name and SHA-256 are in `archive-index.json`. It contains evidence and operator sources only, with no private backups, product stores or candidate binaries. Complete failed local test logs are sanitized; their original and sanitized hashes are retained. Native artifacts retain their original bytes.

After retrieving the archive, verify its indexed SHA-256, extract into an empty evidence directory, then run from the extracted directory:

```sh
export RAW="$PWD"
sha256sum -c SHA256SUMS
# Rules are exactly those sealed in each native scenario.
python3 - "$RAW/evidence/run01-a/scale/native/scenario.yaml" > rules.json <<'PY'
import json, sys
print(json.dumps(json.load(open(sys.argv[1]))['slo']))
PY
outpostrange judge -rules rules.json "$RAW/evidence/run01-a/scale/native"
```

Use Range revision `a1bfe63b97a2ee94c1bcde3a352d9146a099ff00`; repeat for all nine directories. The scenario uses JSON syntax, valid YAML. A native pass here covers the scale capture; it does not qualify the other Range stages.

The archived operators preserve the executed procedure, including the original restoration-order error and the successful independent recovery. Sources must be restored at the report's exact pins into the disposable layout defined in `operators/build.py` and `operators/preflight.py`. The recorded scale command was:

```sh
python3 operators/run.py "$AB_WORK" "$AB_SOURCE"
```

It completed nine trials before its cleanup error. The successful recovery and verification commands were:

```sh
python3 operators/recover.py "$AB_WORK"
python3 operators/health.py "$AB_WORK"
python3 operators/validate.py "$AB_WORK" "$AB_SOURCE"
```

The operator source and logs are evidence of that sequence; no scale retry or new-head VM campaign is hidden in recovery. The reset restores only inactive Mesh data and preserves Let metadata during the nine trials. Final baseline restoration occurs with all store owners stopped after managed-Pod reconciliation.
