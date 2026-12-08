# NET-3B-LAT4 evidence

Only OutpostNet#107 architect ruling 4 / ADR-0010 D8, on PR #108.
The source under test is dbaf2278bf6967076000795673245470f92f7d7f.
`source-hashes.json` covers the Go/runtime, dependency, workflow and gate files.
Evidence-only commits do not change those files. No VM access in this run.

- `setup-red.patch` / `setup-red.gz`: the updated public setup regression against the previous
  implementation, 262,144 P3 setup bytes incorrectly entering the window.
- `idle-reset-red.patch` / `idle-reset-red.gz`: reintroducing the old reset
  still makes the forced idle regression red at 14.84%; genuine eligible debt
  is required. `peer-observation-green.gz` retains the complete green suites.
- `initial-fixture-failure.gz` / `intermediate-meter-failure.gz`: intermediate
  test failures retained; the report explains the fixture and old-definition
  assertions that were corrected before the fixed qualification source.
- `local-http*` / `local-agent*`: complete local gates, all samples and load
  records. Both timing verdicts are invalid under ruling 2; original command
  exits and failures remain intact. No invalid run is promoted to a timing pass.
- `ordinary-http*` / `ordinary-agent*`: both full ordinary hosted jobs pass at
  [48115199558](https://github.com/outpostos/OutpostNet/actions/runs/48115199558).
- `stress-normal*` / `stress-contended*`: fixed hosted
  [48115193830](https://github.com/outpostos/OutpostNet/actions/runs/48115193830).
  All three tests pass 2,000/2,000 in each mode, zero failures. The contended
  test and burner share one CPU with GOMAXPROCS=1. Minimum share is 30.46875%.
  Runner metadata, every start/pass/output and all native wait metrics remain.
- `qualification-01*` through `qualification-10*`: all ten full hosted agent
  jobs in [48126937486](https://github.com/outpostos/OutpostNet/actions/runs/48126937486)
  pass after the stress gate. `qualification-summary.json` records all 4,866
  P0/P1 samples: worst P0 429.221 ms, small P1 767.646 ms, minimum native
  share 30.58310%, every large-page producer complete, zero violations.
- Build, vet, format, agent build, workflow lint and classifier logs are retained.

Every retained source has original and sanitized SHA-256 hashes in its summary.
Gzip files use a deterministic timestamp. If a gzip exceeds 1,000,000 bytes it
is split into numbered parts; concatenate in order before decompression. No
individual artifact exceeds 1 MiB. Only machine-specific paths are sanitized;
no attempt, test sample or timing violation is filtered out. `retain.py` records
the processing logic, reusing the LAT2 full-job sample parser.

EgressSample's submitted-but-ineligible cumulative/max durations appear in the
native sample logs, including ongoing dial waits; the Range observation test
checks their MetricSample mapping. Historical LAT/LAT2/LAT3 evidence remains
under its own directory and original measurement definition.

To reproduce the definition red, apply `setup-red.patch` to 0d18545 and run
`go test -race -count=1 ./pkg/peer -run '^TestEgressP1ShareAfterP3DuringConnectionPreparation$'`.
For the idle-reset red, apply `idle-reset-red.patch` to dbaf227 and run
`go test -race -count=1 ./pkg/peer -run '^TestEgressP1SetupCreditSurvivesEmptyReadyQueue$'`.
The final source runs both regressions green. Both manual batches use exactly
source dbaf227; no retry, sample exclusion or waiver is used. The final PR
checks are reported on PR #108. Original #107 scale/VM work remains separate.
