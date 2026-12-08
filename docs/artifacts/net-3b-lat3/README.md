# NET-3B-LAT3 evidence

See the [report](../../test-report-net-3b-lat3.md). **Blocked; no complete 2,000-attempt run or hosted ten-job qualification is claimed.**

[Manifest](manifest.json) records every completed/failed/interrupted attempt, hashes of original and sanitized logs, and stored-file hashes/sizes. JSON logs and load/CPU metadata use deterministic gzip; decompress with `gzip -dc FILE.gz`. Every file is at most 1 MiB. All failed diagnostic batches remain present. Temporary instrumentation is retained only in diagnostic logs, not product source.

- `before-normal` / `before-contention`: original test at baseline `4461c88`; interrupted at the stop. Rates use completed attempts only; one started attempt in each was terminated.
- `after-normal` / `after-contention`: original test with only the idle-credit reset fix; interrupted at the stop. Their command requests 2,000 repetitions; that count was **not completed**.
- `stress-runner.py.txt`: exact scratch launcher for each contended run (`GOMAXPROCS=1`, one parallel Python CPU burner, same original Go command); argument 1 is the output name, argument 2 the checkout. Both CPU burners and all owned test processes were stopped.
- `probe-credit`: 200 diagnostic repetitions logging abrupt credit drops; `probe-dispatch`: ten repetitions logging each dispatch; `probe-summary`: 200 repetitions retaining credit/readiness summaries. These use temporary instrumentation, are not qualifying runs, and include every failure.
- `deterministic-red.txt` / `deterministic-green-final.txt`: committed regression red before the fix, then twenty race-enabled green repetitions on final product/test source.
- `late-readiness-diagnostic.go.txt` / `late-readiness-diagnostic.txt`: exact throwaway deterministic diagnostic and its failure with retained credit. To reproduce, copy the `.go.txt` into `pkg/peer` with a `_test.go` suffix, run `go test -race -count=1 -run '^TestDiagnosticLateP1Readiness$' -v ./pkg/peer`, then remove that diagnostic file. It is deliberately excluded from the product suite because it demonstrates the conflicting requirements.
- `local-agent`: incomplete full agent race matrix and complete monitored load report; invalid timing under ruling 2. Assertions are preserved. No complete local matrix or HTTP run is claimed.
- `validation`: successful formatting, classifier tests, build, vet and agent build.

The byte-ratio failures are not waived as runner starvation. Diagnostic output shows P1 credit still owed while P1 cannot supply an eligible chunk. The fixed byte window can end before that credit can be spent; architect guidance is required before changing readiness/accounting or work conservation. No budget, chunk allowance, measurement definition, dependency or workflow is changed.
