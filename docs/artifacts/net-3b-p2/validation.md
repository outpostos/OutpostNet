# NET-3B-P2 validation

Product baseline: `e037769`; implementation: `c5a3e75`.
Authoritative external evidence: OutpostRange PR #160, commit `2d19988`,
`docs/artifacts/v2-range-4-netfix/`. Source hashes for the implementation and
regressions are in [source-hashes.json](source-hashes.json).

## Red and green

- [Single-destination baseline tool run](baseline-local-fixture.json):
  `go run ./tools/egressload -mode local -capacity 524288 -duration 45s`.
  P2 passes; this fixture alone cannot reproduce the multi-peer failure.
- [P2 peer rotation red, repeated twice](rotation-red.txt) and
  [small P1 red, repeated twice](p1-red.txt).
- [Short rotation regressions with race enabled](rotation-green.txt).
- [Four-agent final regression on baseline](four-agent-red.txt): a Go overlay
  substituted only baseline `pkg/peer/egress.go`; the final fixture was unchanged.
- [Independent Linux four-agent baseline reproduction](linux-four-agent-red.txt).
- [Cursor-only intermediate failure](cursor-only.txt): EOF clears, share and
  small-message bounds are not all met. Additional credit-accounting experiments
  also failed the strict share check before the final implementation.
- [Two consecutive final Linux race runs](linux-focused-green.txt): all bounds
  pass and every P1/P2 worker completes twice. Physical receipts prove P3 data.

## Gates

All required Linux gates pass on the source hashes above:

| Check | Result / evidence |
| --- | --- |
| Build / vet | PASS: `go build ./...`, `go vet ./...` |
| HTTP full race matrix | [PASS](linux-http-race.txt) |
| Agent full race matrix | [PASS](linux-agent-race.txt) |
| Real Linux chrony/NTS | [PASS, test-status output](linux-nts.txt) |
| Format / whitespace | PASS: `make fmt`, clean Go diff, `git diff --check` |
| Linux amd64 cross-builds | PASS: `make build-agent` and `go build ./tools/egressload` |

Linux commands (both transport matrices use the CI's normal package concurrency):

```sh
go build ./...
go vet ./...
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 ./...
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 ./...
OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony
```

Additional Mac validation ran build/vet and the complete HTTP race matrix with
`-p 1`, using a short temporary directory supplied through the environment.
[Package statuses](mac-http-status.txt) show the new agent, state and delivery
checks passing, with one pre-existing `TestReverseStreamsConcurrentWithReconnect`
failure (`AcceptedPeers=[]`). The [entire tunnel package recheck](mac-tunnel-recheck.txt)
passes. No full Mac agent matrix is claimed; both complete Linux matrices above
are the required CI-platform validation. The initial Mac
parallel-package run missed the four-agent share bound while CPU-heavy state
and delivery packages were running. Standalone runs pass; package serialization
avoids turning CPU contention into a link-budget measurement. No latency,
capacity, packetization or share assertion is relaxed. Linux's normal CI
concurrency is retained. An initial Linux packaging failure came from AppleDouble
`._*.go` metadata in a Mac tar archive; deleting those task-copy metadata files
fixed the boundary parser checks without changing product code.

Formatting (`make fmt`, clean Go diff), whitespace, Linux amd64 agent and
`tools/egressload` cross-builds are checked. No Mesh contract or generated-code
changes require buf gates. Temporary diagnostic instrumentation is removed.
All retained logs sanitize machine-specific filesystem paths.

The full four-VM priority and 215 MB / 600s backlog reruns are not performed.
No VM was modified; these results do not supersede Range PR #160 qualification.
