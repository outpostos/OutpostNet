# NET-3B-P2 validation — ready for review

## ADR-0010 D8 implementation

Source: `a4b50e5fbd28a11e1dc0959374c63071eb39e3a4`,
[SHA-256 source hashes](d8-source-hashes.json).
[Architect ruling](https://github.com/outpostos/OutpostNet/issues/105#issuecomment-7493979024)
/ OutpostOS#59: judge P1's share only while it is backlogged, meter that natively,
keep all other checks unchanged.

**Both full Linux race matrices pass**, including the normal parallel-package
`go test -race -count=1 ./...` with `OUTPOSTNET_TEST_TRANSPORT=http` and `agent`:
[CI run 47904667141](https://github.com/outpostos/OutpostNet/actions/runs/47904667141),
[HTTP package results](d8-linux-http-race.txt),
[agent package results](d8-linux-agent-race.txt).
Both jobs also pass real chrony/NTS, format, vet and the Linux agent build.
The full 45s four-agent acceptance test stays enabled with P0 ≤500ms, small
P1 ≤1s, every large producer completing remotely, P2 progress and P3 receipt.
Only the share measurement changes to native backlogged counter deltas with
one 4,096-byte chunk of allowance; the configured 30% remains unchanged.

The new deterministic native-counter, observation and tool-gate tests pass
under `-race`. Local `go vet ./...` and the Linux amd64 egressload cross-build
pass. A 45s local egressload run at C=524288 B/s passes: P1 backlogged bytes
6,220,701 / 20,611,972 = **30.18%**, large P1 completions=[2,2], large P2
completions=[6,6]. [Tool summary](d8-egressload-summary.json).

## Supplemental Mac results and limitations

The [initial full Mac HTTP matrix](d8-mac-initial-http.txt) is **not green**:
the default temporary path exceeds a Unix-socket fixture's path limit, and the
parallel run also records latency and agent-fixture failures. Share passes at
30.47% and every large producer completes twice. These failures are retained;
they are not replaced by a focused success.

A [serialized HTTP follow-up with TMPDIR=/tmp](d8-mac-http-supplement.txt)
passes the 45s priority test: P0 max=168.613ms, small P1 max=548.905ms,
P1 backlogged bytes=6,179,255 / 20,048,084 = **30.82%**, completions=[2,2,2,2].
It also reports `TestAgentBoundAddrsResolvePortZero` failing. This supplemental
run was stopped after both full Linux matrices passed; remaining Mac packages
and the additional Mac agent matrix were not completed. No Mac full-matrix
success is claimed, and no fixture or assertion was changed to obtain green.

The original four-VM mixed workload and 215 MB / 600s backlog reruns remain
unperformed. Range PR #160 at `2d19988` remains unqualified. PR #106 is ready
for review under the architect's matrix requirement and remains unmerged.
No other product repository or VM was modified.

## Earlier implementation evidence

Baseline: `e037769`. Prior implementation: `c5a3e75`, `e28bcd7`.
The old [source hashes](source-hashes.json) and evidence below describe the
pre-ruling implementation, not the current metering source.

The retained [final pre-ruling Linux HTTP failure](final-linux-http-failed.txt)
is 29.84% whole-window share with an 8,192-byte allowance. The subsequent agent
command did not run because HTTP stopped that command chain. The original
29.94% [hosted intermediate failure](hosted-intermediate-share.txt) and
[demand-gap diagnostic](diagnostic-demand.txt) remain available. D8 explicitly
excludes correct idle lending from the share denominator; it does not raise
the share or keep an idle link waiting for future demand.

## Historical reproductions (before the D8 ruling)

- [Single-destination baseline tool summary](baseline-local-fixture.json):
  `go run ./tools/egressload -mode local -capacity 524288 -duration 45s` passes,
  demonstrating why a one-peer smoke missed the bug.
- [P2 rotation red twice](rotation-red.txt), [small P1 red twice](p1-red.txt),
  [short race regressions green](rotation-green.txt).
- [Four-agent baseline red](four-agent-red.txt), using a Go overlay for only
  baseline `pkg/peer/egress.go`; [independent Linux red](linux-four-agent-red.txt).
- [Cursor-only intermediate failure](cursor-only.txt);
  [earlier Linux focused successes](linux-focused-green.txt).
- [Setup demand red twice](preparation-red.txt), using the previous scheduler
  and client in a Go overlay; [setup and failed-dial tests green](preparation-green.txt).
- [Focused message-demand successes](preparation-four-agent-green.txt):
  four real agents, C=524288 B/s, M=4096, P1=30%, P0 burst=4096 / rate=52428;
  two 768 KiB workers per P1/P2 class, competing P2 peers, periodic controls
  and a continuously offered P3 stream. These pass but do not erase the final
  full-matrix failure.
- [Demand-gap diagnostic](diagnostic-demand.txt): temporary read-only overlay
  adds counters to `pick` / `Samples`; it does not change selection or pacing.
  Count grants with `p1Pending==0 && class!=P1`, and count positive credit
  clipped by the existing demand cap. Initial/final counter difference is
  258186−4163=254023 bytes without known P1 demand, with zero clipped credit.
  This diagnostic run passes at 30.04%; its purpose is to expose the accounting
  boundary, not qualify the remaining whole-window requirement. The overlay
  is not in product code.

Calls unfinished at the 45s cutoff are excluded using the monotonic deadline as
well as cancellation; first-call 30s closes remain failures. Remote callback
bytes are checked; callback test receipts do not substitute for Store/Inbox
persistence. Existing durability/restart tests retain their normal coverage.

## Additional Mac checks

[Serial HTTP package statuses](mac-http-status.txt) on the earlier revision show
agent/state/delivery passing, with one existing reconnect test failure;
[the entire tunnel-package recheck](mac-tunnel-recheck.txt) passes. Initial Mac
parallel-package runs also missed P1's share bound. No full Mac agent matrix is
claimed. [Linux NTS test-status output](linux-nts.txt) is retained separately.
The first Linux archive had AppleDouble `._*.go` files, causing boundary-parser
failures; the final copies use `git archive` and contain no such metadata.

All retained logs sanitize machine-specific filesystem paths. No VM or other
product repository was modified. Full four-VM priority and 215 MB / 600s backlog
qualification is not performed. The historical whole-window blocker is resolved by the D8 ruling and native
backlogged metering above; the original failures are preserved.
