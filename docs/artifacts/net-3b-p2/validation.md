# NET-3B-P2 validation — blocked

Baseline: `e037769`. Partial implementation: `c5a3e75`, `e28bcd7`.
Source hashes for the current partial implementation/tests are in
[source-hashes.json](source-hashes.json). Input evidence is OutpostRange PR #160,
commit `2d19988`, `docs/artifacts/v2-range-4-netfix/`.

## Final status

**Full local Linux HTTP race matrix fails the unchanged P1 share check:**
[final output](final-linux-http-failed.txt). P1=29.84%, both P2 producers complete
twice, P0 max=92.844ms, small P1 max=534.633ms. The final full agent matrix was
not run because the HTTP gate stopped the command chain. Do not report the
older successful matrices as validation of the final source hashes.

Current build/vet, full peer-package race tests, format/whitespace, Linux amd64
agent and egressload builds pass. Chrony/NTS passed on its unchanged code.
Earlier full Linux [HTTP](linux-http-race.txt) / [agent](linux-agent-race.txt)
matrices passed before the remaining share failure was exposed. Hosted HTTP
at `7f975b6` caught [29.94% share](hosted-intermediate-share.txt); hosted agent
and preview passed on that revision. These results do not qualify the ticket.

## Reproductions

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
qualification is not performed. The scheduler contract/whole-window boundary
needs an architectural ruling; budgets and assertions are not changed.
