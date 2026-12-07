# NET-3B-VIS validation record

Implementation source: `53432b1` on base `85e4820`. Host macOS/amd64, Go 1.26.1.
The code fix, tests and offered-load tool are in Net only.

| Check | Result |
| --- | --- |
| Baseline idle-share loop, twice | Expected failure: [share-red.txt](share-red.txt). Test source unchanged; baseline `egress.go` supplied via Go build overlay. |
| Baseline four-replica scale loop | Expected failure at final manifest request `[200:201]`, original 2 s request deadline: [scale-red.txt](scale-red.txt). |
| Fixed focused regressions with race | Pass: [regressions-green.txt](regressions-green.txt). P1 151,552/503,808 bytes (30.08%); all four large-page producers finish; 8 MiB queue saturates/rejects explicitly. Manifest replies at scale take 90.26 / 97.31 / 97.02 ms; four 200,000-record content hashes match. |
| Final offered-load tool, 45 s, C=524,288 B/s | Pass local smoke: [fixture-summary.json](fixture-summary.json). Each P1/P2 page producer completes; P0 max 0.018696 s, small P1 max 0.533625 s; four large P1 / twelve large P2 remote replies; 57,344 received P3 bytes. This is auxiliary transport evidence, not VM qualification or a replacement for Range's native metric window/referee. |
| Fixture calibration | [fixture-calibration.json](fixture-calibration.json) retains a 16 KiB control-load attempt that exceeded 1 s. The final fixture explicitly freezes four periodic **8 KiB** controls alongside backlogged large P1 pages. No product/referee deadline changed and the calibration attempt confers no pass. |
| Formatting / whitespace | `make fmt` and `git diff --check` pass. |
| Build / vet | `go build ./...` and `go vet ./...` pass. |
| Linux amd64 agent cross-build | `GOOS=linux GOARCH=amd64 make build-agent` passes. |
| Real Linux chrony/NTS gate | Pass on e5box, Go 1.26.2: `OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony` (32.788 s). Private temporary source, loopback sockets/high ports and `chronyd -x`; temporary source removed. No clock/service or VM changes. |

Full local race matrices both pass (exit 0), using `TMPDIR=/tmp GOMAXPROCS=4`
and `go test -p 1 -race -count=1 ./...`:

- `OUTPOSTNET_TEST_TRANSPORT=http`: [http-race.txt](http-race.txt).
- `OUTPOSTNET_TEST_TRANSPORT=agent`: [agent-race.txt](agent-race.txt).
- Linux real NTS gate: [linux-nts.txt](linux-nts.txt).

The Linux amd64 offered-load fixture cross-build also passes.
No Mesh contract/generated code change; buf gates do not apply.

The local timing assertions preserve 500 ms P0 / 1 s small P1 and a 2 s manifest
request deadline. The scale test's total elapsed time also includes P2 pages and
the intentional idle warmup; it is not a completion-to-visibility SLO. A1 is
checked by reading every member immediately after the remote Store reply,
without any later write. The original 2 s steady and p99 ≤2 s / 5 s catch-up VM
budgets are unchanged. Full Range criterion-1 and RANGE-1/RANGE-2 VM reruns remain
required; no VM qualification is claimed.
