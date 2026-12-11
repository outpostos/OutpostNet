# NET-119R: combined replication timeout validation

PR [#119](https://github.com/outpostos/OutpostNet/pull/119), issue
[#115](https://github.com/outpostos/OutpostNet/issues/115). The
[architect review](https://github.com/outpostos/OutpostNet/issues/115#issuecomment-7554597245)
approved the timeout design and requested a rebase and combined-code validation.

## Rebase and preserved behavior

Rebased original `57a5054` (two commits based on `4c3caa8`) onto main
`ff145e4fbf5735d6903ace09a1e4851bb66891d5`. Rebased implementation: `98297d3`.
The only textual conflict was the tail of `docs/egress-scheduling.md`; both
the scheduler qualification links and the timeout explanation were retained.

The automatic source merges retain #114's `wrapFrame` request/reply scheduling,
stream-specific `Wrap` path, signed P1 balance and cancellation checks, together
with #115's byte-progress watches, proxy progress, independent overall cap,
caller cancellation causes and remote-only acknowledgement semantics.
`git range-diff 4c3caa8..57a5054 ff145e4..98297d3` confirms that the cancellation
repair is unchanged and the timeout patch differs only around the merged code
and documentation context. No scheduler implementation or test budgets changed.

The diff against main leaves #118's durable Apply implementation and #120's
crash fixture unchanged. Neither consumer dependency pins nor VM binaries change.

## Red then green on current main

Copied the unchanged `TestPeerReplicationProgressUnderMixedLoad` fixture onto
exact main `ff145e4`, before replaying the timeout commits:

```sh
TMPDIR=/tmp GOTOOLCHAIN=go1.25.0 go test -race -count=1 -v ./pkg/state \
  -run '^TestPeerReplicationProgressUnderMixedLoad$'
```

Red: aborted after **10.090581393 s**, `Client.Timeout exceeded while awaiting headers`.
Green on `98297d3`: **10.506820057 s**, three complete fresh remote assets and
acknowledged cursor advancement. Capacity, chunk size, offered P1/P2 load and
the >10 s assertion are unchanged. This is a real state codec/Store regression;
full transport suites separately select HTTP and agent fixtures.

## Local gates

Mac darwin/amd64, Go 1.25.0, `TMPDIR=/tmp`. Gates run sequentially; full suites
retain all packages, tests and original failures without retries. The existing
`hack/local-test-gate.py` records one-minute load every second and marks timing
invalid if any sample is at or above the logical CPU count.

Build, vet, formatting/diff, Python classification checks, agent build and Linux
agent cross-build pass. Focused timeout/configuration tests pass, including dial,
write, read and callback stalls; ordinary/custom caller cancellation; proxy and
receiver progress; policy overrides; stream lifetime; and overall caps.

| Transport | Original Go exit | Test packages | Elapsed | Timing |
| --- | ---: | --- | ---: | --- |
| HTTP | 1 | 24 pass, 2 fail | 907.266 s | invalid: load 3.504–25.020 / 4 CPUs |
| agent | 1 | 24 pass, 2 fail | 1011.629 s | invalid: load 8.703–26.366 / 4 CPUs |

The HTTP attempt retains two failures in files unchanged from main:

- `internal/agent/TestPeerBackloggedPagesWithSamePeerExchanges`: agent exits
  before readiness; QUIC dial times out after 5.12 s, before the test workload.
- `pkg/tunnel/TestNewDialerAgainstOldAcceptor`: QUIC dial times out after 5.01 s.

The agent attempt retains two failures in files unchanged from main:

- `internal/servicehost/TestStableEntryRejectedWithoutValidToken`: `host not ready`
  after 5.03 s, before the authorization assertion.
- `pkg/peer/TestLocalSocketDispatchUnderPageLoad`: p99 **10.786759 ms > 5 ms**;
  allocation remains within the original bound. Timing is invalid under the
  recorded load; this threshold failure remains in the original Go exit.

All state packages pass in both full attempts. The full HTTP and agent attempts'
#115 regression passes in **10.45 s / 10.53 s**. Peer passes in HTTP; agent peer
retains the dispatch failure above. Neither run reports a data race; this does
not establish that the previously reported tunnel race is repaired. No local
full-suite pass or valid timing is claimed. No startup, tunnel, threshold or
budget changes are folded into this rebase. Each run also lists 16 packages
without test files; these are not counted as passing test packages.

```sh
export GOTOOLCHAIN=go1.25.0 TMPDIR=/tmp
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 -p 1 -json ./...
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 -p 1 -json ./...
```

The [evidence directory](artifacts/net119r/) retains the source hashes, rebase
comparison, current-main red result, combined-code green result and focused
test logs. Full-suite logs, per-second load records, command exits and failure
summaries are retained with SHA-256 checksums. No failed attempt was retried.

## CI and remaining work

The original source `57a5054` passed the complete
[20-job hosted batch](https://github.com/outpostos/OutpostNet/actions/runs/48212939448).
That historical result does not qualify this rebased source. Hosted Actions was
reported blocked by billing, but publishing the rebase unexpectedly started the
existing Ubuntu workflow. Those automatic runs were cancelled to honor the
Mac-only scope; no hosted qualification pass is claimed. The Mac runner is
registered with `outpost-mac`;
the [CI-MAC workflow PR #123](https://github.com/outpostos/OutpostNet/pull/123)
is still **open** after local validation. Mac CI on this rebased source has
therefore **not run**; it remains pending that workflow merge. The PR/issue
comments record `gh pr checks` after publishing this rebase. Real chrony/NTS
integration requires Linux and is not claimed as a Mac pass.

No e5box or VM access, architecture changes, consumer upgrades or merge. VM
confirmation remains OutpostRange#143. Leave PR #119 open for architect review
and required CI.
