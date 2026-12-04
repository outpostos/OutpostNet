# V2-NET-21 validation

Implementation source: `d69373c`; additional cache/refusal tests: `a12c3e5`.
No product dependencies, durable format, VM state, Mesh/Let pins or accepted
architecture decisions changed. Protocol 4.0 includes this unshipped wire change.

## Red then green

Before implementation, `TestIntervalHashSkipsEqualReceivedState` failed:

```text
equal interval exchanged 140623 bytes, want <=2000
```

It now passes under race, including immediate write/delete invalidation after
both caches are populated. The first non-cached 200k experiment achieved 1,461 B
for equal state but concurrent periodic rounds exceeded 5s. Revision-cached
immutable metadata/leaf hashes, with reuse of unchanged write identities,
resolved that measured cost. The final runs are retained in this directory.

The generated histories use the configured replicated GC gate. An early test
fixture instead collected standalone while treating the stores as replicas;
that bypassed the acknowledgement contract and was corrected before acceptance.
Published content hashes canonicalize the public position-ordered reads by key;
node-local positions do not enter the content hash.

## Automated evidence

| Requirement | Evidence |
| --- | --- |
| 200k keys, at most nine differences; >=100×; every measured round <5s | `tools/digestcost`, `summary.json`, `comparison.json`: 1,631.9× / 1,632.6×; max including cold 2.037s / 2.325s |
| Received-state coverage, hidden members and internal manifests | `TestIntervalHashSkipsEqualReceivedState`, `TestIntervalHashIncludesHiddenMembersAndManifest` |
| Arbitrary valid divergence, tombstones, horizons and batches | `TestIntervalHashConvergenceProperties`: 24 generated histories each in memory/durable stores; published content hashes and received metadata agree |
| Further generated histories | `FuzzIntervalHashConvergence`; 20-second Mac race campaign passes (9 executions, plus the fixed histories above) |
| GC mechanism 2 independent of lower-horizon handshake | `TestIntervalHashCollectedValueWithHigherRequesterHorizon` |
| Refusal/GC acknowledgement after a pull | `TestIntervalHashEqualityConfirmsPreviouslyRefusedReceipt` |
| Interrupted descent and invalid/future-horizon requests | `TestIntervalHashFailureRestartsCoverage`, `TestIntervalHashValidatesBoundsAndEnvelope` |
| Existing replication/GC/resync/clock/paging and NET-19 batch rules | Complete Linux race suite; Mac state race suite and remaining package checks below |
| GC argument plus NET-19 Cases 1–5 | Updated `docs/state-tombstone-gc.md` and `docs/batch-safety-net19.md`, submitted together for architect review; approval pending |

## Gates and environment retries

Commands run from the isolated ticket source. Mac uses Go 1.26.1 on disk and a
short `TMPDIR=/tmp` for existing Unix socket tests. Linux uses Go 1.26.2 and an
isolated source directory on the dev-box host. Real chrony tests use loopback
and virtual process clocks. No VM, system service or host network is changed.

| Check | Result |
| --- | --- |
| Mac `go build ./...`, `go vet ./...`, `make fmt`, `git diff --check` | PASS |
| Mac first complete `TMPDIR=/tmp go test -race -count=1 ./...` | State PASS in 269.182s; one unchanged QUIC test timed out during competing build/measurement work, so this invocation exited 1 |
| Mac isolated `TMPDIR=/tmp go test -race -count=1 ./pkg/tunnel` | PASS in 15.865s; all other packages had passed the full invocation |
| Mac capped complete rerun (`-p 2`) | State and other packages PASS; another unchanged QUIC handshake timeout in `TestNewDialerAgainstOldAcceptor`, so the aggregate invocation exited 1 |
| Mac latest cache/refusal tests under race | PASS after `a12c3e5` |
| Linux `go build ./...`, `go vet ./...` | PASS |
| Linux complete `go test -race -p 2 -count=1 ./...` | PASS with executable tmpfs; state 164.520s, delivery 179.710s |
| Linux `OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony` | PASS in 33.764s, including real NTS and configuration parsing |
| Linux/amd64 agent build on Mac and native Linux | PASS |
| Linux format and 20-second race fuzz campaign | PASS; 11 executions; temporary tmpfs unmounted after completion |
| Final `tools/digestcost` 65s pull15/pull5 runs and summary/comparison assertions | PASS; all byte/CPU/periodic/cold probes included |

The initial disk-backed dev-box run timed out at 10 minutes in existing
`TestRandomCrashesAndTransportFailures10000` and
`TestHealthyStaggeredGCNeverForcesResync/two-replicas-durable`, and hit the existing
`TestConcurrentRunSendReceiveAckAndClose` deadline. NET-19 and NET-20 documented
these fsync-heavy host limits. The passing complete rerun uses a dedicated 4 GiB
executable tmpfs for temporary test files, with package parallelism capped at two;
the mount is removed on exit. Mac durability checks use disk. This validates the
code/error paths, not physical power-loss durability.

One earlier measurement overlapped compilation/race work and exceeded 5s on a
cold byte probe. Those numbers are excluded from acceptance; both retained
65-second measurements were rerun after that work completed. The comparison
script asserts **every** retained probe/periodic round below 5s.

Reproduce the focused correctness and property checks:

```sh
go test -race -count=1 ./pkg/state -run '^TestIntervalHash|^FuzzIntervalHash'
go test -race ./pkg/state -run '^$' -fuzz '^FuzzIntervalHashConvergence$' -fuzztime=20s -parallel=4
go test -race -count=1 ./tools/digestcost
```

The full PR's CI checks and any further clean-host gate rerun are recorded on
the implementation PR. Mesh protobuf contracts are unchanged, so buf/generated
checks do not apply. VM confirmation remains V2-RANGE-7; the PR is not merged.
