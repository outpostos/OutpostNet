# NET-SVC: service eligibility and per-peer replication fairness

Issue: [#134](https://github.com/outpostos/OutpostNet/issues/134).
Architecture: ADR-0010 D8 and acceptance 1; epic OutpostOS#57.
Base: `82fd97b66ff2f354f0b7b32e5dfca9352bf907a7`.

## Retained 4i decision

**node1 → node3 was starved while sendable demand existed.** It was not merely
demand-limited. The scheduler retained bounded-frame FIFO globally within a
service, so older `mesh.state` frames to other peers could hold that service's
turns until their full frames finished. Service rotation gave `mesh.state`
a node-wide share but did not distribute that share fairly across its peers.
Connection reuse is unnecessary to reproduce the failure.

The [sealed 4i report](https://github.com/outpostos/OutpostRange/blob/56c0236a51298eeb9d61aa4abf620f2c87efe742/docs/artifacts/v2-range-4i/test-report.md)
measured 100,986 received P2 bytes (3,993 B/s) on node1 → node3. This investigation
copied only the retained archive via SSH `cat`, read-only; it executed no
workload on e5box and touched no VM. Archive SHA-256:
`0c32fa56d757413cac921e79cbab8605abb5c56919e3be252a792b6b022395c5`.
All four native flow file hashes match the published retrieval index.

[Replay code](artifacts/net-svc/analyze-4i.py) verifies the sender trace hash and
outputs [per-second service bytes and per-exchange activity](artifacts/net-svc/retained-4i.json).
Run it locally against the extracted `node1-native-flows.jsonl`. The window is
21:38:06.644671Z–21:38:31.934123Z on 2026-12-12 (25.289452 s at report precision).

- Matched `mesh.state` queued→granted intervals cover **25.274915 s**.
- Subtracting every recorded physical-write overlap leaves **24.634849 s**
  of diagnostic eligible demand. Unmatched/cancelled chunks are excluded.
- P2 dispatches during matched backlog write **3,663,591 B**, including
  **96,890 B** of `mesh.state`. Dividing the pool by the conservative maximum
  of five active services gives only **13.22%** of fair share, below 50%.
- During seconds 2–5, `mesh.state` receives zero grants to node3, while
  the same service receives 65,536 B of grants to node0 and 600,118 B to node4.
- Flow 3210 waits 5.186 s for its first 8-byte grant; flow 3488 waits 5.416 s;
  reply flow 1965 waits 9.878 s. These are scheduler waits, before physical IO.

Trace callbacks run outside the arbiter lock; reconstructed durations are
**diagnostic estimates**, not retroactively invented native counters. Grant
and writer byte timing differs from receiver reads at window boundaries. The
new native counters remove that ambiguity for the next Range run. The long
matched waits and independent deterministic reproduction establish the defect;
no new VM qualification or Range#143 acceptance is claimed here.

## Change and regression

P2 uses weighted byte turns per service/peer. All services contending on a
peer receive equal byte weights. On an uncontended peer, the weight is the
inverse of that service's eligible peer count: a competing producer cannot
multiply its node allowance by opening more destinations. Bounded-frame FIFO
remains within each service/peer pair. Per-peer virtual byte clocks preserve
relative balances across physical blocking while the global clock lets other
peers borrow capacity. Weight changes preserve outstanding charged bytes.
P0/P1 selection, admission limits, classes, budgets, wire formats and remote
acknowledgements retain their existing behavior.

`EgressSample.Services` and two MetricSample counters expose per-peer/class/
service eligible union duration and actual bytes with the dispatch boundary.
They share the existing arbiter lock. Physical blocking, cancellation,
idle time and restart have explicit service-counter tests; the existing setup
regressions remain in the complete suites. See [counter semantics](egress-scheduling.md#observation).

The public `Client.Message` regressions use real bounded framing over in-memory
connections with virtual time. They cover three independent failure patterns:

- Loaded replication destination: three state destinations, with two page
  services also targeting node3. Over 20 virtual seconds the original selector
  sends zero state bytes to node3; service-first rotation sends 9,033 / 63,459 B,
  below 10,576 B required. The weighted selector sends **22,345 / 67,043 B**,
  against **11,173 B** required (50% of that link's three-service fair share).
- Uncontended service fanout: one state destination against one producer service
  spanning three other destinations. Equal peer rotation gives state only
  20,550 / 81,935 B. The weighted selector gives **41,030 / 81,935 B**, preserving
  its half of the P2 service budget up to one 256 B quantum.
- Busy peer: unequal 256 B / 16 B chunks share a slow peer while another peer
  borrows capacity. Clamping each service to the global byte clock erases paid
  byte balances and gives the small writer only 80 / 23,632 B. The per-peer clock
  gives it **1,488 / 3,024 B**, above the 756 B minimum.

The [red replay](artifacts/net-svc/reproduce-red.py) restores each insufficient
selector or the incorrect clock reset without changing accounting or assertions.
The unchanged real mixed-load page test also passes: three full assets arrive
and the remote Store advances the cursor after **45.06 s**, within its original
55 s deadline and beyond the inherited 10 s timeout. Both real four-node mixed
replication fixtures and the same-peer frame FIFO regression pass.

```sh
python3 docs/artifacts/net-svc/reproduce-red.py
go test -race -count=1 ./pkg/peer -run '^TestEgressService'
go test -race -count=1 ./internal/observation -run '^TestEgressServiceBacklogObservation$'
```

The older page-completion regression incorrectly required FIFO across 17
**different** peers. It now establishes 17 queued frames on the **same** peer
and checks completion of its oldest frame; the new regression checks fairness
across peers. The first broad peer test also missed local dispatch p99 under
concurrent compilation and high host load. Both original failures are
[retained](artifacts/net-svc/initial-peer-failures.txt), without masking them.

## Qualification

Implementation source: `fedeeb0183bedba517872b9bf001f30d8030cbe1`.
All runtime, test, dependency, harness and workflow file hashes are retained in
[source provenance](artifacts/net-svc/source-hashes.json). The evidence commit
changes documentation only.

| Required batch | Result |
| --- | --- |
| [agent-ten](https://github.com/outpostos/OutpostNet/actions/runs/49043354448) | **PASS:** 20/20 complete suites (10 HTTP, 10 agent), 26 test packages each. All required accounting, fairness, fanout, busy-peer and real replication regressions are present; zero failures and every timing verdict PASS. |
| [share-stress](https://github.com/outpostos/OutpostNet/actions/runs/49043360702) | **PASS:** three tests × 2,000 attempts × normal/contended = 12,000 executions; zero failures. Both original commands exit zero with valid timing. Maximum load 1.168 normal / 1.485 contended on four CPUs. |
| [startup-resident](https://github.com/outpostos/OutpostNet/actions/runs/49043369245) candidate | **PASS:** 2,000/2,000 first-P0 responses; zero test, response, integrity, latency or recovery failures. First P0 p99 **48.140 ms**, max **57.444 ms** against 500 ms. Recovery p99 **35.752 ms**, max **38.923 ms** against 2 s. |
| Startup legacy control | **257/2,000** first-P0 overruns/test failures; zero missing/integrity/response errors. Pinned `fe0683b7`, p99 **606.932 ms**, max **777.669 ms**. |

The paired startup workflow is red because the legacy control exceeds its
budget. Candidate and control results are retained separately; no candidate
failure is discarded. All twenty shards, 100 alternating pairs per shard and
all **4,000 original raw-log SHA-256 checks** are present. The startup-only
harness intentionally cancels its P1/page producers after the first P0; those
records do not qualify steady P1/page completion. The full suites check those
independently. See the [evidence index](artifacts/net-svc/README.md),
[acceptance audit](artifacts/net-svc/acceptance-audit.json),
[full-suite audit](artifacts/net-svc/agent-ten-audit.json),
[share audit](artifacts/net-svc/share-audit.json) and
[startup audit](artifacts/net-svc/startup-audit.json).

All campaigns use their first attempt on the same implementation source, with
unchanged counts, tests, assertions, class budgets and deadlines. Matrix jobs
run concurrently on isolated GitHub-hosted `ubuntu-latest` runners: five full
suites, two share modes and five startup shards. Ordinary CI runs its two modes
concurrently. Every assigned runner's group is `GitHub Actions`; no ARC is used.
[Ordinary implementation CI](https://github.com/outpostos/OutpostNet/actions/runs/49043212552)
passes HTTP/agent, including real Linux chrony/NTS and fixed recovery checks.
Final-head CI is linked from the PR.

### Complete Mac gates remain blocked

Build/vet, formatting, Python checks, actionlint, focused race validation and
20 repeated service-regression runs pass with CI's Go 1.25.0. The complete
Mac race commands were run and **do not pass**:

- HTTP: 24/26 test packages pass. `TestStableEntryRejectedWithoutValidToken`
  times out awaiting readiness; `TestCertificateTunnelAuthorizesBothDirectionsWithoutToken`
  hits a QUIC startup timeout.
- Agent: 25/26 packages pass. `TestAgentBoundAddrsResolvePortZero` hits the same
  five-second QUIC dial timeout before readiness.
- The original main commit `82fd97b` was run in a separate checkout with the
  same Go 1.25.0 command/environment: 25/26 packages pass;
  `TestManagedClientGracefulShutdownRejectsNewStreams` hits an unchanged QUIC
  startup timeout. The failures predate this patch and vary between tests.
- Isolated old-dialer and Service wrong-token diagnostics pass without changes.
  Earlier Go 1.26.1 full runs and dispatch timing failures are also retained.

The complete local timing reports are INVALID; their original nonzero exits
remain nonzero. No timeout was increased, test skipped, or unrelated Service/
QUIC code changed to obtain a pass. This is an **AGENTS local-gate blocker**,
not a claim that every local check passed. See
[local outcomes](artifacts/net-svc/local-validation.json) and
[baseline comparison](artifacts/net-svc/baseline-validation.json).
Linux-only real chrony/NTS is unavailable on the Mac (SKIPPED locally) and passes
in hosted Linux CI. No merge is performed; the blocker is reported on the issue.

### Superseded selectors

`9a1219a` was stopped after the sustained per-link assertion showed its
service-first defect. `55c9d53` was stopped after the unchanged mixed-load page
fixture exposed its fanout regression. Their uploaded completed/partial records
and cancellation metadata are retained in `superseded-9a/` and `superseded-55/`.
They do not qualify the weighted implementation. Unuploaded files from cancelled
attempts cannot be recovered and receive no invented verdict. These are distinct
source revisions; no failed final-source cohort was retried.

The next OutpostRange#143 criterion-1 VM confirmation remains separate. No VM was
touched and no product process was run on e5box; only the retained archive was
copied read-only. Source commits use noreply emails and the required Codex trailer.
