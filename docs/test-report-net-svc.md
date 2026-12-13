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

The first candidate `9a1219a` was superseded after the sustained per-link share
assertion exposed its remaining service-first defect. Its three hosted campaigns
were explicitly stopped; uploaded completed/partial records and cancellation
metadata are retained under `artifacts/net-svc/superseded-9a/`. They do not qualify
the final selector. Ordinary CI on that source passed, separately from qualification.

The peer-first candidate `55c9d53` was also superseded: the existing
`TestPeerReplicationProgressUnderMixedLoad` failed its unchanged 55 s deadline
because equal peer allocations multiplied a single producer service's allowance.
Its completed startup campaign and all available full-suite/share records are
retained under `artifacts/net-svc/superseded-55/`. Unfinished cancelled attempts
have no qualification verdict; unuploaded partial files cannot be recovered.

The weighted source is qualified by fresh fixed agent-ten, share-stress and
startup-resident batches. Their counts, harnesses, assertions and budgets are
unchanged. Hosted matrix concurrency is now 5 complete suites, 2 share modes,
and 5 startup shards; ordinary CI runs its two modes concurrently. Every job has
an isolated GitHub-hosted runner. No ARC route or CPU contention within a runner
is added. Final campaign pins and audited results will be recorded here.

The default Mac Go 1.26.1 full suites each passed 25 packages and hit a QUIC
handshake timeout in unchanged tunnel tests (HTTP: `TestOldDialerAgainstNewAcceptor`;
agent: `TestManagedClientReconnect`). The isolated old-dialer test passed without
changes. The local dispatch timing assertion also failed under host load. These
failures and invalid timing reports are retained. Go 1.25.0 matches CI; final
complete local gates use that toolchain. Linux-only real chrony/NTS is unavailable
on the Mac and must pass on hosted Linux.
