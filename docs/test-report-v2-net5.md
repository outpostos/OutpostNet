# V2-NET-5 local validation

Baseline: `a6546c1` (current main when work started). No VMs used.
Design: ADR-0010 D1–D4/D9, ADR-0008, ADR-0004 and ADR-0011.
Implementation and all experiments used an isolated local worktree.

## Acceptance evidence

| Issue criterion / rule | Automated evidence |
| --- | --- |
| 1: kill agent during replication and delivery; restart catches up; no unexpired accepted envelope lost | `TestPeerRelayAgentKillPreservesStoreCursorAndDurableDelivery`: three actual agent subprocesses, real QUIC and relay, two SIGKILL/restart cycles, durable host Stores/Inbox/Outbox. Forty sent envelopes received and Acked exactly once, six final visible keys, push cursor unchanged during lost acknowledgement windows. Tests cuts before persistence and after remote persistence with response withheld. |
| D3: acknowledgement only from remote Store/Inbox | Same process test checks pending envelope status and unchanged cursor while remote responses are withheld. `TestSocketWaitsForRemoteResultAndFailsOnAgentExit` forbids socket admission success; `TestSocketPreservesRemoteBytesAndCancellation` checks byte-for-byte results, cancellation and unsupported streams. |
| D4: local admission continues within quota while agent absent | `TestAbsentAgentKeepsAcceptingUntilOutboxQuota`: absent socket, local durable Send succeeds until `ErrOutboxFull`, Flush fails and all admitted envelopes remain PENDING. Process test also writes local state during agent outage. Supervision: `deploy/systemd/outpostnet-agent.service`. |
| 2: relay-only delivery and task dispatch transport | Same three-process test: A has only a tunnel to R; R forwards the reserved destination service to B. Forty `TaskMirror/v1` payloads reach `outpostos.mesh.tasks`. Message/stream operations and authenticated original sender are checked. **Net transport evidence only:** full Mesh CreateTask/ListenAsAgent/status-report workflows require the Mesh/Let host switches and V2-RANGE-4, per ADR-0010's ticket split. |
| 3: existing suites over both transports under race | `OUTPOSTNET_TEST_TRANSPORT=http` and `agent`: existing GC/partition, interval-hash and digest fixtures use actual codecs; delivery lifecycle, quota, expiry, durability, 10,000-message random failure/restart and handoff fixtures use HTTP or socket clients. Store-only tests and HTTP security suites retain their original boundaries. CI runs the full suite in both modes. |
| Protocol 4.0 / batch semantics unchanged | `TestPeerReplicationPreservesBatchVisibility`: wire member/manifest paging, no half-visible batch, complete batch visible without a later write. Existing batch/GC/hash suites run in the matrix. No changes to batch rules or protocol version. Opaque node IDs containing URL punctuation also round trip. |
| Authenticated destination and original source | `TestTunnelBindsFinalDestinationAndOriginalSource`: end-to-end mutual TLS, final destination mismatch rejected/counted, foreign CA rejected. Process test checks the original source across the relay. Existing state/delivery validators bind source, destinations and receipts before admission; peer response IDs are checked before consuming success/410 metadata. |
| D9 simulated serial, messages only | `TestSimulatedSerialSupportsOnlyMessages` checks capabilities, source/destination/class, request/response and stream rejection. `TestPeerSerialDurableHandoff` runs durable delivery, consumer Ack and receipt round trip and rejects a forged source over the simulated half-duplex non-IP byte link. |

## Red → green

Recorded first failures before implementation:

- `go test ./pkg/peer`: package had no implementation; the first socket test
  subsequently passed under race with no premature confirmation.
- `go test ./pkg/state -run TestPeerReplicationPreservesBatchVisibility`:
  peer adapter constructors absent. The initial test then exposed omission of
  the protocol's separate manifest; corrected to read `ReplicationChangesSince`,
  preserving the existing protocol rather than changing batch semantics.
- `go test ./pkg/peer -run TestSimulatedSerialSupportsOnlyMessages`:
  serial adapter constructor absent; subsequent race run passes.
- `go test ./pkg/service -run TestServiceRejectsAgentPeerTransport`:
  Service silently accepted agent-only callback configuration; validation now
  rejects it. Missing socket paths, missing certificates, missing reverse route
  tables, unknown relay routes and socket collisions are also tested.

## Gates and reproduction

```sh
go fmt ./...
go build ./...
go vet ./...
GOOS=linux GOARCH=amd64 go build ./cmd/outpostnet-agent
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 ./...
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 ./...
```

On macOS, set `TMPDIR=/tmp` for the repository's existing tests with long
`t.TempDir` names: the default temporary directory prefix can exceed Unix socket
path limits. No source workaround or machine-specific path is committed.
The Linux-only real chrony/NTS integration is skipped on macOS; CI installs
chrony and runs it explicitly with `OUTPOSTNET_CHRONY_TEST=1` in both jobs.

Build, vet, formatting and Linux cross-build pass. The HTTP matrix completed
with all state tests passing (330.796 s); its initial full run had two unrelated
existing-test failures: `TestChronyCLIWatchAppliesPeerAndCertificateChangesAndRetries`
exceeded its five-second convergence bound under parallel load, and
`TestProcessCrashBoundaries/ack` saw `PASS` after the child process's JSON before
SIGKILL was delivered on macOS. The complete CLI package and the crash test both
passed their race reruns. The earlier agent state/delivery package runs passed
(252.617 s / 346.932 s); final full agent run passed both again
(316.199 s / 356.081 s) and all remaining packages except an existing
`TestSC3_MultiServiceMux` five-second startup timeout under parallel load. The
complete e2e package passed its race rerun.
Final focused peer, configuration and process-kill suites also pass under race.

## Boundaries

One PR includes the interface, QUIC/relay implementation, socket service, both
adapters and simulated serial adapter so the D3 acceptance remains reviewable
together. The wire codecs are reused; the peer adapters do not open HTTP
connections. The agent adds no durable queue or business dependency.

The protected local socket is a trust boundary between the agent and its hosts;
callbacks must not be exposed to untrusted local processes or remote clients.
End-to-end TLS adds one handshake per exchange. Default inner limits fit the
4 MiB outer frame; increasing limits above the framing cap fails explicitly.
P0–P3 metadata is carried, while scheduling, budgets, P0 admission and metering
remain V2-NET-6. Real serial/radio hardware is outside this test adapter.
No Mesh/Let configuration rollout, real Mesh task workflow or VM acceptance was
performed; those are the host-switch and Range tickets in ADR-0010.
