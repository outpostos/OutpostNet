# NET-129: event-driven resident recovery

Implements [NET-129](https://github.com/outpostos/OutpostNet/issues/129) and
[ADR-0010 D10, including the December clarification](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md#d10-对端连接保温补充2026-12-08outpostnet111).
The two-second budget starts at link availability, relay route selection, or
restarted agent listening; process boot is excluded.

## Diagnosis and changes

The initial regressions failed on the implementation baseline `343a0a4`:

- `TestManagedClientAddressChangeInterruptsBackoff`: a new usable membership
  address remained behind the old 30-second retry timer and missed two seconds.
- `TestPeerResidentRelayFallback`: direct membership reported disconnected and
  overwrote the explicitly configured, connected relay route. The resident
  session closed even though the opener still selected that relay.

Managed tunnel loss now causes an immediate first attempt. Address/path events
cancel obsolete dials and interrupt both initial and reconnect backoff; repeated
failed attempts retain exponential backoff. Publication checks the path version
under the same lock as the installed connection.

Authenticated accepted links and client state/membership changes notify the
resident reconciler. Selected outer connection epochs distinguish replacement
paths even when reachability stays true. A replacement cancels an old attempt,
clears its retry deadline and starts establishment in the background. Obsolete
results cannot install or alter another attempt. The event-driven provider has
no healthy-link polling timer; only failed attempts schedule retries. The old
bool-only library constructor retains polling for compatibility.

Explicit routes have the same precedence in reachability and stream opening.
There is no new automatic routing protocol: configure the existing relay route.
A relay session can remain ready while the direct membership link is down.

A separate real SIGKILL test exposed silent-death detection: the old QUIC
30-second idle timeout can keep the outer path looking connected. Agents with peer transport enabled
now use a one-second idle timeout and 250 ms keepalives, followed by immediate
redial. Standalone tunnel-library defaults remain unchanged. Budget the extra
QUIC maintenance packets in the physical-link allowance; they are separate from
the existing endpoint application-byte meter. A path that cannot sustain this
liveness interval is reported disconnected and reconnects with failure backoff.

The UDP shaper remains active across ICMP port-unreachable while an agent is
killed. Earlier diagnostic attempts exposed its old behavior of permanently
stopping on that transient socket error; those attempts did not qualify recovery.

## Native measurement

`GET /v1/peer-connections` on the protected management Unix socket returns
connection samples with `PathUsableAt`, `RouteSelectedAt`, `AgentListeningAt`,
`ReadyAt`, `Route`, setup/recovery durations, counts and current readiness.
Listening is stamped at the first QUIC listener bind, before tunnel clients or
higher-level peer services initialize. Times are native Unix/RFC3339 timestamps; local elapsed durations use monotonic
time. Zero means that the event was not observed locally.

Prometheus exports `net_peer_agent_listening_timestamp_seconds` and
`net_peer_connection_timestamp_seconds{peer_node_id,event}`, with events
`path_usable`, `route_selected`, and `ready` for completed sessions. Setup and
recovery histograms still retain every completed connection. Range's native
metric timeline also includes `net_peer_path_usable_timestamp_seconds`,
`net_peer_route_selected_timestamp_seconds`,
`net_peer_agent_listening_timestamp_seconds`,
`net_peer_ready_timestamp_seconds`, and `net_peer_connection_setups_total`.
Range samples include pending connection timestamps as well as completions.
Agent logs emit listener readiness and each completed resident setup.

Use the initiating endpoint's route selection for relay recovery. For a relayed
inbound source with no local outer route, `Route` is `inbound`, path availability
is the first observed inbound handshake, and route-selected is absent. This
receiver cannot observe the sender's earlier route selection. For restart, use
the restarted agent's own listening/ready timestamps. `ReadyAt` and setup count
identify a particular completion; a latest-completion duration seen again in a
later sample is not another recovery episode. Process restart resets counters.

## Regression and qualification

- `TestManagedClientAddressChangeInterruptsBackoff` installs a usable address
  while initial retry is saturated at 30 seconds.
- `TestManagedClientLossReconnectsImmediately` verifies that the first attempt
  after a lost established tunnel bypasses a 30-second configured retry delay.
- `TestResidentPathEventCancelsObsoleteAttempt` replaces a blocked direct
  attempt with a usable relay path without changing the reachable boolean;
  it must cancel the obsolete attempt and bypass its 30-second retry deadline.
- `TestPeerResidentRelayFallback` uses three agents and 6 Mbit/s shaping on
  both relay hops, leaves the failed direct link in membership and requires
  the selected relay to stay usable/ready within two seconds. No business
  message triggers establishment.
- `TestPeerResidentAgentRestart` SIGKILLs and restarts both the dialing and
  accepting agent in separate cases. The survivor retains its state. Native
  listening-to-ready must be nonnegative and at most two seconds, including
  silent-death detection in the accepting-agent case. The UDP path is 6 Mbit/s.
- Existing membership recovery, first queued P0 and reverse-session tests remain.
- `TestResidentNativeTimestamps` verifies the exported timestamps.

The ordinary hosted agent CI job runs a fixed batch of **20 attempts each** for
relay fallback, both SIGKILL restart roles and membership recovery. The fixture
is built before measurement. Every assertion/sample and the load report are
uploaded for 90 days; no retry discards a failure. Timing only qualifies when
all load samples are strictly below CPU count, using the existing gate. Runner
selection remains GitHub-hosted (`ubuntu-latest`); ARC is not used.

Reproduce the focused checks:

```sh
TMPDIR=/tmp go test -race -count=1 ./pkg/tunnel ./pkg/peer ./internal/agent \
  -run 'TestManagedClient|TestResident|TestPeerResident'
TMPDIR=/tmp go test -race -count=20 -v ./internal/agent \
  -run '^TestPeerResident(RelayFallback|AgentRestart|MembershipRecovery)$'
```

The first local fixed batch retained all 20 attempts per scenario: relay and
membership passed 20/20, accepting-agent restart passed 20/20, and dialing-agent
restart passed 19/20. One child failed to report process readiness within 10 s,
before a listening-to-ready sample existed. Its original Go exit is 1. The
load gate reports timing **INVALID**, with load 19.410–28.781 on four CPUs;
this batch does not qualify recovery and is not retried for a pass.

The complete local HTTP race suite finishes with original Go exit **1**:
`TestSC4_Relay` fails its initial QUIC dial after 5.13 s, before the legacy
service workload; all other packages pass. The unchanged five-second QUIC
handshake deadline is retained. Timing is **INVALID** (sampled load
3.615–93.932 on four CPUs). This is a local gate blocker, recorded on
[the issue](https://github.com/outpostos/OutpostNet/issues/129#issuecomment-7647316270),
and is not waived as timing noise or retried for a pass.

The final-source full agent suite and hosted results are recorded in the PR. An exploratory
parallel package run retained a local-dispatch p99 failure (9.316 ms >5 ms),
as well as the pre-fix restart/shaper failure; neither was qualifying evidence.
The final gates use CI's serialized package execution and CPU settings.
No e5box or VM was accessed. This change does not qualify OutpostRange#143:
its criterion-1 VM rerun is separate work, as are the existing 2,000-sample
first-P0 qualification and full Range acceptance campaigns.
