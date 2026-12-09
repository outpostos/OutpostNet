# NET-112: bounded P2 page progress

> Subsequent [architect disposition](https://github.com/outpostos/OutpostNet/issues/112#issuecomment-7537052378),
> 2026-12-08: the scheduler fixes are accepted in principle; hosted qualification
> is tracked in the [NET-114Q report](test-report-net114q.md). Replication
> zero-progress moves to #115, and local timing uses #107 ruling 2. The record
> below preserves the earlier results and blockers as originally observed.

The page-producer defect is fixed on product commit `65d82a2`; regression fixture
commit `94b55f8` adds scheduling margin without changing product budgets.
**Full Range criterion 1 remains unqualified:** the corrected VM campaign still
records ten-second state-push timeouts and zero fresh asset arrivals during its
measurement window, on both main and the candidate. This PR does not close that
remaining mixed-traffic acceptance gap or qualify the complete Phase 3b stack.

## Mechanism and regressions

P1's negative service balance was erased when its physical writer was busy and
another peer borrowed the link. Preserving that balance fixes the controlled
interleaving but did not resolve the VM failure. Additionally, rotating every P2
chunk let newer exchanges extend a large frame's transmission until its deadline.
Bounded P2 request/reply frames now retain their first-ready order across chunks,
including insertion ahead of newer chunks on the same peer. P0/P1 and open-ended
streams retain chunk rotation. Busy peers remain excluded independently; class
selection, 4,096-byte chunks, admission and share accounting are unchanged.

The existing queue cancellation regression also failed on unchanged main.
Cancellation can reach a physical writer before visiting queued siblings. The
writer checks caller, wrapper and scheduler contexts after a grant, before IO.
The initial child-only guard remained red; the final guard passes 100 race
repetitions in [this record](artifacts/net112/cancellation-fixed-parent.txt).

Public-interface regressions use real framed messages/remote responses and
controlled physical writes. Both fail against main `80b0186` and pass fixed
source. The frame fixture freezes seventeen 1 MiB encoded frames at 4 MiB/s:
chunk rotation needs at least 4.25 seconds; an ordered first frame needs about
0.25 seconds. Its three-second regression deadline leaves scheduling margin;
the VM's 30-second deadline is unchanged. The initial one-second fixture
occasionally exceeded its test-only deadline on the oversubscribed Mac; all
outputs remain retained. The revised fixture stays
[red on main](artifacts/net112/frame-margin-red.txt) and passes
[20 race repetitions](artifacts/net112/frame-margin-green.txt).

The load generator retains explicit `window-cancelled` rows when the measurement
deadline arrives before its context timer publishes the error. Transport results
are retained; earlier exchange failures remain failed samples. The prior failed
window-boundary verdict is preserved, alongside the
[red](artifacts/net112/window-red.txt) and [green](artifacts/net112/window-green.txt)
regression. No completed-call budget changes.

## Four-node evidence

All four authorized VMs ran Net agents, Mesh `69c2778e77b3` and Let `4927229ea5a2`.
Source node1 retained the 6 Mbit/s destination link, 524,288 B/s node-wide budget,
4,096-byte chunks, 30% P1 minimum and original P0 admission limits. Load retained
two 768 KiB producers per P1/P2 class, four periodic 8 KiB P1 controls, four-byte
P0 probes and a P3 stream. Real Mesh writes and durable Send/consumer ACKs ran
concurrently. Every agent and Mesh observation stream was captured. Fresh entity
prefixes prevent reuse of earlier assets; an actual peer callback verifies agent
route readiness before measurement.

| NET-112 requirement | Evidence/result |
| --- | --- |
| Reproduce on node1–4; native bytes per peer/class/exchange each second; inspect remote egress | `red-fresh`: both P2 producers complete zero pages and fail at 30.000534 / 30.001160 seconds. All four agents' native grant/write records are aggregated per second, including zero-byte gaps. Source frames remain incomplete; the remote receives no completed P2 page callback, so its large-page response has not entered scheduling. Raw request/response-side grants and replay script are indexed below. |
| Mechanism, red→green, unchanged page/latency/share budgets | `qualified`: P2 producers complete **4 / 4 pages**, max **10.110675 s**. P1 page producers complete **1 / 1**, max **24.331310 s**. All completed page calls succeed inside 30 s. **142 P0** calls, max **61.699 ms**; **64 small P1** calls, max **930.922 ms**. Native P1 eligible-backlog bytes are **5,306,294 / 17,692,836**; the original one-chunk allowance passes 30%. [Verdict](artifacts/net112/qualified-verdict.json), [summary](artifacts/net112/current-summary.json). |
| Coordinate with NET-111 | Isolated from its worktree, based on main `80b0186`. #113 was open/unmerged during VM validation. Fetch/check again before final publication and rebase if it merges first. |

The final callback records contain eight P2 and two P1 completed pages and
233,152 received stream bytes. Measured consumer ACKs are 84 / 139 / 176 on
node0 / node3 / node4. The publisher accepts fresh writes, but their EntityArrived
count is zero in the measured window. Replication progress retains state-push
timeouts at the existing ten-second host deadline on both `red-fresh` and
`qualified`; no cause in Mesh, Net or connection setup is asserted. The focused
producer budgets pass; complete Range mixed-load acceptance remains open.
No replication timeout is excluded or relabelled as success.

Earlier setup/candidate runs remain separate: wrong observation port, multipart
snapshot parsing, active callback, injection-control timeout after qdisc removal,
readback permission, missing agent route, reused entity identities, balance-only
candidate failure, and the first frame-order trace's window-boundary failure.
They do not replace the corrected `red-fresh` / `qualified` pair.

## Gates, restoration and retrieval

Build, vet, format, agent build and Python CI classification tests pass. The
final Mac HTTP race matrix fails `TestPeerBackloggedPagesAtRangeCapacity` and
`TestPeerBackloggedPagesWithSamePeerExchanges`; the final agent matrix passes.
[Exact Mac results](artifacts/net112/mac-checks.json) and every output, including
earlier failures, are retained in the [Mac archive](artifacts/net112/mac-archive-index.json).
The oversubscribed Mac does not qualify timing. The earlier run reported Linux
matrix latency failures and real chrony/NTS passes on authorized node1/node4,
but their raw logs were in VM `/tmp` and were not archived before the shutdown.
They could not be recovered after restart and are **not retained validation**.
The historical report is corrected here; Linux compilation logs alone do not
prove test results. No failing gate is waived or rerun until green.

Hosted [run 48199075665](https://github.com/outpostos/OutpostNet/actions/runs/48199075665)
on `f5603dc` passes both complete HTTP/agent jobs, including real chrony/NTS,
format, build, vet, classification tests, race tests and agent builds. Each
transport retains 1,506 passing tests across 26 packages with zero failures.
[Hosted summary](artifacts/net112/hosted-checks.json) and the downloaded raw logs
are preserved in the [restart archive](artifacts/net112/restart-archive-index.json).
Hosted success does not erase local failures or the mixed-load replication gap.

After restart, all four VMs already ran the original protocol-4.0 products.
An audit against both the saved baseline manifest and the original private
backups matches every binary/configuration/unit; all six services per VM
(four products, Range agent, chrony) are active, push/pull intervals are 2/5 s,
NTS is healthy and ticket fault rules, shaping and fixture paths are absent.
Fresh 120-second probes pass **600/600 on each VM**. The restart archive retains
both audits and all 2,400 probe records. Private backups and disposable run
builds are removed after checksum verification. No pin is promoted or PR merged.

Restart diagnosis replays the original captures without another deployment:
[replication blocker](artifacts/net112/replication-blocker.json) records zero
fresh asset arrivals at each VM during both measured windows and retains
per-peer timeout examples and first/last replication positions. These are status
observations, not distinct failed-call counts. The ten-second host timeout
remains unchanged. Further replication or connection changes require the
architect's disposition; NET-112 remains blocked on complete acceptance and
local gates. Fresh main is still `80b0186`; NET-111 PR #113 is open/unmerged.

[Evidence directory](artifacts/net112/README.md) contains hashes, verdicts,
regressions, operators and archive indexes. Evidence over 1 MiB lives under
`/data/outpost-archive/net-112/`, with member sizes and SHA-256 hashes. Extract into
a separate replay directory and run `operators/native-accounting.py <trial>`.
`operators/trial.py` uses Range tools at `d6e3416` in the existing run-root layout.
Captures are native SSE/command records; no sealed full Range qualification is
claimed.
