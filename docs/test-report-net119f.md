# NET-119F: post-rebase fixture and dispatch qualification

Scope: the latest architect comment on [#115](https://github.com/outpostos/OutpostNet/issues/115),
addressing the two hosted failures in [48802429065](https://github.com/outpostos/OutpostNet/actions/runs/48802429065).
PR [#119](https://github.com/outpostos/OutpostNet/pull/119) remains open and unmerged.
The starting PR revision is `f12e366748e56c15f835a45acb83516b34c61274`;
the comparison baseline is main `f5f60dcad4ec506ed0e0b6caee62325022ce8665`,
including #114, #118, #120 and #124. This follow-up changes no latency budgets,
scheduler shares, production rates or consumer pins. No e5box or VM access.
Fixture commit: `687a149`; dispatch repair: `744b42c`; CI-only merge of #123:
`126cf1a`. The latter has no peer/state source difference from the repair.
The final byte-progress bookkeeping and resource changes are `ff48a76` and
`040c96a`. Qualification below identifies the exact source for each cohort.

Result: the fixture requires at least 15.354 s and preserves acknowledged
replication. Final hosted qualification passes all 50 main and 50 PR attempts,
and both hosted CI jobs pass. Avoidable dispatch work is removed; a small
paired median p99 cost of 0.035175 ms remains explicitly measured. Final local
gates are **blocked**, with one unchanged QUIC startup failure; the local
agent full run is stopped incomplete under the user's stop-on-blocker rule.

## Replication fixture

The old 524,288 B/s fixture passed in less than 10 s with #114's faster P2
scheduling, so elapsed time depended on competing demand. The hosted agent
attempt completed in 9.97 s and HTTP in 9.96 s, failing the unchanged >10 s
assertion. The issue's old 10 s reference remains unchanged.

The fixture now shapes at 65,536 B/s with the same three 185 KiB values in
one push page, 4,096-byte chunks, P1 share 30%, one continuously offered P1
writer and three continuously offered P2 writers. Competing frames are 16 KiB
so their serialization at the lower fixture rate does not introduce unrelated
30 s byte-idle expiry. This is a test rate, not a change to the criterion's
production capacity or scheduler guarantees.

The state JSON base64-encodes the values; the peer HTTP codec base64-encodes
that JSON. Even omitting all metadata and competition, the page contains at
least `base64len(3 * base64len(185 * 1024)) = 1,010,352` bytes. Subtracting one
immediately granted chunk gives `(1,010,352 - 4,096) / 65,536 = 15.354248046 s`.
The fixture asserts this lower bound before starting. It retains the original
>10 s, complete remote payload and acknowledged-cursor assertions, and also
checks that completion cannot beat its serialization lower bound.

Red then green, using:

```sh
TMPDIR=/tmp GOFLAGS=-p=1 go test -race -count=1 -v ./pkg/state \
  -run '^TestPeerReplicationProgressUnderMixedLoad$'
```

- First add the construction assertion at the old rate: **red**, lower bound
  `1.919281005 s < 15 s`.
- Copy the corrected fixture onto exact main: **red**, inherited HTTP timeout
  after **10.098503296 s**, before any remote Store acknowledgement.
- Corrected PR fixture: **green**, three complete remote assets and acknowledged
  cursor in **24.011949946 s**; native counters show one completed state page
  of 1,011,287 bytes while P1/P2 are offered.

## Dispatch experiment

Both binaries use the identical, unchanged `TestLocalSocketDispatchUnderPageLoad`
(SHA-256 `87138153141b3604d07fdc204ce59afee7209deba92a7a21794f6ac73c730785`).
Each invocation creates fresh sockets, sends 100 P0 calls under six concurrent
768 KiB P2 writers, and retains the original p99 ≤5 ms and allocation ≤16 MiB
checks. Each batch has exactly 50 attempts per revision, alternating main/PR
then PR/main by pair; no attempt is retried or excluded.

The comparison runs on a local Intel Mac, Go 1.26.1, four logical CPUs.
[#123](https://github.com/outpostos/OutpostNet/pull/123) merged while the local
gates were running. Its `QUAL_RUNS_ON` routing covers the existing qualification
modes, which do not include this paired dispatch experiment. This comparison
uses the authorized local fallback. The new main `64f345b` has identical peer
and state source to the pinned baseline `f5f60dc` (only CI/docs/harness changes).
The Linux chrony/NTS gate cannot run here.

```sh
# In each revision's isolated worktree, before timing (distinct output files):
TMPDIR=/tmp GOFLAGS=-p=1 go test -race -trimpath -c -o "$PEER_TEST_BINARY" ./pkg/peer
# Run without other gates competing for CPU:
GOMAXPROCS=2 python3 hack/dispatch-comparison.py --main-bin "$MAIN_PEER_TEST_BINARY" \
  --pr-bin "$PR_PEER_TEST_BINARY" --output "$COMPARISON_OUTPUT" \
  --max-start-load 3.25 --cooldown-seconds 5
```

Load is sampled before, throughout (every 0.1 s), and after each process. Timing
is valid only when every one-minute load sample is strictly less than four.
The harness waits for configurable load headroom before each invocation and
pauses five seconds afterward. It uses the shared Mac CI work lock introduced
by #123. Raw logs preserve all functional and budget failures.

The first, unpaced batch started after load fell below four, but the repeated
race workload pushed load above four. **All 100 attempts have invalid timing**.
Main failed 7/50 times; PR failed 10/50. Their medians of per-attempt p99 are
1.835724 ms and 2.512973 ms respectively. This batch is retained as invalid
evidence and is not used to infer a regression or claim qualification.

The second cohort, `dispatch-before`, completes the same 50+50 on the original
peer source with default Go parallelism (four CPUs). It retains 49 valid timing
attempts per revision and one invalid per revision. All distributions include
every attempt, including the two invalid points; the cohort as a whole is not
timing qualification. Main fails 1/50, PR 10/50. All eleven budget failures
themselves have valid timing. Medians of per-attempt p99 are 1.416381 ms and
2.410112 ms; maxima are 10.605817 ms and 10.646863 ms. In particular, main's
pair 20 fails at 10.605817 ms with load below four throughout.

This cohort was paused between attempts after a retained prefix of 26, while
waiting for load <3, then resumed at the next attempt with pre-start load <3.5.
No attempt was repeated. The throughout-run validity condition remained load
<4, and both invalid points remain recorded. The shared Mac work lock was
acquired after attempt 8 and held for the remaining work, except this pause.

## Removing dispatch overhead

The source added two operations before dispatch: an eagerly started notification
goroutine/ticker, and a synchronous policy frame even when the socket client
already held exactly the same default idle/cap limits. Both add local work;
the policy frame also wakes the client before the final reply is ready.

Notification workers now start on the first actual downstream byte. The
exchange's independent idle/cap watches still expire silent callbacks. A
complete `dispatch-lazy` cohort then runs 50+50 with the current Mac CI policy
`GOMAXPROCS=2`, four logical CPUs, identical workloads and fixed budgets.
All 100 timing attempts are valid and pass 5 ms, but this alone is insufficient:
the paired median p99 difference is **+0.1607305 ms**, with bootstrap 95% interval
**[+0.064943, +0.290478] ms**. The remaining shift was retained and investigated.

`TestDefaultProxyDispatchDoesNotWaitForPolicyRead` isolates the remaining IO:
it uses the real server handler and an unbuffered connection, and waits for
transport dispatch before reading the response. With default limits the client
already knows the policy, so dispatch must not wait for a redundant policy read.
Before the frame guard it fails deterministically after 2 s:

```text
dispatch waited for an unnecessary default-policy frame
--- FAIL: TestDefaultProxyDispatchDoesNotWaitForPolicyRead (2.00s)
```

The proxy now omits that frame only when its limits equal the shared client
defaults. It still configures its own watch for the request's class and sends
every non-default policy before downstream work. Explicit client overrides
and caller deadlines remain authoritative. The regression and all existing
progress/cap/policy/stream/cancellation cases pass **10 repetitions with race**:

```sh
TMPDIR=/tmp GOMAXPROCS=2 GOFLAGS=-p=1 go test -race -count=10 -v ./pkg/peer \
  -run '^Test(DefaultProxy|Exchange|ProxyForwards|ReceiverProgress|SocketPolicy|StreamOutlives|ResponseBytes)'
```

The final `dispatch-paced` cohort uses the same two-CPU Go setting as
`dispatch-lazy`, alternates the same 50 pairs, waits for load <3.25 before each
attempt, and retains the original strict load <4 criterion throughout.
It completes **50/50 timing-valid attempts on each revision**. The final four
pairs wait during a sustained Mac load spike above 10, then resume after
capacity recovers. The pause produces no extra or repeated test attempts.

| Distribution across 50 invocations (ms) | Main | Repaired PR |
| --- | ---: | ---: |
| Median test p50 | 0.488339 | 0.539120 |
| Median test p99 | 1.152925 | 1.179049 |
| p90 of test p99 | 1.731845 | 1.623779 |
| Maximum test p99 | **8.197295** | 2.518503 |
| 5 ms failures | **1/50** | **0/50** |

The paired median p99 difference is **+0.0812505 ms**, bootstrap 95% interval
**[-0.129960, +0.194681] ms**: this detects no remaining p99 shift. This is a
distribution of test-invocation quantiles, not a pooled p99 of all 5,000 P0
calls. The paired p50 difference remains +0.051425 ms, interval
[+0.043847, +0.057955] ms; it is reported without claiming exact equality.
Bootstrap uses 10,000 paired resamples, seed 119.

Every load sample is below four: main 2.110352–3.974121, PR
2.207520–3.802734. The PR's largest allocation is 9,277,056 bytes, below
16 MiB. Main pair 47 fails the unchanged 5 ms gate at **8.197295 ms** while
every load sample for that invocation is **3.2099609375 < 4**. That failure
remains a failure; the cohort's process exit is 1. It is not a clean pass of
main's D10 budget.

The requested follow-up is [OutpostNet#126](https://github.com/outpostos/OutpostNet/issues/126),
with both distributions, exact source/compiler/CPU inputs, the valid main
failure and the unchanged budgets. No main dispatch repair is folded into
NET-119F.

## Hosted comparison and final gates

During the long Mac capacity wait, the fixed comparison was also dispatched
on hosted Ubuntu through the new manual mode, using the same 50-pair workload:
[48829083342](https://github.com/outpostos/OutpostNet/actions/runs/48829083342).
The mode defaults to `QUAL_RUNS_ON` and exposes an explicit hosted fallback.
Both peer test binaries built successfully without private-module access;
this package's dependency graph contains no OutpostRange module. Every original
local cohort remains retained alongside the hosted result.

The source was pushed to the existing non-draft PR at `96bf580`; ordinary
HTTP/agent CI is [48829019914](https://github.com/outpostos/OutpostNet/actions/runs/48829019914).
Hosted jobs started successfully, so no billing rejection has occurred in this
follow-up. Real Linux chrony/NTS runs in ordinary CI and is not claimed on Mac.

Before the dispatch optimization, both complete local race suites pass
26 test packages each (HTTP 986.4 s, agent 878.3 s, original Go exits 0;
recorded timing invalid). The final source with #123 starts its local rerun
after the comparison releases the shared Mac work lock: formatting, **19
Python tests**, build and vet pass. Full HTTP/agent race suites and final
hosted results are recorded with the completed evidence below.

### Final hosted source: `040c96a`

The first hosted cohort at `96bf580` passes all 100 budget checks but retains
a paired median p99 cost of +0.0633415 ms, 95% interval
[+0.042893, +0.080914] ms. The next cohort at `ff48a76` also passes all 100
checks, with +0.082939 ms, interval [+0.0500065, +0.1079915] ms. Neither is
reported as an indistinguishable distribution. Their complete data remains
in `dispatch-hosted-policy` and `dispatch-hosted-atomic` artifacts.

The final code avoids the per-byte mutex using monotonic atomic elapsed
timestamps. CAS orders progress against idle expiry and prevents a late byte
from reviving a stopped watch. It uses one timer for the earlier of two
independent bounds: idle expiry and the cap measured from immutable exchange
start. Byte progress never extends that cap. Forwarding channels, ticker and
worker are allocated only on first downstream byte, with concurrent shutdown
joining any existing worker. Ten repetitions of all focused race regressions
pass after each change; no budget or progress requirement is relaxed.

[Final hosted comparison 48840910025](https://github.com/outpostos/OutpostNet/actions/runs/48840910025)
tests main `f5f60dc` against exact PR `040c96a`, Go 1.25.0 linux/amd64, four
CPUs, GOMAXPROCS=2. Both binaries use `-race -trimpath` and the unchanged
dispatch fixture. **Main 50/50 and PR 50/50 have valid timing and pass the
unchanged 5 ms and 16 MiB gates.**

| Distribution across 50 hosted invocations (ms) | Main | Final PR |
| --- | ---: | ---: |
| Median test p50 | 0.279700 | 0.292386 |
| Median test p99 | 1.111315 | 1.149798 |
| p90 of test p99 | 1.201396 | 1.281050 |
| Maximum test p99 | 1.306854 | 1.496031 |
| 5 ms failures | **0/50** | **0/50** |

The final paired median p99 difference is **+0.035175 ms**, 95% interval
**[+0.012956, +0.0493755] ms**. The p50 difference is +0.0120355 ms, interval
[+0.006190, +0.020462] ms. A small measurable cost remains; this report does
not claim exact distribution equality or zero overhead. The added avoidable
policy IO, eager forwarding resources, per-byte mutex and duplicate timer
allocation have been removed. The remaining progress/timeout bookkeeping cost
is explicit, with every final invocation below the original budget.

Load stays below four throughout: main 0.027344–1.289063, PR
0.022461–1.185547. Maximum PR allocation is **8,809,896 bytes** (<16 MiB).
Original per-invocation outcomes, all load samples, input hashes and compiler
metadata are retained in `dispatch-hosted-final` and `hosted-environment.json`.
The bootstrap method and seed are the same as the local comparison.

[Ordinary CI on the final source 48840703980](https://github.com/outpostos/OutpostNet/actions/runs/48840703980)
passes both complete HTTP/agent jobs, including real Linux chrony/NTS, format,
Python checks, build, vet, race suites and Linux agent builds. The previous
source runs [48829019914](https://github.com/outpostos/OutpostNet/actions/runs/48829019914)
and [48833927411](https://github.com/outpostos/OutpostNet/actions/runs/48833927411)
also pass and remain historical evidence for their own source revisions.

### Local gate history

The `gates-policy` attempt completes HTTP with original Go exit 1: only
`TestManagedClientShutdownTimeout` fails, on a QUIC dial timeout before its
workload. Its agent attempt is stopped when the next performance change is
made. The `gates-atomic` attempt completes HTTP with original Go exit 1:
`TestRunStopsEntriesBeforeReturning` reports `host not ready` after 5 s;
its agent attempt is likewise incomplete when the final resource change is
made. Both attempts have invalid timing. Their full logs, original exits and
explicit abort records remain retained. No complete local pass is inferred
from these attempts, and neither startup failure is repaired in this ticket.

### Final local gate outcome on `040c96a`

Commands use Go 1.26.1 darwin/amd64, GOMAXPROCS=2, GOFLAGS=-p=1 and TMPDIR=/tmp.
The canonical Mac work lock and capacity check run the gate controller once.

| Gate | Original result |
| --- | --- |
| Format + clean Go diff | Pass |
| Python classification/capacity checks | **19 pass** |
| `go build ./...` and `go vet ./...` | Pass |
| Complete HTTP `go test -race -count=1 -p 1 -json ./...` | **Exit 1**, 25 passing / 1 failing test packages, 837.9 s; timing invalid |
| Complete local agent race suite | **Stopped incomplete** after the HTTP blocker; no full pass claimed |
| Standalone agent build and Linux amd64 cross-build | Pass |

The one HTTP failure is `TestPeerBackloggedPagesAtRangeCapacity`:

```text
agent exited before ready: start tunnels: start tunnel client for d:
connect to 127.0.0.1:<port>: quic dial 127.0.0.1:<port>:
timeout: no recent network activity
--- FAIL: TestPeerBackloggedPagesAtRangeCapacity (5.12s)
```

It exits during tunnel startup before the mixed workload. The tunnel lifecycle,
tunnel manager and Service host match main byte-for-byte; their source hashes
are retained in `unchanged-startup-source.json`. No unrelated startup repair,
deadline change or retry is added to NET-119F. The final local HTTP attempt
still passes the strengthened replication fixture in **23.78 s** and dispatch
at p99 **2.882077 ms**. Its original failure is not waived as timing noise.

All original cohorts, complete HTTP logs, partial agent logs, capacity records,
original command exits, input/source hashes and abort records are retained in
[the evidence directory](artifacts/net119f/manifest.json). Every compressed
file has a SHA-256/size entry in that manifest. `before-*`, `policy-*`,
`atomic-*` and `final-*` gate files identify their respective source stages;
none of the incomplete local agent attempts is reported as a full run.

The remaining main D10 margin is tracked by #126. Local startup/gate triage
remains outside this ticket; VM confirmation remains OutpostRange#143. PR #119
stays non-draft, open and unmerged.
