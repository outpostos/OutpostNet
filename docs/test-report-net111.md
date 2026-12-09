# NET-111: local dispatch and resident peer sessions

Implements [ADR-0010 D10](https://github.com/outpostos/OutpostOS/blob/main/docs/adr/0010-unified-peer-transport.md)
and [the architect's ruling on #111](https://github.com/outpostos/OutpostNet/issues/111#issuecomment-7534445334).
The implementation revision is `878d0b7e73d6d8ccb01b6f297f512506126d579d`.
The final hosted startup experiment passes all 2,000 resident-source attempts;
the separately retained legacy source fails its unchanged latency assertions.
Final full-suite and local gate status is recorded below. No VM acceptance is claimed.
The required local full-suite gate remains **blocked** by the Mac failures
described below; hosted success does not make that local gate pass.

The old hosted main near-450 ms trace creates the source handler at 0.240640 ms
but first runs it at 168.055040 ms. Its P0
socket write completes in under 0.25 ms. The 524.566 ms trace creates the handler
at 235.420544 ms and runs it at 257.332480 ms. The delay precedes dial/scheduling.
The near-450 trace's transitions during that window include base64 encoding,
JSON validation and whole-frame buffer copies in concurrent 768 KiB exchanges.
Transition stacks identify what runs at a transition, not sampled CPU attribution;
the causal check is the real Unix-socket dispatch regression and framing change.

`TMPDIR` set to a short temporary directory, Go 1.25.0:

```sh
go test -race -count=1 -v ./pkg/peer -run '^TestLocalSocketDispatchUnderPageLoad$'
```

The original framing fails at n=20, p50 20.168 ms, p99/max 108.634 ms. The first
raw-frame version passes that n=20 command at p99 1.481 ms, but larger runs catch
remaining tails (7.005 and 5.857 ms). Bounded 16 KiB raw payload copies with yields
and an accept-loop handoff yield remove those tails in the n=100 regression:
p50 0.497 ms, p99 2.440 ms, max 3.669 ms in the full peer package. No socket pool
or business request warmup is used. All 100 samples enter the percentile.
The initial overlong local repro hit its harness deadline; it is not latency
qualification. The original full load harness passes locally before changes.

Resident connections are driven by membership/configured routes and observed
links. They bind source/destination to inner mutual TLS credentials, multiplex
independent logical streams, retain relay priority, and reconnect in the background.
Calls wait for readiness and are never replayed. Metrics include setup/recovery
histograms, reconnect count, ready state and setup failures; Range uses the
existing metric timeline without a contract change.

The real three-process QUIC/relay test initially exposed closure of relayed
sources absent from outer peers. Live authenticated inbound sessions now supply
that reachability evidence. The unchanged kill-before/after-persistence test
passes after the repair, preserving cursor retention, remote-only confirmation
and durable delivery. The first-response smoke is 14.470101 ms. These local
measurements are not substitutes for hosted qualification.

Framing removes the redundant outer base64 layer. The first full HTTP gate
correctly fails D7's old byte predictions (about 25% too high). The documented
coefficients now follow raw framing; the ±20% acceptance tolerance, capacities,
payloads, D8 eligibility/credit, 500 ms P0 and one-second small-P1 budgets stay
unchanged. No VMs or e5box were accessed.


The first fixed twenty-job batch on `4ff0117` detects a remaining dispatch tail
(5.927110 ms p99 in agent attempt 1). Those failed jobs are retained and are not
retried. Allocation profiling attributes 450.07 MiB / 453.64 MiB to `readFrame`
across the fixed six-page ×100 workload. The agent now uses `ListenUnixProxy`,
which reuses payload storage after synchronous forwarding completes. Generic
callbacks retain owned request bytes; returned replies remain owned too.
The free-buffer cache is bounded to 8 MiB and does not depend on GC retention.

Disabling reuse at this exact forwarding seam fails the regression with
474,822,296 allocated bytes and 122 GC cycles. With reuse, the full peer package
records 7,612,560 bytes, one GC cycle, p99 1.849400 ms and max 1.852148 ms.
All sockets are fresh, all 100 timings count, and the six 768 KiB producers are
unchanged. A new 16 MiB allocation guard makes this regression deterministic
when wall-time noise happens to hide the allocation problem. A separate local
loaded measurement (9.180 ms p99) is retained as a failure. The updated fixed
hosted batches must qualify the final implementation; no local timing waiver
is claimed.


A final static-path regression shows that a configured static tunnel can learn
a certificate node ID without an explicit node-to-region route, while warmup
initially attempted only the peer-directory opener. That peer stays unready
and records 26 failed setup attempts in the red test. The opener now uses the
static tunnel whose authenticated node ID matches the target, retaining explicit
route precedence. The test becomes ready before any business call; the unchanged
real relay/kill test and physical 6 Mbit/s membership-recovery test also pass.

## Fixed hosted first-response experiment

[Run 48199399193](https://github.com/outpostos/OutpostNet/actions/runs/48199399193)
uses twenty hosted runners, each executing 100 alternating pairs of fresh
Go 1.25.0 race-test processes. The paired sources are the exact implementation
revision above and legacy main `fe0683b7f40796b66a0fe944132df6bc1a78ded2`.
The original six-page offered load, real socket/agent/QUIC/host path and 500 ms
first-P0 assertion remain in place, including the original P1 route probes and
P3 prelude. The first P0 is measured after readiness. The separate membership
recovery test asserts zero host calls before initial readiness, proving background
establishment without business traffic. The independent dispatch test uses fresh
sockets without warmup. There is no per-call handshake, failed-job retry or
sample exclusion.

| Source | n | Responses missing/failed | P0 >500 ms | p50 ms | p99 ms | max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Legacy main | 2,000 | 0 | 57 | 314.408276 | 542.645412 | 639.720434 |
| NET-111 | 2,000 | 0 | 0 | 24.282877 | 36.424782 | 56.876484 |

Percentiles are nearest rank, `ceil(p*n)`, over every original sample. All
resident attempts pass, including their recovery test. The overall Actions run
is **failure** because 57 legacy attempts fail; this is not a green run or a
waiver of those failures. Each source has zero integrity errors. P1 producers
cancelled by the first-response-only diagnostic are not used as P1 latency
evidence; the full suites below supply that evidence.

Every resident attempt also exercises membership loss, an already queued P0,
background recovery and the complete real QUIC/inner-TLS path through a UDP
link capped at **750,000 B/s per direction (6 Mbit/s)**. Serialization charges
28 bytes of IPv4/UDP headers per datagram, including handshake and maintenance
traffic. Readiness is stamped before releasing queued work. Every recovery
completes within two seconds, with no missing sample:

| Measurement | n | p50 ms | p99 ms | max ms |
| --- | ---: | ---: | ---: | ---: |
| Link restored → connection ready | 2,000 | 31.220077 | 60.967931 | 62.698632 |
| Native connection setup (all completed sessions in the experiment) | 6,000 | 7.931005 | 12.691463 | 15.754908 |

The independent physical-link recovery batch
[48193326650](https://github.com/outpostos/OutpostNet/actions/runs/48193326650)
at `31cef4f` also passes all 2,000 original fresh-process attempts. Link recovery
p50/p99/max is 31.771065/61.630739/68.531920 ms; queued first-P0 response after
readiness is 5.915572/9.436776/14.526126 ms. It is kept separately, without
pooling different revisions or experiments.

Durable startup records, logs, original-content hashes, sanitized-retained hashes,
binary hashes, runner metadata and job results live in
[`artifacts/net111/startup-final`](artifacts/net111/startup-final/manifest.json)
and [`recovery-6mbit`](artifacts/net111/recovery-6mbit/manifest.json).
The distribution tables are reproducible with the checked-in scripts:

```sh
# Download each complete run into a separate directory, then:
python3 hack/startup-qualification.py summarize <startup-download> --expected 2000
python3 hack/resident-recovery.py summarize <recovery-download> --expected 2000
# Or extract every retained shard archive into one directory and summarize it.
# For split archives, concatenate .part00, .part01, ... before tar extraction.
```

## Full suites and previous attempts

The final twenty-job batch at `878d0b7`,
[48199443816](https://github.com/outpostos/OutpostNet/actions/runs/48199443816),
passes **HTTP ×10 and agent ×10**. All twenty fresh-socket dispatch regressions
pass; the largest per-job p99 is **4.887518 ms**, below 5 ms. All large-page
producers complete, the minimum eligible P1 share is **30.955578%**, and there
are zero P0/small-P1 budget violations. Every original job, sample and result
is retained in [`normal-final`](artifacts/net111/normal-final/final-summary.json).

| Final full-suite selector | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP | P0 | 3,348 | 17.385064 | 27.602205 | 43.630106 |
| HTTP | Small P1 | 1,600 | 298.398080 | 479.034238 | 521.956925 |
| agent | P0 | 3,367 | 16.766693 | 27.311061 | 28.903908 |
| agent | Small P1 | 1,600 | 296.768393 | 475.932829 | 529.024586 |

The twenty-job batch at `d725ea0`,
[48197190675](https://github.com/outpostos/OutpostNet/actions/runs/48197190675),
passes HTTP ×10 and agent ×10, including the independent fresh-socket local
dispatch test in every job. The largest per-job dispatch p99 is **4.428322 ms**;
zero jobs exceed 5 ms. All page producers complete. The minimum native eligible
P1 share is **30.878216%**, above the unchanged 30% requirement. No P0 or small-P1
sample exceeds 500 ms or one second. Full records and summaries are retained in
[`normal-pooled`](artifacts/net111/normal-pooled/pooled-summary.json).

| Full-suite selector | Class | n | p50 ms | p99 ms | max ms |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP | P0 | 3,355 | 17.005237 | 27.488871 | 38.101089 |
| HTTP | Small P1 | 1,600 | 298.793502 | 487.560412 | 511.564897 |
| agent | P0 | 3,348 | 17.487553 | 27.474309 | 38.694121 |
| agent | Small P1 | 1,600 | 298.291029 | 475.443175 | 508.169714 |

These workflow selectors cover the HTTP and agent state/delivery fixtures. The
latency fixtures themselves always use agent/QUIC, as on #111; their selector
labels are not two different latency paths.

Earlier complete batches remain visible:

- Initial startup [48190731775](https://github.com/outpostos/OutpostNet/actions/runs/48190731775),
  `4ff0117`: legacy 45/2,000 overruns; resident 0/2,000. Its unshaped recovery
  evidence is historical, not the physical 6 Mbit/s qualification.
  [`startup/summary.json`](artifacts/net111/startup/summary.json).
- Initial full matrix [48190735699](https://github.com/outpostos/OutpostNet/actions/runs/48190735699),
  `4ff0117`: five dispatch failures, worst p99 8.485585 ms; no P0/P1 overruns,
  minimum share 30.818102%. This is the red evidence for bounded ingress reuse.
  [`normal-initial/initial-summary.json`](artifacts/net111/normal-initial/initial-summary.json).
- Startup after allocation repair [48197124380](https://github.com/outpostos/OutpostNet/actions/runs/48197124380),
  `d725ea0`: legacy 39/2,000 overruns; resident 0/2,000. Recovery max 65.702447 ms.
  [`startup-pooled/summary.json`](artifacts/net111/startup-pooled/summary.json).

Every listed batch is run attempt 1. Failed siblings were retained, never retried.
The complete full-matrix retention command is:

```sh
gh run view <run> -R outpostos/OutpostNet --json databaseId,url,headSha,status,conclusion,attempt,jobs > <run-json>
python3 docs/artifacts/net111/retain-full.py <all-artifacts> <run-json> <destination> <batch-name>
```

## Local gate blocker

The restart verification uses Go 1.25.0 on the Mac, with a short `TMPDIR` for
Unix sockets. Build, vet, formatting, Python gate tests, actionlint and a
Linux/amd64 cross-build pass.
The exact full-suite command is:

```sh
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 -p 1 -json ./...
```

It fails when `pkg/delivery` reaches the unchanged default **10m0s package
timeout**. The active test is `TestInboxDrainWorkBudget/50000`, running for
2m2s when the package deadline expires. The package reports failure after
600.787 seconds. This is a local gate failure, not a P0/P1 exemption.
Another resumed local agent attempt fails `TestProcessCrashBoundaries/ack`
with `invalid character 'P' after top-level value` while parsing child-process
stdout. Both delivery test files are unchanged from main. The same full HTTP
attempt also fails the dispatch wall-time gate at p99 **21.355794 ms**, max
49.141798 ms; allocation remains bounded at 7,629,448 bytes and two GC cycles.
The resumed HTTP run overlaps a still-running prior NET-111 suite on the Mac;
these local timings do not provide isolated qualification. This observation
does not turn the dispatch failure into a pass. These failures prevent claiming
that all required local gates passed. There is no failed-job
retry or timeout increase to obtain a pass, and no out-of-scope delivery repair.
The final hosted twenty-job matrix passes all these tests in every job.

Earlier local full suites sometimes exit zero but their load-monitor gate
marks timing **invalid**. Other attempts contain timeout, formula, dispatch,
chrony-watch or tunnel failures. Complete earlier logs and load reports are
retained in [`local-prior`](artifacts/net111/local-prior/manifest.json); they are
not used for timing acceptance. Original command failures remain failures even
when the host's timing environment is invalid. D7/formula and dispatch fixes
have independent red/green evidence and fresh hosted qualification above.

Per the implementation instruction to stop and report a blocker rather than
widen issue scope, the PR and issue explicitly report this local validation
gap. No claim of complete local acceptance is made.
The resumed full run is stopped after those observed failures; remaining local
packages and a new full agent-selector run are not qualified. Sanitized failure
logs, the earlier still-running agent attempt's snapshot and verification logs
are retained in [`local-resume`](artifacts/net111/local-resume/manifest.json).

## Rollout limits

Upgrade agents, relays and host callback libraries together: raw frames and
resident session records are a coordinated alpha wire upgrade. State protocol
4.0, durable formats, remote-only acknowledgements, D8 eligibility and credit,
P0/P1 limits and the D7 ±20% tolerance remain unchanged. The D7 coefficients
change because the outer base64 encoding is removed. Yamux is pinned at v0.1.2.
No product dependency pins in Mesh/Let, VM deployment, e5box process, Range VM
acceptance or PR merge is part of this work.
