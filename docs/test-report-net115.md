# NET-115: replication exchange progress

Original base: main `4c3caa8`, including NET-111 / #113 resident connections.
NET-119R rebases this implementation onto `ff145e4`, including #114's scheduler
fixes, #118's durable Apply grouping and #120's macOS crash fixture repair.
See the [combined-code validation](test-report-net119r.md). No e5box/VM access
was used; VM confirmation belongs to OutpostRange#143.

## Diagnosis before design changes

The [diagnosis and arithmetic were posted on #115](https://github.com/outpostos/OutpostNet/issues/115#issuecomment-7537441584)
before implementation. `NewPeerSyncer` passes its peer HTTP codec client through
`NewHTTPSyncer` and `httpauth.Auth.Client`. The latter replaces a zero HTTP
client timeout with **10 seconds**. Archived state-push/pull failures in
[NET-112's replication blocker](https://github.com/outpostos/OutpostNet/blob/9732a8e/docs/artifacts/net112/replication-blocker.json)
include `Client.Timeout exceeded while awaiting headers`. Gossip adds no page
context deadline. The peer client and receiver also imposed **30-second**
wall-clock limits; none of these measures byte progress. The receiver need not
have entered its host callback when an incomplete page is aborted.

A 6 Mbit/s physical link is 750,000 B/s, with a configured application egress
budget of 524,288 B/s and 4,096-byte chunks. P1's 30% share leaves approximately
367,001.6 B/s for P2 before P0. A 768 KiB state JSON page becomes approximately
1 MiB in the HTTP message's base64 data. #113's raw outer frames remove the
second base64 expansion, not this first one. This is about 2.86 s for one P2
page, **11.43 s with four active P2 exchanges**, or 17.14 s with six. P0,
responses, framing and physical overhead add time. These are class-capacity
estimates, not a guaranteed per-flow completion bound. The historical outer
JSON encoding would yield about 15.24 s with four exchanges.

The fixed 10 s timer can therefore abort a continuously progressing transfer
under fair scheduling. This matches the issue's proposed direction. No queue,
class share, latency budget, page-size or connection architecture change is
included.

## Red then green

```sh
go test -race -count=1 -v ./pkg/state -run '^TestPeerReplicationProgressUnderMixedLoad$'
```

On main, before the fix: **FAIL at 10.140997945 s**, with
`context deadline exceeded (Client.Timeout exceeded while awaiting headers)`.
The [red result was posted separately](https://github.com/outpostos/OutpostNet/issues/115#issuecomment-7537484922).
After the fix, the first focused run received three complete fresh assets in
the remote Store and its final acknowledgement at **12.979669782 s**.

The fixture uses a real GossipEngine, state/peer codecs, remote Store and TCP
connections at the unchanged 524,288 B/s and 4,096-byte settings, with saturated
P1 plus three competing P2 page producers. It checks complete remote values and
acknowledged cursor advancement. It deliberately exercises a transfer longer
than the old 10 s limit. This is a deterministic Net regression, not Mesh/VM
acceptance of the original deployment.

```sh
go test -race -count=1 -v ./pkg/peer -run 'Test(Exchange|ProxyForwards|ReceiverProgress)'
go test -race -count=1 ./pkg/agentconfig -run '^TestPeerExchangeTimeoutConfiguration$'
```

Focused tests cover class-rate derivation and overrides, invalid configuration,
no progress during dial/write/read, remote callback cancellation, caller
cancellation, partial-frame progress/stall, and socket proxy progress across
multiple idle intervals. A trickling transfer still hits the overall cap.
Progress notifications are never interpreted as the final remote acknowledgement.

The original [20-job hosted batch](https://github.com/outpostos/OutpostNet/actions/runs/48210163017)
at `6e7071b` exposed a cancellation error-reporting race in HTTP job 7: the
remote server can close or return a serialized cancellation before cancellation
propagates to the client watch's child context. The client could return `EOF`
or an untyped `context canceled` error instead of the caller's cancellation
cause. The existing caller regression reproduced this in **7/200** local
attempts before the repair. Checking the parent cause, including before
interpreting remote error strings, fixes both paths. The same 200 caller
attempts passed afterward; another 200 runs covering both ordinary and custom
cancellation causes passed. All original hosted samples remain retained; the
repaired revision receives a fresh complete batch, not retries of failed jobs.

## Validation and limits

Local and hosted qualification results, including every original failed attempt,
are recorded in the PR description and its qualification comment. The retained
[red](artifacts/net115/red.txt) and [first green](artifacts/net115/green.txt) logs
show the diagnostic loop. Required local gates are build, vet, format, Python
classification tests, the full HTTP/agent race matrices and the agent build.
Linux chrony/NTS integration requires Linux; attempting the opt-in test on the
Mac reports `Linux required`. It is exercised on hosted Ubuntu runners.

#114 addresses finite-frame ordering and signed P1 balance. Longer exchange
lifetimes do not establish scheduler fairness. The [NET-119R report](test-report-net119r.md)
records validation of the combined code separately from the original hosted
20-job batch. The #143 VM rerun remains separate. State hosts embedding Net
must upgrade their dependency; no Mesh/Let pins or VM binaries are changed by
this Net-only issue.
