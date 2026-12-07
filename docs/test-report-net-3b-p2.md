# NET-3B-P2: partial scheduler fix, qualification blocked

**Not qualified; do not merge as a completed #105 fix.** P2 EOF and peer-level
P1 starvation have local fixes, but the unchanged whole-window P1 share check
still fails intermittently. Work stops here under the issue's instruction to
explain conflicting bounds rather than change budgets.

Baseline is Net `e037769`. The authoritative input is [Range PR #160 at
`2d19988`](https://github.com/outpostos/OutpostRange/tree/2d19988/docs/artifacts/v2-range-4-netfix):
P2's first exchanges close at 30s, small P1 max is 1.114743s, P1 share is
29.5123%, and full backlog readback takes 614.543111s against 600s.
Architecture basis: v0.2 D6/D7, ADR-0010 D5/D8.

## Findings and partial implementation

1. One peer cursor was shared by all classes. P1 dispatches repeatedly restarted
   P2's rotation. A two-second public scheduler regression gives peer d only
   94,208 bytes while b/c receive about 270,336 each. The inverse mix starves an
   8 KiB P1 control for a full second. Separate class cursors complete those
   transfers in about 1.2s / 140ms.
2. Four real local agents reproduce the original first-call P2 EOF/closed errors
   at 30s on Mac and Linux. A plain single-destination baseline
   `tools/egressload -mode local -capacity 524288 -duration 45s` passes: both P2
   workers complete six calls. Competing peers are necessary to expose this bug.
3. P1 stopped earning credit while its peer had a physical write in flight,
   despite queued P1 chunks. Its balance was also cleared across readiness gaps.
   Queued/in-flight demand now preserves earned credit, bounded by supplied work
   and the existing queue budget. Idle borrowing incurs no future debt.
4. Hosted HTTP CI still caught 29.94% P1 after the cursor/credit changes. The
   client already had P1 payloads while preparing connections/TLS/encoding, but
   the arbiter could not see them. Message demand now lasts from exchange setup
   through outgoing frame completion. It grants no permits and cannot block
   other peers. A 1.3s regression with 200ms setup is red twice at about 25%
   without this accounting and green around 30.1% with it. Failed setup or
   transmission releases demand; the failure-path regression checks that a
   failed dial cannot bank a future priority burst. Only remote responses
   acknowledge a message.

All changes are in Net (`pkg/peer` and tests/docs). P0 admission, configured
capacity/share/chunks/queue cap, deadlines, protocol, durable formats and
Mesh/Let pins remain unchanged.

## Remaining blocker

The final full Linux HTTP matrix still fails: P1 is **6,561,677 / 21,987,341 =
29.84%**, below 30% even with the existing 8,192-byte allowance. Every large
P1/P2 worker completes twice. P0 max is 92.844ms and small P1 max 534.633ms.
The failed assertion is retained, not skipped, retried until green, or relaxed.

The target scheduler contract says idle classes accrue no new credit
(baseline wording: “Idle classes bank no future credit”). The caller fixture is
continuously offered, but it is not continuously ready at the agent: there are
gaps before the agent receives a complete local frame and while the previous
call waits for its remote response. The agent has no P1 payload/class demand to
schedule in those gaps. It lends capacity to P2/P3 as required.

A read-only Go overlay measured **254,023 non-P1 bytes** sent with no known P1
message/chunk demand during a 45s window, with **zero clipped credit**. That
particular run passes at 30.04%; its passing verdict does not erase the failing
full-matrix counterexample. The distinction demonstrates why a whole-window
share is unstable: 30% service while demand exists and lending idle capacity do
not imply 30% of all window bytes. At g=30%, the existing 8,192-byte tolerance
covers only about 27,307 bytes of such lending (about 52ms at this capacity),
less than the observed demand gaps. Incidental P1 borrowing can offset these
gaps in some runs, but cannot establish the guarantee.

An architectural ruling is needed on the demand/measurement boundary: count
only continuously backlogged intervals, allow bounded credit while the class
has no known demand, or provide earlier admission/intention from the host.
None of those policies is selected here. Raising the effective P1 allocation
or weakening its check would change the frozen budget/acceptance. Product work
stops instead of introducing an unreviewed policy or a socket protocol change.

## Acceptance status

| Requirement | Status and evidence |
| --- | --- |
| Diagnose P2 EOF and steady progress | Local reproduction fixed: final four-agent runs complete every large P1/P2 worker twice in 45s, with no first-call 30s close. |
| Diagnose slower backlog catch-up / idle use | Shared cursor explains a destination throughput bias; independent rotations remove it and ready peers continue sending during setup/stalls. The original 215 MB VM readback has not been remeasured. |
| P0 ≤500ms / small P1 ≤1s | Pass in final full Linux counterexample and focused runs; the inverse-peer small-P1 starvation regression is fixed. |
| P1 ≥30% whole-window share | **FAIL / blocked**, 29.84% in the final full Linux matrix. Both this assertion and the original 8,192-byte allowance remain. |
| Budgets / scope | Unchanged; no VMs or other product repositories modified. |
| All CI gates | **Not passed.** Final local HTTP matrix fails the share assertion. Earlier hosted HTTP also fails; agent/preview passed on that earlier revision. Final-head hosted status is reported on the PR. |

## Reproduction and evidence

```sh
go test -race -count=1 -v ./pkg/peer \
  -run '^TestEgress(P2PeerProgressWithP1OnAnotherPeer|SmallP1ProgressWithP2OnAnotherPeer|P1ShareDuringConnectionPreparation|FailedPreparationDoesNotBankCredit)$'
go test -race -count=1 -v ./internal/agent \
  -run '^TestPeerBackloggedPagesAtRangeCapacity$'
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 ./...
```

[Validation and retained evidence](artifacts/net-3b-p2/validation.md).
Focused successes are not substituted for the final full-matrix failure.
The native four-VM mixed workload and 215 MB / 600s backlog reruns are not done.
Range PR #160 remains unqualified. No completed implementation is claimed.
