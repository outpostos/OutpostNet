# NET-3B-P2: peer progress and backlogged P1 share

Implements [Net #105](https://github.com/outpostos/OutpostNet/issues/105), including
[the architect ruling](https://github.com/outpostos/OutpostNet/issues/105#issuecomment-7493979024)
recorded in ADR-0010 D8 / OutpostOS#59. The share guarantee applies while P1
has known queued data. Idle capacity is lent to other classes.

Baseline is Net `e037769`. The authoritative input is [Range PR #160 at
`2d19988`](https://github.com/outpostos/OutpostRange/tree/2d19988/docs/artifacts/v2-range-4-netfix):
P2's first exchanges close at 30s, small P1 max is 1.114743s, P1 share is
29.5123%, and full backlog readback takes 614.543111s against 600s.
Architecture basis: v0.2 D6/D7, ADR-0010 D5/D8.

## Diagnosis and implementation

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

5. The architect resolved the remaining measurement boundary on 2026-12-07.
   `EgressSample.BytesWhileP1Backlogged` now meters actual bytes written per
   peer/class when a chunk was dispatched with known P1 demand. Demand uses
   the scheduler's existing queued/in-flight chunks and provided message frames;
   no demand, credit, selection or pacing policy is added. The last P1 chunk is
   included. Failed/short writes contribute only bytes actually written, and
   cancelled grants contribute no unwritten bytes. Demand is captured before
   dequeue, so later completion timing cannot change attribution.
6. The observation stream exports the same cumulative counter as
   `net_egress_bytes_while_p1_backlogged_total`, with the existing peer/class
   labels and process epoch. Share gates use start/end deltas: P1's counter
   divided by all classes' counters, with a nonzero denominator and one
   4,096-byte chunk of packetization allowance. The configured share stays 30%.
   `tools/egressload` gates local mode on these deltas and documents the identical
   agent-observation calculation. Every latency, completion, P2 progress, P3
   receipt and failure-path credit check remains enabled.

Changes are confined to Net's scheduler, observations, tool and tests/docs.
P0 admission, configured capacity/share/chunks/queue cap, deadlines, protocol,
durable formats and Mesh/Let pins remain unchanged.

## Historical whole-window failure

Before the ruling, the final full Linux HTTP run gave P1 **6,561,677 /
21,987,341 = 29.84%** with the old 8,192-byte allowance. Both P1/P2 workers
completed twice, P0 max was 92.844ms, and small P1 max was 534.633ms. That
failure remains in [the retained evidence](artifacts/net-3b-p2/final-linux-http-failed.txt).

The continuously offered fixture has gaps before the agent receives a complete
local frame and while calls await remote responses. A read-only diagnostic
observed 254,023 non-P1 bytes sent without known P1 demand, with zero clipped
credit. Lending those intervals is work conserving. ADR-0010 D8 now explicitly
excludes them from the share denominator. Whole-window bytes remain available
as `Bytes` / `net_egress_bytes_total`.

## Validation

Both full Linux HTTP and agent race matrices pass on the metering implementation
in [CI run 47904667141](https://github.com/outpostos/OutpostNet/actions/runs/47904667141),
including NTS, format/vet and the Linux agent build. See
[the validation log](artifacts/net-3b-p2/validation.md) for package results,
source hashes and retained Mac failures; no full Mac matrix success is claimed.
The new deterministic race regressions cover idle lending before and after P1,
all classes during an in-flight P1 write, the last P1 chunk, partial failures,
and demand transitions between dispatch and completion. The observation test
checks the metric value and labels; tool tests check deltas, idle exclusion,
all-class denominator, the exact one-chunk boundary, and empty intervals.

```sh
OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 ./...
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 ./...
go vet ./...
go run ./tools/egressload -mode local -capacity 524288 -duration 45s
```

The Linux CI matrices run the normal parallel-package `make test` for both
transports, plus real chrony/NTS, format/vet and the agent build. A supplemental
Mac HTTP run used a short temporary path and serial packages. Its priority
test passed, but it also reported a port-zero fixture failure; that extra run
was stopped once both full Linux matrices were green.

The native four-VM mixed workload and original 215 MB / 600s backlog reruns
remain unperformed. Range PR #160 at `2d19988` remains unqualified. This PR
changes Net only and is left unmerged.
