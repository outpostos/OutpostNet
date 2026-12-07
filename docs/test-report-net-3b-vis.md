# NET-3B-VIS: idle capacity must not penalize later P1 service

Issue [Net #103](https://github.com/outpostos/OutpostNet/issues/103), epic
[OutpostOS #57](https://github.com/outpostos/OutpostOS/issues/57).
Base `85e482094226e9652967eb9075b24acb73700b79`; macOS/amd64, Go 1.26.1.

## Origin and diagnosis

[Range PR #160's report](https://github.com/outpostos/OutpostRange/blob/feat/V2-RANGE-4-peer-acceptance/docs/artifacts/v2-range-4/test-report.md)
records a strict product stop at 122,600/200,000 publications: complete batches
exceeded the unchanged 2 s steady visibility budget on node3/node4. Its priority
trial also had twelve 768 KiB page deadlines and only 24.85% P1 bytes. Those
results remain failed/unqualified; this change does not re-judge them.

The local reproduction first sends P1 on an otherwise idle link, then introduces
backlogged P2. Before the fix, every borrowed P1 byte increased a negative share
debt. P1 subsequently waited while P2 repaid that historical debt. In two runs,
P1 received 0/503,808 and 12,288/364,544 bytes, respectively. This is not a
30% maximum-rate restriction: P1 already borrowed idle capacity, but paid for it
later. The fix accounts P1 debt only while P2 competes; P3 pauses while P1 is
ready. Admission, pacing, weights, chunk size, and protocol remain the same.

Ranked alternatives checked: share debt after idle service (reproduced), chunk
requeue timing (mixed-load regression), and queue/member/classification loss
(queue saturation and split-batch regressions). No temporary instrumentation
remains in product code.

## Acceptance evidence

| Requirement | Automated evidence / reproducible record |
| --- | --- |
| Local reproduction reaches scale | `TestEgressBatchVisibilityAt200K` seeds four real Store replicas with 199,800 records, then writes 200 more in one batch. It holds the last chunk of a 4 MiB P1 idle-capacity warmup until the actual P1 manifest request and P2 load can queue. On the original scheduler the manifest request exceeds its fixed 2 s deadline. The corrected scheduler completes it. |
| Determine batch/member/manifest classes | `NewPeerSyncer` classifies whole pages by the highest configured key prefix, including manifest members. The scale test sends three ordered pages: ordinary members in P2, the page containing `control/final` in P1, and its manifest in P1. A batch may cross pages/classes; a frame's chunks retain its admitted class and order. No class or protocol rule changes. |
| Work-conserving idle use and 30% guarantee | `TestEgressP1ShareAfterIdleCapacity`: 1 MiB idle P1 warmup, then four producers in each of P1/P2. P1 receives its 30% of bytes within the existing two-chunk packetization bound. Historical borrowed capacity no longer incurs debt. |
| Large P1/P2 progress and P0 latency | `TestEgressBackloggedLargePages`: every 768 KiB producer completes a real framed remote exchange while both classes remain loaded; P0 probes ≤500 ms, small P1 probes ≤1 s; P1 ≥30% less two chunks. Existing weighted/P3 pause and unreachable-peer tests remain applicable. |
| Full 8 MiB queue behavior | `TestEgressEightMiBQueueRejectsWithoutDroppingAcceptedChunks` saturates the configured 8 MiB queue behind a blocked physical writer. Admission returns `ErrEgressFull`; every admitted caller releases on cancellation, and no bytes or messages are counted as sent. The scheduler queues one chunk per writer; rejection returns an error/partial write, leaving the host cursor/outbox responsible for retry. It never acknowledges or silently drops a batch member. Existing agent-kill/cursor tests cover remote-only acknowledgement and retry. |
| Atomic visibility and unchanged ADR-0011 budgets | The four-replica scale test verifies each partial batch stays hidden, then every member is readable immediately after the final remote Store reply with no further writes, and all 200,000-record content hashes match. The transport-request 2 s deadline is an additional local regression bound; it is not a replacement for ADR-0011's completion-to-visibility clock or VM referee. |
| Reusable mixed backlogged criterion-1 fixture | [`tools/egressload`](../tools/egressload/README.md) supports protected callbacks plus agent-socket load on real authenticated routes, and a standalone loopback mode. It keeps large P1/P2 requests queued and records per-producer remote completions, small P0/P1 response times and received P3 bytes. Real product traffic and independent agent metrics remain required for Range qualification. |

## Reproduction and gates

```sh
TMPDIR=/tmp go test -race -count=1 -v ./pkg/peer ./pkg/state \
  -run 'TestEgress(P1ShareAfterIdleCapacity|BackloggedLargePages|EightMiB|BatchVisibilityAt200K)'
TMPDIR=/tmp go run ./tools/egressload -mode local -capacity 4194304 -duration 8s
make fmt
git diff --check
go build ./...
go vet ./...
GOOS=linux GOARCH=amd64 make build-agent
TMPDIR=/tmp GOMAXPROCS=4 OUTPOSTNET_TEST_TRANSPORT=http go test -p 1 -race -count=1 ./...
TMPDIR=/tmp GOMAXPROCS=4 OUTPOSTNET_TEST_TRANSPORT=agent go test -p 1 -race -count=1 ./...
# Linux host with chrony/NTS installed, private processes and virtual clocks only:
OUTPOSTNET_CHRONY_TEST=1 go test -race -count=1 -v ./internal/chrony
```

Recorded outputs and final gate results are in [the validation record](artifacts/net-3b-vis/validation.md).
No Mesh contract or generated code changed. No ADR change is required.

## Limits

No VMs were accessed or changed. The isolated Linux host NTS test uses private
loopback ports, sockets and `chronyd -x`. The original complete-hidden VM symptom
is not independently reproduced as a Store publication delay: publication is
synchronous when the manifest and members are present. This fix eliminates a
reproduced transport starvation bug with the same scale/large-page conditions;
Range must rerun criterion 1 and the **full** RANGE-1/RANGE-2 regression to decide
whether it explains every original violation. The 2 s steady, catch-up p99 ≤2 s
and per-batch 5 s ceiling remain unchanged. Local success is not VM qualification.
