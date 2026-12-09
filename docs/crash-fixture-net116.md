# Crash fixture signal delivery (NET-116)

On macOS, `TestProcessCrashBoundaries` could fail with
`invalid character 'P' after top-level value`. The child had written its complete
JSON message ID and successfully sent itself SIGKILL, but continued far enough
to return to Go's test harness. The harness appended `PASS\n` before the pending
signal terminated the process. The parent correctly observed SIGKILL and then
rejected the extra stdout. This was a fixture race, independent of the HTTP or
agent transport selector.

The child now sleeps after requesting SIGKILL, without returning, running
deferred cleanup, or panicking while the signal is pending. Ten seconds without
termination causes an explicit panic; the parent rejects that exit. The grouped
Ack crash fixture uses the same wait instead of immediately panicking after its
kill syscall. Neither wait delays a successful crash: SIGKILL terminates the
process immediately when delivered.

`TestProcessCrashBoundariesDelayedSignal` schedules the real SIGKILL 20 ms later
to reproduce the delivery window on either platform. It reuses all four existing
boundaries and their assertions: SIGKILL exit, strict whole-output JSON decoding,
pending Outbox recovery after Send, Inbox redelivery after Accept/Receive, and
no redelivery after Ack. No output is stripped or ignored. The grouped-Ack
fixture still requires the exact concurrent group size and all-or-none recovery
after torn and synced writes.

## Reproduction

From the repository root, with Go 1.25.0 (the CI version):

```sh
export GOTOOLCHAIN=go1.25.0
OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=100 \
  -run '^(TestProcessCrashBoundaries(DelayedSignal)?|TestConcurrentAcksCrashMidGroup)$' ./pkg/delivery
go test -count=1 -run '^TestProcessCrashBoundariesDelayedSignal$' ./pkg/delivery
go build ./...
go vet ./...
python3 -m unittest discover -s hack -p 'test_*.py' -v
make fmt
git diff --check
GOOS=linux GOARCH=amd64 make build-agent
TMPDIR=/tmp OUTPOSTNET_TEST_TRANSPORT=http go test -race -count=1 -p 1 -json ./...
TMPDIR=/tmp OUTPOSTNET_TEST_TRANSPORT=agent go test -race -count=1 -p 1 -json ./...
```

`TMPDIR=/tmp` avoids the existing Mac Unix-socket path-length limit. The Linux
chrony/NTS integration runs in hosted CI. No VM or host clock changes are needed.

## Evidence

- [Original Mac red, 100 repetitions](artifacts/net116/red.txt): complete JSON
  followed by `PASS\n`, while the existing SIGKILL assertion passes. On Go
  1.25.0 darwin/amd64, 37 repetitions fail at 43 individual boundaries.
- [Delayed-signal red](artifacts/net116/delayed-red.txt): all four boundaries
  fail before adding the wait, under the race detector.
- [Repeated crash regressions](artifacts/net116/green.txt): 100 repetitions of
  each of the three fixtures pass (1,000 child process crashes).
- [Delayed-signal regression without race](artifacts/net116/delayed-norace.txt)
  also passes.

Full local and hosted gate results are recorded in the PR.
