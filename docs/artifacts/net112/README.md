# NET-112 evidence

The [report](../../test-report-net112.md) maps criteria and records the remaining
fresh-replication gap. Product source is `65d82a2`; final regression fixture is
`94b55f8`. [Provenance](provenance.json) records source/binary hashes.

The VM archive retains all setup, failed, partial and successful trials, with
original native observations and grants. Large files are on e5box under
`/data/outpost-archive/net-112/`. Verify archive and member hashes before replay.

- `red-fresh`: main plus diagnostic tracing; both P2 pages fail at 30 s.
- `qualified`: ordinary committed binary; producer budgets pass; fresh asset
  arrivals remain zero in measurement and state-push timeouts remain visible.
- Earlier trial directories retain their own verdicts and limitations.

`operators/trace-main.patch` is diagnostic-only and absent from product source.
`operators/native-accounting.py` aggregates granted/written bytes by agent,
peer, class, flow and second. `operators/summarize.py` requires Python 3.11+ for
nanosecond ISO timestamps. VM operators use existing Range tooling.
Configurations and private backups are excluded from archives.
