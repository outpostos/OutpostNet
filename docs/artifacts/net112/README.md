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

Archive indexes: [VM captures](vm-archive-index.json), [Mac gate logs](mac-archive-index.json),
[restart audits, probes and hosted test logs](restart-archive-index.json).

Restart results: [baseline audit summary](restart-baseline-summary.json),
[600/600 per VM](restored-probes.json), [cleanup](restart-cleanup.json),
[exact Mac checks](mac-checks.json), [hosted test counts](hosted-checks.json).
The earlier Linux VM test logs were lost from VM `/tmp` during shutdown; they
are not in these archives and cannot support retained validation claims.

After verifying/extracting `vm-evidence.tgz`, replay the remaining replication
blocker with Python 3.11+:

```sh
python3 operators/replication-blocker.py <extracted-vm-evidence>
```

Its output matches [replication-blocker.json](replication-blocker.json).
`operators/restart-audit.py <extracted-vm-evidence>/restoration-audit.json <output-dir> audit`
compares all four VMs to the verified baseline manifest through `e5box`;
replace `audit` with `probes` for the 120-second, 600-attempt probe campaign.
The restart also compared the live fleet to the original private backup before
deleting it; that full audit is in `restart-evidence.tgz`.
