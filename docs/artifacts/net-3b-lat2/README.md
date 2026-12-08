# NET-3B-LAT2 evidence

See the [report](../../test-report-net-3b-lat2.md). All qualification attempts and P0/P1 samples are retained, including failures and cancellations. No sample filtering or retry is used.

- `port-red.txt`: deterministic pre-fix port collision.
- `local-*.summary.json` and `local-*.tests.jsonl.gz`: complete local race results, original hashes and sanitized logs. Adjacent load reports determine timing validity; overloaded commands are invalid timing even if assertions pass or fail.
- `qualification/summary.json`: all ten full hosted jobs, job links, exact source SHA, all samples and native shares.
- `qualification/attempt-*.samples.jsonl.gz`: every P0/P1 sample from both real-agent fixtures. Complete sanitized logs and original hashes are retained alongside them.

Reproduce per-log extraction with `python3 retain.py tests.jsonl output-directory attempt-01`. Go JSON can split output lines across events: the script joins output per package/test before decoding each sample. It replaces machine-specific filesystem paths in complete logs and preserves their original SHA-256. Hashes of both original and sanitized logs distinguish the copies. All sample fields are retained.

Full original logs are also in GitHub Actions artifacts for 90 days:

```sh
gh run download <run-id> -R outpostos/OutpostNet -D evidence
```

Artifact names are `tests-agent-<attempt>-<run-id>-1`; each contains `tests.jsonl`. Every attempted job is listed in the qualification manifest. An incomplete or failed job cannot count as a pass.
