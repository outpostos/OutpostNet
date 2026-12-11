# NET-122 local evidence

`http.jsonl.gz` and `agent.jsonl.gz` retain every test event and outcome from the
single complete local race run for each selector. Paths and email-like strings
are sanitized. Each timing file retains the host load throughout its run;
invalid timing is never treated as performance qualification. `summary.json`
lists package results and every failure. `focused.txt` retains the codec/real
state/delivery/D7 focused checks; `final-gates.txt` records final build/vet,
agent/cross-build and focused tests. `red.txt` records the pre-implementation
failure. `SHA256SUMS` seals these sanitized artifacts.

The [report](../../test-report-net122.md) maps them to acceptance criteria and
records Linux ARC qualification separately. Inspect a full run with
`gzip -dc docs/artifacts/net122/http.jsonl.gz` from the repository root.
