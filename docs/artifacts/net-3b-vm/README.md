# NET-3B-VM evidence

See the [report](../../test-report-net-3b-vm.md) for interpretation and limitations.
The ticket remains unqualified. Local regression success does not qualify the
VM candidate or the original scale sequence.

- `regression-red.txt` / `regression-green.txt`: same-peer P2 reproduction before
  and after arrival-order selection, before the later credit correction.
- `p3-credit-red.txt` / `p3-credit-green.txt`: controlled P3/setup credit gap and
  the fix, with idle lending, failed setup and native metering checks.
- `regression-final-credit.txt`: two passing real-agent runs after both fixes.
- `mac-*.txt`: earlier Mac validation, including the failed full agent matrix.
- `hosted-agent-attempt1.txt`: hosted same-peer latency failure, with source
  URL and original failed-step log hash; retained separately from the VM archive.
- `run/review/`: criterion mapping, native verdict summaries, queue/frame/callback
  window, receiver profile findings, operator hashes and final restoration.
- `run/validation/`: final Linux CI gates and validated source/binary hashes.
  `run/validation-before-p3-credit-fix/` preserves the failed earlier matrix.
- `run/restoration/`, restoration audits and hygiene records: final 600/600 per
  VM, original baseline identities, fixture deletion and disposable cleanup.
- `run/*/native/manifest.json` and `scenario.yaml`: byte-identical native seals
  and rules. `run/manifest-verification.json` verifies all sealed members before
  archival. Verdict failures remain failures; incomplete attempts are retained.

`run/archive-index.json` maps original evidence paths to a verified tar archive
on e5box's HDD evidence archive. Configure `RANGE_EVIDENCE_ARCHIVE` to the archive
root when retrieving it. The index gives the archive SHA-256 and every member's
SHA-256/size. Fetch the named archive, verify its hash, then extract and run
`sha256sum -c SHA256SUMS`. Native replay inputs are available under their indexed
`docs/artifacts/net-3b-vm/run/…` paths. The archive includes raw traces, receiver
profiles, diagnostic operator sources, and successful/failed/incomplete captures;
it contains no private baseline backups or product stores.

Curated text sanitizes temporary operator paths. Native manifests/scenarios and
archived raw evidence retain their original bytes. Archive-member hashes refer
to those original bytes, so sanitized curated copies can differ. Only small text
artifacts are tracked; large evidence and binary profiles stay in the archive.
