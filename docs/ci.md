# Hybrid CI runners and gates

Ordinary `pull_request` / `push` CI in `ci.yml` always runs on GitHub-hosted
`ubuntu-latest`: formatting, classifier tests, all-package build, vet, complete
HTTP and agent race suites, real chrony/NTS/config parsing, and the Linux amd64
agent cross-build. Release builds also stay on hosted Ubuntu.

Only manual/scheduled qualification jobs in `ci.yml` and `net117.yml` use the
qualification runner selector:

| Workflow / batch | Runs and platform |
| --- | --- |
| `ci.yml`: `agent-ten` (manual or nightly) | Ten full suites per transport; portable checks run on the selected runner; real chrony/NTS explicitly skips on macOS. |
| `ci.yml`: `share-stress` (manual) | 2,000 attempts per selected mode by default; normal is portable; contended requires Linux `taskset`. |
| `ci.yml`: first-P0 startup modes (manual) | Original 20 × 100 pairs/attempts, or 4 × 25 trace pairs, on the selected runner; assertions and deadlines unchanged. |
| `net117.yml` (manual) | NET-117 fsync attribution and filesystem probes; explicitly skips on macOS because it needs Linux/`findmnt`. This benchmark no longer runs per PR/push. |

The Mac selector currently resolves to runner `outpost-mac-outpostnet`.

## Runner variables

| Repository variable | Meaning |
| --- | --- |
| `CI_RUNS_ON` | Retired and deleted. No workflow reads it; ordinary CI always uses literal `ubuntu-latest`. |
| `QUAL_RUNS_ON` | JSON runner selector for manual/scheduled qualification only. Currently `["self-hosted","outpost-mac"]`; unset defaults to hosted `"ubuntu-latest"`. |

Qualification uses `${{ fromJSON(vars.QUAL_RUNS_ON || '"ubuntu-latest"') }}`.
To send qualification back to hosted, unset `QUAL_RUNS_ON` in Settings → Secrets
and variables → Actions → Variables, or run:

```sh
gh variable delete QUAL_RUNS_ON -R outpostos/OutpostNet
```

To select the Mac again:

```sh
gh variable set QUAL_RUNS_ON -R outpostos/OutpostNet --body '["self-hosted","outpost-mac"]'
```

Ordinary CI stays hosted in either case. Do not recreate `CI_RUNS_ON`.

## Dispatching qualification

Run commands against the branch to qualify (use `main` after merge). The full
batch defaults are unchanged; failures are retained, without retries:

```sh
gh workflow run ci.yml -R outpostos/OutpostNet --ref ci/mac-self-hosted -f qualification=agent-ten
gh workflow run ci.yml -R outpostos/OutpostNet --ref ci/mac-self-hosted -f qualification=share-stress
gh workflow run ci.yml -R outpostos/OutpostNet --ref ci/mac-self-hosted -f qualification=startup-recovery
gh workflow run net117.yml -R outpostos/OutpostNet --ref ci/mac-self-hosted
```

`share_count` accepts only `2000` (default) or `1` (smallest routing smoke).
`share_mode` accepts `all` (default), `normal`, or `contended`. A one-attempt
smoke runs the same three race tests and strict load classifier, but **does not
qualify the 2,000-attempt batch**:

```sh
gh workflow run ci.yml -R outpostos/OutpostNet --ref ci/mac-self-hosted \
  -f qualification=share-stress -f share_count=1 -f share_mode=normal
```

Each Linux-only step omitted on the Mac emits `::warning::` and a job-summary
line `SKIPPED (needs Linux): <gate>`. A successful Mac job does not qualify a
skipped Linux gate. Portable chrony CLI/unit tests still run. Ordinary hosted CI
runs the real chrony integration unconditionally. This integration uses
`TMPDIR=/tmp` on disposable hosted Linux so chronyc can append its client socket
subdirectories within the Unix socket limit. Linux chrony packages are
extracted under runner temporary storage without sudo or host service changes.

## Resources and timing evidence

NET-119F adds the fixed `dispatch-comparison` mode: 50 main/PR pairs with fresh
sockets, unchanged 5 ms/16 MiB gates, all raw outcomes and load samples retained.
It pins main's peer source at `f5f60dc` (identical to main `64f345b` there).
It defaults to `QUAL_RUNS_ON`; use the hosted fallback when the shared Mac
cannot obtain timing-valid capacity:

```sh
gh workflow run ci.yml -R outpostos/OutpostNet --ref fix/NET-115-replication-progress \
  -f qualification=dispatch-comparison -f dispatch_runner=hosted
```

This mode builds only `pkg/peer`, whose dependency graph needs no private
OutpostRange module. It records source revisions, compiler, CPU count, binary
hashes and every attempt. Neither failed assertions nor invalid timing become
passes; there are no retries within the batch.

The shared Mac has four CPUs. Qualification matrices use `max-parallel: 1`
when `QUAL_RUNS_ON` contains `self-hosted`; hosted matrices allow up to 20 jobs.
Go uses two CPUs and compiles at most two packages concurrently.

`hack/local-test-gate.py` records 1-minute load throughout each suite, stress,
startup/recovery shard and Linux attribution run. Timing counts only if **every**
sample is readable, finite and strictly less than nproc. Equal, higher or unknown
load makes timing **INVALID**. The original outcomes and all load samples remain
in artifacts; no attempts are retried to obtain qualification. Manual/nightly
qualification exits 2 on invalid timing, including the one-attempt smoke.
Ordinary hosted CI preserves functional exit status and reports invalid timing
without claiming performance qualification. Every assertion remains blocking.

Heavy Mac commands use `hack/with-runner-capacity.py` and share a host lock with
Mesh at `/tmp/outpostos-ci-work.lock`. Each command waits for load below nproc,
executes exactly once, and preserves failure. Capacity timeout after 45 minutes
fails visibly. The classifier also checks load throughout the actual test.

Tool installs and Go/Node caches stay under runner work storage. Self-hosted
jobs reuse local Go caches; hosted jobs use Actions caching. Private module
credentials and isolated Git/SSH configuration live in `runner.temp` and are
removed by always-run cleanup. A short `/tmp/oc-<runner-hash>` symlink to
`runner.temp` avoids chronyc and Darwin Unix socket path limits on both Linux
and macOS and is cleaned up afterward.
No host service or system installation is required.
