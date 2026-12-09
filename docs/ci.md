# CI runners and gates

All non-release jobs in `ci.yml` and `net117.yml` select
`${{ fromJSON(vars.CI_RUNS_ON || '"ubuntu-latest"') }}`. The repository variable
`CI_RUNS_ON` is currently `["self-hosted","outpost-mac"]`, selecting the registered
`outpost-mac-outpostnet` macOS X64 runner. Release jobs stay on `ubuntu-latest`.

To switch back to GitHub-hosted Ubuntu after org billing is restored, delete
(unset) the repository variable in Settings → Secrets and variables → Actions →
Variables, or run:

```sh
gh variable delete CI_RUNS_ON -R outpostos/OutpostNet
```

No workflow edit is needed. To switch back to this Mac:

```sh
gh variable set CI_RUNS_ON -R outpostos/OutpostNet --body '["self-hosted","outpost-mac"]'
```

## Gates on the Mac

Ordinary PR CI runs both full transport suites (HTTP and agent), formatting,
local classifier tests, all-package build, vet, race tests, and the Linux amd64
agent cross-build. Manual/nightly qualification retains its original attempt
counts, test assertions, deadlines, offered workloads and `fail-fast: false`.
The portable normal share-stress and startup/recovery qualification modes remain
available on the Mac; the Linux-only contended mode is explicitly skipped.

| Linux-only gate | Reason |
| --- | --- |
| Real chrony NTS and config parsing | Linux chrony integration; package extraction and daemon tests are Linux-only. Portable chrony rendering/unit tests still run in the full suite. |
| Contended share stress | Requires Linux `taskset` and CPU affinity; normal 2,000-count stress still runs. |
| NET-117 fsync attribution and filesystem probes | The fixture explicitly requires Linux and uses `findmnt`. |

Each omitted gate emits `::warning::` and a job-summary line
`SKIPPED (needs Linux): <gate>`. A successful Mac job does not qualify these
Linux gates. The NET-117 workflow also runs on PRs changing its workflow or the
load classifier, so its skip is visible on the infrastructure PR itself.
Linux chrony packages are downloaded and extracted under runner temporary storage
without sudo, service changes or system installation.

## Resources and timing evidence

The shared Mac has four CPUs. All qualification matrices use `max-parallel: 1`
when `CI_RUNS_ON` contains `self-hosted`; hosted matrices retain up to 20 jobs.
Go processes use two CPUs and compile at most two packages concurrently. The two
registered repository runners may still overlap with one another or Codex.

`hack/local-test-gate.py` records 1-minute load throughout every full race suite,
stress run, startup/recovery shard and Linux attribution run. It uses
`getloadavg()` on macOS (with `sysctl vm.loadavg` fallback), and `sysctl
hw.logicalcpu` when `nproc` is unavailable. Timing counts only if **every** load
sample is readable, finite, and strictly less than nproc. Equal, higher or unknown
load makes timing **INVALID**, never passing. The report and original test logs
are retained, including failed samples; no attempts are retried to qualify.

Ordinary PR/main CI preserves the original command's exit status and writes a
warning/summary if timing is invalid: a functional pass under overload supplies
no timing qualification. Manual/nightly qualification fails with exit 2 for
invalid timing, even when the original command exits 0. Assertions and original
nonzero exits remain blocking in both modes.

Go/Node tool installs and caches live under the runner work directory (`_tool`,
`_cache`); `actions/setup-go` uses this writable runner tool cache. Private module
keys and an isolated Git/SSH configuration live under `runner.temp` and are
removed by an always-run cleanup step. The user's home and system paths are not
installation targets.

On self-hosted runners, persistent local Go caches replace setup-go remote cache
restore/save. Hosted runners retain Actions caching. The runner-provided Go
tool cache lives under `_work/_tool`.

On macOS, a short `/tmp/oc-<runner-hash>` symlink points to `runner.temp` for
Unix socket fixtures. `TMPDIR` uses the short name to stay within Darwin socket
path limits; all temporary data remains under runner work storage. An always-run
cleanup removes the alias. No portable socket or chrony CLI test is skipped.

Heavy Mac commands in both repositories use `hack/with-runner-capacity.py`.
A shared host work lock serializes their Go build/vet/race work and SDK commands.
After taking the lock, each command waits for readable, finite 1-minute load
strictly below nproc, then executes exactly once and preserves its exit status.
A 45-minute capacity timeout fails visibly; it does not skip or pass a gate.
The Net classifier still records load throughout actual timing runs and rejects
overloaded qualification. The temporary lock is `/tmp/outpostos-ci-work.lock`;
cache/tool data stays under runner work storage. Linux commands execute directly.
